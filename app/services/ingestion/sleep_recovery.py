"""Recover a manual batch whose local worker lost its leases during sleep."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database import write_session
from app.models import CollectionBatch, CrawlRun, CrawlRunStatus, JobLease
from app.repositories.crawls import JobLeaseRepository
from app.services.ingestion.complete_collection import (
    COMPLETE_COLLECTION_LEASE,
    CollectionScope,
    CollectionTicket,
    CompleteCollection,
)
from app.services.ingestion.continuation import (
    ContinuationBusy,
    create_continuation,
    pipeline_request_from_filters,
)
from app.services.ingestion.pipeline import IngestionPipeline
from app.services.ingestion.recovery import _normalize_cursor

_BATCH_MODES = {"procurements", "price_registries", "contracts"}
_INTERRUPTED = "Coleta interrompida por suspensão do computador. Progresso preservado."
_LEASE_DURATION = timedelta(hours=2)
_WAKE_WINDOW = timedelta(minutes=3)


async def observed_sleep(worker: asyncio.Task[None]) -> datetime | None:
    """Observe only the lifetime of this worker, without polling the database.

    Wait for its cancellation/rollback to finish before reserving a successor.
    A clock gap alone is insufficient: admission also requires an expired
    heartbeat, no active lease and the same unfinished batch in the database.
    """
    previous = datetime.now(UTC)
    gap_start: datetime | None = None
    woke_at = previous
    while not worker.done():
        await asyncio.wait({worker}, timeout=15)
        now = datetime.now(UTC)
        if now - previous >= timedelta(minutes=2):
            # Modern Standby can briefly wake for background activity.
            if gap_start is None or previous - woke_at > _WAKE_WINDOW:
                gap_start = previous
            woke_at = now
        previous = now
    return gap_start if previous - woke_at <= _WAKE_WINDOW else None


async def procurement_child(db: AsyncSession, parent: CrawlRun) -> CrawlRun:
    """Find the exact procurement worker, including old stages without run_ids."""
    children = list(
        await db.scalars(
            select(CrawlRun).where(
                CrawlRun.filters["parent_run_id"].as_string() == str(parent.id),
                CrawlRun.filters["mode"].as_string() == "procurements",
                CrawlRun.batch_id.is_not(None),
            )
        )
    )
    if len(children) != 1:
        raise ContinuationBusy("Não foi possível identificar um único lote de contratações")
    return children[0]


def _interrupted(run: CrawlRun, before: datetime, now: datetime) -> bool:
    signal = run.heartbeat_at or run.started_at or run.created_at
    return (
        run.status is CrawlRunStatus.RUNNING
        and not run.cancel_requested
        and not run.finished_at
        and not (run.cursor or {}).get("resumed_by")
        and not run.filters.get("resume_automatically")
        and not run.filters.get("sync_context")
        and before < signal + _LEASE_DURATION <= now
    )


async def reserve_after_sleep(
    sessions: async_sessionmaker[AsyncSession], run_id: UUID, before: datetime
) -> tuple[CollectionTicket, CollectionScope] | tuple[UUID, dict[str, Any]] | None:
    """Fence the interrupted run and reserve its replacement in one transaction."""
    async with write_session(sessions) as db:
        now = datetime.now(UTC)
        await JobLeaseRepository(db).assert_writes_allowed(now=now)
        root = await db.get(CrawlRun, run_id, with_for_update=True)
        if not root or not _interrupted(root, before, now):
            return None
        complete = root.connector == "complete"
        if complete:
            children = list(
                await db.scalars(
                    select(CrawlRun)
                    .where(
                        CrawlRun.filters["parent_run_id"].as_string() == str(root.id),
                        CrawlRun.status.in_([CrawlRunStatus.RUNNING, CrawlRunStatus.PENDING]),
                    )
                    .with_for_update()
                )
            )
            if len(children) != 1 or not _interrupted(children[0], before, now):
                return None
            child = children[0]
        else:
            child = root
        if not child.batch_id or child.filters.get("mode") not in _BATCH_MODES:
            return None
        batch = await db.get(CollectionBatch, child.batch_id, with_for_update=True)
        if not batch or batch.last_run_id != child.id or batch.status != "running":
            return None
        names = IngestionPipeline._lease_names(pipeline_request_from_filters(child.filters))
        owners = {name: f"pipeline:{child.id}" for name in names}
        if complete:
            owners[COMPLETE_COLLECTION_LEASE] = f"complete:{root.id}"
        # Leave expired rows in place. Normal acquisition advances their generation.
        leases = await db.scalars(select(JobLease).where(JobLease.name.in_(list(owners))))
        for lease in leases:
            if lease.owner_id != owners[lease.name] or lease.expires_at > now:
                return None
        for old in [root, child] if complete else [root]:
            old.finished_at = now
            old.status = CrawlRunStatus.FAILED
            old.diagnostic = _INTERRUPTED
            old.errors = [*(old.errors or []), {"message": _INTERRUPTED}]
            _normalize_cursor(old, _INTERRUPTED)
        batch.status = "failed"
        await db.flush()
        if complete:
            return await CompleteCollection(sessions=sessions).resume_interrupted(
                db, root.id, child.id
            )
        successor, filters = await create_continuation(db, child.id, require_latest=True)
        if child.filters.get("drain_pending") and child.filters.get("mode") == "procurements":
            filters = {**filters, "drain_pending": True}
            successor.filters = filters
        root.cursor = {**(root.cursor or {}), "resumed_by": str(successor.id)}
        return successor.id, filters
