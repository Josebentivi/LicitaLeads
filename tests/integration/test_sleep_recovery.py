"""Only a locally observed sleep with a stranded batch permits automatic recovery."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, update

from app.api.routes import crawls
from app.config import Settings
from app.database import write_session
from app.models import CollectionBatch, CollectionWorkItem, CrawlRun, CrawlRunStatus, JobLease
from app.services.ingestion import sleep_recovery
from app.services.ingestion.complete_collection import COMPLETE_COLLECTION_LEASE, CompleteCollection
from app.services.ingestion.pipeline import IngestionPipeline
from app.services.ingestion.sleep_recovery import reserve_after_sleep

from .test_collection_continuation import CountingConnector, records
from .test_complete_resumption import SCOPE, _saved_collection
from .test_pipeline import StaticConnector, _procurement


async def test_real_coordinator_loses_leases_while_fetching_and_replays_saved_page(database):
    paused = asyncio.Event()

    class Delayed(CountingConnector):
        async def fetch_procurement(self, external_id):
            if not paused.is_set():
                paused.set()
                await asyncio.Event().wait()
            return await super().fetch_procurement(external_id)

    settings = Settings(_env_file=None, http_max_concurrency=1)
    scope = replace(SCOPE, procurements_only=True, federal_scope="pular")
    service = CompleteCollection(settings, sessions=database.sessions)
    pncp = Delayed(records())
    service.pipeline = IngestionPipeline(
        settings,
        session_factory=database.sessions,
        connectors={
            "pncp": pncp,
            "compras_gov": StaticConnector("compras_gov", _procurement("compras_gov", "c1")),
        },
    )
    ticket = await service.enqueue(scope)
    worker = asyncio.create_task(service.run(ticket, scope))
    before = datetime.now(UTC) - timedelta(hours=3)
    try:
        await asyncio.wait_for(paused.wait(), timeout=15)
        async with write_session(database.sessions) as db:
            batch_id = await db.scalar(select(CollectionBatch.id))
            assert batch_id
            await db.execute(update(CrawlRun).values(started_at=before, heartbeat_at=before))
            await db.execute(
                update(JobLease).values(heartbeat_at=before, expires_at=before + timedelta(hours=2))
            )
    finally:
        # Same cancellation that the coordinator heartbeat sends on a lost lease.
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
    replacement, restored = await reserve_after_sleep(database.sessions, ticket.run_id, before)
    assert restored == scope
    await service.run(replacement, restored)
    async with database.sessions() as db:
        assert (await db.get_one(CrawlRun, replacement.run_id)).status == CrawlRunStatus.COMPLETED
        batch = await db.get_one(CollectionBatch, batch_id)
        assert batch.last_run_id == replacement.procurement_run_id
        assert batch.status == "complete"
        items = list(
            await db.scalars(
                select(CollectionWorkItem).where(
                    CollectionWorkItem.batch_id == batch_id,
                    CollectionWorkItem.source == "pncp",
                    CollectionWorkItem.kind == "record",
                )
            )
        )
        assert len(items) == 3 and all(item.status == "succeeded" for item in items)
        assert pncp.discoveries == 1
        assert not await db.scalar(select(JobLease.name))


async def _stranded(database):
    service = CompleteCollection(sessions=database.sessions)
    root, child, batch = await _saved_collection(database, service)
    before = datetime.now(UTC) - timedelta(hours=3)
    async with write_session(database.sessions) as db:
        for key in (root, child):
            run = await db.get_one(CrawlRun, key)
            run.status = CrawlRunStatus.RUNNING
            run.started_at = run.heartbeat_at = before
        parent = await db.get_one(CrawlRun, root)
        stages = [dict(stage) for stage in parent.cursor["complete_stages"]]
        for stage in stages:
            if stage["key"] == "procurements":
                stage["status"] = "running"
        parent.cursor = {"complete_stages": stages}
        (await db.get_one(CollectionBatch, batch)).status = "running"
        db.add(
            JobLease(
                name=COMPLETE_COLLECTION_LEASE,
                owner_id=f"complete:{root}",
                acquired_at=before,
                heartbeat_at=before,
                expires_at=before + timedelta(hours=2),
            )
        )
    return root, child, batch, before


async def test_modern_standby_dispatches_exactly_once(database, monkeypatch):
    root, child, batch, before = await _stranded(database)
    calls = []
    monkeypatch.setattr(crawls, "async_session_factory", database.sessions)
    monkeypatch.setattr(crawls, "shutdown_requested", lambda: False)
    monkeypatch.setattr(
        crawls,
        "launch_complete_collection",
        lambda service, ticket, scope: calls.append((ticket, scope)),
    )
    ticks = iter([before, before + timedelta(minutes=30), datetime.now(UTC)])

    class Clock:
        @staticmethod
        def now(zone):
            return next(ticks)

    worker = asyncio.create_task(asyncio.sleep(0))

    # Brief background wake, then a long sleep ending with the old worker stopped.
    first = True

    async def tick(tasks, **kwargs):
        nonlocal first
        if first:
            first = False
            return set(), tasks
        await worker
        return tasks, set()

    with monkeypatch.context() as context:
        context.setattr(sleep_recovery, "datetime", Clock)
        context.setattr(asyncio, "wait", tick)
        start = await sleep_recovery.observed_sleep(worker)
    assert start == before

    async def observed(_worker):
        return start

    monkeypatch.setattr(crawls, "observed_sleep", observed)
    await crawls._recover_on_wake(root, worker)
    [(ticket, scope)] = calls
    assert scope == SCOPE and dict(ticket.retained_stages)["municipal"] == "partial"
    assert await reserve_after_sleep(database.sessions, root, before) is None
    async with database.sessions() as db:
        for key in (root, child):
            assert (await db.get_one(CrawlRun, key)).status == CrawlRunStatus.FAILED
        assert (await db.get_one(CollectionBatch, batch)).last_run_id == ticket.procurement_run_id
        assert (await db.get_one(JobLease, COMPLETE_COLLECTION_LEASE)).owner_id == ticket.owner


@pytest.mark.parametrize("reason", ["cancel", "active", "other", "superseded", "expired", "failed"])
async def test_sleep_does_not_override_user_or_other_worker(database, reason):
    root, child, batch, before = await _stranded(database)
    async with write_session(database.sessions) as db:
        lease = await db.get_one(JobLease, COMPLETE_COLLECTION_LEASE)
        if reason == "active":
            lease.expires_at = datetime.now(UTC) + timedelta(minutes=5)
        elif reason == "other":
            lease.owner_id = f"complete:{uuid4()}"
        elif reason == "cancel":
            (await db.get_one(CrawlRun, child)).cancel_requested = True
        elif reason == "superseded":
            (await db.get_one(CollectionBatch, batch)).last_run_id = root
        elif reason == "expired":
            before += timedelta(hours=2, minutes=1)
        else:
            (await db.get_one(CrawlRun, root)).status = CrawlRunStatus.FAILED
    assert await reserve_after_sleep(database.sessions, root, before) is None
    async with database.sessions() as db:
        assert (await db.get_one(CrawlRun, child)).status == CrawlRunStatus.RUNNING


async def test_individual_batch_preserves_filters(database):
    _, child, batch, before = await _stranded(database)
    async with write_session(database.sessions) as db:
        old = await db.get_one(CrawlRun, child)
        old.filters = {**old.filters, "parent_run_id": None}
        (await db.get_one(CollectionBatch, batch)).filters = dict(old.filters)
    successor, filters = await reserve_after_sleep(database.sessions, child, before)
    assert isinstance(successor, UUID) and successor != child
    assert filters["start_date"] == SCOPE.start_date.isoformat()
    async with database.sessions() as db:
        assert (await db.get_one(CollectionBatch, batch)).last_run_id == successor


async def test_shutdown_requires_explicit_continuation(database, api_client, monkeypatch):
    service = CompleteCollection(sessions=database.sessions)
    root, child, batch = await _saved_collection(database, service, shutdown=True)
    before = datetime.now(UTC) - timedelta(hours=4)
    assert await reserve_after_sleep(database.sessions, root, before) is None
    calls = []
    monkeypatch.setattr(
        crawls, "launch_complete_collection", lambda service, ticket, scope: calls.append(ticket)
    )
    response = await api_client.post(f"/api/crawls/{root}/continue")
    assert response.status_code == 202, response.text
    assert response.json()["batch_id"] == str(batch)
    assert response.json()["procurement_run_id"] == str(calls[0].procurement_run_id) != str(child)
    assert (await api_client.post(f"/api/crawls/{root}/continue")).status_code == 409
    assert len(calls) == 1
