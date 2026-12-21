"""Manual crawl creation and status endpoints."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.serialization import model_dict
from app.config import get_settings
from app.database import async_session_factory
from app.dependencies import get_db
from app.models import CrawlRun, CrawlRunStatus, JobLease
from app.repositories.crawls import JobLeaseRepository
from app.runtime_control import shutdown_requested
from app.schemas import CrawlRunRequest
from app.services.collection_periods import (
    normalize_discovery_kind,
    use_calendar_slices,
    validate_collection_period,
)
from app.services.ingestion import IngestionPipeline, PipelineRequest
from app.services.ingestion.complete_collection import (
    COMPLETE_COLLECTION_LEASE,
    COMPLETE_COLLECTION_MODE,
    CollectionScope,
    CollectionTicket,
    CompleteCollection,
)
from app.services.ingestion.continuation import (
    ContinuationBusy,
    create_continuation,
    execute_continuation,
)
from app.services.ingestion.document_retry import DOCUMENT_LEASE, create_document_retry
from app.services.ingestion.federal_payments import (
    FEDERAL_BATCH_MODE,
    FEDERAL_LEASE,
    federal_lease_owner,
)
from app.services.ingestion.municipal_payments import cancel_municipal_task
from app.services.ingestion.recovery import finalize_cancelled_run
from app.services.ingestion.sleep_recovery import (
    observed_sleep,
    procurement_child,
    reserve_after_sleep,
)
from app.services.llm.queue import cancel_for_run, queue_status, queue_statuses, retry_for_run
from app.services.procurement_search import ObjectScope

router = APIRouter(prefix="/crawls", tags=["crawls"])
_running_tasks: dict[UUID, asyncio.Task[None]] = {}
_sleep_monitors: set[asyncio.Task[None]] = set()
_log = logging.getLogger(__name__)


def pipeline_request(value: CrawlRunRequest) -> PipelineRequest:
    """Translate the public schema into the service's immutable request."""

    object_scope = ObjectScope.build(
        value.object_query, value.object_preset, value.object_group, value.government_sphere
    )
    discovery_kind = normalize_discovery_kind(value.discovery_kind)
    publication = value.mode == "procurements" and discovery_kind == "publication"
    if value.mode != "procurements" and object_scope is not None:
        raise ValueError("Use filtros de objeto e esfera na coleta de contratações.")
    if publication:
        validate_collection_period(
            value.start_date, value.end_date, timezone=get_settings().timezone, days=value.days
        )
    return PipelineRequest(
        connector=value.connector,
        mode=value.mode,
        uf=value.uf,
        days=value.days,
        start_date=value.start_date,
        end_date=value.end_date,
        modalities=tuple(value.modalities),
        municipality=value.municipality,
        agency=value.agency,
        agency_cnpj=value.agency_cnpj,
        unit_code=value.unit_code,
        keyword=value.keyword,
        document_batch_size=value.document_batch_size,
        discovery_kind=discovery_kind,
        force_refresh=value.force_refresh,
        object_scope=object_scope,
        calendar_months=publication
        and use_calendar_slices(value.start_date, value.end_date, value.days),
    )


async def _execute(run_id: UUID, request: PipelineRequest) -> None:
    await IngestionPipeline().run(request, run_id=run_id)


async def _recover_on_wake(run_id: UUID, worker: asyncio.Task[None]) -> None:
    try:
        before = await observed_sleep(worker)
        if before is None or shutdown_requested():
            return
        plan = await reserve_after_sleep(async_session_factory, run_id, before)
        if plan is None or shutdown_requested():
            return
        ticket, scope = plan
        if isinstance(ticket, CollectionTicket) and isinstance(scope, CollectionScope):
            launch_complete_collection(CompleteCollection(), ticket, scope)
        elif isinstance(ticket, UUID) and isinstance(scope, dict):
            launch_continuation(ticket, scope)
        _log.info("Retomada automática após suspensão da coleta %s", run_id)
    except ContinuationBusy:
        _log.info("Retomada indisponível para a coleta %s", run_id)
    except Exception as exc:
        _log.error("Erro ao retomar a coleta %s (%s)", run_id, type(exc).__name__)


def _track_crawl(run_id: UUID, task: asyncio.Task[None]) -> None:
    """Observe sleep only for a locally launched job, even with scheduler paused."""
    _running_tasks[run_id] = task
    task.add_done_callback(lambda _task: _running_tasks.pop(run_id, None))
    monitor = asyncio.create_task(_recover_on_wake(run_id, task), name=f"wake:{run_id}")
    _sleep_monitors.add(monitor)
    monitor.add_done_callback(_sleep_monitors.discard)


def launch_crawl(run_id: UUID, request: PipelineRequest) -> None:
    """Schedule work on the server loop while retaining a strong task reference."""
    _track_crawl(run_id, asyncio.create_task(_execute(run_id, request), name=f"crawl:{run_id}"))


def launch_complete_collection(
    service: CompleteCollection, ticket: CollectionTicket, scope: CollectionScope
) -> None:
    if ticket.generation is None:
        return
    task = asyncio.create_task(service.run(ticket, scope), name=f"complete:{ticket.run_id}")
    _track_crawl(ticket.run_id, task)


def _crawl_lease_names(run: CrawlRun) -> list[str]:
    filters = run.filters if isinstance(run.filters, dict) else {}
    if filters.get("mode") == COMPLETE_COLLECTION_MODE:
        return [COMPLETE_COLLECTION_LEASE]
    if filters.get("mode") == FEDERAL_BATCH_MODE:
        return [FEDERAL_LEASE]
    payment_lease = filters.get("lease_name")
    if (
        filters.get("mode") in {"payments", "payment_import"}
        and isinstance(payment_lease, str)
        and payment_lease.startswith("payments:")
    ):
        return [payment_lease]
    connector = str(filters.get("connector") or run.connector).lower()
    if filters.get("mode") == "documents":
        return [DOCUMENT_LEASE]
    if connector.startswith("municipal:"):
        return [f"municipal:{connector.removeprefix('municipal:')}"]
    uf = str(filters.get("uf") or "").upper()
    if not uf:
        return []
    connectors = ["pncp", "compras_gov"] if connector == "all" else [connector]
    names = [f"crawl:{name}:{uf}" for name in connectors]
    if filters.get("process_documents") and filters.get("mode", "procurements") == "procurements":
        names.append(DOCUMENT_LEASE)
    return names


@router.post("/{run_id}/retry-documents", status_code=status.HTTP_202_ACCEPTED)
async def retry_documents(run_id: UUID, db: AsyncSession = Depends(get_db)) -> dict[str, object]:
    try:
        run, request = await create_document_retry(db, run_id, get_settings())
        await db.commit()
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    launch_crawl(run.id, request)
    return {
        "run_id": str(run.id),
        "parent_run_id": str(run_id),
        "status": "pending",
        "documents_selected": len(request.document_ids),
    }


async def cancel_crawl(run_id: UUID, db: AsyncSession) -> bool:
    """Persist a cancellation request and stop the local task, when present.

    A run left behind by a restarted API has no in-memory task. In that case
    (and only when no live lease belongs to the run) it is finalized immediately
    instead of remaining stuck as ``running`` forever.
    """

    await JobLeaseRepository(db).assert_writes_allowed(now=datetime.now(UTC))
    run = await db.get(CrawlRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Crawl run not found")
    if run.status not in {CrawlRunStatus.PENDING, CrawlRunStatus.RUNNING}:
        accepted = await cancel_for_run(db, run_id)
        await db.commit()
        return accepted
    run.cancel_requested = True
    await cancel_for_run(db, run_id)
    federal = (run.filters or {}).get("mode") == FEDERAL_BATCH_MODE
    task = _running_tasks.get(run_id)
    if task is not None and not task.done():
        if (
            run.connector == COMPLETE_COLLECTION_MODE or federal
        ) and run.status is CrawlRunStatus.PENDING:
            await finalize_cancelled_run(db, run)
        await db.commit()
        task.cancel()
        return True
    if cancel_municipal_task(run_id):
        await db.commit()
        return True

    lease_names = _crawl_lease_names(run)
    lease = select(JobLease.owner_id).where(JobLease.name.in_(lease_names)).limit(1)
    if federal:
        lease = lease.where(
            JobLease.owner_id == federal_lease_owner(run_id),
            JobLease.expires_at > datetime.now(UTC),
        )
    if not lease_names or await db.scalar(lease) is None:
        await finalize_cancelled_run(db, run)
    await db.commit()
    return True


async def cancel_all_running_crawls() -> None:
    """Cancel and drain background crawl tasks during application shutdown."""

    monitors = list(_sleep_monitors)
    for monitor in monitors:
        monitor.cancel()
    await asyncio.gather(*monitors, return_exceptions=True)
    tasks = [task for task in _running_tasks.values() if not task.done()]
    for task in tasks:
        task.cancel()
    for task in tasks:
        with suppress(asyncio.CancelledError):
            await task
    _running_tasks.clear()


@router.post("/run", status_code=status.HTTP_202_ACCEPTED)
async def run_crawl(
    payload: CrawlRunRequest,
) -> dict[str, object]:
    """Create an auditable run and execute it after the 202 response."""

    try:
        request = pipeline_request(payload)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    run = await IngestionPipeline().create_run(request)
    launch_crawl(run.id, request)
    return {
        "id": str(run.id),
        "status": run.status.value,
        "connector": run.connector,
        "created_at": run.created_at.isoformat(),
    }


@router.post("/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_crawl_endpoint(
    run_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """Request cooperative cancellation of a pending/running crawl."""

    accepted = await cancel_crawl(run_id, db)
    if not accepted:
        raise HTTPException(
            status_code=409,
            detail="Crawl run is not pending or running",
        )
    return {"id": str(run_id), "status": "cancellation_requested"}


@router.get("")
async def list_crawls(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    connector: str | None = None,
    run_status: CrawlRunStatus | None = Query(None, alias="status"),
    db: AsyncSession = Depends(get_db),
) -> dict[str, object]:
    """List crawl runs in reverse chronological order."""

    statement = select(CrawlRun)
    count = select(func.count()).select_from(CrawlRun)
    if connector:
        statement = statement.where(CrawlRun.connector == connector)
        count = count.where(CrawlRun.connector == connector)
    if run_status:
        statement = statement.where(CrawlRun.status == run_status)
        count = count.where(CrawlRun.status == run_status)
    total = int(await db.scalar(count) or 0)
    rows = list(
        (
            await db.scalars(
                statement.order_by(CrawlRun.created_at.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    summaries = await queue_statuses(db, get_settings(), run_ids=[row.id for row in rows])
    return {
        "items": [{**model_dict(row), "llm": summaries[row.id]} for row in rows],
        "page": page,
        "page_size": page_size,
        "total": total,
    }


@router.get("/{run_id}")
async def get_crawl(run_id: UUID, db: AsyncSession = Depends(get_db)) -> dict[str, object]:
    run = await db.get(CrawlRun, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Crawl run not found")
    return {**model_dict(run), "llm": await queue_status(db, get_settings(), run_id=run.id)}


@router.post("/{run_id}/retry-llm", status_code=202)
async def retry_llm(run_id: UUID, db: AsyncSession = Depends(get_db)) -> dict[str, object]:
    try:
        count = await retry_for_run(db, run_id, get_settings())
        await db.commit()
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (ValueError, RuntimeError) as exc:
        await db.rollback()
        raise HTTPException(409, str(exc)) from exc
    return {"run_id": str(run_id), "status": "pending", "analyses_selected": count}


@router.post("/{run_id}/retry-tce", status_code=202)
async def retry_tce_endpoint(run_id: UUID, db: AsyncSession = Depends(get_db)) -> dict[str, str]:
    service = CompleteCollection()
    try:
        ticket, scope = await service.reserve_tce_retry(db, run_id)
        await db.commit()
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (ContinuationBusy, IntegrityError) as exc:
        await db.rollback()
        raise HTTPException(409, "Etapa indisponível para nova tentativa") from exc
    launch_complete_collection(service, ticket, scope)
    return {"id": str(ticket.run_id), "status": "pending"}


@router.post("/{run_id}/continue", status_code=202)
async def continue_crawl_endpoint(
    run_id: UUID, db: AsyncSession = Depends(get_db), *, drain_pending: bool = False
) -> dict[str, object]:
    try:
        parent = await db.get(CrawlRun, run_id)
        stages = (parent.cursor or {}).get("complete_stages", []) if parent else []
        if (
            parent is not None
            and parent.connector == COMPLETE_COLLECTION_MODE
            and any(
                stage.get("key") == "procurements"
                and stage.get("status") in {"failed", "cancelled"}
                for stage in stages
            )
            and not any(stage.get("agencies") for stage in stages)
        ):
            child = await procurement_child(db, parent)
            service = CompleteCollection()
            ticket, scope = await service.resume_interrupted(
                db, parent.id, child.id, allow_shutdown=True
            )
            await db.commit()
            launch_complete_collection(service, ticket, scope)
            return {
                "id": str(ticket.run_id),
                "status": "pending",
                "connector": COMPLETE_COLLECTION_MODE,
                "batch_id": str(child.batch_id),
                "procurement_run_id": str(ticket.procurement_run_id),
            }
        run, filters = await create_continuation(db, run_id, require_latest=drain_pending)
        if drain_pending:
            if filters.get("mode") not in {"procurements", "federal_payments"}:
                raise ContinuationBusy("Este lote não admite processamento integral da fila")
            filters = {**filters, "drain_pending": True}
            run.filters = filters
        await db.commit()
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except (ContinuationBusy, IntegrityError) as exc:
        await db.rollback()
        raise HTTPException(
            409,
            "Não é possível continuar: coleta ativa ou sem trabalho pendente"
            if isinstance(exc, IntegrityError)
            else str(exc),
        ) from exc
    launch_continuation(run.id, filters)
    return {
        "id": str(run.id),
        "status": run.status.value,
        "connector": run.connector,
        "batch_id": str(run.batch_id) if run.batch_id else None,
    }


def launch_continuation(run_id: UUID, filters: dict[str, object]) -> None:
    task = asyncio.create_task(execute_continuation(run_id, filters), name=f"crawl:{run_id}")
    _track_crawl(run_id, task)
