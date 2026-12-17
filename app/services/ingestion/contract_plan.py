"""Durable per-agency checkpoints for the contracts step of a manual collection."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.models import CollectionBatch, CrawlRun, CrawlRunStatus, JobLease
from app.repositories.crawls import JobLeaseRepository
from app.services.ingestion.continuation import ContinuationBusy


def contract_step(root: CrawlRun) -> dict[str, Any]:
    return next(
        (s for s in (root.cursor or {}).get("complete_stages", []) if s.get("key") == "contracts"),
        {},
    )


def save_step(root: CrawlRun, **updates: Any) -> None:
    cursor = dict(root.cursor or {})
    cursor["complete_stages"] = [
        {**step, **updates} if step["key"] == "contracts" else step
        for step in cursor["complete_stages"]
    ]
    root.cursor = cursor


def link_contract_child(root: CrawlRun, agency: str, child_id: UUID) -> None:
    stage = contract_step(root)
    if agency not in stage["agencies"]:
        raise ValueError("Órgão fora do plano de contratos")
    runs = {**stage.get("agency_runs", {}), agency: str(child_id)}
    save_step(root, agency_runs=runs, run_ids=list(runs.values()))


def finished(child: CrawlRun, batch: CollectionBatch | None) -> bool:
    return child.status == CrawlRunStatus.COMPLETED and (not batch or batch.status == "complete")


async def planned_children(
    db: AsyncSession, stage: dict[str, Any]
) -> dict[str, tuple[CrawlRun, CollectionBatch | None]]:
    """Include a batch that the operator has already continued individually."""
    runs = stage.get("agency_runs", {})
    if not runs:
        return {}
    latest = aliased(CrawlRun)
    rows = await db.execute(
        select(CrawlRun, CollectionBatch, latest)
        .outerjoin(CollectionBatch, CrawlRun.batch_id == CollectionBatch.id)
        .outerjoin(latest, latest.id == CollectionBatch.last_run_id)
        .where(CrawlRun.id.in_([UUID(identifier) for identifier in runs.values()]))
    )
    by_id = {str(old.id): (new or old, batch) for old, batch, new in rows}
    result: dict[str, tuple[CrawlRun, CollectionBatch | None]] = {}
    for agency, identifier in runs.items():
        if identifier not in by_id:
            raise ContinuationBusy("Execução do plano de contratos não encontrada")
        child, batch = by_id[identifier]
        if child.filters.get("agency_cnpj") != agency or child.filters.get("mode") != "contracts":
            raise ContinuationBusy("Execução incompatível com o plano original de contratos")
        if child.status in {CrawlRunStatus.RUNNING, CrawlRunStatus.PENDING}:
            raise ContinuationBusy("Um órgão deste plano ainda está em execução")
        result[agency] = (child, batch)
    return result


async def resume_contracts(db: AsyncSession, parent_id: UUID) -> tuple[CrawlRun, dict[str, Any]]:
    from app.services.ingestion.complete_collection import (
        COMPLETE_COLLECTION_LEASE,
        COMPLETE_COLLECTION_MODE,
        CollectionTicket,
    )

    parent = await db.get_one(CrawlRun, parent_id, with_for_update=True, populate_existing=True)
    stage = contract_step(parent)
    if (
        parent.status
        not in {CrawlRunStatus.FAILED, CrawlRunStatus.PARTIAL, CrawlRunStatus.CANCELLED}
        or not stage.get("agencies")
        or not stage.get("request")
        or stage.get("resumed_by")
    ):
        raise ContinuationBusy("Esta coleta não possui um plano de contratos para continuar")
    previous = await planned_children(db, stage)
    if all(agency in previous and finished(*previous[agency]) for agency in stage["agencies"]):
        raise ContinuationBusy("Todos os órgãos deste plano foram concluídos")
    now = datetime.now(UTC)
    ticket = CollectionTicket(uuid4(), None)
    if not await JobLeaseRepository(db).acquire(
        name=COMPLETE_COLLECTION_LEASE,
        owner_id=ticket.owner,
        now=now,
        expires_at=now + timedelta(hours=2),
    ):
        raise ContinuationBusy("Já há outra coleta geral em andamento")
    lease = await db.get_one(JobLease, COMPLETE_COLLECTION_LEASE, populate_existing=True)
    filters = {**parent.filters, "contracts_only": True, "retry_of_run_id": str(parent.id)}
    runs = {agency: str(child.id) for agency, (child, _) in previous.items()}
    run = CrawlRun(
        id=ticket.run_id,
        connector=COMPLETE_COLLECTION_MODE,
        status=CrawlRunStatus.PENDING,
        filters=filters,
        cursor={
            "progress": {"stage": "queued", "updated_at": now.isoformat()},
            "complete_stages": [
                {
                    "key": "contracts",
                    "label": "Contratos",
                    "status": "pending",
                    "agencies": stage["agencies"],
                    "request": stage["request"],
                    "agency_runs": runs,
                    "run_ids": list(runs.values()),
                }
            ],
        },
    )
    save_step(parent, resumed_by=str(ticket.run_id))
    db.add(run)
    await db.flush()
    return run, {**filters, "generation": lease.version}
