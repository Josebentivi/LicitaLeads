"""Bounded, stable document selection for a collection and the older queue."""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import Select, and_, case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import CollectionWorkItem, CrawlRun, Document, ProcurementSource


@dataclass(slots=True)
class DocumentSelection:
    ids: list[UUID]
    current: set[UUID]
    counts: dict[str, int]


async def select_collection_documents(
    session: AsyncSession, eligible: Select[Any], run_id: UUID, limit: int
) -> DocumentSelection:
    # Scope by the saved batch, including reused procurements and continuations.
    # Publication and creation dates cannot establish membership in a batch.
    batch = select(CrawlRun.batch_id).where(CrawlRun.id == run_id).scalar_subquery()
    purchases = (
        select(ProcurementSource.procurement_id)
        .join(
            CollectionWorkItem,
            and_(
                CollectionWorkItem.source == ProcurementSource.source,
                CollectionWorkItem.payload["external_id"].as_string()
                == ProcurementSource.external_id,
            ),
        )
        .where(
            CollectionWorkItem.batch_id == batch,
            CollectionWorkItem.kind == "record",
            CollectionWorkItem.status.in_(("succeeded", "details_pending", "failed")),
        )
    )
    # A manual full continuation may drain only its own frozen collection.
    # Ordinary runs still use the configured budget and reserve for older work.
    run = await session.get(CrawlRun, run_id)
    if run and run.batch_id and run.filters.get("drain_pending") is True:
        ids = list(
            await session.scalars(
                eligible.where(Document.procurement_id.in_(purchases))
                .order_by(None)
                .order_by(Document.created_at, Document.id)
            )
        )
        return DocumentSelection(
            ids,
            set(ids),
            {
                "collection_eligible": len(ids),
                "collection_selected": len(ids),
                "collection_processed": 0,
                "collection_deferred": 0,
                "backlog_eligible": 0,
                "backlog_selected": 0,
                "backlog_processed": 0,
                "backlog_deferred": 0,
            },
        )
    candidates = (
        eligible.order_by(None)
        .add_columns(
            Document.created_at,
            case((Document.procurement_id.in_(purchases), 1), else_=0).label("in_batch"),
        )
        .subquery()
    )
    group = candidates.c.in_batch
    ranked = select(
        candidates.c.id,
        group,
        func.count().over(partition_by=group).label("eligible"),
        func.row_number()
        .over(partition_by=group, order_by=(candidates.c.created_at, candidates.c.id))
        .label("position"),
    ).subquery()
    rows = await session.execute(
        select(ranked).where(ranked.c.position <= limit).order_by(ranked.c.position)
    )
    current: list[UUID] = []
    backlog: list[UUID] = []
    totals = [0, 0]
    for row in rows:
        (current if row.in_batch else backlog).append(row.id)
        totals[row.in_batch] = row.eligible

    # Reserve a fifth for older work when possible, lending any unused slots.
    reserve = min(len(backlog), max(1, limit // 5)) if limit > 1 else 0
    current = current[: limit - reserve]
    backlog = backlog[: limit - len(current)]
    counts = {}
    for prefix, total, selected in (
        ("collection", totals[1], len(current)),
        ("backlog", totals[0], len(backlog)),
    ):
        counts[f"{prefix}_eligible"] = total
        counts[f"{prefix}_selected"] = selected
        counts[f"{prefix}_processed"] = 0
        counts[f"{prefix}_deferred"] = total - selected
    return DocumentSelection(current + backlog, set(current), counts)
