"""Read only exact, linked procurement rows from retained official responses."""

from collections.abc import Callable
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.connectors.pncp import PNCPConnector, PNCPReference, parse_pncp_external_id
from app.models import Procurement, ProcurementSource, SourceRecord, VerifiedCollectionVersion
from app.services.ingestion.verified_versions import digest

PublishedValue = Callable[[dict[str, Any]], str | None]


def source_rows(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, dict):
        payload = payload.get("data", payload.get("resultado", payload))
    if isinstance(payload, dict):
        return [payload]
    return [row for row in payload if isinstance(row, dict)] if isinstance(payload, list) else []


def source_identifier(value: Any) -> str:
    if isinstance(value, (str, int)) and not isinstance(value, bool):
        return str(value).strip().upper()
    return ""


def pncp_reference(link: ProcurementSource) -> PNCPReference | None:
    try:
        return parse_pncp_external_id(link.pncp_control_number or link.external_id)
    except ValueError:
        return None


def _is_procurement_row(row: dict[str, Any], link: ProcurementSource, entity: Procurement) -> bool:
    published = source_identifier(row.get("numeroControlePNCP"))
    known = source_identifier(entity.pncp_control_number or link.pncp_control_number)
    if link.source == "pncp":
        reference = PNCPConnector._procurement_identity(row)
        if reference is None:
            return False
        if not (published and known):
            return reference == pncp_reference(link)
    if published and known:
        return published == known
    if link.source == "compras_gov":
        return source_identifier(row.get("idCompra")) == source_identifier(link.external_id)
    return False


async def _verified_values(
    db: AsyncSession, link: ProcurementSource, entity: Procurement, extract: PublishedValue
) -> list[tuple[str, SourceRecord]]:
    proof = await db.scalar(
        select(VerifiedCollectionVersion)
        .where(
            VerifiedCollectionVersion.source == link.source,
            VerifiedCollectionVersion.external_id == link.external_id,
            VerifiedCollectionVersion.mode == "procurements",
        )
        .order_by(VerifiedCollectionVersion.verified_at.desc(), VerifiedCollectionVersion.id.desc())
        .limit(1)
    )
    if proof is None or not proof.source_records:
        return []
    if link.source_record_id and str(link.source_record_id) not in proof.source_records:
        # A prior version cannot attest to a field in a newly linked response.
        return []
    # Only the exact stored header, not another procurement on the same page,
    # can restore a field that the detail omitted.
    records = await db.scalars(
        select(SourceRecord)
        .where(
            SourceRecord.id.in_(tuple(proof.source_records)),
            SourceRecord.source == link.source,
            SourceRecord.availability == "available",
        )
        .order_by(SourceRecord.collected_at.desc(), SourceRecord.id)
    )
    candidates = []
    for record in records:
        if proof.source_records.get(str(record.id)) != record.response_hash:
            continue
        matched = [
            row for row in source_rows(record.raw_payload) if _is_procurement_row(row, link, entity)
        ]
        if len(matched) == 1 and digest(matched[0]) == proof.header_hash:
            if value := extract(matched[0]):
                candidates.append((value, record))
    return candidates


async def retained_procurement_values(
    db: AsyncSession, entity: Procurement, extract: PublishedValue
) -> list[tuple[str, SourceRecord]]:
    """Use one identifiable row per source, with a verified header for missing fields."""
    linked = await db.execute(
        select(ProcurementSource, SourceRecord)
        .outerjoin(SourceRecord, SourceRecord.id == ProcurementSource.source_record_id)
        .where(
            ProcurementSource.procurement_id == entity.id,
            ProcurementSource.source.in_(("pncp", "compras_gov")),
        )
        .order_by(SourceRecord.collected_at.desc(), SourceRecord.id)
    )
    candidates = []
    for link, record in linked:
        if record and record.source == link.source and record.availability == "available":
            rows = [
                row
                for row in source_rows(record.raw_payload)
                if _is_procurement_row(row, link, entity)
            ]
            if len(rows) == 1 and (value := extract(rows[0])):
                candidates.append((value, record))
                continue
        candidates.extend(await _verified_values(db, link, entity, extract))
    return candidates
