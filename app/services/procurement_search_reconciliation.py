"""Recover searchable text only from linked, identifiable official rows."""

from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.connectors.compras_gov import ComprasGovConnector
from app.models import (
    FieldChange,
    FieldState,
    Procurement,
    ProcurementItem,
    ProcurementSource,
    SourceRecord,
)
from app.services.procurement_search import published_object_complement
from app.services.procurement_sources import (
    pncp_reference,
    retained_procurement_values,
    source_identifier,
    source_rows,
)

if TYPE_CHECKING:
    from app.services.participation_reconciliation import IntegrityReport


def _item_record_matches(record: SourceRecord, link: ProcurementSource) -> bool:
    try:
        path = urlsplit(record.endpoint).path.rstrip("/")
    except ValueError:
        return False
    if link.source == "pncp":
        reference = pncp_reference(link)
        return bool(
            reference
            and path.endswith(
                f"/orgaos/{reference.cnpj}/compras/{reference.year}/{reference.sequence}/itens"
            )
        )
    if link.source == "compras_gov" and path.endswith("/" + ComprasGovConnector.ITEM_ID_PATH):
        key = source_identifier(record.request_parameters.get("codigo"))
        kind = record.request_parameters.get("tipo")
        return bool(
            key
            and (
                (kind == "idCompra" and key == source_identifier(link.external_id))
                or (
                    kind == "numeroControlePNCPCompra"
                    and key == source_identifier(link.pncp_control_number or link.external_id)
                )
            )
        )
    return False


def _is_item_row(row: dict[str, Any], entity: ProcurementItem, source: str) -> bool:
    if source == "pncp":
        number = row.get("numeroItem")
    else:
        number = row.get("numeroItemPncp") or row.get("numeroItemCompra") or row.get("numeroItem")
        external_id = source_identifier(row.get("idCompraItem"))
        if external_id and external_id != source_identifier(entity.external_item_id):
            return False
    return source_identifier(number) == source_identifier(entity.item_number)


async def _retained_text(
    db: AsyncSession, entity: Procurement | ProcurementItem
) -> list[tuple[str, SourceRecord]]:
    if isinstance(entity, ProcurementItem):
        record = (
            await db.get(SourceRecord, entity.source_record_id) if entity.source_record_id else None
        )
        if record is None or record.availability != "available":
            return []
        links = await db.scalars(
            select(ProcurementSource).where(
                ProcurementSource.procurement_id == entity.procurement_id,
                ProcurementSource.source == record.source,
            )
        )
        if not any(_item_record_matches(record, link) for link in links):
            return []
        rows = [
            row
            for row in source_rows(record.raw_payload)
            if _is_item_row(row, entity, record.source)
        ]
        if len(rows) != 1:
            return []
        value = rows[0].get("descricao" if record.source == "pncp" else "descricaoResumida")
        return [(value, record)] if isinstance(value, str) and value.strip() else []

    return await retained_procurement_values(db, entity, published_object_complement)


async def inspect_legacy_search_text(
    db: AsyncSession,
    entity: Procurement | ProcurementItem,
    *,
    apply: bool,
    report: "IntegrityReport",
) -> None:
    if isinstance(entity, Procurement):
        kind, field, parent_id = "procurement", "object_complement", entity.id
    else:
        kind, field, parent_id = "procurement_item", "summary_description", entity.procurement_id
    if getattr(entity, field) is not None:
        return

    candidates = await _retained_text(db, entity)
    if not candidates:
        return
    if len({value for value, _ in candidates}) != 1 or await db.scalar(
        select(FieldState.id).where(
            FieldState.entity_type == kind,
            FieldState.entity_id == entity.id,
            FieldState.field_name == field,
        )
    ):
        report.add("search_text_conflicts_requiring_review")
        return
    report.add("search_text_requiring_repair")
    if not apply:
        return

    value, record = candidates[0]
    setattr(entity, field, value)
    provenance = {
        "entity_type": kind,
        "entity_id": entity.id,
        "field_name": field,
        "source": record.source,
        "source_record_id": record.id,
        "observed_at": record.collected_at,
    }
    db.add(FieldState(value=value, **provenance))
    db.add(
        FieldChange(
            previous_value=None,
            received_value=value,
            parent_type="procurement",
            parent_id=parent_id,
            decision="accepted_search_text_repair",
            applied=True,
            **provenance,
        )
    )
