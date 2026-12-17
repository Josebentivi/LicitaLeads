"""Apply structured result corrections without discarding earlier evidence."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import ScalarResult, and_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.connectors._common import list_payload
from app.connectors.base import RawResult
from app.connectors.http import ConnectorContractError
from app.models import Company, FieldState, Participant, ParticipantStatus, SourceRecord
from app.models.participation import FactVerification
from app.services.event_detection.authority import explicit_nonaward
from app.services.ingestion.field_updates import utc
from app.services.participation_integrity import verify_fact

_SUPERSEDED = "O resultado oficial foi retificado e não confirma esta adjudicação."


async def duplicated_pncp_results(
    session: AsyncSession, source_ids: Iterable[UUID]
) -> set[tuple[str, str]]:
    """Include the page rejected for repeating an identity, even if it produced no DTOs."""
    ids = set(source_ids)
    if not ids:
        return set()
    counts: Counter[tuple[str, str]] = Counter()
    pages: ScalarResult[Any] = await session.scalars(
        select(SourceRecord.raw_payload).where(
            SourceRecord.id.in_(ids), SourceRecord.source == "pncp"
        )
    )
    for payload in pages:
        try:
            rows = list_payload(payload, "data", "resultados", "listaResultados")
        except ConnectorContractError:
            continue
        for row in rows:
            if row.get("numeroItem") is not None and row.get("sequencialResultado") is not None:
                counts[str(row["numeroItem"]).strip(), str(row["sequencialResultado"]).strip()] += 1
    return {key for key, count in counts.items() if count > 1}


@dataclass(frozen=True)
class StoredResult:
    participant: Participant
    cnpj: str | None
    updated_at: datetime | None
    observed_at: datetime | None

    def newer_than(self, raw: RawResult) -> bool:
        if self.updated_at and raw.source_updated_at:
            if self.updated_at != utc(raw.source_updated_at):
                return self.updated_at > utc(raw.source_updated_at)
        return bool(
            self.observed_at and raw.observed_at and self.observed_at > utc(raw.observed_at)
        )

    async def confirms_sequence(self, session: AsyncSession, raw: RawResult) -> bool:
        """Older adapters defaulted a missing sequence to 1. Check the original page."""
        if not self.participant.source_record_id:
            return False
        record = await session.get(SourceRecord, self.participant.source_record_id)
        if not record or record.source != "pncp":
            return False
        try:
            rows = list_payload(record.raw_payload, "data", "resultados", "listaResultados")
        except ConnectorContractError:
            return False
        return any(
            str(row.get("numeroItem")) == raw.item_number
            and str(row.get("sequencialResultado")) == str(raw.raw_payload["sequencialResultado"])
            for row in rows
        )


async def accepted_results(
    session: AsyncSession, procurement_id: UUID
) -> dict[tuple[str, UUID | None], list[StoredResult]]:
    """Read the previous result clocks once, including earlier supplier changes."""
    rows = await session.execute(
        select(Participant, Company.cnpj, FieldState.source_updated_at, FieldState.observed_at)
        .join(Company, Company.id == Participant.company_id)
        .outerjoin(
            FieldState,
            and_(
                FieldState.entity_id == Participant.id,
                FieldState.entity_type == "participant",
                FieldState.field_name == "status_code",
            ),
        )
        .where(Participant.procurement_id == procurement_id, Participant.source != "document")
    )
    history: dict[tuple[str, UUID | None], list[StoredResult]] = {}
    for participant, cnpj, updated, observed in rows:
        history.setdefault((participant.source, participant.item_id), []).append(
            StoredResult(participant, cnpj, updated, observed)
        )
    return history


def register_result(session: AsyncSession, participant: Participant, raw: RawResult) -> None:
    # The projected status code must refresh its clock even on an unchanged
    # observation. The DTO uses different field names from the stored entity.
    if tracker := session.info.get("field_update_tracker"):
        tracker.register(
            participant,
            raw.model_copy(
                update={
                    "status": participant.status,
                    "status_code": participant.status_code,
                    "final_value": raw.total_value,
                }
            ),
        )


async def retire_result(
    session: AsyncSession,
    participant: Participant,
    raw: RawResult,
    source_record_id: UUID | None,
) -> None:
    from app.services.ingestion.processor import review_cancelled_award_derivatives

    if (
        participant.status_code is ParticipantStatus.UNKNOWN
        and not explicit_nonaward(raw.result_status)
        and not explicit_nonaward(raw.supplier_name)
    ):
        return
    participant.source_record_id = source_record_id
    if raw.is_cancelled:
        participant.status = raw.result_status or "cancelado"
        participant.status_code = ParticipantStatus.CANCELLED
    else:
        # A correction is not evidence that the agency cancelled the result.
        participant.status = (
            raw.result_status
            if explicit_nonaward(raw.result_status)
            else raw.supplier_name
            if explicit_nonaward(raw.supplier_name)
            else "Fornecedor retificado"
        )
        participant.status_code = ParticipantStatus.UNKNOWN
    register_result(session, participant, raw)
    await session.flush()
    if participant.status_code is ParticipantStatus.UNKNOWN:
        await verify_fact(
            session,
            "participant",
            participant.id,
            participant.procurement_id,
            "invalidated",
            _SUPERSEDED,
            source_record_id=source_record_id,
        )
    if participant.status_code in {ParticipantStatus.UNKNOWN, ParticipantStatus.CANCELLED}:
        await review_cancelled_award_derivatives(session, participant)


async def restore_result(session: AsyncSession, participant: Participant) -> None:
    """A subsequent positive version can reverse only our own invalidation."""
    await session.flush()
    if participant.status_code not in {ParticipantStatus.WINNER, ParticipantStatus.AWARDED}:
        return
    previous = await session.scalar(
        select(FactVerification.id).where(
            FactVerification.entity_type == "participant",
            FactVerification.entity_id == participant.id,
            FactVerification.status == "invalidated",
            FactVerification.reason == _SUPERSEDED,
        )
    )
    if previous is not None:
        await verify_fact(
            session,
            "participant",
            participant.id,
            participant.procurement_id,
            "confirmed",
            "Nova versão do resultado oficial confirma a adjudicação.",
            source_record_id=participant.source_record_id,
        )
