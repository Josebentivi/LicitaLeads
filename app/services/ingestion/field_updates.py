"""One transactional merge policy for all ingestion paths.

The listener is installed on an individual ingestion session, never globally.
It runs before *every* flush, including SQLAlchemy autoflush, so a later query
cannot accidentally commit an unaudited intermediate value. No network work is
performed here. Ordinary operator edits and document processing are unaffected.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from functools import cache
from itertools import batched
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Numeric, event, inspect, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, load_only

from app.models import GUID, FieldChange, FieldState, SourceRecord, UTCDateTime

ROOTS = {
    "procurements": "procurement",
    "price_registries": "price_registry",
    "contracts": "contract",
    "payments": "payment",
}
CHILDREN = {
    "procurement_items": ("procurement_item", "procurement", "procurement_id"),
    "documents": ("document", "procurement", "procurement_id"),
    "participants": ("participant", "procurement", "procurement_id"),
    "price_registry_items": ("price_registry_item", "price_registry", "price_registry_id"),
    "price_registry_units": ("price_registry_unit", "price_registry", "price_registry_id"),
    "price_registry_commitments": (
        "price_registry_commitment",
        "price_registry",
        "price_registry_id",
    ),
    "price_registry_adhesions": ("price_registry_adhesion", "price_registry", "price_registry_id"),
    "contract_items": ("contract_item", "contract", "contract_id"),
    "contract_terms": ("contract_term", "contract", "contract_id"),
}
METADATA = {
    "resolved_url",
    "id",
    "fingerprint",
    "created_at",
    "updated_at",
    "phase_observed_at",
    # This operator aid has its own inferred FieldObservation trail and clock.
    "current_phase",
    "source",
    "external_id",
    "source_record_id",
    "source_url",
    "last_source_update_at",
    "updated_at_source",
    "extraction_status",
    "extraction_error",
    "extraction_attempts",
    "next_attempt_at",
    "downloaded_at",
    "last_checked_at",
    "local_path",
    "file_hash",
    "extracted_text",
    "match_confidence",
    "match_reason",
    "requires_manual_review",
    "confidence",
}
# These values are recalculated from identity/evidence, not missing source fields.
DERIVED = {
    "contract_id",
    "procurement_id",
    "price_registry_id",
    "company_id",
    "match_status",
    "deactivated_at",
}
# DTO and canonical names differ here; unchanged observations must refresh their clock too.
SOURCE_FIELDS = {"documents": {"is_active": "active"}}

DERIVED_FROM: dict[str, dict[str, tuple[str, ...]]] = {
    "contracts": {
        "company_id": ("supplier_cnpj",),
        "procurement_id": ("procurement_control_number",),
        "price_registry_id": ("price_registry_control_number",),
    },
    "price_registries": {"procurement_id": ("linked_pncp_control_number",)},
    "payments": {
        "company_id": ("supplier_cnpj",),
        "procurement_id": ("procurement_control_number", "agency_cnpj"),
        "contract_id": (
            "supplier_cnpj",
            "contract_control_number",
            "procurement_control_number",
            "contract_number",
            "process_number",
            "agency_cnpj",
            "payment_date",
        ),
        "match_status": (
            "supplier_cnpj",
            "contract_control_number",
            "procurement_control_number",
            "contract_number",
            "process_number",
            "agency_cnpj",
            "payment_date",
        ),
    },
}


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def json_value(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime):
        return utc(value).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    return value


@dataclass
class RecordOutcome:
    changed: bool = False
    stale: bool = False
    conflicted: bool = False

    def count(self, summary: Any, created: bool, *, prefix: str = "records") -> None:
        for suffix, increment in (
            ("changed", not created and self.changed),
            ("unchanged", not created and not self.changed),
            ("stale_ignored", self.stale),
            ("conflicted", self.conflicted),
        ):
            name = f"{prefix}_{suffix}"
            setattr(summary, name, (getattr(summary, name, 0) or 0) + int(increment))


@dataclass
class AuditTracker:
    raw: Any
    run_id: UUID | None
    source_record_id: UUID | None
    complete: bool
    observed_at: datetime
    outcome: RecordOutcome = field(default_factory=RecordOutcome)
    registered: dict[int, Any] = field(default_factory=dict)
    field_sources: dict[tuple[int, str], tuple[Any, UUID]] = field(default_factory=dict)
    states: dict[tuple[str, UUID], dict[str, FieldState]] = field(default_factory=dict)

    def register(self, entity: Any, raw: Any) -> None:
        self.registered[id(entity)] = raw

    def register_field(self, entity: Any, name: str, raw: Any, source_id: UUID) -> None:
        self.field_sources[id(entity), name] = (raw, source_id)


def install_audit(
    session: AsyncSession,
    raw: Any,
    *,
    run_id: UUID | None = None,
    source_record_id: UUID | None = None,
    complete: bool = False,
    observed_at: datetime | None = None,
) -> AuditTracker:
    tracker = AuditTracker(
        raw=raw,
        run_id=run_id,
        source_record_id=source_record_id,
        complete=complete,
        observed_at=utc(observed_at or getattr(raw, "observed_at", None) or datetime.now(UTC)),
    )
    session.info["field_update_tracker"] = tracker
    if not session.info.get("field_update_listener"):
        event.listen(session.sync_session, "before_flush", _before_flush)
        session.info["field_update_listener"] = True
    return tracker


def _provenance(
    tracker: AuditTracker, raw: Any, source_id: UUID | None, source_record: SourceRecord | None
):
    source = str(
        getattr(raw, "source", None)
        or (source_record.source if source_record else getattr(tracker.raw, "source", "unknown"))
        or "unknown"
    )
    observed_at = utc(
        getattr(raw, "observed_at", None)
        or (source_record.collected_at if source_record else tracker.observed_at)
    )
    source_at = getattr(raw, "source_updated_at", None)
    origin = getattr(raw, "source_update_field", None)
    if source_at is None and raw is not None:
        source_at = getattr(raw, "last_source_update_at", None)
        origin = "last_source_update_at" if source_at else None
    if source_at is None and raw is not None and hasattr(raw, "updated_at"):
        source_at = raw.updated_at
        origin = "updated_at" if source_at else None
    return source, source_id, utc(source_at) if source_at else None, origin, observed_at


def _audit_rows(session: Session, tracker: AuditTracker) -> list[tuple[Any, str, str, str, UUID]]:
    """Lock existing entities before reading their field states, in bounded groups."""
    rows = []
    groups: dict[tuple[str, type[Any]], list[Any]] = {}
    for entity in list(session.new) + list(session.dirty):
        table = getattr(entity, "__tablename__", "")
        if table not in ROOTS and table not in CHILDREN:
            continue
        generated_id = entity.id is None
        if generated_id:
            entity.id = uuid4()
        if table in ROOTS:
            entity_type = parent_type = ROOTS[table]
            parent_id = entity.id
        else:
            entity_type, parent_type, parent_field = CHILDREN[table]
            parent_id = getattr(entity, parent_field)
        if parent_id is None:
            continue
        rows.append((entity, table, entity_type, parent_type, parent_id))
        key = (entity_type, entity.id)
        if key not in tracker.states:
            tracker.states[key] = {}
            # Only a UUID just generated here is known to have no earlier history.
            if not generated_id:
                groups.setdefault((entity_type, type(entity)), []).append(entity)

    for (entity_type, model), entities in groups.items():
        for group in batched(entities, 500):
            persistent = [row.id for row in group if inspect(row).persistent]
            if persistent:
                session.execute(
                    select(model.id)
                    .where(model.id.in_(persistent))
                    .order_by(model.id)
                    .with_for_update()
                )
            # GUID binds accept strings as well as UUIDs, but reads always return UUIDs.
            by_id = {
                (row.id if isinstance(row.id, UUID) else UUID(str(row.id))): tracker.states[
                    entity_type, row.id
                ]
                for row in group
            }
            for state in session.scalars(
                select(FieldState)
                .where(FieldState.entity_type == entity_type, FieldState.entity_id.in_(list(by_id)))
                .with_for_update()
            ):
                by_id[state.entity_id][state.field_name] = state
    return rows


def _before_flush(session: Session, _flush_context: Any, _instances: Any) -> None:
    tracker: AuditTracker = session.info["field_update_tracker"]

    # Many items share one source page. Keep just the audit metadata alive for
    # this flush, including field-specific evidence and explicit clear checks.
    @cache
    def page(source_id: UUID | None) -> SourceRecord | None:
        if source_id is None:
            return None
        return session.get(
            SourceRecord,
            source_id,
            options=[
                load_only(
                    SourceRecord.source, SourceRecord.collected_at, SourceRecord.collection_complete
                )
            ],
        )

    for entity, table, entity_type, parent_type, parent_id in _audit_rows(session, tracker):
        raw = tracker.registered.get(id(entity), tracker.raw if table in ROOTS else None)
        source_id = getattr(entity, "source_record_id", None) or tracker.source_record_id
        provenance = _provenance(tracker, raw, source_id, page(source_id))
        _, _, source_at, _, _ = provenance
        inspection = inspect(entity)
        states = tracker.states[entity_type, entity.id]
        clock_history = (
            inspection.attrs["last_source_update_at"].history if table == "procurements" else None
        )
        legacy_clock = None
        if table == "procurements" and inspection.persistent:
            legacy_clock = (
                clock_history.deleted[0]
                if clock_history and clock_history.deleted
                else entity.last_source_update_at
            )
            legacy_clock = utc(legacy_clock) if legacy_clock else None
        if clock_history and clock_history.deleted and source_at:
            prior_clock = clock_history.deleted[0]
            if prior_clock and source_at < utc(prior_clock):
                entity.last_source_update_at = prior_clock
        for attribute in inspection.mapper.column_attrs:
            name = attribute.key
            if name in METADATA or name.startswith("_"):
                continue
            field_raw = raw
            if field_proof := tracker.field_sources.get((id(entity), name)):
                field_raw, field_source_id = field_proof
                source, source_id, source_at, origin, observed_at = _provenance(
                    tracker, field_raw, field_source_id, page(field_source_id)
                )
            else:
                source, source_id, source_at, origin, observed_at = provenance
            history = inspection.attrs[name].history
            received = getattr(entity, name)
            accepted_dependencies = [
                states[dep] for dep in DERIVED_FROM.get(table, {}).get(name, ()) if dep in states
            ]
            derived = bool(accepted_dependencies)
            if derived:
                # Associations follow already-merged identity fields, not the
                # clock of a rejected incoming DTO. Refresh unchanged links too.
                official = [dep for dep in accepted_dependencies if dep.source_updated_at]
                reference = (
                    max(official, key=lambda dep: utc(dep.source_updated_at or dep.observed_at))
                    if official
                    else max(accepted_dependencies, key=lambda dep: utc(dep.observed_at))
                )
                source, source_id = reference.source, reference.source_record_id
                source_at = reference.source_updated_at
                origin = f"derived_from:{reference.field_name}"
                observed_at = max(utc(dep.observed_at) for dep in accepted_dependencies)
            source_name = SOURCE_FIELDS.get(table, {}).get(name, name)
            source_value = getattr(field_raw, source_name, None)
            provided = (
                field_raw is not None
                and source_value is not None
                and json_value(source_value) == json_value(received)
            )
            provided = provided or derived
            if not history.has_changes() and not provided:
                continue
            previous = history.deleted[0] if history.deleted else None
            if not history.has_changes():
                previous = received
            state = states.get(name)
            old = state.value if state is not None else json_value(previous)
            candidate = json_value(received)
            if candidate == old:
                # Refresh freshness even if the business value did not change.
                if state is None and candidate is not None:
                    legacy_newer = bool(source_at and legacy_clock and source_at < legacy_clock)
                    state = FieldState(
                        entity_type=entity_type,
                        entity_id=entity.id,
                        field_name=name,
                        value=candidate,
                        source="legacy" if legacy_newer else source,
                        source_record_id=None if legacy_newer else source_id,
                        source_updated_at=max(source_at, legacy_clock)
                        if source_at and legacy_clock
                        else source_at,
                        timestamp_origin="last_source_update_at (legacy)"
                        if legacy_newer
                        else origin,
                        observed_at=observed_at,
                        uncertain=False,
                    )
                    states[name] = state
                    session.add(state)
                if (
                    state is not None
                    and observed_at > utc(state.observed_at)
                    and not (
                        source_at
                        and state.source_updated_at
                        and source_at < utc(state.source_updated_at)
                    )
                ):
                    state.observed_at = observed_at
                    if source_at is not None and (
                        state.source_updated_at is None or source_at >= utc(state.source_updated_at)
                    ):
                        state.source = source
                        state.source_record_id = source_id
                        state.source_updated_at = source_at
                        state.timestamp_origin = origin
                continue
            explicit_clear = False
            if name in getattr(field_raw, "cleared_fields", []):
                record = page(source_id)
                explicit_clear = tracker.complete or bool(record and record.collection_complete)
            missing = received is None or (isinstance(received, str) and not received.strip())
            if missing and not explicit_clear and name not in DERIVED:
                setattr(entity, name, _restore(old, previous, attribute.columns[0].type))
                continue
            decision = "created" if old is None else "updated"
            applied = True
            if derived:
                decision = "derived_created" if old is None else "derived_updated"
            elif state is not None:
                if (
                    source_at is not None
                    and state.source_updated_at is not None
                    and source_at < utc(state.source_updated_at)
                ):
                    decision, applied = "stale_ignored", False
                    tracker.outcome.stale = True
                elif not (
                    source_at is not None
                    and state.source_updated_at is not None
                    and source_at > utc(state.source_updated_at)
                ) and observed_at < utc(state.observed_at):
                    decision, applied = "observation_ignored", False
                    tracker.outcome.stale = True
                elif old is not None and not (
                    source_at is not None
                    and state.source_updated_at is not None
                    and source_at > utc(state.source_updated_at)
                ):
                    decision = "conflict_applied"
                    tracker.outcome.conflicted = True
            elif old is not None:
                if source_at is not None and legacy_clock is not None and source_at < legacy_clock:
                    decision, applied = "stale_ignored", False
                    tracker.outcome.stale = True
                else:
                    decision = "conflict_applied"
                    tracker.outcome.conflicted = True
            session.add(
                FieldChange(
                    entity_type=entity_type,
                    entity_id=entity.id,
                    parent_type=parent_type,
                    parent_id=parent_id,
                    field_name=name,
                    previous_value=old,
                    received_value=candidate,
                    decision=decision,
                    applied=applied,
                    source=source,
                    previous_source=state.source if state else None,
                    previous_source_record_id=state.source_record_id if state else None,
                    source_record_id=source_id,
                    crawl_run_id=tracker.run_id,
                    evidence_id=getattr(entity, "evidence_id", None),
                    previous_source_updated_at=state.source_updated_at if state else legacy_clock,
                    source_updated_at=source_at,
                    timestamp_origin=origin,
                    observed_at=observed_at,
                )
            )
            if not applied:
                # Column history retains the correctly typed previous Python value.
                # Concurrent writers are fenced by the collection leases.
                setattr(entity, name, _restore(old, previous, attribute.columns[0].type))
                continue
            tracker.outcome.changed = True
            if state is None:
                state = FieldState(
                    entity_type=entity_type,
                    entity_id=entity.id,
                    field_name=name,
                )
                states[name] = state
                session.add(state)
            state.value = candidate
            state.source = source
            state.source_record_id = source_id
            state.source_updated_at = source_at
            state.timestamp_origin = origin
            state.observed_at = observed_at
            state.uncertain = decision == "conflict_applied"


def _restore(value: Any, previous: Any, column_type: Any) -> Any:
    """Restore the accepted state, even if this transaction loaded an older row."""
    if value is None:
        return None
    enum_class = getattr(column_type, "enum_class", None)
    if enum_class is not None:
        return enum_class(value)
    if isinstance(column_type, GUID):
        return UUID(str(value))
    if isinstance(column_type, UTCDateTime):
        return datetime.fromisoformat(value)
    if isinstance(column_type, Numeric):
        return Decimal(str(value))
    return value
