"""The transactional audit must scale by page while retaining per-item provenance."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import event, select

from app.connectors.base import RawProcurement, RawProcurementItem
from app.models import FieldChange, FieldState, Procurement, ProcurementItem, SourceRecord
from app.services.ingestion.field_updates import install_audit


@contextmanager
def audit_reads(database):
    statements = []

    def capture(_connection, _cursor, statement, *_args):
        if statement.startswith("SELECT") and any(
            table in statement
            for table in ("FROM source_records", "FROM field_states", "FROM procurement_items")
        ):
            statements.append(statement)

    event.listen(database.engine.sync_engine, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", capture)


async def seed(database):
    now = datetime.now(UTC)
    async with database.sessions.begin() as session:
        procurement = Procurement(source="pncp", external_id="audit")
        pages = [
            SourceRecord(
                source="pncp",
                endpoint=f"https://pncp.gov.br/items/{number}",
                response_hash=str(number) * 64,
                collected_at=now + timedelta(minutes=number),
                collection_complete=bool(number),
                raw_payload={"items": ["A" * 1024] * 100},
            )
            for number in (0, 1)
        ]
        session.add_all([procurement, *pages])
    return procurement.id, [page.id for page in pages], now


async def test_new_audited_items_share_page_metadata_without_loading_bodies(database):
    procurement_id, pages, now = await seed(database)
    async with database.sessions.begin() as session:
        tracker = install_audit(session, RawProcurement(source="pncp", external_id="audit"))
        items = [
            ProcurementItem(
                procurement_id=procurement_id,
                item_number=str(index),
                description="initial",
                unit="unit",
                source_record_id=pages[index % 2],
            )
            for index in range(100)
        ]
        session.add_all(items)
        tracker.register_field(items[0], "unit", tracker.raw, pages[1])
        with audit_reads(database) as reads:
            await session.flush()
    async with database.sessions() as session:
        states = (await session.scalars(select(FieldState))).all()
        by_field = {(state.entity_id, state.field_name): state for state in states}
        for index, item in enumerate(items):
            state = by_field[item.id, "description"]
            assert state.source_record_id == pages[index % 2]
            assert state.observed_at == now + timedelta(minutes=index % 2)
        assert by_field[items[0].id, "unit"].source_record_id == pages[1]
    assert len(reads) <= 2
    assert not any("raw_payload" in statement for statement in reads)


async def test_revisited_items_load_locks_and_prior_states_in_bulk(database):
    procurement_id, pages, _ = await seed(database)
    async with database.sessions.begin() as session:
        install_audit(session, RawProcurement(source="pncp", external_id="audit"))
        session.add_all(
            ProcurementItem(
                procurement_id=procurement_id,
                item_number=str(index),
                description="initial",
                source_record_id=pages[0],
            )
            for index in range(100)
        )

    async with database.sessions.begin() as session:
        items = (await session.scalars(select(ProcurementItem))).all()
        tracker = install_audit(session, RawProcurement(source="pncp", external_id="audit"))
        for item in items:
            item.source_record_id = pages[int(item.item_number) % 2]
            item.description = None
            tracker.register(
                item,
                RawProcurementItem(
                    source="pncp",
                    external_id=item.item_number,
                    procurement_external_id="audit",
                    cleared_fields=["description"],
                ),
            )
        with audit_reads(database) as reads:
            await session.flush()
        for item in items:
            assert item.description == ("initial" if int(item.item_number) % 2 == 0 else None)
    async with database.sessions() as session:
        changes = (
            await session.scalars(
                select(FieldChange).where(
                    FieldChange.field_name == "description",
                    FieldChange.previous_source_record_id == pages[0],
                )
            )
        ).all()
        assert len(changes) == 50
        assert all(change.applied and change.source_record_id == pages[1] for change in changes)
    assert len(reads) <= 4
    assert not any("raw_payload" in statement for statement in reads)


async def test_explicit_identity_recovers_previous_state_before_accepting_a_value(database):
    procurement_id, pages, now = await seed(database)
    item_id = uuid4()
    async with database.sessions.begin() as session:
        session.add(
            FieldState(
                entity_type="procurement_item",
                entity_id=item_id,
                field_name="description",
                value="newer",
                source="pncp",
                source_record_id=pages[1],
                observed_at=now + timedelta(minutes=1),
            )
        )
    async with database.sessions.begin() as session:
        tracker = install_audit(session, RawProcurement(source="pncp", external_id="audit"))
        item = ProcurementItem(
            id=str(item_id),
            procurement_id=procurement_id,
            item_number="1",
            description="older",
            source_record_id=pages[0],
        )
        session.add(item)
        await session.flush()
        assert tracker.outcome.stale
        assert item.description == "newer"
    async with database.sessions() as session:
        change = (
            await session.scalars(
                select(FieldChange).where(
                    FieldChange.entity_id == item_id, FieldChange.field_name == "description"
                )
            )
        ).one()
        assert not change.applied
        assert change.previous_source_record_id == pages[1]
        assert change.source_record_id == pages[0]
