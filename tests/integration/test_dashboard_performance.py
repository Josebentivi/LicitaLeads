"""Keep the first agenda request bounded without relying on wall-clock thresholds."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import event

from app.models import Deadline, Document, ExtractionStatus, Lead, LeadStatus
from app.models.participation import DocumentAlias, DocumentIdentity
from app.services.opportunity_workspace import agenda_counts

from .test_api_leads import _full_graph


async def test_dashboard_without_actionable_leads_uses_covering_indexes(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        lead.lead_status = LeadStatus.BELOW_THRESHOLD
        document = await session.get_one(Document, ids.document)
        document.extraction_status = ExtractionStatus.OCR_REQUIRED
        old = Document(procurement_id=ids.procurement, original_url="https://example.org/old")
        identity = DocumentIdentity(
            source="local",
            official_key="local-ata",
            procurement_id=ids.procurement,
            canonical_document_id=document.id,
        )
        session.add_all([old, identity])
        await session.flush()
        session.add(
            DocumentAlias(
                identity_id=identity.id,
                document_id=old.id,
                url=old.original_url,
                proof="retained_current",
            )
        )
        session.add(
            Document(
                procurement_id=ids.procurement,
                parent_document_id=old.id,
                original_url="https://example.org/old/member",
            )
        )
        session.add(
            Document(
                procurement_id=ids.procurement,
                original_url="https://example.org/inactive",
                is_active=False,
                extraction_status=ExtractionStatus.PENDING,
                fingerprint="d" * 64,
            )
        )

    statements = []

    def observe(conn, cursor, statement, parameters, context, executemany):
        statements.append((statement, parameters))

    event.listen(database.engine.sync_engine, "before_cursor_execute", observe)
    try:
        response = await api_client.get("/dashboard")
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", observe)

    assert response.status_code == 200
    assert "<strong>1</strong> documento aguardando" in response.text
    assert len(statements) <= 3
    assert sum("FROM leads" in sql for sql, _ in statements) == 1
    async with database.engine.connect() as connection:
        for index, field in (
            ("ix_documents_active_status", "documents.extraction_status"),
            ("ix_procurements_created_at", "procurements.created_at"),
        ):
            [(sql, parameters)] = [(q, p) for q, p in statements if field in q]
            plan = await connection.exec_driver_sql("EXPLAIN QUERY PLAN " + sql, parameters)
            assert any(f"COVERING INDEX {index}" in row[3] for row in plan)


async def test_agenda_counts_keep_opportunities_and_deadlines_distinct(database):
    ids = await _full_graph(database)
    now = datetime(2026, 9, 17, 16, tzinfo=UTC)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = None
        deadline.estimated_deadline_at = now + timedelta(hours=72)
        session.add(
            Lead(
                procurement_id=lead.procurement_id,
                company_id=lead.company_id,
                triggering_event_id=lead.triggering_event_id,
                deadline_id=deadline.id,
                lead_status=LeadStatus.NEEDS_CHANGES,
                score=80,
                urgency_score=20,
                evidence_score=20,
                contact_score=10,
                reason_summary="Revisão",
                fingerprint="c" * 64,
            )
        )
        await session.flush()
        summary = await agenda_counts(session, now=now)
        assert summary.new == summary.needs_changes == 1
        assert summary.total == summary.actionable == summary.due_72h == 2
        assert summary.open_responses == summary.due_24h == 0
        later = await agenda_counts(session, now=now + timedelta(hours=48))
        assert later.due_24h == 1
        assert later.due_72h == 2
        lead.deadline_id = None
        await session.flush()
        assert (await agenda_counts(session, now=now)).due_72h == 1
