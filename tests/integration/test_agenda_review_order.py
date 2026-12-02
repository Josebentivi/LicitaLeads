"""The analyst reviews and exports the same evidence-bound queue shown in the agenda."""

import csv
from datetime import UTC, datetime, timedelta
from io import StringIO
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from bs4 import BeautifulSoup

from app.models import (
    Deadline,
    DeadlineCalculationMethod,
    DeadlineStatus,
    Lead,
    LeadStatus,
    ProcurementEvent,
    ProcurementEventType,
)
from app.services.opportunity_workspace import (
    OpportunityFilters,
    next_opportunity,
    opportunity_query,
)

from .test_api_leads import _full_graph
from .test_immediate_opportunities import _scope_observation


async def _check_agenda_list_and_export(api_client, expected_ids):
    dashboard = await api_client.get("/dashboard")
    assert dashboard.status_code == 200
    agenda = BeautifulSoup(dashboard.text, "html.parser").select_one(".agenda-results")
    featured = urlsplit(agenda.select_one(".queue-feature a.button")["href"])
    assert featured.path == f"/leads/{expected_ids[0]}"
    assert parse_qs(featured.query)["return_to"] == ["/leads?lead_status=actionable"]

    def row_ids(section):
        return [
            urlsplit(link["href"]).path.rsplit("/", 1)[-1]
            for link in section.select("tbody tr .queue-action a")
        ]

    assert row_ids(agenda) == expected_ids[1:]
    listing = await api_client.get(agenda.find("a", string="Ver fila completa")["href"])
    assert listing.status_code == 200
    page = BeautifulSoup(listing.text, "html.parser")
    assert row_ids(page) == expected_ids
    export = await api_client.get(page.select_one('a[href*="exportar.csv"]')["href"])
    assert export.status_code == 200
    rows = csv.DictReader(StringIO(export.content.decode("utf-8-sig")))
    assert [row["lead_id"] for row in rows] == expected_ids


async def test_actionable_queue_reviews_proven_windows_first_then_uses_score(database, api_client):
    ids = await _full_graph(database)
    now = datetime.now(UTC)
    filters = OpportunityFilters(status="actionable")
    async with database.sessions() as session, session.begin():
        estimated = await session.get_one(Lead, ids.lead)
        estimate = await session.get_one(Deadline, estimated.deadline_id)
        estimate.calculation_method = DeadlineCalculationMethod.LEGAL_ESTIMATE
        estimate.estimated_deadline_at = now + timedelta(minutes=10)
        estimate.explicit_deadline_at = None
        event = await session.get_one(ProcurementEvent, ids.event)
        event.event_type = ProcurementEventType.DILIGENCE_REQUESTED

        async def add_response(label, hours, score, *, proven=True):
            deadline = Deadline(
                procurement_id=event.procurement_id,
                company_id=event.company_id,
                event_id=event.id,
                deadline_type="diligence_response",
                calculation_method=DeadlineCalculationMethod.EXPLICIT,
                trigger_at=now - timedelta(days=1),
                explicit_deadline_at=now + timedelta(hours=hours),
                status=DeadlineStatus.OPEN,
                confidence=estimate.confidence,
                calculation_explanation=label,
                fingerprint=f"deadline-{label}",
            )
            session.add(deadline)
            await session.flush()
            if proven:
                session.add(_scope_observation(deadline, event))
            lead = Lead(
                procurement_id=event.procurement_id,
                company_id=event.company_id,
                triggering_event_id=event.id,
                deadline_id=deadline.id,
                lead_status=LeadStatus.NEW,
                score=score,
                urgency_score=0,
                evidence_score=0,
                contact_score=0,
                reason_summary=label,
                fingerprint=f"lead-{label}",
            )
            session.add(lead)
            await session.flush()
            return lead

        soon = await add_response("primeiro", 2, 20)
        same_time = await add_response("empate", 2, 10)
        later = await add_response("posterior", 6, 35)
        expired = await add_response("expirado", -1, 99)
        unverified = await add_response("legado", 1, 50, proven=False)
        expected = [soon, same_time, later, expired, estimated, unverified]
        assert list(await session.scalars(opportunity_query(filters))) == expected
        assert list(await session.scalars(opportunity_query(OpportunityFilters(due="open")))) == [
            soon,
            same_time,
            later,
        ]
        for index, current in enumerate(expected):
            following = expected[index + 1] if index + 1 < len(expected) else None
            assert await next_opportunity(session, current, filters) is following

        expected_ids = [str(lead.id) for lead in expected]

    await _check_agenda_list_and_export(api_client, expected_ids)
    review = await api_client.post(
        f"/leads/{expected_ids[2]}/review",
        data={
            "decision": "approved",
            "reviewer": "Analista",
            "continue_review": "true",
            "return_to": "/leads?lead_status=actionable",
        },
    )
    assert review.status_code == 303
    assert urlsplit(review.headers["location"]).path == f"/leads/{expected_ids[3]}"


async def test_agenda_without_open_windows_uses_score_date_and_id_for_pending_work(
    database, api_client
):
    ids = await _full_graph(database)
    now = datetime.now(UTC)
    async with database.sessions() as session, session.begin():
        reviewed = await session.get_one(Lead, ids.lead)
        reviewed.lead_status = LeadStatus.APPROVED
        for number, score, age_days, status in (
            (9, 100, 0, LeadStatus.REJECTED),
            (8, 99, 0, LeadStatus.ARCHIVED),
            (7, 60, 0, LeadStatus.NEEDS_CHANGES),
            (6, 80, 3, LeadStatus.NEW),
            (5, 80, 1, LeadStatus.PENDING_REVIEW),
            (4, 80, 1, LeadStatus.NEW),
        ):
            session.add(
                Lead(
                    id=UUID(int=number),
                    procurement_id=reviewed.procurement_id,
                    company_id=reviewed.company_id,
                    triggering_event_id=reviewed.triggering_event_id,
                    lead_status=status,
                    score=score,
                    urgency_score=0,
                    evidence_score=0,
                    contact_score=0,
                    created_at=now - timedelta(days=age_days),
                    reason_summary="Fato documentado para análise",
                    fingerprint=f"queue-tiebreak-{number}",
                )
            )
        await session.flush()
        expected_ids = [UUID(int=number) for number in (4, 5, 6, 7)]
        first = await session.get_one(Lead, expected_ids[0])
        following = await next_opportunity(session, first, OpportunityFilters(status="actionable"))
        assert following.id == expected_ids[1]

    await _check_agenda_list_and_export(
        api_client, [str(identifier) for identifier in expected_ids]
    )
