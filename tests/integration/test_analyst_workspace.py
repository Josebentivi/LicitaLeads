"""Analyst journeys preserve proof, deadline semantics, filters and review context."""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import pytest
from bs4 import BeautifulSoup
from sqlalchemy import func, select

from app.models import (
    Contract,
    CrawlRun,
    Deadline,
    DeadlineCalculationMethod,
    Document,
    Evidence,
    FieldObservation,
    Lead,
    LeadReview,
    LeadStatus,
    PriceRegistry,
    Procurement,
    ProcurementEvent,
    ProcurementEventType,
    ProcurementSource,
    SourceRecord,
)
from app.models.participation import FactVerification
from app.services.deadlines.response import RESPONSE_PROOF_VERSION, RESPONSE_SCOPE_OBSERVATION

from .test_api_leads import _full_graph


@pytest.mark.parametrize("kind", ["unknown", "estimated", "explicit", "historical"])
async def test_deadline_display_does_not_promote_trigger_or_history(api_client, database, kind):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = None
        deadline.estimated_deadline_at = None
        if kind == "estimated":
            deadline.estimated_deadline_at = datetime.now(UTC) + timedelta(hours=12)
            deadline.calculation_method = DeadlineCalculationMethod.LEGAL_ESTIMATE
        elif kind in {"explicit", "historical"}:
            deadline.explicit_deadline_at = datetime.now(UTC) + timedelta(hours=12)
        if kind == "historical":
            session.add(
                FactVerification(
                    entity_type="deadline",
                    entity_id=deadline.id,
                    status="invalidated",
                    reason="Fonte desativada",
                    rule_version="test",
                )
            )
    page = await api_client.get(f"/leads/{ids.lead}")
    section = BeautifulSoup(page.text, "html.parser").select_one("[aria-labelledby=deadline-title]")
    assert page.status_code == 200
    if kind == "unknown":
        assert "Prazo não identificado" in section.text
        assert "Data-limite não identificada" in section.text
        assert section.select_one("strong").text == "Data-limite não identificada"
    elif kind == "historical":
        assert "Prazo histórico" in section.text
    elif kind == "estimated":
        assert "Prazo estimado — confirmar" in section.text
    else:
        assert "Prazo expresso na fonte" in section.text
    due = await api_client.get("/leads?due=24h")
    assert ("Empresa Exemplo Ltda." in due.text) is (kind in {"estimated", "explicit"})


async def test_evidence_is_readable_escaped_and_links_to_document(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        evidence = await session.get_one(Evidence, ids.evidence)
        evidence.text_excerpt = '<script>alert("documento")</script> Trecho oficial'
        evidence.source_url = "javascript:alert(1)"
    page = await api_client.get(f"/evidencias/{ids.evidence}")
    assert page.status_code == 200
    assert "Trecho que fundamenta o registro" in page.text
    assert "&lt;script&gt;" in page.text and '<script>alert("documento")' not in page.text
    assert f"/api/documents/{ids.document}/view#page=7" in page.text
    assert 'href="javascript:' not in page.text
    async with database.sessions() as session, session.begin():
        (await session.get_one(Document, ids.document)).is_active = False
    historical = await api_client.get(f"/evidencias/{ids.evidence}")
    assert "histórica ou foi desativada" in historical.text


async def test_relative_deadline_display_does_not_reuse_a_stale_open_status(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = datetime.now(UTC) - timedelta(hours=1)
    page = await api_client.get(f"/leads/{ids.lead}")
    assert "Data-limite ultrapassada" in page.text
    assert "Situação registrada no último cálculo: Aberto" in page.text
    async with database.sessions() as session:
        lead = await session.get_one(Lead, ids.lead)
        assert (await session.get_one(Deadline, lead.deadline_id)).status.value == "OPEN"


async def test_today_uses_local_time_and_estimates_do_not_publish_a_clock_time(
    api_client, database
):
    from app.config import get_settings

    ids = await _full_graph(database)
    local = datetime.now(ZoneInfo(get_settings().timezone)).replace(hour=16, minute=0, second=0)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = local
    page = await api_client.get("/leads?due=")
    deadline_cell = BeautifulSoup(page.text, "html.parser").select_one(".queue-deadline")
    assert "Hoje, 16h (Brasília)" in deadline_cell.get_text()
    assert "Prazo expresso na fonte" in deadline_cell.get_text()

    async with database.sessions() as session, session.begin():
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = None
        deadline.estimated_deadline_at = local.replace(hour=23, minute=59, second=59)
        deadline.calculation_method = DeadlineCalculationMethod.LEGAL_ESTIMATE
    detail = await api_client.get(f"/leads/{ids.lead}")
    section = BeautifulSoup(detail.text, "html.parser").select_one(
        "[aria-labelledby=deadline-title]"
    )
    assert section.select_one("strong").get_text() == "Hoje"
    assert "Prazo estimado" in section.get_text()


async def test_dashboard_cards_link_to_identically_filtered_queues(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        lead.lead_status = LeadStatus.PENDING_REVIEW
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.explicit_deadline_at = datetime.now(UTC) + timedelta(hours=12)
    page = await api_client.get("/dashboard")
    soup = BeautifulSoup(page.text, "html.parser")
    cards = soup.select(".agenda-metrics a")
    assert len(cards) == 5
    assert cards[0]["href"] == "/leads?due=open"
    for card in cards:
        listing = await api_client.get(card["href"])
        assert listing.status_code == 200
        count = int(card.select_one("strong").text)
        count_label = "oportunidade encontrada" if count == 1 else "oportunidades encontradas"
        assert f"{count} {count_label}" in listing.text
    assert "Nenhuma consulta bem-sucedida registrada" in page.text
    assert "atualizar-dados" in page.text


async def test_open_response_default_has_same_scope_in_agenda_procurements_and_csv(
    api_client, database
):
    async def dashboard_24h():
        response = await api_client.get("/dashboard")
        assert response.status_code == 200
        soup = BeautifulSoup(response.text, "html.parser")
        counts = {
            metric.span.get_text(strip=True): int(metric.strong.get_text(strip=True))
            for metric in soup.select('section[aria-label="Indicadores"] article.metric')
        }
        return counts["Prazos em 24 horas"]

    ids = await _full_graph(database)
    now = datetime.now(UTC)
    async with database.sessions() as session, session.begin():
        lead = await session.get_one(Lead, ids.lead)
        lead.lead_status = LeadStatus.APPROVED
        event = await session.get_one(ProcurementEvent, ids.event)
        event.event_type = ProcurementEventType.DILIGENCE_REQUESTED
        deadline = await session.get_one(Deadline, lead.deadline_id)
        deadline.deadline_type = "diligence_response"
        deadline.trigger_at = now - timedelta(minutes=30)
        deadline.explicit_deadline_at = now + timedelta(hours=3)

    assert str(ids.lead) not in (await api_client.get("/leads")).text
    assert await dashboard_24h() == 0
    all_opportunities = await api_client.get("/leads?due=")
    assert str(ids.lead) in all_opportunities.text
    assert "Prazo pendente de revalidação" in all_opportunities.text
    api_detail = await api_client.get(f"/api/leads/{ids.lead}")
    assert api_detail.json()["deadline"]["revalidation_pending"] is True
    draft = await api_client.post(
        f"/api/leads/{ids.lead}/generate-outreach", json={"channel": "email"}
    )
    assert "prazo pendente de revalidação" in draft.json()["draft"]["message"]

    async with database.sessions() as session, session.begin():
        session.add(
            FieldObservation(
                entity_type="deadline",
                entity_id=deadline.id,
                evidence_id=ids.evidence,
                field_name=RESPONSE_SCOPE_OBSERVATION,
                value={
                    "version": RESPONSE_PROOF_VERSION,
                    "scope": "unknown",
                    "item": "",
                    "lote": "",
                    "extension": False,
                },
                source="document",
            )
        )

    listing = await api_client.get("/leads")
    soup = BeautifulSoup(listing.text, "html.parser")
    assert f"/leads/{ids.lead}" in listing.text
    assert "/leads/exportar.csv?due=open" in listing.text
    export = await api_client.get(soup.select_one('a[href*="exportar.csv"]')["href"])
    assert export.status_code == 200
    assert str(ids.lead) in export.text
    list_path = "/procurements?status_category=prazo_resposta_aberto"
    assert str(ids.procurement) in (await api_client.get(list_path)).text
    assert await dashboard_24h() == 1

    async with database.sessions() as session, session.begin():
        procurement = await session.get_one(Procurement, ids.procurement)
        procurement.status = "Suspensa"
    assert str(ids.lead) not in (await api_client.get("/leads")).text
    assert str(ids.procurement) not in (await api_client.get(list_path)).text
    assert str(ids.lead) in (await api_client.get("/leads?due=")).text
    assert "Prazo histórico" in (await api_client.get(f"/leads/{ids.lead}")).text
    assert await dashboard_24h() == 0


async def test_object_item_scope_and_legal_filters_share_web_and_api(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        procurement = await session.get_one(Procurement, ids.procurement)
        procurement.government_sphere = "M"
    scope = {
        "object_query": "instalacao tecnica especializada",
        "government_sphere": "M",
        "contracting_form": "licitacao",
        "licitation_modality": "pregao",
    }
    html = await api_client.get("/procurements", params=scope)
    assert html.status_code == 200 and str(ids.procurement) in html.text
    payload = await api_client.get("/api/procurements", params=scope)
    assert payload.json()["total"] == 1
    assert payload.json()["items"][0]["id"] == str(ids.procurement)
    wrong_sphere = await api_client.get(
        "/api/procurements", params={**scope, "government_sphere": "E"}
    )
    assert wrong_sphere.json()["total"] == 0
    wrong_form = await api_client.get(
        "/api/procurements", params={**scope, "contracting_form": "dispensa"}
    )
    assert wrong_form.json()["total"] == 0


async def test_lead_keeps_public_or_technical_source_without_pncp_control(api_client, database):
    ids = await _full_graph(database)
    urls = (
        ("https://compras.example/compra/123", "Abrir contratação na fonte oficial"),
        ("https://dadosabertos.compras.gov.br/modulo-contratacoes/123", "Consultar dados técnicos"),
    )
    for url, label in urls:
        async with database.sessions() as session, session.begin():
            procurement = await session.get_one(Procurement, ids.procurement)
            procurement.pncp_control_number = None
            procurement.source_url = url
        reply = await api_client.get(f"/leads/{ids.lead}")
        soup = BeautifulSoup(reply.text, "html.parser")
        link = soup.select_one(f'a[href="{url}"]')
        assert link is not None and label in link.text


async def test_search_and_review_continue_keep_the_same_queue(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        original = await session.get_one(Lead, ids.lead)
        original.lead_status = LeadStatus.PENDING_REVIEW
        other = Lead(
            procurement_id=original.procurement_id,
            company_id=original.company_id,
            triggering_event_id=original.triggering_event_id,
            lead_status=LeadStatus.PENDING_REVIEW,
            score=40,
            urgency_score=10,
            evidence_score=10,
            legal_relevance_score=10,
            contact_score=0,
            reason_summary="Outra análise documentada",
            fingerprint="next-workspace",
        )
        session.add(other)
        await session.flush()
        next_id = other.id
    context = "/leads?q=Empresa&lead_status=pending_review&page=1"
    listing = await api_client.get(context)
    first = BeautifulSoup(listing.text, "html.parser").select_one("tbody a")
    detail = await api_client.get(first["href"])
    soup = BeautifulSoup(detail.text, "html.parser")
    assert soup.select_one("nav[aria-label='Navegação da análise'] a")["href"] == context
    form = soup.select_one("form.review-form")
    response = await api_client.post(
        form["action"],
        data={
            "decision": "approved",
            "reviewer": "Analista",
            "notes": "Conferido no documento",
            "return_to": context,
            "continue_review": "true",
        },
    )
    assert response.status_code == 303
    target = urlsplit(response.headers["location"])
    assert target.path == f"/leads/{next_id}"
    assert parse_qs(target.query)["return_to"] == [context]
    assert parse_qs(target.query)["review"] == ["previous"]
    async with database.sessions() as session:
        assert (await session.get_one(Lead, ids.lead)).lead_status == LeadStatus.APPROVED
        assert await session.scalar(select(func.count(LeadReview.id))) == 1
    for query in ["Empresa", "00.000.000/0001-91", "14"]:
        assert "Empresa Exemplo Ltda." in (await api_client.get("/leads", params={"q": query})).text
    assert (
        "Nenhuma oportunidade corresponde aos filtros"
        in (await api_client.get("/leads?q=%25")).text
    )


async def test_clearing_filters_leaves_official_queue_and_resets_context(api_client, database):
    ids = await _full_graph(database)
    for url in ("/leads", "/leads?due=open"):
        page = BeautifulSoup((await api_client.get(url)).text, "html.parser")
        assert "Nenhuma diligência ou recurso com prazo oficial aberto" in page.get_text()
        assert page.select_one("select[name=due] option[selected]")["value"] == "open"
        assert len(page.select("select[name=due]")) == 1
        assert page.select_one("nav[aria-label='Filtros aplicados'] a")["href"] == "/leads?due="

    filtered_url = f"/leads?q=ausente&due=open&lead_status=new&min_score=50&run={ids.run}&page=2"
    page = BeautifulSoup((await api_client.get(filtered_url)).text, "html.parser")
    assert "Nenhuma oportunidade corresponde aos filtros" in page.get_text()
    clear = page.find("a", string="Limpar filtros")
    assert clear["href"] == "/leads?due="
    cleared = BeautifulSoup((await api_client.get(clear["href"])).text, "html.parser")
    assert "Empresa Exemplo Ltda." in cleared.select_one("tbody").get_text()
    assert not cleared.select("nav[aria-label='Filtros aplicados'] a")


async def test_collection_prominence_depends_on_first_use(api_client, database):
    first = BeautifulSoup((await api_client.get("/dashboard")).text, "html.parser")
    assert "secondary" not in first.select_one("#complete-collection-form button")["class"]
    await _full_graph(database)
    populated = BeautifulSoup((await api_client.get("/dashboard")).text, "html.parser")
    assert "secondary" in populated.select_one("#complete-collection-form button")["class"]
    assert any("Analisar oportunidade" in a.get_text() for a in populated.select("main a"))


async def test_invalid_review_preserves_values_and_blocks_historical_actions(api_client, database):
    ids = await _full_graph(database)
    response = await api_client.post(
        f"/leads/{ids.lead}/review",
        data={
            "decision": "approved",
            "reviewer": " ",
            "notes": "Conferir o documento original",
        },
    )
    assert response.status_code == 422
    assert "Conferir o documento original" in response.text
    assert "Informe o nome do revisor" in response.text
    async with database.sessions() as session, session.begin():
        (await session.get_one(Document, ids.document)).is_active = False
    blocked = await api_client.post(
        f"/leads/{ids.lead}/review",
        data={
            "decision": "approved",
            "reviewer": "Analista",
        },
    )
    assert blocked.status_code == 409
    async with database.sessions() as session:
        assert await session.scalar(select(func.count(LeadReview.id))) == 0


@pytest.mark.parametrize(
    "unsafe",
    ["https://evil.test/leads", "//evil.test/leads", "http://[", "/settings", "/leads\\evil"],
)
async def test_review_navigation_never_redirects_outside_the_queue(api_client, database, unsafe):
    ids = await _full_graph(database)
    page = await api_client.get(f"/leads/{ids.lead}", params={"return_to": unsafe})
    back = BeautifulSoup(page.text, "html.parser").select_one(
        "nav[aria-label='Navegação da análise'] a"
    )
    assert back["href"] == "/leads"


async def test_collection_result_scope_uses_provenance_not_timestamps(api_client, database):
    ids = await _full_graph(database)
    before = await api_client.get("/leads", params={"run": str(ids.run)})
    assert "0 oportunidades encontradas" in before.text
    async with database.sessions() as session, session.begin():
        record = SourceRecord(
            crawl_run_id=ids.run,
            source="pncp",
            endpoint="https://pncp.gov.br/test",
            response_hash="workspace-response",
            fingerprint="workspace-record",
            http_status=200,
        )
        session.add(record)
        await session.flush()
        source = await session.scalar(
            select(ProcurementSource).where(ProcurementSource.procurement_id == ids.procurement)
        )
        source.source_record_id = record.id
    after = await api_client.get("/leads", params={"run": str(ids.run)})
    assert "1 oportunidade encontrada" in after.text
    assert "Podem incluir oportunidades anteriores" in after.text
    procurements = await api_client.get("/procurements", params={"run": str(ids.run)})
    assert str(ids.procurement) in procurements.text


async def test_document_retry_results_and_historical_labels(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        run = await session.get_one(CrawlRun, ids.run)
        run.cursor = {"sources": {"documents": {"document_ids": [str(ids.document)]}}}
    scoped = await api_client.get("/leads", params={"run": str(ids.run)})
    assert "1 oportunidade encontrada" in scoped.text
    async with database.sessions() as session, session.begin():
        session.add(
            FactVerification(
                entity_type="lead",
                entity_id=ids.lead,
                status="invalidated",
                reason="Atribuição antiga invalidada",
                rule_version="test",
            )
        )
    history = await api_client.get("/leads?include_history=true")
    assert "Histórica ou invalidada" in history.text
    assert "Consultar histórico" in history.text
    assert "0 oportunidades encontradas" in (await api_client.get("/leads")).text


async def test_collection_validation_keeps_fields_on_the_correction_form(api_client):
    response = await api_client.post(
        "/crawls/run",
        data={
            "uf": "PI",
            "connector": "pncp",
            "start_date": "2026-02-01",
            "end_date": "2026-01-01",
            "batch_size": "45",
            "process_documents": "true",
        },
    )
    assert response.status_code == 422
    soup = BeautifulSoup(response.text, "html.parser")
    assert soup.select_one("input[name=start_date]")["value"] == "2026-02-01"
    assert soup.select_one("input[name=batch_size]")["value"] == "45"
    assert soup.select_one("select[name=uf] option[selected]")["value"] == "PI"
    assert soup.select_one("input[name=process_documents]").has_attr("checked")
    malformed = await api_client.post(
        "/contratos/collect",
        data={
            "connector": "pncp",
            "agency_cnpj": "00000000000191",
            "start_date": "bad-date",
        },
    )
    assert malformed.status_code == 422
    assert 'value="00000000000191"' in malformed.text
    assert "text/html" in malformed.headers["content-type"]


@pytest.mark.parametrize("path", ["/atas", "/contratos", "/pagamentos"])
async def test_supplier_lists_keep_invalid_filter_instead_of_broadening(api_client, path):
    page = await api_client.get(path, params={"supplier_cnpj": "123"})
    assert page.status_code == 422
    assert 'value="123"' in page.text
    assert "CNPJ do fornecedor inválido" in page.text
    assert "filtro(s) ativo(s)" in page.text


async def test_payment_feedback_is_not_counted_as_a_search_filter(api_client):
    page = await api_client.get("/pagamentos?municipal_started=true&phase=pago")
    assert page.status_code == 200
    assert "1 filtro(s) ativo(s)" in page.text
    assert 'name="source"' in page.text and '<select name="phase">' in page.text


async def test_ata_and_contract_details_return_to_the_filtered_list(api_client, database):
    async with database.sessions() as session, session.begin():
        contract = Contract(
            source="pncp", external_id="context-contract", contract_number="CTX-1", year=2026
        )
        registry = PriceRegistry(
            source="pncp",
            external_id="context-registry",
            registry_number="CTX-1",
            year=2026,
            object_description="CTX registro de teste",
            fingerprint="context-registry",
        )
        session.add_all([contract, registry])
        await session.flush()
        cases = [("/contratos", contract.id), ("/atas", registry.id)]
    for path, identifier in cases:
        context = path + "?search=CTX"
        listing = await api_client.get(context)
        assert listing.status_code == 200
        link = BeautifulSoup(listing.text, "html.parser").find(
            "a",
            href=lambda value, prefix=f"{path}/{identifier}": value and value.startswith(prefix),
        )
        detail = await api_client.get(link["href"])
        assert detail.status_code == 200
        assert BeautifulSoup(detail.text, "html.parser").find("a", href=context)
