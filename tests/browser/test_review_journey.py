"""Review a documented opportunity by keyboard on desktop and mobile."""

import asyncio
import base64
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import pytest

from app.database import create_database_engine, create_session_factory
from app.models import Company, Deadline, Document, Evidence, Lead, ProcurementEvent
from app.models.enums import ProcurementEventType
from tests.integration.test_api_leads import _full_graph
from tests.integration.test_immediate_opportunities import _scope_observation

pytestmark = pytest.mark.browser


async def _seed_review_queue(database_url):
    engine = create_database_engine(database_url)
    try:
        sessions = create_session_factory(engine)
        ids = await _full_graph(SimpleNamespace(sessions=sessions))
        async with sessions() as session, session.begin():
            now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
            until = now + timedelta(days=1)
            local_until = until.astimezone(ZoneInfo("America/Sao_Paulo"))
            excerpt = (
                "Convoca-se a Empresa Exemplo Ltda. para apresentar a documentação "
                f"complementar do item 3 até {local_until:%d/%m/%Y às %Hh%M}, horário de Brasília."
            )
            other_excerpt = "A proposta da Oficina Modelo Ltda. foi desclassificada no item 19."
            document = await session.get_one(Document, ids.document)
            document.title = "Ata da sessão do pregão eletrônico 14/2026"
            document.extracted_text = f"{excerpt}\n\n{other_excerpt}"
            document.published_at = now
            proof = await session.get_one(Evidence, ids.evidence)
            proof.text_excerpt = excerpt
            proof.collected_at = now
            event = await session.get_one(ProcurementEvent, ids.event)
            event.event_type = ProcurementEventType.DILIGENCE_REQUESTED
            event.occurred_at = now
            event.raw_description = excerpt
            event.normalized_reason = "Apresentação de documentação complementar do item 3."
            lead = await session.get_one(Lead, ids.lead)
            lead.created_at = lead.updated_at = now
            lead.reason_summary = event.normalized_reason
            lead.recommended_action = "Conferir a documentação solicitada e o prazo na ata."
            deadline = await session.get_one(Deadline, lead.deadline_id)
            deadline.deadline_type = "diligence_response"
            deadline.trigger_at = now
            deadline.explicit_deadline_at = until
            session.add(_scope_observation(deadline, event))

            company = Company(
                legal_name="Oficina Modelo Ltda.",
                normalized_name="OFICINA MODELO",
                fingerprint="browser-company",
            )
            other_proof = Evidence(
                procurement_id=ids.procurement,
                document_id=ids.document,
                text_excerpt=other_excerpt,
                page_number=8,
                fingerprint="browser-evidence",
            )
            session.add_all([company, other_proof])
            await session.flush()
            other_event = ProcurementEvent(
                procurement_id=ids.procurement,
                company_id=company.id,
                event_type=ProcurementEventType.DISQUALIFIED,
                raw_description=other_excerpt,
                occurred_at=now,
                source="document",
                evidence_id=other_proof.id,
                confidence=event.confidence,
                fingerprint="browser-event",
            )
            session.add(other_event)
            await session.flush()
            session.add(
                Lead(
                    procurement_id=ids.procurement,
                    company_id=company.id,
                    triggering_event_id=other_event.id,
                    reason_summary=other_excerpt,
                    score=55,
                    urgency_score=0,
                    evidence_score=20,
                    contact_score=0,
                    fingerprint="browser-lead",
                )
            )
        return ids
    finally:
        await engine.dispose()


def _snapshot(browser, page, width):
    destination = os.environ.get("LICITA_UX_SCREENSHOT_DIRECTORY")
    if destination:
        directory = Path(destination)
        directory.mkdir(parents=True, exist_ok=True)
        size = browser.execute_cdp_cmd("Page.getLayoutMetrics", {})["cssContentSize"]
        capture = browser.execute_cdp_cmd(
            "Page.captureScreenshot",
            {
                "format": "png",
                "captureBeyondViewport": True,
                "clip": {**size, "width": width, "scale": 1},
            },
        )
        (directory / f"{page}-{width}.png").write_bytes(base64.b64decode(capture["data"]))


def _open_by_keyboard(browser, link):
    from selenium.webdriver.common.keys import Keys

    for _ in range(100):
        focused = browser.switch_to.active_element
        if focused == link:
            focused.send_keys(Keys.ENTER)
            return
        focused.send_keys(Keys.TAB)
    pytest.fail(f"Controle fora da sequência de tabulação: {link.text}")


@pytest.mark.parametrize(("width", "height"), [(1440, 1000), (390, 844)])
def test_review_journey(browser, runtime, width, height):
    from selenium.webdriver.common.by import By
    from selenium.webdriver.common.keys import Keys
    from selenium.webdriver.support.ui import Select, WebDriverWait

    ids = asyncio.run(_seed_review_queue(runtime.env["DATABASE_URL"]))
    # Give Edge a local page before switching its startup tab to mobile emulation.
    # The dashboard must still load for the first time with the requested viewport.
    browser.get(runtime.url + "/health")
    browser.execute_cdp_cmd(
        "Emulation.setDeviceMetricsOverride",
        {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": width == 390},
    )
    browser.get(runtime.url + "/dashboard")
    assert str(ids.lead) in browser.find_element(By.CSS_SELECTOR, ".queue-feature a").get_attribute(
        "href"
    )
    _snapshot(browser, "agenda", width)
    _open_by_keyboard(browser, browser.find_element(By.LINK_TEXT, "Ver fila completa"))
    rows = browser.find_elements(By.CSS_SELECTOR, ".opportunity-table tbody tr")
    assert len(rows) == 2
    assert browser.execute_script(
        """
        return document.documentElement.scrollWidth <= innerWidth + 1 &&
          [...document.querySelectorAll('.opportunity-table, .opportunity-table td')].every(el => {
            const r = el.getBoundingClientRect();
            return r.width > 0 && r.left >= -1 && r.right <= innerWidth + 1 &&
              el.scrollWidth <= el.clientWidth + 1;
          });
        """
    )
    _snapshot(browser, "oportunidades", width)
    queue = browser.current_url
    if width == 390:
        filters = browser.find_element(By.CSS_SELECTOR, "details[data-queue-filters]")
        toggle = filters.find_element(By.TAG_NAME, "summary")
        assert not filters.get_property("open")
        assert rows[0].rect["y"] < height
        _open_by_keyboard(browser, toggle)
        assert filters.get_property("open")
        status = Select(filters.find_element(By.NAME, "lead_status"))
        assert status.first_selected_option.text == "Para analisar"
        toggle.send_keys(Keys.ENTER)
        assert not filters.get_property("open")
        assert browser.current_url == queue
        assert rows[0].find_element(By.CLASS_NAME, "queue-company").is_displayed()
    _open_by_keyboard(browser, rows[0].find_element(By.CSS_SELECTOR, ".queue-action a"))
    assert browser.find_element(By.CSS_SELECTOR, "#evidencias h3").text.startswith("Ata da sessão")
    assert browser.execute_script("return document.documentElement.scrollWidth <= innerWidth + 1")
    facts = browser.find_element(By.CLASS_NAME, "review-context").rect
    proof = browser.find_element(By.ID, "evidencias").rect
    if width == 390:
        assert proof["y"] >= facts["y"] + facts["height"] - 1
    else:
        assert proof["x"] >= facts["x"] + facts["width"] - 1
    _snapshot(browser, "ficha", width)
    _open_by_keyboard(browser, browser.find_element(By.LINK_TEXT, "Conferir evidência"))
    _open_by_keyboard(browser, browser.find_element(By.PARTIAL_LINK_TEXT, "Voltar à revisão"))
    target = urlsplit(browser.current_url)
    assert target.fragment == "revisao"
    assert target.path == f"/leads/{ids.lead}"
    assert parse_qs(target.query)["return_to"] == [queue.removeprefix(runtime.url)]
    assert (
        browser.find_element(By.PARTIAL_LINK_TEXT, "Voltar à lista").get_attribute("href") == queue
    )
    decision = browser.find_element(By.NAME, "decision")
    decision.send_keys("A", Keys.TAB)
    reviewer = browser.switch_to.active_element
    assert reviewer.get_attribute("name") == "reviewer"
    reviewer.send_keys("Analista de teste")
    _open_by_keyboard(browser, browser.find_element(By.CSS_SELECTOR, "form.review-form button"))
    WebDriverWait(browser, 10).until(
        lambda driver: "Revisão registrada." in driver.find_element(By.CSS_SELECTOR, "main").text
    )
