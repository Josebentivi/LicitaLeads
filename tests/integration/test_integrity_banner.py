"""Renderização do aviso de integridade com banco e controle local isolados."""

from types import SimpleNamespace

import pytest
from bs4 import BeautifulSoup

from app import shutdown_web
from app.main import app


async def _page(client, url):
    response = await client.get(url)
    assert response.status_code == 200
    return BeautifulSoup(response.text, "html.parser")


async def test_checking_prevents_collection_and_preserves_search(api_client, monkeypatch):
    monkeypatch.setattr(app.state, "integrity_phase", "checking", raising=False)
    page = await _page(api_client, "/leads?due=&q=Exemplo")
    assert page.body["data-integrity-phase"] == "checking"
    banner = page.select_one("#integrity-banner")
    assert banner["role"] == "status" and banner["aria-atomic"] == "true"
    assert "Modo somente leitura" in banner.get_text()
    assert "verificando a integridade" in banner.select_one("[data-integrity-message]").text
    assert banner.select_one("[data-integrity-advice]").has_attr("hidden")
    collect = page.select_one("#complete-collection-form button")
    assert collect.has_attr("disabled") and collect.has_attr("data-integrity-blocked")
    assert collect["aria-describedby"] == banner["id"]
    filters = page.select_one('form[method="get"][action="/leads"]')
    assert filters.select_one('input[name="q"]')["value"] == "Exemplo"
    assert not filters.select_one("button").has_attr("disabled")
    assert page.select_one('a[href="/dashboard"]')


@pytest.mark.parametrize(
    "phase,expected",
    [
        ("failed", "encontrou problemas"),
        ("changed", "mudou durante a verificação"),
        ("error", "Não foi possível confirmar"),
        ("<script>detalhe_privado()</script>", "Não foi possível confirmar"),
    ],
)
async def test_unconfirmed_integrity_keeps_warning_without_raw_details(
    api_client, monkeypatch, phase, expected
):
    monkeypatch.setattr(app.state, "integrity_phase", phase, raising=False)
    page = await _page(api_client, "/ajuda")
    banner = page.select_one("#integrity-banner")
    assert banner["role"] == "alert" and expected in banner.get_text()
    advice = banner.select_one("[data-integrity-advice]")
    assert not advice.has_attr("hidden") and "preserve o banco" in advice.text
    assert not banner.select("form, button, script")
    assert page.select_one("#complete-collection-form button[disabled]")
    assert "detalhe_privado" not in str(page)


async def test_ready_or_unmanaged_page_has_no_integrity_restriction(api_client, monkeypatch):
    monkeypatch.delattr(app.state, "integrity_phase", raising=False)
    for phase in (None, "ready"):
        if phase:
            monkeypatch.setattr(app.state, "integrity_phase", phase, raising=False)
        page = await _page(api_client, "/ajuda")
        assert not page.body.has_attr("data-integrity-phase")
        assert not page.select_one("#integrity-banner")
        assert not page.select_one("#complete-collection-form button").has_attr("disabled")


async def test_shutdown_remains_available_during_integrity_failure(api_client, monkeypatch):
    channel = SimpleNamespace(
        available=True,
        public_status=lambda: {"phase": "running"},
        read=lambda name: {"token": "local-test"},
    )
    monkeypatch.setattr(
        shutdown_web, "RuntimeChannel", SimpleNamespace(from_environment=lambda: channel)
    )
    monkeypatch.setattr(app.state, "integrity_phase", "failed", raising=False)
    page = await _page(api_client, "/application/shutdown")
    assert page.select_one('a.sidebar-shutdown[href="/application/shutdown"]')
    button = page.select_one('form[action="/application/shutdown"] button[type="submit"]')
    assert not button.has_attr("disabled") and not button.has_attr("data-integrity-blocked")
    assert page.select_one("#complete-collection-form button[disabled]")
