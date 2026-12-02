"""Evidence opened during a review keeps the linked case and local queue."""

from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup

from app.models import Evidence

from .test_api_leads import _full_graph


async def test_evidence_returns_to_the_same_review_and_filtered_page(api_client, database):
    ids = await _full_graph(database)
    queue = "/leads?q=Empresa&due=&page=2"
    case = await api_client.get(f"/leads/{ids.lead}", params={"return_to": queue})
    assert case.status_code == 200
    proof = BeautifulSoup(case.text, "html.parser").select_one("#evidencias")
    assert proof.h3.get_text(strip=True) == "Ata"
    assert "Página 7" in proof.get_text()
    document = await api_client.get(proof.find("a", string="Conferir evidência")["href"])
    assert document.status_code == 200
    nav = BeautifulSoup(document.text, "html.parser").select_one(
        "nav[aria-label='Navegação da evidência']"
    )
    back = nav.find("a", string="← Voltar à revisão")["href"]
    target = urlsplit(back)
    assert target.path == f"/leads/{ids.lead}"
    assert target.fragment == "revisao"
    assert parse_qs(target.query)["return_to"] == [queue]
    case = await api_client.get(back)
    soup = BeautifulSoup(case.text, "html.parser")
    assert soup.select_one(f"#{target.fragment} form") is not None
    assert soup.select_one("nav[aria-label='Navegação da análise'] a")["href"] == queue


async def test_evidence_return_uses_only_a_matching_lead_and_a_local_queue(api_client, database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        # A different excerpt from the same procurement and document.
        other = Evidence(
            procurement_id=ids.procurement,
            document_id=ids.document,
            text_excerpt="Outro trecho do documento.",
            fingerprint="b" * 64,
        )
        session.add(other)
        await session.flush()
        other_id = other.id

    for evidence_id, params in (
        (other_id, {"from_lead": str(ids.lead)}),
        (ids.evidence, {}),
        (ids.evidence, {"from_lead": "id-inválido"}),
    ):
        page = await api_client.get(f"/evidencias/{evidence_id}", params=params)
        assert page.status_code == 200
        nav = BeautifulSoup(page.text, "html.parser").select_one(
            "nav[aria-label='Navegação da evidência']"
        )
        assert [link["href"] for link in nav.select("a")] == [f"/procurements/{ids.procurement}"]

    page = await api_client.get(
        f"/evidencias/{ids.evidence}",
        params={"from_lead": str(ids.lead), "return_to": "https://example.org/leads"},
    )
    back = BeautifulSoup(page.text, "html.parser").find("a", string="← Voltar à revisão")["href"]
    assert parse_qs(urlsplit(back).query)["return_to"] == ["/leads"]
