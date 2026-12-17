"""Cenários 13 a 15. Nada é enviado a sistemas externos."""

import httpx
import pytest
from sqlalchemy import select

from app.main import app
from app.models import Document, Lead, LeadReview
from app.services.event_detection.detector import EventDetector
from app.services.event_detection.types import DocumentEvidence
from tests.integration.test_api_leads import _full_graph


@pytest.mark.parametrize("separador", ["\n", "\n    "], ids=["quebra-de-linha", "recuo"])
def test_13_posicoes_reproduzem_o_texto_citado(separador):
    texto = (
        "Cabeçalho da ata"
        + separador
        + "Registro de sessão. " * 20
        + "Empresa Exemplo LTDA, CNPJ 00.000.000/0001-91, apresentou recurso contra o vencedor do item 1."
    )
    entrada = DocumentEvidence(text=texto, document_type="ata", start_offset=0)
    eventos = EventDetector().detect(entrada)
    assert eventos, "O caso de controle deve gerar ao menos um evento."
    for evento in eventos:
        prova = evento.evidence
        assert prova.text in texto
        assert texto[prova.start_offset : prova.end_offset] == prova.text, (
            "O intervalo salvo deve recuperar exatamente a citação."
        )


async def _historico(database):
    ids = await _full_graph(database)
    async with database.sessions() as session, session.begin():
        documento = await session.get_one(Document, ids.document)
        documento.is_active = False
    return ids.lead


async def test_14_lead_historico_recusa_aprovacao_na_tela_e_na_api(database, api_client):
    lead = await _historico(database)
    url = f"/leads/{lead}/review"
    assert (await api_client.get(f"/api/leads/{lead}")).json()["is_operational"] is False
    decisao = {"reviewer": "Analista", "decision": "approved"}
    web = await api_client.post(url, data=decisao, headers={"Origin": "http://testserver"})
    assert web.status_code == 409
    api = await api_client.post("/api" + url, json=decisao)
    assert api.status_code == 409, "A API deve recusar a mesma revisão de lead histórico."
    async with database.sessions() as session:
        assert not await session.scalar(select(LeadReview).where(LeadReview.lead_id == lead))


async def test_14_patch_nao_muda_decisao_sem_historico(database, api_client):
    lead = await _historico(database)
    async with database.sessions() as session:
        anterior = (await session.get_one(Lead, lead)).lead_status
    resposta = await api_client.patch(f"/api/leads/{lead}", json={"lead_status": "rejected"})
    async with database.sessions() as session:
        atual = (await session.get_one(Lead, lead)).lead_status
        assert atual == anterior, "Um lead histórico recebeu nova decisão por PATCH."
    assert resposta.status_code in (403, 409, 422)


async def test_15_status_nulo_retorna_erro_de_validacao(database, api_client):
    ids = await _full_graph(database)
    url = f"/api/leads/{ids.lead}"
    antes = (await api_client.get(url)).json()["lead_status"]
    # A fixture api_client já associou a aplicação ao banco de teste.
    # Este transporte permite inspecionar o código HTTP de uma exceção do servidor.
    transporte = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transporte, base_url="http://testserver") as local:
        resposta = await local.patch(url, json={"lead_status": None})
    assert (await api_client.get(url)).json()["lead_status"] == antes
    assert resposta.status_code == 422, "Valor nulo explícito deve ser recusado na entrada."


async def test_patch_ativo_preserva_historico_e_distingue_omissao(database, api_client):
    ids = await _full_graph(database)
    url = f"/api/leads/{ids.lead}"
    for payload in (
        {"lead_status": "approved"},
        {"assigned_to": "Equipe A"},
        {"lead_status": "approved"},
    ):
        resposta = await api_client.patch(url, json=payload)
        assert resposta.status_code == 200
        assert resposta.json()["lead_status"] == "approved"
    detalhe = (await api_client.get(url)).json()
    assert detalhe["assigned_to"] == "Equipe A"
    assert len(detalhe["reviews"]) == 1
    assert detalhe["reviews"][0]["previous_status"] == "new"
    assert detalhe["reviews"][0]["decision"] == "approved"
