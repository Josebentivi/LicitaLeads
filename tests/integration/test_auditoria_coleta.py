"""Regressões da coleta do PNCP. Os dados e erros HTTP são simulados localmente."""

import json
from datetime import date
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select

from app.config import Settings
from app.connectors.http import AsyncHTTPClient
from app.connectors.pncp import PNCPConnector
from app.models import (
    CollectionBatch,
    CrawlRun,
    CrawlRunStatus,
    Document,
    Participant,
    ParticipantRole,
    ParticipantStatus,
    Procurement,
    ProcurementItem,
    VerifiedCollectionVersion,
)
from app.services.ingestion.pipeline import IngestionPipeline, PipelineRequest

PUBLICACAO = "/api/consulta/v1/contratacoes/publicacao"
COMPRA = "/orgaos/00000000000191/compras/2026/3"
DETALHE = "/api/consulta/v1" + COMPRA
ITENS = "/api/pncp/v1" + COMPRA + "/itens"
ARQUIVOS = "/api/pncp/v1" + COMPRA + "/arquivos"
RESULTADO_1 = ITENS + "/1/resultados"
RESULTADO_2 = ITENS + "/2/resultados"


def item(numero, com_resultado=True):
    return {"numeroItem": numero, "descricao": f"Item {numero}", "temResultado": com_resultado}


def resultado(numero, situacao="Informado"):
    return {
        "numeroItem": numero,
        "sequencialResultado": 1,
        "nomeRazaoSocialFornecedor": "Fornecedor de Teste Ltda.",
        "niFornecedor": "04252011000110",
        "tipoPessoa": "PJ",
        "situacaoCompraItemResultadoNome": situacao,
    }


@pytest.fixture
def respostas():
    arquivo = Path("tests/fixtures/responses/pncp_discovery.json")
    pagina = json.loads(arquivo.read_text(encoding="utf-8"))
    compra = pagina["data"][0]
    compra.update(
        numeroControlePNCP="00000000000191-1-000003/2026", numeroCompra="3", sequencialCompra=3
    )
    return {
        PUBLICACAO: pagina,
        DETALHE: dict(compra),
        ITENS: [item(1, com_resultado=False)],
        ARQUIVOS: 204,
    }


async def coletar(database, respostas):
    # Cada chamada usa um cliente novo. Apenas o banco temporário sobrevive entre coletas.
    chamadas = []

    def atender(requisicao):
        caminho = requisicao.url.path
        chamadas.append(caminho)
        valor = respostas[caminho]
        if callable(valor):
            valor = valor(requisicao)
        if isinstance(valor, int):
            return httpx.Response(valor)
        return httpx.Response(200, json=valor)

    configuracao = Settings(_env_file=None, http_min_request_interval_seconds=0, http_max_retries=0)
    dia = date(2026, 9, 15)
    async with httpx.AsyncClient(transport=httpx.MockTransport(atender)) as cliente:
        http = AsyncHTTPClient(configuracao, client=cliente)
        coleta = IngestionPipeline(
            configuracao,
            session_factory=database.sessions,
            connectors={"pncp": PNCPConnector(configuracao, http_client=http)},
        )
        resumo = await coleta.run(
            PipelineRequest(connector="pncp", process_documents=False, start_date=dia, end_date=dia)
        )
    assert PUBLICACAO in chamadas
    assert set(chamadas) <= respostas.keys(), "O conector consultou uma rota não simulada"
    async with database.sessions() as sessao:
        execucao = await sessao.get_one(CrawlRun, resumo.run_id)
    return execucao, chamadas


async def test_01_detalhe_de_outra_compra_nao_recebe_itens_e_anexos(database, respostas):
    # A descoberta e os filhos são da compra 3. A resposta do detalhe descreve a compra 103.
    respostas[DETALHE].update(
        numeroControlePNCP="00000000000191-1-000103/2026", numeroCompra="103", sequencialCompra=103
    )
    respostas[ARQUIVOS] = [{"sequencialDocumento": 1, "url": "https://doc.test/3.pdf"}]
    execucao, chamadas = await coletar(database, respostas)
    assert DETALHE in chamadas
    async with database.sessions() as sessao:
        for modelo in (ProcurementItem, Document):
            vinculadas = await sessao.scalars(
                select(Procurement.pncp_control_number).join(
                    modelo, modelo.procurement_id == Procurement.id
                )
            )
            assert set(vinculadas) <= {respostas[PUBLICACAO]["data"][0]["numeroControlePNCP"]}
        assert await sessao.scalar(select(VerifiedCollectionVersion.id)) is None
    assert execucao.status is CrawlRunStatus.PARTIAL
    assert execucao.diagnostic


@pytest.mark.parametrize("conflito", [False, True], ids=["indisponivel", "identidade-divergente"])
async def test_itens_identificados_sobrevivem_apenas_a_indisponibilidade(
    database, respostas, conflito
):
    if conflito:
        respostas[DETALHE]["sequencialCompra"] = 103
    else:
        respostas[DETALHE] = 503
    execucao, _ = await coletar(database, respostas)
    assert execucao.status is CrawlRunStatus.PARTIAL
    async with database.sessions() as sessao:
        itens = await sessao.scalars(
            select(Procurement.pncp_control_number).join(
                ProcurementItem, ProcurementItem.procurement_id == Procurement.id
            )
        )
        assert itens.all() == (
            [] if conflito else [respostas[PUBLICACAO]["data"][0]["numeroControlePNCP"]]
        )
        assert await sessao.scalar(select(VerifiedCollectionVersion.id)) is None


async def test_03_situacao_negativa_nao_confirma_vencedor(database, respostas):
    # O texto negativo está no campo de situação. O fornecedor tem nome e CNPJ válidos.
    respostas[ITENS] = [item(1)]
    respostas[RESULTADO_1] = [resultado(1, "Não homologado")]
    execucao, chamadas = await coletar(database, respostas)
    assert RESULTADO_1 in chamadas
    assert execucao.status in {CrawlRunStatus.PARTIAL, CrawlRunStatus.COMPLETED}
    async with database.sessions() as sessao:
        for participante in await sessao.scalars(select(Participant)):
            assert participante.participation_role not in {
                ParticipantRole.AWARDED,
                ParticipantRole.WINNER,
            }
            assert participante.status_code not in {
                ParticipantStatus.AWARDED,
                ParticipantStatus.WINNER,
            }


async def test_04_falha_em_um_resultado_exige_nova_consulta(database, respostas):
    respostas[ITENS] = [item(1), item(2)]
    respostas[RESULTADO_1] = 204
    respostas[RESULTADO_2] = 404
    primeira, chamadas = await coletar(database, respostas)
    assert {RESULTADO_1, RESULTADO_2} <= set(chamadas)
    async with database.sessions() as sessao:
        prova = await sessao.scalar(select(VerifiedCollectionVersion.id))

    # O cabeçalho mantém dataAtualizacaoGlobal. O resultado do segundo item já está disponível.
    respostas[RESULTADO_2] = [resultado(2)]
    segunda, novas_chamadas = await coletar(database, respostas)
    assert RESULTADO_2 in novas_chamadas, "Uma consulta incompleta foi reutilizada"
    assert primeira.status is CrawlRunStatus.PARTIAL
    assert prova is None
    assert segunda.status is CrawlRunStatus.COMPLETED
    async with database.sessions() as sessao:
        assert await sessao.scalar(select(Participant.id)) is not None


@pytest.mark.parametrize(
    ("rota", "codigo"),
    [(DETALHE, 404), (ITENS, 404), (RESULTADO_1, 404), (ARQUIVOS, 422)],
    ids=["detalhe-404", "itens-404", "resultado-404", "arquivos-422"],
)
async def test_05_erro_http_deve_aparecer_no_historico(database, respostas, rota, codigo):
    if rota == RESULTADO_1:
        respostas[ITENS] = [item(1)]
    respostas[rota] = codigo
    execucao, chamadas = await coletar(database, respostas)
    assert rota in chamadas
    assert execucao.status is CrawlRunStatus.PARTIAL
    assert f"HTTP {codigo}" in (execucao.diagnostic or "")
    async with database.sessions() as sessao:
        assert (await sessao.get_one(CollectionBatch, execucao.batch_id)).status != "complete"


@pytest.mark.parametrize("codigo", [404, 204])
async def test_controle_status_da_listagem_de_anexos(database, respostas, codigo):
    respostas[ARQUIVOS] = codigo
    execucao, chamadas = await coletar(database, respostas)
    assert ARQUIVOS in chamadas
    async with database.sessions() as sessao:
        lote = await sessao.get_one(CollectionBatch, execucao.batch_id)
        assert await sessao.scalar(select(Document.id)) is None
        if codigo == 404:
            assert execucao.status is CrawlRunStatus.PARTIAL
            assert "HTTP 404" in (execucao.diagnostic or "")
            assert lote.status == "failed"
        else:
            assert execucao.status is CrawlRunStatus.COMPLETED
            assert execucao.diagnostic is None
            assert lote.status == "complete"
