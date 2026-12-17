"""Revalidação e retomada de pagamentos com banco e respostas isolados."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from sqlalchemy import select

from app.config import Settings
from app.connectors.base import RawContract
from app.connectors.http import AsyncHTTPClient
from app.connectors.municipal_payments import build_municipal_connector
from app.connectors.transparencia import TransparenciaPaymentsConnector
from app.models import (
    CollectionBatch,
    Contract,
    CrawlRun,
    CrawlRunStatus,
    FieldChange,
    FieldObservation,
    Payment,
    SourceRecord,
)
from app.repositories.contracts import ContractRepository
from app.services.ingestion.continuation import create_continuation
from app.services.ingestion.municipal_payments import MunicipalPaymentIngestionService
from app.services.ingestion.payment_import import PaymentImportService
from app.services.ingestion.payments import PaymentIngestionService
from app.services.ingestion.pipeline import IngestionPipeline

FORNECEDOR = "00000000000191"


async def _contrato(database, dia, **campos):
    dados = {"supplier_cnpj": FORNECEDOR, "process_number": "PROC1", **campos}
    quando = datetime(2026, 3, dia, tzinfo=UTC)
    async with database.sessions() as session, session.begin():
        origem = SourceRecord(
            source="pncp",
            endpoint="https://pncp.test/contratos",
            raw_payload=dados,
            response_hash=str(dia) * 64,
            collected_at=quando,
            fingerprint=str(dia) * 64,
        )
        session.add(origem)
        await session.flush()
    contrato = RawContract(
        source="pncp",
        external_id="controle",
        pncp_control_number="controle",
        contract_number="CT-1",
        global_value=Decimal("100"),
        source_updated_at=quando,
        **dados,
    )
    pipeline = IngestionPipeline(session_factory=database.sessions, connectors={})
    await pipeline._persist_contract_bundle(contrato, source_record_id=origem.id)
    return origem.id


@pytest.mark.parametrize("correcao", [{"supplier_cnpj": "11222333000181"}, {"process_number": "X"}])
async def test_c5_somente_correcao_aceita_desfaz_o_vinculo(database, correcao):
    await _contrato(database, 2)
    linha = dict(cnpj=FORNECEDOR, contrato="CT-1", processo="PROC1", valor=100, data="01/02/2026")
    servico = PaymentImportService(session_factory=database.sessions)
    try:
        resumo = await servico.import_bytes(
            json.dumps([linha]).encode(), filename="teste.json", source_name="Portal"
        )
    finally:
        await servico.aclose()
    assert resumo.linked == 1
    await _contrato(database, 1, **correcao)
    async with database.sessions() as session:
        contrato = (await session.scalars(select(Contract))).one()
        assert await ContractRepository(session).payment_total(contrato.id) == 100
    origem = await _contrato(database, 3, **correcao)
    async with database.sessions() as session:
        pagamento = (await session.scalars(select(Payment))).one()
        assert pagamento.contract_id is None and pagamento.match_status == "unlinked"
        assert pagamento.requires_manual_review and pagamento.match_confidence is None
        assert pagamento.amount == 100 and pagamento.supplier_cnpj == FORNECEDOR
        assert str(pagamento.source_record_id) == resumo.source_record_id
        dados = await ContractRepository(session).payment_summary(contrato)
        assert dados["paid_value"] is None and dados["payment_count"] == 0
        anteriores = await session.scalars(
            select(FieldChange.previous_value).where(
                FieldChange.entity_id == pagamento.id,
                FieldChange.field_name == "contract_id",
                FieldChange.applied.is_(True),
            )
        )
        assert str(contrato.id) in anteriores.all()
        assert await session.scalar(
            select(FieldObservation.id).where(
                FieldObservation.entity_id == pagamento.id,
                FieldObservation.field_name == "contract_id",
                FieldObservation.source_record_id == origem,
            )
        )


def _config(**valores):
    return Settings(
        _env_file=None,
        http_min_request_interval_seconds=0,
        http_max_retries=0,
        allow_insecure_http_sources=True,
        **valores,
    )


async def _continuar(database, anterior):
    async with database.sessions() as session, session.begin():
        nova, filtros = await create_continuation(session, anterior)
        return nova.id, filtros


async def _municipal(database, resposta, *, limite=10, anterior=None, detalhes=False):
    cfg = _config(municipal_payment_max_records=limite)
    execucao = (await _continuar(database, anterior))[0] if anterior else None
    async with httpx.AsyncClient(transport=httpx.MockTransport(resposta)) as cliente:
        portal = build_municipal_connector(
            "imperatriz", cfg, http_client=AsyncHTTPClient(cfg, client=cliente, max_retries=0)
        )
        servico = MunicipalPaymentIngestionService(
            cfg, session_factory=database.sessions, connector=portal
        )
        try:
            resumo = await servico.run(
                "imperatriz", year=2026, include_details=detalhes, run_id=execucao
            )
        finally:
            await servico.aclose()
    async with database.sessions() as session:
        coleta = await session.get_one(CrawlRun, resumo.crawl_run_id)
        lote = await session.get_one(CollectionBatch, coleta.batch_id)
        return coleta, lote


async def test_a6_detalhes_anteriores_vigentes_ate_ultima_parcela(database):
    valor = 10

    def resposta(request):
        if request.url.params["Listagem"] == "DespesasGerais":
            linhas = [{"CODIGO": "42", "PAGO": valor * 3, "PKEMP": 5, "CPFFORMATADO": FORNECEDOR}]
        else:
            linhas = [
                {"EMPENHO": "42", "LIQ": "1", "PAR": i, "VALOR": valor, "DATAE": "01/02/2026"}
                for i in (1, 2, 3)
            ]
        return httpx.Response(200, json=linhas)

    inicial, _ = await _municipal(database, resposta, detalhes=True)
    assert inicial.records_created == 3
    valor = 20
    anterior = None
    for etapa in range(3):
        coleta, lote = await _municipal(
            database, resposta, limite=1, anterior=anterior, detalhes=True
        )
        anterior = coleta.id
        assert lote.status == ("limited" if etapa < 2 else "complete")
        assert coleta.records_updated == (0 if etapa < 2 else 3)
        async with database.sessions() as session:
            parcelas = (await session.scalars(select(Payment))).all()
            assert len(parcelas) == 3 and all(p.is_current for p in parcelas)
            assert sum(p.amount for p in parcelas) == (30 if etapa < 2 else 60)


async def test_a8_retoma_pagina_federal_falha_mesmo_com_pendencias_locais(database):
    paginas = []

    def resposta(request):
        pagina = int(request.url.params["pagina"])
        paginas.append(pagina)
        if pagina == 1:
            linhas = [
                {"documento": f"OB{i}", "codigoFavorecido": FORNECEDOR, "valor": i} for i in (1, 2)
            ]
            return httpx.Response(200, json=linhas)
        if paginas.count(2) < 3:
            return httpx.Response(503, text="corpo reservado")
        return httpx.Response(200, json=[])

    cfg = _config(crawl_max_records_per_source=1, transparencia_api_key="fake")
    async with httpx.AsyncClient(transport=httpx.MockTransport(resposta)) as cliente:
        portal = TransparenciaPaymentsConnector(
            cfg, http_client=AsyncHTTPClient(cfg, client=cliente, max_retries=0)
        )
        servico = PaymentIngestionService(cfg, session_factory=database.sessions, connector=portal)
        try:
            resumo = await servico.run(company_cnpj=FORNECEDOR, year=2026)
            assert resumo.payments_created == 1 and resumo.batch_status == "failed"
            for tentativa in (2, 3):
                coleta, filtros = await _continuar(database, resumo.crawl_run_id)
                resumo = await servico.continue_collection(coleta, filtros)
                assert paginas.count(2) == tentativa
                if tentativa == 2:
                    assert resumo.status is CrawlRunStatus.PARTIAL and resumo.diagnostic
                    assert "HTTP 503" in resumo.diagnostic and "página 2" in resumo.diagnostic
                    assert "corpo reservado" not in resumo.diagnostic
                    assert resumo.batch_status == "failed" and resumo.payments_created == 1
                else:
                    assert resumo.status is CrawlRunStatus.COMPLETED
                    assert resumo.batch_status == "complete" and resumo.payments_created == 0
        finally:
            await servico.aclose()


async def test_m1_nova_consulta_municipal_sem_paginacao_recupera_falha(database):
    erro, lote = await _municipal(database, lambda _: httpx.Response(503))
    assert lote.status == "failed"
    dados = [{"CODIGO": "42", "PAGO": 10, "PKEMP": 5, "NOMEFOR": "Fornecedor"}]
    coleta, novo = await _municipal(
        database, lambda _: httpx.Response(200, json=dados), anterior=erro.id
    )
    assert novo.id == lote.id and novo.status == "complete"
    assert coleta.status is CrawlRunStatus.COMPLETED and coleta.records_created == 1


@pytest.mark.parametrize("misto", [True, False])
async def test_m4_linha_sem_fornecedor_recusada_com_origem_preservada(database, misto):
    dados = [{"CODIGO": "43", "PAGO": 20, "PKEMP": 6, "NOMEFOR": "   "}]
    if misto:
        dados.append({"CODIGO": "42", "PAGO": 10, "PKEMP": 5, "NOMEFOR": "Fornecedor"})
    coleta, _ = await _municipal(database, lambda _: httpx.Response(200, json=dados))
    assert coleta.status is (CrawlRunStatus.PARTIAL if misto else CrawlRunStatus.FAILED)
    assert "linha 1" in coleta.diagnostic and "fornecedor" in coleta.diagnostic
    async with database.sessions() as session:
        origens = await session.scalars(
            select(SourceRecord.raw_payload).where(SourceRecord.crawl_run_id == coleta.id)
        )
        assert dados in origens.all()
        pagamentos = (await session.scalars(select(Payment))).all()
        assert len(pagamentos) == int(misto)
        if misto:
            assert pagamentos[0].requires_manual_review and pagamentos[0].amount == 10
            assert pagamentos[0].match_status == "unlinked"


async def test_admissao_recusada_preserva_lote_suspenso_e_filtros(database):
    async with database.sessions() as session, session.begin():
        lote = CollectionBatch(
            stream_key="teste",
            status="suspended",
            filters={"resume_automatically": True},
        )
        session.add(lote)
        await session.flush()
    filtros = {
        "mode": "payments",
        "connector": "payments:transparencia",
        "source": "transparencia",
        "continuation_batch_id": str(lote.id),
    }

    async def consulta():
        pytest.fail("Um lote suspenso não deve consultar a fonte")

    servico = PaymentIngestionService(_config(), session_factory=database.sessions)
    try:
        with pytest.raises(ValueError):
            await servico.collect_result(filtros, consulta, resume_automatically=True)
    finally:
        await servico.aclose()
    assert "resume_automatically" not in filtros
    async with database.sessions() as session:
        assert (await session.get_one(CollectionBatch, lote.id)).status == "suspended"
