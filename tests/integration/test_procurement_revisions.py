"""Transições entre respostas oficiais completas, parciais e atrasadas."""

from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import func, select

from app.models import (
    Company,
    CrawlRunStatus,
    Document,
    Evidence,
    FieldChange,
    FieldObservation,
    FieldState,
    FieldValueStatus,
    Lead,
    LeadStatus,
    Participant,
    ParticipantStatus,
    Procurement,
    ProcurementEvent,
    ProcurementEventType,
    ProcurementItem,
    SourceRecord,
    VerifiedCollectionVersion,
)
from app.services.ingestion.pipeline import PipelineRequest
from app.services.ingestion.processor import DocumentProcessingService
from app.services.participation_integrity import lead_current, participant_current

from .test_auditoria_coleta import (
    ARQUIVOS,
    DETALHE,
    ITENS,
    PUBLICACAO,
    RESULTADO_1,
    RESULTADO_2,
    coletar,
    item,
    resultado,
)
from .test_auditoria_coleta import respostas as respostas
from .test_document_processing import _settings
from .test_verified_collection_versions import setup

ORIGINAL = "04252011000110"
SUBSTITUTO = "11222333000181"


def versao(respostas, hora, *, situacao="Homologado", cnpj=ORIGINAL, ativo=True, filho=None):
    data = f"2026-10-28T{hora:02}:00:00"
    for compra in (respostas[DETALHE], respostas[PUBLICACAO]["data"][0]):
        compra.update(dataAtualizacaoGlobal=data, dataAtualizacao=data)
    alteracao = f"2026-10-28T{filho or hora:02}:00:00"
    respostas[ITENS] = [
        dict(item(1), descricao=f"Versão {filho or hora}", dataAtualizacao=alteracao)
    ]
    respostas[RESULTADO_1] = [
        dict(resultado(1, situacao), niFornecedor=cnpj, dataAtualizacao=alteracao)
    ]
    respostas[ARQUIVOS] = [
        {
            "url": f"https://pncp.gov.br{ARQUIVOS}/1",
            "sequencialDocumento": 1,
            "titulo": "Ata da sessão",
            "tipoDocumentoNome": "Ata",
            "statusAtivo": ativo,
            "dataAtualizacao": alteracao,
        }
    ]


async def vencedores(database):
    async with database.sessions() as session:
        return list(
            await session.scalars(
                select(Company.cnpj)
                .join(Participant, Participant.company_id == Company.id)
                .where(participant_current(), Participant.status_code == ParticipantStatus.AWARDED)
                .order_by(Company.cnpj)
            )
        )


@pytest.mark.parametrize("troca", [False, True], ids=["negativa", "novo-cnpj"])
async def test_c3_retifica_mesmo_sequencial_e_admite_nova_confirmacao(database, respostas, troca):
    versao(respostas, 10)
    await coletar(database, respostas)
    assert await vencedores(database) == [ORIGINAL]
    async with database.sessions() as session:
        anterior = await session.scalar(
            select(Participant.id)
            .join(Company, Participant.company_id == Company.id)
            .where(Company.cnpj == ORIGINAL, Participant.status_code == ParticipantStatus.AWARDED)
        )
        assert anterior is not None
    versao(
        respostas,
        11,
        situacao="Informado" if troca else "Não homologado",
        cnpj=SUBSTITUTO if troca else ORIGINAL,
    )
    execucao, _ = await coletar(database, respostas)
    assert execucao.status is CrawlRunStatus.COMPLETED
    assert await vencedores(database) == ([SUBSTITUTO] if troca else [])
    async with database.sessions() as session:
        mudanca = await session.scalar(
            select(FieldChange).where(
                FieldChange.crawl_run_id == execucao.id,
                FieldChange.entity_type == "participant",
                FieldChange.entity_id == anterior,
                FieldChange.field_name == "status_code",
                FieldChange.applied.is_(True),
            )
        )
        assert mudanca is not None and mudanca.source_record_id is not None
        assert mudanca.previous_value == "awarded" and mudanca.received_value == "unknown"
        origem = await session.get_one(SourceRecord, mudanca.source_record_id)
        assert origem.raw_payload == respostas[RESULTADO_1]
    versao(respostas, 12)
    await coletar(database, respostas)
    assert await vencedores(database) == [ORIGINAL]


@pytest.mark.parametrize("dividido", [False, True], ids=["mesma-pagina", "paginas-distintas"])
async def test_c3_conflito_no_mesmo_sequencial_preserva_paginas_sem_vencedor(
    database, respostas, dividido
):
    versao(respostas, 10)
    positivos = [dict(resultado(1), niFornecedor=cnpj) for cnpj in (ORIGINAL, SUBSTITUTO)]

    def pagina(request):
        numero = int(request.url.params["pagina"])
        return {
            "data": [positivos[numero - 1]],
            "totalPaginas": 2,
            "totalRegistros": 2,
            "numeroPagina": numero,
        }

    respostas[RESULTADO_1] = pagina if dividido else positivos
    execucao, chamadas = await coletar(database, respostas)
    assert execucao.status is CrawlRunStatus.PARTIAL
    assert chamadas.count(RESULTADO_1) == (2 if dividido else 1)
    assert await vencedores(database) == []
    async with database.sessions() as session:
        paginas = await session.scalars(
            select(SourceRecord.raw_payload).where(
                SourceRecord.crawl_run_id == execucao.id,
                SourceRecord.endpoint.contains("/resultados"),
            )
        )
        assert {
            linha["niFornecedor"]
            for corpo in paginas
            for linha in (corpo["data"] if dividido else corpo)
        } == {ORIGINAL, SUBSTITUTO}


@pytest.mark.parametrize(
    "caso", ["omissao", "parcial", "troca-parcial", "outro-sequencial", "sem-sequencial", "incerto"]
)
async def test_c3_nao_retira_resultado_sem_confirmacao(database, respostas, caso):
    versao(respostas, 10)
    await coletar(database, respostas)
    versao(respostas, 11, situacao="Não homologado")
    if caso == "omissao":
        respostas[RESULTADO_1] = 204
    elif caso in {"parcial", "troca-parcial"}:
        respostas[ITENS].append(item(2))
        respostas[RESULTADO_2] = 404
        if caso == "troca-parcial":
            respostas[RESULTADO_1] = [dict(resultado(1), niFornecedor=SUBSTITUTO)]
    elif caso == "outro-sequencial":
        respostas[RESULTADO_1][0]["sequencialResultado"] = 2
    elif caso == "sem-sequencial":
        respostas[RESULTADO_1][0].pop("sequencialResultado")
    else:
        respostas[RESULTADO_1] = [resultado(1, "Não informado")]
    execucao, _ = await coletar(database, respostas)
    if "parcial" in caso:
        assert execucao.status is CrawlRunStatus.PARTIAL
    assert await vencedores(database) == [ORIGINAL]


async def test_c3_sequencial_ausente_na_versao_anterior_nao_e_o_primeiro(database, respostas):
    versao(respostas, 10)
    respostas[RESULTADO_1][0].pop("sequencialResultado")
    await coletar(database, respostas)
    versao(respostas, 11, situacao="Não homologado")
    await coletar(database, respostas)
    assert await vencedores(database) == [ORIGINAL]


async def test_c3_retificacao_suspende_lead_inferido_sem_apagar_o_historico(
    database, respostas, tmp_path
):
    versao(respostas, 10)
    await coletar(database, respostas)
    async with database.sessions() as session, session.begin():
        vencedor = await session.scalar(select(Participant))
        prova = Evidence(
            procurement_id=vencedor.procurement_id,
            source_url="https://doc.test/decisao",
            text_excerpt="Homologação oficial",
        )
        session.add(prova)
        await session.flush()
        evento = ProcurementEvent(
            procurement_id=vencedor.procurement_id,
            company_id=vencedor.company_id,
            event_type=ProcurementEventType.HOMOLOGATED,
            raw_description=prova.text_excerpt,
            source="document",
            source_url=prova.source_url,
            evidence_id=prova.id,
            occurred_at=datetime.now(UTC),
            confidence=0.6,
            fingerprint="evento-inferido",
        )
        session.add(evento)
        await session.flush()
        session.add(
            FieldObservation(
                entity_type="procurement_event",
                entity_id=evento.id,
                field_name="company_id",
                value={"company_id": str(vencedor.company_id)},
                value_status=FieldValueStatus.REQUIRES_MANUAL_REVIEW,
                source="inferred_single_winner",
                fingerprint="atribuicao-inferida",
            )
        )
    servico = DocumentProcessingService(_settings(tmp_path), session_factory=database.sessions)
    try:
        await servico.recalculate_deadlines_and_leads()
    finally:
        await servico.aclose()
    async with database.sessions() as session, session.begin():
        lead = await session.scalar(select(Lead).where(lead_current()))
        lead.lead_status = LeadStatus.NEW
    versao(respostas, 11, situacao="Não homologado")
    await coletar(database, respostas)
    async with database.sessions() as session:
        assert await session.scalar(select(Lead.id).where(lead_current())) is None
        assert (await session.get_one(Lead, lead.id)).lead_status is LeadStatus.PENDING_REVIEW
        assert (await session.get_one(ProcurementEvent, evento.id)).requires_manual_review
        assert await session.get_one(Evidence, prova.id)


@pytest.mark.parametrize("hora", [10, 12], ids=["cabecalho-atrasado", "filhos-atrasados"])
async def test_c4_rejeita_regressao_dos_filhos_e_preserva_resposta(database, respostas, hora):
    versao(respostas, 11)
    await coletar(database, respostas)
    versao(respostas, hora, situacao="Cancelado", ativo=False, filho=10)
    atrasada, _ = await coletar(database, respostas)
    async with database.sessions() as session:
        assert await session.scalar(
            select(SourceRecord.id).where(
                SourceRecord.crawl_run_id == atrasada.id,
                SourceRecord.endpoint.contains("/arquivos"),
            )
        )
        for entidade, campo in (
            ("procurement_item", "description"),
            ("document", "is_active"),
            ("participant", "status_code"),
        ):
            estado = await session.scalar(
                select(FieldState).where(
                    FieldState.entity_type == entidade, FieldState.field_name == campo
                )
            )
            assert estado.source_updated_at == datetime(2026, 10, 28, 14, tzinfo=UTC)
            assert estado.timestamp_origin == "dataAtualizacao"
    for repetir in (False, True):
        if repetir:
            versao(respostas, max(hora, 11), filho=11)
            await coletar(database, respostas)
        assert await vencedores(database) == [ORIGINAL]
        async with database.sessions() as session:
            assert (await session.scalar(select(Document))).is_active
            assert (await session.scalar(select(ProcurementItem))).description == "Versão 11"
            assert await session.scalar(select(Procurement.last_source_update_at)) is not None


async def test_a1_prova_anterior_nao_mascara_404_em_reconsulta(database):
    paginas = [httpx.Response(204)]
    estado, cliente, coleta = setup(database, document_pages=paginas)
    pedido = PipelineRequest(connector="pncp", process_documents=False)
    async with cliente:
        assert (await coleta.run(pedido)).status is CrawlRunStatus.COMPLETED
        paginas[0] = httpx.Response(404)
        estado["item"] = "Item da resposta parcial"
        parcial = await coleta.run(
            PipelineRequest(connector="pncp", process_documents=False, force_refresh=True)
        )
        assert parcial.status is CrawlRunStatus.PARTIAL
        assert "HTTP 404" in " ".join(parcial.diagnostics)
        async with database.sessions() as session:
            prova = await session.scalar(select(VerifiedCollectionVersion.id))
            assert prova is not None
        paginas[0] = httpx.Response(200, json=[{"url": "https://doc.test/edital.pdf"}])
        estado["item"] = "Item corrigido"
        estado["requests"].clear()
        recuperada = await coleta.run(pedido)
        assert recuperada.status is CrawlRunStatus.COMPLETED
        assert recuperada.source_results["pncp"]["records_reused"] == 0
        assert any(req.url.path.endswith("/arquivos") for req in estado["requests"])
        async with database.sessions() as session:
            assert await session.get(VerifiedCollectionVersion, prova)
            assert await session.scalar(select(ProcurementItem.description)) == "Item corrigido"
            assert await session.scalar(select(func.count()).select_from(Document)) == 1
