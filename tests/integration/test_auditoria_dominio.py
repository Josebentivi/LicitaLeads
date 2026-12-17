"""Regressões da auditoria de domínio. Todos os dados e provedores são simulados."""

import hashlib
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import select

from app.config import Settings
from app.connectors.http import AsyncHTTPClient
from app.connectors.pncp import PNCPConnector
from app.models import (
    Deadline,
    Document,
    DocumentChunk,
    ExtractionStatus,
    LLMResult,
    LLMWorkItem,
    Participant,
    ParticipantRole,
    ParticipantStatus,
    Procurement,
    ProcurementEvent,
    ProcurementEventType,
)
from app.services.ingestion.pipeline import IngestionPipeline, PipelineRequest
from app.services.ingestion.processor import DocumentProcessingService
from app.services.llm.analyzer import EvidenceBoundLLMEventAnalyzer, LLMEvidenceError
from app.services.llm.providers import LLMReply
from app.services.llm.queue import LLMQueueService, enqueue_document
from app.services.participation_integrity import participant_current


async def _ata(database, texto, titulo="Ata da sessão"):
    """Ingere uma contratação com IBGE documentado e anexa texto já extraído."""
    compra = {
        "numeroControlePNCP": "01612325000198-1-000001/2026",
        "numeroCompra": "1",
        "anoCompra": 2026,
        "sequencialCompra": 1,
        "modalidadeId": 6,
        "modalidadeNome": "Pregão Eletrônico",
        "objetoCompra": "Equipamentos de exemplo",
        "orgaoEntidade": {"cnpj": "01612325000198", "razaoSocial": "Órgão fictício"},
        "unidadeOrgao": {
            "codigoUnidade": "980921",
            "ufSigla": "MA",
            "municipioNome": "São Luís",
            "codigoIbge": "2111300",
        },
        "situacaoCompraNome": "Em julgamento",
        "dataPublicacaoPncp": "2026-09-16T10:00:00",
    }

    def resposta(request):
        caminho = request.url.path
        if caminho.endswith("/contratacoes/publicacao"):
            return httpx.Response(200, json={"data": [compra], "totalPaginas": 1})
        if caminho.endswith(("/itens", "/arquivos")):
            return httpx.Response(200, json=[])
        assert caminho.endswith("/compras/2026/1")
        return httpx.Response(200, json=compra)

    config = Settings(_env_file=None, http_min_request_interval_seconds=0, llm_enabled=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(resposta)) as client:
        conector = PNCPConnector(config, http_client=AsyncHTTPClient(config, client=client))
        pipeline = IngestionPipeline(
            config, session_factory=database.sessions, connectors={"pncp": conector}
        )
        dia = date(2026, 9, 16)
        resultado = await pipeline.run(
            PipelineRequest(connector="pncp", process_documents=False, start_date=dia, end_date=dia)
        )
        assert resultado.records_created == 1, resultado.diagnostics

    async with database.sessions() as session, session.begin():
        documento = Document(
            procurement_id=await session.scalar(select(Procurement.id)),
            document_type="ata",
            title=titulo,
            original_url="https://exemplo.test/ata.txt",
            file_hash=hashlib.sha256(texto.encode()).hexdigest(),
            extraction_status=ExtractionStatus.EXTRACTED,
            extracted_text=texto,
            published_at=datetime(2026, 9, 16, 14, 30, tzinfo=UTC),
            fingerprint="e" * 64,
        )
        session.add(documento)
        await session.flush()
        session.add(
            DocumentChunk(
                document_id=documento.id,
                sequence=0,
                text=texto,
                start_offset=0,
                end_offset=len(texto),
            )
        )
        return documento.id


async def _detectar(database, tmp_path):
    config = Settings(
        _env_file=None,
        llm_enabled=False,
        min_lead_score=0,
        timezone="America/Sao_Paulo",
        holiday_calendar_path=tmp_path / "holidays.csv",
    )
    servico = DocumentProcessingService(config, session_factory=database.sessions)
    try:
        await servico.detect_existing()
    finally:
        await servico.aclose()


async def test_02_recorrente_nao_herda_vitoria_da_outra_empresa(database, tmp_path):
    await _ata(
        database,
        "Empresa Exemplo LTDA, CNPJ 00.000.000/0001-91, licitante do item 1, "
        "apresentou recurso contra o vencedor do item 1.",
    )
    await _detectar(database, tmp_path)
    async with database.sessions() as session:
        participante = (
            await session.scalars(select(Participant).where(participant_current()))
        ).one()
        eventos = (await session.scalars(select(ProcurementEvent.event_type))).all()
        assert ProcurementEventType.APPEAL_SUBMITTED in eventos
        assert participante.participation_role == ParticipantRole.PARTICIPANT
        assert participante.status_code not in {ParticipantStatus.WINNER, ParticipantStatus.AWARDED}


async def test_10_estimativa_respeita_feriado_municipal_do_codigo_ibge(database, tmp_path):
    # Feriado artificial para distinguir o resultado com e sem o código IBGE.
    (tmp_path / "holidays.csv").write_text(
        "date,name,scope,uf,municipality_ibge\n2026-09-17,Feriado de teste,municipal,MA,2111300\n",
        encoding="utf-8",
    )
    await _ata(
        database,
        "EMPRESA EXEMPLO LTDA., CNPJ 00.000.000/0001-91, licitante do item 3, "
        "foi inabilitada por falta de documento.",
    )
    await _detectar(database, tmp_path)
    async with database.sessions() as session:
        prazo = (await session.scalars(select(Deadline))).one()
        # A partir de 16/09, os três dias úteis do exemplo são 18, 21 e 22.
        vencimento = prazo.estimated_deadline_at.astimezone(ZoneInfo("America/Sao_Paulo"))
        assert vencimento.date() == date(2026, 9, 22)


async def test_11_citacao_so_no_titulo_nao_bloqueia_fila_nem_entra_no_cache(database):
    titulo = "Recurso indeferido"
    identificador = await _ata(database, "O documento segue em anexo para consulta.", titulo)
    config = Settings(
        _env_file=None,
        llm_enabled=True,
        llm_provider="openai",
        llm_model="modelo-simulado",
        llm_api_key="teste-local",
        llm_min_chunk_characters=1,
    )

    class ProvedorSimulado:
        async def request(self, text, pages):
            return LLMReply(
                analyses=[
                    {
                        "event_type": "APPEAL_DECIDED",
                        "evidence_quotes": [{"text": titulo}],
                        "confidence": 0.91,
                        "requires_manual_review": True,
                    }
                ]
            )

        async def aclose(self):
            pass

    async with database.sessions() as session, session.begin():
        documento = await session.get_one(Document, identificador)
        assert await enqueue_document(session, documento, config) == 1

    # Os dois ciclos devem terminar mesmo que a citação seja rejeitada.
    for _ in range(2):
        fila = LLMQueueService(
            config, session_factory=database.sessions, provider=ProvedorSimulado()
        )
        await fila.drain(wait=False)

    async with database.sessions() as session:
        tarefa = (await session.scalars(select(LLMWorkItem))).one()
        assert tarefa.status == "failed"
        assert await session.scalar(select(LLMResult.id)) is None
        assert await session.scalar(select(ProcurementEvent.id)) is None


def test_12_ia_nao_mistura_data_de_um_ato_com_hora_de_outra_reuniao():
    trecho = (
        "Em 15/09/2026 às 10:00 a proposta foi desclassificada. "
        "Nova reunião em 16/09/2026 às 18:00."
    )
    resposta = {
        "event_type": "DISQUALIFIED",
        "event_date": "2026-09-15T18:00:00-03:00",
        "evidence_quotes": [{"text": trecho}],
        "confidence": 0.91,
        "requires_manual_review": True,
    }
    try:
        analises = EvidenceBoundLLMEventAnalyzer.validate([resposta], trecho)
    except LLMEvidenceError:
        return  # Rejeitar a resposta sem comprovação também é válido.
    horario_do_ato = datetime.fromisoformat("2026-09-15T10:00:00-03:00")
    assert all(analise.event_date in (None, horario_do_ato) for analise in analises)
    resposta["event_date"] = horario_do_ato.isoformat()
    assert (
        EvidenceBoundLLMEventAnalyzer.validate([resposta], trecho)[0].event_date == horario_do_ato
    )
    resposta["event_date"] = "2026-09-16T18:00:00-03:00"
    assert EvidenceBoundLLMEventAnalyzer.validate([resposta], trecho)[0].event_date is None
