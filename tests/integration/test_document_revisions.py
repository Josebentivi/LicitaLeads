"""O catálogo de anexos e a vigência das provas devem evoluir juntos."""

import hashlib

import pytest
from sqlalchemy import func, select

from app.models import (
    Deadline,
    Document,
    DocumentChunk,
    Evidence,
    ExtractionStatus,
    Lead,
    Participant,
    Procurement,
    ProcurementEvent,
    ProcurementPhase,
)
from app.services.documents.identity import canonical_document_ids
from app.services.documents.types import DocumentExtraction, DocumentExtractionStatus
from app.services.ingestion.documents import DocumentDownloadError
from app.services.ingestion.processor import DocumentProcessingService
from app.services.participation_integrity import (
    deadline_current,
    event_verified,
    lead_current,
    participant_current,
)

from .test_auditoria_coleta import ARQUIVOS, ITENS, coletar, item
from .test_auditoria_coleta import respostas as respostas
from .test_document_processing import FakeDownloader, _settings
from .test_document_recheck_integrity import _event_text
from .test_document_recheck_integrity import thread_extraction as thread_extraction
from .test_procurement_revisions import versao


async def observar(database, respostas, hora, *, oficial=True, ativo=True):
    versao(respostas, hora)
    respostas[ITENS] = [item(1, False)]
    anexo = respostas[ARQUIVOS][0]
    if not oficial:
        anexo["url"] = "https://doc.test/ata.txt"
    if ativo is None:
        anexo.pop("statusAtivo")
    else:
        anexo["statusAtivo"] = ativo
    await coletar(database, respostas)


async def vigentes(database):
    async with database.sessions() as sessao:
        return [
            await sessao.scalar(select(func.count()).select_from(modelo).where(filtro()))
            for modelo, filtro in (
                (Participant, participant_current),
                (ProcurementEvent, event_verified),
                (Deadline, deadline_current),
                (Lead, lead_current),
            )
        ]


async def processar(database, respostas, tmp_path, oficial):
    await observar(database, respostas, 10, oficial=oficial)
    # A empresa do texto é distinta do órgão da compra simulada.
    texto = _event_text(3).replace("00.000.000/0001-91", "04.252.011/0001-10")
    download = FakeDownloader(texto.encode())
    servico = DocumentProcessingService(
        _settings(tmp_path), session_factory=database.sessions, downloader=download
    )
    assert (await servico.process_pending()).documents_processed == 1
    assert all(await vigentes(database))
    async with database.sessions() as sessao:
        documento = await sessao.scalar(select(Document))
    return servico, download, documento


@pytest.mark.usefixtures("thread_extraction")
@pytest.mark.parametrize("oficial", [False, True])
async def test_a2_omissao_nao_reativa_e_retorno_exige_conferencia(
    database, respostas, tmp_path, oficial
):
    servico, download, documento = await processar(database, respostas, tmp_path, oficial)
    try:
        antes = await vigentes(database)
        for hora, ativo in [(11, False), (12, None), (13, True)]:
            await observar(database, respostas, hora, oficial=oficial, ativo=ativo)
            async with database.sessions() as sessao:
                atual = await sessao.get_one(Document, documento.id)
                assert atual.is_active is (ativo is True)
                if ativo:
                    assert atual.extraction_status is ExtractionStatus.PENDING
            assert await vigentes(database) == [0, 0, 0, 0]

        download.error = DocumentDownloadError("Falha temporária simulada")
        assert (await servico.process_pending()).documents_failed == 1
        assert await vigentes(database) == [0, 0, 0, 0]
        download.error = None
        await servico.recheck_document(documento.id)
        assert await vigentes(database) == antes
    finally:
        await servico.aclose()


@pytest.mark.usefixtures("thread_extraction")
@pytest.mark.parametrize("oficial", [False, True])
async def test_a3_substituicao_sem_atos_preserva_prova_historica_e_atualiza_fase(
    database, respostas, tmp_path, oficial
):
    servico, download, documento = await processar(database, respostas, tmp_path, oficial)
    try:
        async with database.sessions() as sessao:
            assert (
                await sessao.scalar(select(Procurement.current_phase))
                is ProcurementPhase.QUALIFICATION
            )
            prova = await sessao.scalar(select(Evidence))
            trecho = await sessao.get_one(DocumentChunk, prova.document_chunk_id)
        download.content = b"Ata corrigida. Sessao sem outros atos registrados."
        await servico.recheck_document(documento.id)
        assert await vigentes(database) == [0, 0, 0, 0]
        async with database.sessions() as sessao:
            assert (
                await sessao.scalar(select(Procurement.current_phase)) is ProcurementPhase.PROPOSALS
            )
            corrente_id = (await canonical_document_ids(sessao, [documento.id]))[0]
            assert corrente_id != documento.id
            atual = await sessao.get_one(Document, corrente_id)
            assert atual.extracted_text == download.content.decode()
            historico = await sessao.get_one(Document, documento.id)
            assert historico.extracted_text == documento.extracted_text
            assert historico.file_hash == documento.file_hash
            assert (await sessao.get_one(Evidence, prova.id)).document_chunk_id == trecho.id
            assert (await sessao.get_one(DocumentChunk, trecho.id)).text == trecho.text
        assert (await servico.detect_existing(limit=1)).documents_processed == 1
        await servico.recalculate_deadlines_and_leads()
        assert await vigentes(database) == [0, 0, 0, 0]
        # A troca de hash não zera o relógio do catálogo das 10h. Uma resposta
        # atrasada do anexo sob um cabeçalho recente não pode retirar a versão.
        versao(respostas, 11, ativo=False, filho=9)
        respostas[ITENS] = [item(1, False)]
        if not oficial:
            respostas[ARQUIVOS][0]["url"] = "https://doc.test/ata.txt"
        await coletar(database, respostas)
        async with database.sessions() as sessao:
            assert (await sessao.get_one(Document, corrente_id)).is_active
        await observar(database, respostas, 12, oficial=oficial, ativo=False)
        async with database.sessions() as sessao:
            assert not (await sessao.get_one(Document, corrente_id)).is_active
    finally:
        await servico.aclose()


@pytest.mark.usefixtures("thread_extraction")
async def test_a3_extracao_incompleta_preserva_a_ultima_ata_validada(
    database, respostas, tmp_path, monkeypatch
):
    servico, download, documento = await processar(database, respostas, tmp_path, oficial=False)
    try:
        antes = await vigentes(database)
        original = download.content
        download.content = b"Digitalizacao sem texto"

        async def sem_texto(arquivo, mime):
            return (
                DocumentExtraction(
                    status=DocumentExtractionStatus.OCR_REQUIRED,
                    mime_type="application/pdf",
                    sha256=hashlib.sha256(arquivo.content).hexdigest(),
                ),
                tmp_path / "imagem.pdf",
            )

        with monkeypatch.context() as contexto:
            contexto.setattr(servico, "_extract_download", sem_texto)
            await servico.recheck_document(documento.id)
        assert await vigentes(database) == antes
        async with database.sessions() as sessao:
            pendente = (await canonical_document_ids(sessao, [documento.id]))[0]
            assert (
                await sessao.get_one(Document, pendente)
            ).extraction_status is ExtractionStatus.OCR_REQUIRED
        # Se a primeira versão voltar à fonte, uma única ata sustenta os fatos.
        download.content = original
        await servico.recheck_document(pendente)
        assert await vigentes(database) == antes
    finally:
        await servico.aclose()
