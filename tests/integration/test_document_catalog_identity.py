"""A conflicting PNCP URL must never reach the processing queue."""

from sqlalchemy import select

from app.models import CrawlRunStatus, Document, SourceRecord, VerifiedCollectionVersion
from tests.integration.test_auditoria_coleta import ARQUIVOS, coletar
from tests.integration.test_auditoria_coleta import respostas as respostas


async def test_conflicting_url_retains_raw_response_without_document_or_proof(database, respostas):
    conflict = ARQUIVOS.replace("/3/", "/103/") + "/1"
    rows = [{"sequencialDocumento": 1, "url": "https://pncp.gov.br" + conflict}]
    respostas[ARQUIVOS] = rows
    run, _ = await coletar(database, respostas)
    assert run.status is CrawlRunStatus.PARTIAL and run.diagnostic
    async with database.sessions() as session:
        assert await session.scalar(select(Document.id)) is None
        assert await session.scalar(select(VerifiedCollectionVersion.id)) is None
        payloads = await session.scalars(
            select(SourceRecord.raw_payload).where(SourceRecord.crawl_run_id == run.id)
        )
        assert rows in payloads.all()
