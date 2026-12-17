"""Regression checks for admission, saved responses and cross-source identity."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from sqlalchemy import func, select

from app.config import Settings
from app.connectors.compras_gov import ComprasGovConnector
from app.connectors.http import AsyncHTTPClient
from app.models import (
    CollectionBatch,
    CollectionSyncState,
    CollectionWorkItem,
    CrawlRun,
    CrawlRunStatus,
    Procurement,
    ProcurementItem,
    SourceRecord,
)
from app.repositories.crawls import JobLeaseRepository
from app.services.ingestion.continuation import (
    ContinuationBusy,
    create_continuation,
    pipeline_request_from_filters,
)
from app.services.ingestion.document_retry import DOCUMENT_LEASE
from app.services.ingestion.pipeline import IngestionPipeline, PipelineBusy, PipelineRequest
from app.services.ingestion.recovery import finalize_cancelled_run
from app.services.ingestion.scheduled_collections import prepare_scheduled

from .test_collection_continuation import CountingConnector, records


async def test_compras_rejects_different_header_and_does_not_mix_children(database):
    path = Path(__file__).parents[1] / "fixtures/responses/compras_discovery.json"
    one = json.loads(path.read_text(encoding="utf-8"))["resultado"][0]
    two = {
        **one,
        "idCompra": "98092105900022026",
        "numeroControlePNCP": "00000000000191-1-000002/2026",
        "sequencialCompraPncp": 2,
        "numeroCompra": "90002",
        "objetoCompra": "Compra 2",
    }
    item = {
        "idCompra": one["idCompra"],
        "numeroItemPncp": 1,
        "idCompraItem": "ITEM1",
        "descricaoResumida": "Item compra 1",
    }

    def handler(request):
        key = request.url.path.split("/")[-1].split("_")[0]
        rows = {"1": [one], "1.1": [two], "2.1": [item], "3.1": []}[key]
        payload = {"resultado": rows, "totalRegistros": len(rows), "totalPaginas": 1}
        return httpx.Response(200, json=payload)

    cfg = Settings(_env_file=None, http_max_retries=0, http_min_request_interval_seconds=0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        conn = ComprasGovConnector(cfg, http_client=AsyncHTTPClient(cfg, client=client))
        pipeline = IngestionPipeline(
            cfg, session_factory=database.sessions, connectors={"compras_gov": conn}
        )
        result = await pipeline.run(
            PipelineRequest(
                connector="compras_gov",
                process_documents=False,
                start_date=date(2026, 9, 15),
                end_date=date(2026, 9, 16),
            )
        )
    assert result.status is CrawlRunStatus.PARTIAL
    async with database.sessions() as session:
        assert (await session.scalars(select(Procurement.pncp_control_number))).all() == [
            one["numeroControlePNCP"]
        ]
        assert await session.scalar(select(func.count()).select_from(ProcurementItem)) == 0
        assert (
            await session.scalar(
                select(CollectionWorkItem.status).where(CollectionWorkItem.kind == "record")
            )
            == "failed"
        )
        saved = await session.scalars(select(SourceRecord.raw_payload))
        assert any(data.get("resultado") == [two] for data in saved if isinstance(data, dict))


def bounded_pipeline(database):
    cfg = Settings(_env_file=None, crawl_max_records_per_source=1)
    return cfg, IngestionPipeline(
        cfg, session_factory=database.sessions, connectors={"pncp": CountingConnector(records())}
    )


async def test_manual_limited_batch_does_not_belong_to_automatic_coverage(database):
    cfg, pipeline = bounded_pipeline(database)
    request = PipelineRequest(connector="pncp", process_documents=False, discovery_kind="update")
    manual = await pipeline.run(request)
    assert manual.status == CrawlRunStatus.PARTIAL
    planned = await prepare_scheduled(
        database.sessions, cfg, replace(request, resume_automatically=True)
    )
    assert planned.continuation_batch_id is None
    async with database.sessions() as session:
        state = await session.scalar(select(CollectionSyncState))
        assert state.pending_batch_id is None
        assert state.covered_until is None


@pytest.mark.parametrize("cancel", [True, False])
async def test_stale_automatic_plan_cannot_run_after_newer_continuation(database, cancel):
    cfg, pipeline = bounded_pipeline(database)
    request = PipelineRequest(connector="pncp", process_documents=False, discovery_kind="update")
    first = await pipeline.run(await prepare_scheduled(database.sessions, cfg, request))
    planned = await prepare_scheduled(database.sessions, cfg, request)
    async with database.sessions() as session, session.begin():
        child, filters = await create_continuation(session, first.run_id)
        if cancel:
            await finalize_cancelled_run(session, child)
    if not cancel:
        await pipeline.run(pipeline_request_from_filters(filters), run_id=child.id)
    with pytest.raises(PipelineBusy):
        await pipeline.run(planned)
    async with database.sessions() as session:
        batch = await session.get(CollectionBatch, child.batch_id)
        assert batch.last_run_id == child.id
        assert batch.status == ("suspended" if cancel else "limited")
        assert await session.scalar(select(func.count()).select_from(CrawlRun)) == 2
        assert (await session.scalar(select(CollectionSyncState))).covered_until is None


async def test_automatic_plan_expires_on_cursor_edit_even_when_last_run_is_unchanged(database):
    cfg, pipeline = bounded_pipeline(database)
    request = PipelineRequest(connector="pncp", process_documents=False, discovery_kind="update")
    await pipeline.run(await prepare_scheduled(database.sessions, cfg, request))
    planned = await prepare_scheduled(database.sessions, cfg, request)
    async with database.sessions.begin() as session:
        batch = await session.get_one(CollectionBatch, planned.continuation_batch_id)
        batch.cursors = {**batch.cursors, "other": {"discovery_complete": True}}
    with pytest.raises(PipelineBusy):
        await pipeline.run(planned)
    async with database.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(CrawlRun)) == 1
        assert (await session.scalar(select(CollectionSyncState))).covered_until is None


async def test_recovered_identity_discovery_clears_previous_failure_without_pages(database):
    connector = CountingConnector(records())
    ids = tuple(connector.records)
    connector.broken = ids[0]
    pipeline = IngestionPipeline(
        Settings(_env_file=None), session_factory=database.sessions, connectors={"pncp": connector}
    )
    first = await pipeline.run(
        PipelineRequest(connector="pncp", external_ids=ids, process_documents=False)
    )
    assert first.status == CrawlRunStatus.PARTIAL
    connector.broken = None
    async with database.sessions() as session, session.begin():
        child, filters = await create_continuation(session, first.run_id)
    second = await pipeline.run(pipeline_request_from_filters(filters), run_id=child.id)
    assert second.status == CrawlRunStatus.COMPLETED
    assert second.records_found == 1
    async with database.sessions() as session:
        assert (await session.get(CollectionBatch, child.batch_id)).status == "complete"


async def test_busy_document_lease_blocks_continuation_before_creating_run(database):
    _, pipeline = bounded_pipeline(database)
    first = await pipeline.run(PipelineRequest(connector="pncp", process_documents=True))
    async with database.sessions() as session, session.begin():
        now = datetime.now(UTC)
        assert await JobLeaseRepository(session).acquire(
            name=DOCUMENT_LEASE,
            owner_id="another-worker",
            now=now,
            expires_at=now + timedelta(minutes=5),
        )
    async with database.sessions() as session, session.begin():
        with pytest.raises(ContinuationBusy):
            await create_continuation(session, first.run_id)
        assert await session.scalar(select(func.count()).select_from(CrawlRun)) == 1


async def test_collection_shares_bounded_document_queue_with_older_work(database, monkeypatch):
    from app.models import Document, ProcurementSource
    from app.services.ingestion.processor import DocumentProcessingService
    from app.web import _crawl_view

    connector = CountingConnector(records())
    pipeline = IngestionPipeline(
        Settings(_env_file=None), session_factory=database.sessions, connectors={"pncp": connector}
    )
    await pipeline.run(PipelineRequest(connector="pncp", process_documents=False))
    groups = []
    async with database.sessions.begin() as session:
        for index, size in ((1, 10), (2, 6)):
            procurement_id = await session.scalar(
                select(ProcurementSource.procurement_id).where(
                    ProcurementSource.external_id == f"id-{index}"
                )
            )
            assert procurement_id
            docs = [
                Document(
                    procurement_id=procurement_id,
                    original_url=f"https://example.org/{index}/{i}",
                    created_at=datetime(2026, 1, index, tzinfo=UTC) + timedelta(minutes=i),
                )
                for i in range(size)
            ]
            session.add_all(docs)
            await session.flush()
            groups.append([doc.id for doc in docs])
    started = []

    async def prepare(self, identifier, **kwargs):
        started.append(identifier)
        return None

    async def persist(self, prepared, summary, **kwargs):
        return True

    monkeypatch.setattr(DocumentProcessingService, "_prepare_document", prepare)
    monkeypatch.setattr(DocumentProcessingService, "_persist_prepared", persist)
    result = await pipeline.run(
        PipelineRequest(
            connector="pncp", external_ids=("id-2",), process_documents=True, document_batch_size=5
        )
    )
    assert set(started) == {*groups[1][:4], groups[0][0]}
    stats = result.source_results["documents"]
    assert stats["collection_processed"] == stats["collection_selected"] == 4
    assert stats["collection_deferred"] == 2
    assert stats["backlog_processed"] == 1
    assert stats["backlog_deferred"] == 9
    async with database.sessions() as session:
        view = _crawl_view(await session.get_one(CrawlRun, result.run_id))
        assert "Da coleta" in view.documents_progress and "Da fila geral" in view.documents_progress
