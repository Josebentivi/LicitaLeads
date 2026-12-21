"""Independent retries after an incomplete manual collection."""

import asyncio
from datetime import date
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.api.routes import crawls
from app.config import Settings
from app.jobs import scheduler
from app.models import CollectionBatch, CrawlRun, CrawlRunStatus, Document, ProcurementSource
from app.services import scheduler_control
from app.services.ingestion.complete_collection import (
    CollectionScope,
    CompleteCollection,
    StepResult,
)
from app.services.ingestion.continuation import ContinuationBusy, pipeline_request_from_filters
from app.services.ingestion.pipeline import IngestionPipeline, PipelineRequest
from app.services.ingestion.processor import DocumentProcessingService

from .test_collection_continuation import CountingConnector, records


async def test_manual_drain_processes_only_documents_in_the_saved_batch(database, monkeypatch):
    connector = CountingConnector(records())
    pipeline = IngestionPipeline(
        Settings(_env_file=None), session_factory=database.sessions, connectors={"pncp": connector}
    )
    await pipeline.run(PipelineRequest(connector="pncp", process_documents=False))
    connector.broken = "id-3"
    first = await pipeline.run(
        PipelineRequest(
            connector="pncp",
            external_ids=("id-2", "id-3"),
            process_documents=True,
            document_batch_size=1,
        )
    )
    assert first.status == CrawlRunStatus.PARTIAL
    connector.broken = None
    launches = []
    monkeypatch.setattr(crawls, "launch_continuation", lambda *args: launches.append(args))
    async with database.sessions() as db:
        groups = {}
        for name in ("id-1", "id-2"):
            procurement = await db.scalar(
                select(ProcurementSource.procurement_id).where(
                    ProcurementSource.external_id == name
                )
            )
            assert procurement
            docs = [
                Document(procurement_id=procurement, original_url=f"https://example.org/{name}/{i}")
                for i in range(3)
            ]
            db.add_all(docs)
            await db.flush()
            groups[name] = {doc.id for doc in docs}
        await crawls.continue_crawl_endpoint(first.run_id, db, drain_pending=True)
    [(child_id, filters)] = launches
    processed = []

    async def prepare(self, identifier, **kwargs):
        processed.append(identifier)

    async def persist(self, prepared, summary, **kwargs):
        return True

    monkeypatch.setattr(DocumentProcessingService, "_prepare_document", prepare)
    monkeypatch.setattr(DocumentProcessingService, "_persist_prepared", persist)
    result = await pipeline.run(pipeline_request_from_filters(filters), run_id=child_id)
    assert len(processed) == 3 and set(processed) == groups["id-2"]
    assert result.source_results["documents"]["backlog_selected"] == 0
    async with database.sessions() as db:
        child = await db.get_one(CrawlRun, child_id)
        assert child.filters["drain_pending"]
        assert not (await db.get_one(CollectionBatch, child.batch_id)).filters.get("drain_pending")


async def test_tce_retry_keeps_scope_and_does_not_repeat_other_steps(database, monkeypatch):
    scope = CollectionScope("MA", date(2026, 11, 18), date(2026, 12, 17))
    parent = uuid4()
    service = CompleteCollection(sessions=database.sessions)
    async with database.sessions.begin() as db:
        db.add(
            CrawlRun(
                id=parent,
                connector="complete",
                status=CrawlRunStatus.PARTIAL,
                filters=scope.as_json(),
                cursor={"complete_stages": [{"key": "tce_ma", "status": "failed"}]},
            )
        )
    async with database.sessions.begin() as db:
        ticket, saved = await service.reserve_tce_retry(db, parent)
    assert saved == scope and ticket.tce_only
    calls = []

    async def tce(ticket, request):
        calls.append(request)
        return StepResult("failed", "TCE-MA retornou HTTP 503")

    monkeypatch.setattr(service, "_tce", tce)
    await service.run(ticket, saved)
    assert calls == [scope]
    async with database.sessions.begin() as db:
        run = await db.get_one(CrawlRun, ticket.run_id)
        assert run.status == CrawlRunStatus.FAILED
        assert [step["key"] for step in run.cursor["complete_stages"]] == ["tce_ma"]
        with pytest.raises(ContinuationBusy):
            await service.reserve_tce_retry(db, parent)


async def test_scheduler_heartbeat_survives_write_error(monkeypatch, tmp_path):
    path = tmp_path / "scheduler.heartbeat"
    monkeypatch.setattr(scheduler_control, "heartbeat_file", lambda settings: path)
    scheduler_control.write_scheduler_heartbeat()
    initial = path.read_bytes()
    replace = scheduler_control.os.replace

    def fail(*args):
        raise PermissionError

    monkeypatch.setattr(scheduler_control.os, "replace", fail)
    delays = []

    async def pause(delay):
        delays.append(delay)
        if len(delays) == 1:
            assert path.read_bytes() == initial
            monkeypatch.setattr(scheduler_control.os, "replace", replace)
        else:
            raise asyncio.CancelledError

    monkeypatch.setattr(scheduler.asyncio, "sleep", pause)
    with pytest.raises(asyncio.CancelledError):
        await scheduler._heartbeat_loop()
    assert delays == [5, 30]
    assert scheduler_control.scheduler_heartbeat_age() < 10
    path.write_bytes(b"")
    assert scheduler_control.scheduler_heartbeat_age() is None
    assert list(tmp_path.iterdir()) == [path]
