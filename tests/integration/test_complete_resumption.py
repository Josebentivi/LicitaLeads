"""Interrupted manual collections retain the original batch and terminal stages."""

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from app.config import Settings
from app.database import write_session
from app.models import (
    CollectionBatch,
    CollectionWorkItem,
    CrawlRun,
    CrawlRunStatus,
    Document,
    ExtractionStatus,
    JobLease,
    Procurement,
)
from app.services.ingestion.collection_batches import stream_key
from app.services.ingestion.complete_collection import (
    COMPLETE_COLLECTION_LEASE,
    CollectionScope,
    CompleteCollection,
    StepResult,
    close_collection_stages,
)
from app.services.ingestion.continuation import ContinuationBusy
from app.services.ingestion.document_queue import select_collection_documents
from app.services.ingestion.pipeline import IngestionPipeline, PipelineRequest, PipelineSummary
from app.services.price_registry_scopes import PriceRegistryScope

from .test_collection_continuation import CountingConnector, records
from .test_pipeline import StaticConnector, _procurement

SCOPE = CollectionScope("MA", date(2026, 9, 1), date(2026, 9, 30), federal_scope="acervo")
AGENCY = "00000000000191"
UNIT = PriceRegistryScope("unit", "MA", AGENCY, "980921", "Órgão", ("pncp",))


async def _interrupt(db, parent_id, child_id, *, shutdown=False):
    status = CrawlRunStatus.CANCELLED if shutdown else CrawlRunStatus.FAILED
    parent = await db.get_one(CrawlRun, parent_id)
    child = await db.get_one(CrawlRun, child_id)
    for run in (parent, child):
        run.status = status
        run.cancel_requested = shutdown
        if shutdown:
            run.cursor = {**(run.cursor or {}), "shutdown_id": "launcher-instance"}
    parent.cursor = {
        **parent.cursor,
        "complete_stages": close_collection_stages(parent.cursor["complete_stages"], status.value),
    }
    batch = await db.get_one(CollectionBatch, child.batch_id)
    batch.status = "suspended" if shutdown else "failed"
    await db.delete(await db.get_one(JobLease, COMPLETE_COLLECTION_LEASE))


async def _saved_collection(database, service, mode="procurements", *, shutdown=False):
    old = await service.enqueue(SCOPE)
    child_id, batch_id = uuid4(), uuid4()
    request = PipelineRequest(
        mode=mode,
        days=None,
        start_date=SCOPE.start_date,
        end_date=SCOPE.end_date,
        process_documents=mode == "procurements",
        price_registry_scopes=(UNIT,) if mode == "price_registries" else (),
        agency_cnpj=AGENCY if mode == "contracts" else None,
        parent_run_id=old.run_id,
    )
    filters = request.as_json()
    async with write_session(database.sessions) as db:
        parent = await db.get_one(CrawlRun, old.run_id)
        stages = [dict(step) for step in parent.cursor["complete_stages"]]
        for step in stages:
            if step["key"] == "municipal":
                step.update(status="partial", note="São Luís bloqueado", run_ids=[str(uuid4())])
            elif step["key"] == mode:
                step["status"] = "running"
                if mode == "contracts":
                    step.update(
                        agencies=[AGENCY],
                        agency_runs={AGENCY: str(child_id)},
                        run_ids=[str(child_id)],
                        request=replace(request, parent_run_id=None, agency_cnpj=None).as_json(),
                    )
            elif all(s["status"] != "running" for s in stages):
                step["status"] = "completed"
        parent.cursor = {"complete_stages": stages}
        db.add(
            CollectionBatch(
                id=batch_id,
                last_run_id=child_id,
                stream_key=stream_key(filters),
                status="running",
                filters=filters,
            )
        )
        await db.flush()
        db.add(CrawlRun(id=child_id, batch_id=batch_id, connector="all", filters=filters))
        await db.flush()
        await _interrupt(db, old.run_id, child_id, shutdown=shutdown)
    return old.run_id, child_id, batch_id


@pytest.mark.parametrize("mode", ["procurements", "price_registries", "contracts"])
async def test_resume_uses_only_the_saved_stage_and_following_work(database, monkeypatch, mode):
    service = CompleteCollection(Settings(_env_file=None), sessions=database.sessions)
    original, child_id, batch_id = await _saved_collection(database, service, mode)
    async with write_session(database.sessions) as db:
        ticket, scope = await service.resume_interrupted(db, original, child_id)
    assert scope == SCOPE
    with pytest.raises(ContinuationBusy):
        async with write_session(database.sessions) as db:
            await service.resume_interrupted(db, original, child_id)

    calls = []

    async def pipeline(request, *, run_id):
        calls.append(request.mode)
        assert request.mode == mode
        assert request.continuation_batch_id == batch_id
        assert request.parent_run_id == ticket.run_id
        if mode == "price_registries":
            assert request.price_registry_scopes == (UNIT,)
        if mode == "contracts":
            assert request.agency_cnpj == AGENCY
        async with write_session(database.sessions) as db:
            child = await db.get_one(CrawlRun, run_id)
            assert child.filters["parent_run_id"] == str(ticket.run_id)
            assert child.batch_id == batch_id
            child.status = CrawlRunStatus.COMPLETED
            (await db.get_one(CollectionBatch, batch_id)).status = "complete"
        return PipelineSummary(run_id)

    monkeypatch.setattr(service.pipeline, "run", pipeline)
    for key, method in (
        ("municipal", "_municipal"),
        ("procurements", "_procurements"),
        ("tce_ma", "_tce"),
        ("price_registries", "_registries"),
        ("contracts", "_contracts"),
        ("federal", "_federal"),
    ):
        if key != mode:

            async def followup(ticket, scope, stage=key):
                calls.append(stage)
                return StepResult("completed")

            monkeypatch.setattr(service, method, followup)

    await service.run(ticket, scope)
    order = ["procurements", "tce_ma", "price_registries", "contracts", "federal"]
    assert calls == order[order.index(mode) :]
    async with database.sessions() as db:
        parent = await db.get_one(CrawlRun, ticket.run_id)
        previous = await db.get_one(CrawlRun, original)
        assert previous.cursor["resumed_by"] == str(parent.id)
        assert previous.status == CrawlRunStatus.FAILED
        assert parent.status == CrawlRunStatus.PARTIAL
        assert parent.cursor["complete_stages"][4] == previous.cursor["complete_stages"][4]
        assert (await db.get_one(CollectionBatch, batch_id)).status == "complete"
        assert not await db.scalar(select(JobLease.name))


async def test_resuming_twice_preserves_old_rows_and_queued_documents(database):
    settings = Settings(_env_file=None, crawl_max_records_per_source=1)
    service = CompleteCollection(settings, sessions=database.sessions)
    scope = replace(SCOPE, procurements_only=True, federal_scope="pular")
    original = await service.enqueue(scope)
    await service._stage(original, "procurements", StepResult("running"))
    pncp = CountingConnector(records())
    compras = StaticConnector("compras_gov", _procurement("compras_gov", "compras-1"))
    service.pipeline = IngestionPipeline(
        settings,
        session_factory=database.sessions,
        connectors={"pncp": pncp, "compras_gov": compras},
    )
    request = service._request(scope, parent_run_id=original.run_id, process_documents=True)
    first = await service.pipeline.run(request)
    assert pncp.visits == ["id-1"]
    async with write_session(database.sessions) as db:
        purchase = await db.scalar(select(Procurement))
        document = Document(
            procurement_id=purchase.id,
            document_type="ata",
            original_url="https://example.test/ata.pdf",
            extraction_status=ExtractionStatus.PENDING,
            fingerprint="d" * 64,
        )
        db.add(document)
        await _interrupt(db, original.run_id, first.run_id)
        second, scope = await service.resume_interrupted(db, original.run_id, first.run_id)
        batch_id = (await db.get_one(CrawlRun, first.run_id)).batch_id
    await service._stage(second, "procurements", StepResult("running"))
    async with write_session(database.sessions) as db:
        await _interrupt(db, second.run_id, second.procurement_run_id)
        third, scope = await service.resume_interrupted(
            db, second.run_id, second.procurement_run_id
        )
        selection = await select_collection_documents(
            db, select(Document.id), third.procurement_run_id, 1
        )
        assert selection.current == {document.id}
        assert (await db.get_one(CrawlRun, third.procurement_run_id)).batch_id == batch_id
        # Keep this test offline after verifying that the existing file is in the batch.
        document = await db.get_one(Document, document.id)
        document.is_active = False

    settings.crawl_max_records_per_source = 10
    await service.run(third, scope)
    assert pncp.discoveries == 1
    assert sorted(pncp.visits) == ["id-1", "id-2", "id-3"]
    async with database.sessions() as db:
        assert (await db.get_one(CrawlRun, third.run_id)).status == CrawlRunStatus.COMPLETED
        assert (await db.get_one(CollectionBatch, batch_id)).status == "complete"
        assert await db.scalar(select(func.count()).select_from(Procurement)) == 3
        assert (
            await db.scalar(
                select(func.count())
                .select_from(CollectionWorkItem)
                .where(CollectionWorkItem.status == "succeeded")
            )
            == 4
        )


@pytest.mark.parametrize(
    "reason", ["cancelled", "wrong_owner", "newer", "different_scope", "wrong_key", "active"]
)
async def test_refuses_unsafe_resumption(database, reason):
    service = CompleteCollection(Settings(_env_file=None), sessions=database.sessions)
    original, child_id, batch_id = await _saved_collection(database, service)
    async with write_session(database.sessions) as db:
        child = await db.get_one(CrawlRun, child_id)
        batch = await db.get_one(CollectionBatch, batch_id)
        if reason == "cancelled":
            child.cancel_requested = True
        elif reason == "wrong_owner":
            child.filters["parent_run_id"] = str(uuid4())
        elif reason == "newer":
            batch.last_run_id = uuid4()
        elif reason == "different_scope":
            batch.filters = {**batch.filters, "uf": "SP"}
        elif reason == "wrong_key":
            batch.stream_key = "0" * 64
        else:
            child.status = CrawlRunStatus.RUNNING
        with pytest.raises(ContinuationBusy):
            await service.resume_interrupted(db, original, child_id, allow_shutdown=True)
        assert not await db.scalar(select(JobLease.name))


async def test_shutdown_requires_explicit_request_and_matching_receipt(database):
    service = CompleteCollection(Settings(_env_file=None), sessions=database.sessions)
    parent, child, _ = await _saved_collection(database, service, shutdown=True)
    async with write_session(database.sessions) as db:
        with pytest.raises(ContinuationBusy):
            await service.resume_interrupted(db, parent, child)
        saved = await db.get_one(CrawlRun, child)
        saved.cursor["shutdown_id"] = "different"
        with pytest.raises(ContinuationBusy):
            await service.resume_interrupted(db, parent, child, allow_shutdown=True)
        saved.cursor["shutdown_id"] = "launcher-instance"
        ticket, _ = await service.resume_interrupted(db, parent, child, allow_shutdown=True)
        assert ticket.procurement_run_id is not None


async def test_source_busy_rolls_back_reservation_without_consuming_the_retry(database):
    service = CompleteCollection(Settings(_env_file=None), sessions=database.sessions)
    parent, child, batch_id = await _saved_collection(database, service)
    async with write_session(database.sessions) as db:
        busy = JobLease(
            name="crawl:pncp:MA",
            owner_id="other",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
        db.add(busy)
        with pytest.raises(ContinuationBusy, match="fonte"):
            await service.resume_interrupted(db, parent, child)
        assert await db.get(JobLease, COMPLETE_COLLECTION_LEASE) is None
        assert (await db.get_one(CollectionBatch, batch_id)).last_run_id == child
        assert "resumed_by" not in (await db.get_one(CrawlRun, parent)).cursor
        assert await db.scalar(select(func.count()).select_from(CrawlRun)) == 2
        await db.delete(busy)
        ticket, _ = await service.resume_interrupted(db, parent, child)
        assert ticket.procurement_run_id is not None


async def test_cancelling_before_dispatch_releases_child_and_suspends_batch(database):
    service = CompleteCollection(Settings(_env_file=None), sessions=database.sessions)
    parent, child, batch_id = await _saved_collection(database, service)
    async with write_session(database.sessions) as db:
        ticket, scope = await service.resume_interrupted(db, parent, child)
        await db.flush()
        (await db.get_one(CrawlRun, ticket.run_id)).cancel_requested = True
    await service.run(ticket, scope)
    async with database.sessions() as db:
        for run_id in (ticket.run_id, ticket.procurement_run_id):
            assert (await db.get_one(CrawlRun, run_id)).status == CrawlRunStatus.CANCELLED
        assert (await db.get_one(CollectionBatch, batch_id)).status == "suspended"
        assert not await db.scalar(select(JobLease.name))
