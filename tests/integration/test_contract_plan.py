"""An interruption must not lose completed agencies or refetch an empty agency."""

import asyncio
from datetime import date
from uuid import UUID, uuid4

import pytest

from app.config import Settings
from app.connectors.base import ConnectorResult, DataAvailability
from app.models import CollectionBatch, CrawlRun, CrawlRunStatus
from app.services.ingestion.complete_collection import (
    CollectionScope,
    CompleteCollection,
    StepResult,
)
from app.services.ingestion.continuation import (
    ContinuationBusy,
    create_continuation,
    execute_continuation,
)
from app.services.ingestion.contract_plan import contract_step
from app.services.ingestion.pipeline import IngestionPipeline

AGENCIES = ["00000000000191", "04252011000110", "33000167000101"]


@pytest.mark.parametrize("interrupt", ["cancel", "failure", "source"])
async def test_contract_plan_resume_only_pending_with_original_scope(
    database, api_client, monkeypatch, interrupt
):
    settings = Settings(_env_file=None, contract_agency_cnpjs=AGENCIES)
    collection = CompleteCollection(settings, sessions=database.sessions)
    scope = CollectionScope("MA", date(2026, 1, 2), date(2026, 1, 3))
    calls = []

    async def skip(*args):
        return StepResult("skipped")

    for name in ("_procurements", "_tce", "_registries", "_municipal", "_federal"):
        monkeypatch.setattr(collection, name, skip)

    class Source:
        def __init__(self, name):
            self.name = name

        async def discover_contracts(self, filters):
            calls.append((self.name, filters.agency_cnpj, filters.start_date, filters.end_date))
            if (
                interrupt == "source"
                and self.name == "pncp"
                and filters.agency_cnpj == AGENCIES[1]
                and calls.count(calls[-1]) == 1
            ):
                return ConnectorResult(data=[], availability=DataAvailability.TEMPORARY_ERROR)
            return ConnectorResult(data=[], availability=DataAvailability.EMPTY)

        async def aclose(self):
            pass

    collection.pipeline = IngestionPipeline(
        settings,
        session_factory=database.sessions,
        connectors={name: Source(name) for name in ("pncp", "compras_gov")},
    )
    pipeline_run = collection.pipeline.run
    ticket = await collection.enqueue(scope)
    seen = []

    async def interrupted(request, *, run_id):
        async with database.sessions() as session:
            parent = await session.get_one(CrawlRun, ticket.run_id)
            seen.append(contract_step(parent)["agency_runs"][request.agency_cnpj])
        if request.agency_cnpj == AGENCIES[1] and interrupt != "source":
            if interrupt == "cancel":
                raise asyncio.CancelledError
            raise RuntimeError("interrompido")
        return await pipeline_run(request, run_id=run_id)

    monkeypatch.setattr(collection.pipeline, "run", interrupted)
    if interrupt == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await collection.run(ticket, scope)
    else:
        await collection.run(ticket, scope)
    async with database.sessions() as session:
        root = await session.get_one(CrawlRun, ticket.run_id)
        stage = contract_step(root)
        assert stage["agencies"] == AGENCIES
        assert len(stage["run_ids"]) == (3 if interrupt == "source" else 2)
        assert stage["run_ids"] == seen
        assert (await session.get_one(CrawlRun, UUID(seen[0]))).status == CrawlRunStatus.COMPLETED
        second = await session.get_one(CrawlRun, UUID(seen[1]))
        if interrupt == "source":
            assert second.status == CrawlRunStatus.PARTIAL
        else:
            assert second.status == CrawlRunStatus.CANCELLED
    page = await api_client.get("/crawls")
    assert "Continuar contratos pendentes" in page.text
    assert ("Pendentes 1" if interrupt == "source" else "Pendentes 2") in page.text
    assert ("Sem registros 2" if interrupt == "source" else "Sem registros 1") in page.text
    assert "pncp " in page.text
    settings.contract_agency_cnpjs = [AGENCIES[0]]
    async with database.sessions.begin() as session:
        successor, filters = await create_continuation(session, ticket.run_id)
    async with database.sessions.begin() as session:
        with pytest.raises(ContinuationBusy):
            await create_continuation(session, ticket.run_id)

    monkeypatch.setattr(collection.pipeline, "run", pipeline_run)
    monkeypatch.setattr(
        "app.services.ingestion.complete_collection.CompleteCollection", lambda: collection
    )
    await execute_continuation(successor.id, filters)
    expected = [
        (name, agency, scope.start_date, scope.end_date)
        for agency in AGENCIES
        for name in ("pncp", "compras_gov")
    ]
    if interrupt == "source":
        expected.append(("pncp", AGENCIES[1], scope.start_date, scope.end_date))
    assert sorted(calls) == sorted(expected)
    assert "Sem registros 3" in (await api_client.get("/crawls")).text
    async with database.sessions() as session:
        root = await session.get_one(CrawlRun, successor.id)
        assert root.status == CrawlRunStatus.COMPLETED
        assert len(contract_step(root)["run_ids"]) == 3
        assert len(root.cursor["complete_stages"]) == 1
    async with database.sessions.begin() as session:
        with pytest.raises(ContinuationBusy):
            await create_continuation(session, successor.id)


async def test_interrupted_legacy_contract_stage_recovers_child_link(database, api_client):
    root, child, batch = uuid4(), uuid4(), uuid4()
    async with database.sessions.begin() as session:
        session.add(
            CollectionBatch(
                id=batch,
                last_run_id=child,
                filters={"mode": "contracts"},
                status="failed",
                stream_key="one",
            )
        )
        await session.flush()
        session.add(
            CrawlRun(
                id=root,
                connector="complete",
                status=CrawlRunStatus.FAILED,
                filters={"mode": "complete"},
                cursor={
                    "complete_stages": [
                        {
                            "key": "contracts",
                            "label": "Contratos",
                            "run_ids": [],
                            "status": "failed",
                        }
                    ]
                },
            )
        )
        session.add(
            CrawlRun(
                id=child,
                connector="all",
                status=CrawlRunStatus.FAILED,
                filters={"mode": "contracts", "parent_run_id": str(root)},
                batch_id=batch,
            )
        )
    page = await api_client.get("/crawls")
    assert f"/crawls?run={child}#execucao-{child}" in page.text
    assert f"/crawls/{child}/continue" in page.text
    assert "Continuar contratos pendentes" not in page.text
    async with database.sessions() as session:
        assert not contract_step(await session.get_one(CrawlRun, root))["run_ids"]
