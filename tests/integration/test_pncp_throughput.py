"""PNCP request admission, bounded item results and retained evidence, offline."""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from sqlalchemy import event, select

from app.config import Settings
from app.connectors.http import AsyncHTTPClient
from app.connectors.pncp import PNCPConnector
from app.database import write_session
from app.models import CrawlRun, CrawlRunStatus, FieldObservation, JobLease, SourceRecord
from app.services.ingestion import IngestionPipeline, PipelineRequest

from .test_pipeline import CONTROL_NUMBER, StaticConnector, _procurement


def _settings():
    return Settings(
        _env_file=None,
        http_max_concurrency=2,
        http_min_request_interval_seconds=0,
        http_max_retries=0,
    )


async def test_network_admission_during_wal_write_preserves_page_and_field_audit(database):
    entered = asyncio.Event()
    queries = []
    header = {
        "numeroControlePNCP": CONTROL_NUMBER,
        "sequencialCompra": 1,
        "anoCompra": 2026,
        "numeroCompra": "1",
        "modalidadeNome": "Pregao eletronico",
        "objetoCompra": "Teste",
        "orgaoEntidade": {"cnpj": "00000000000191", "esferaId": "M"},
        "unidadeOrgao": {"codigoUnidade": "980921", "ufSigla": "MA"},
        "dataPublicacaoPncp": "2026-01-20T10:00:00",
    }

    @event.listens_for(database.engine.sync_engine, "before_cursor_execute")
    def count_queries(connection, cursor, statement, params, context, many):
        if statement.startswith("SELECT"):
            queries.append(statement)

    async def handler(request):
        if request.url.path.endswith("/publicacao"):
            entered.set()
            return httpx.Response(
                200, json={"data": [header], "totalPaginas": 1, "totalRegistros": 1}
            )
        if request.url.path.endswith(("/itens", "/arquivos")):
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=header)

    class Connector(PNCPConnector):
        async def discover_procurements(self, filters):
            async with write_session(database.sessions):
                pending = asyncio.create_task(super().discover_procurements(filters))
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    # Reading a valid lease admits the GET. Saving its response
                    # still requires the ordinary fenced write transaction.
                    assert not pending.done()
                except BaseException:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    raise
            return await pending

    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = Connector(settings, http_client=AsyncHTTPClient(settings, client=client))
        pipeline = IngestionPipeline(
            settings, session_factory=database.sessions, connectors={"pncp": source}
        )
        result = await pipeline.run(
            PipelineRequest(
                connector="pncp",
                process_documents=False,
                start_date=date(2026, 1, 19),
                end_date=date(2026, 1, 21),
            )
        )
    assert result.status is CrawlRunStatus.COMPLETED, result.diagnostics
    assert result.records_created == 1
    assert sum("FROM field_observations" in query for query in queries) == 1
    assert sum("WHERE source_records.fingerprint IN" in query for query in queries) == 2
    async with database.sessions() as session:
        pages = (await session.scalars(select(SourceRecord))).all()
        assert len(pages) == 4
        detail = next(page for page in pages if page.raw_payload == header)
        observed = await session.scalar(
            select(FieldObservation).where(FieldObservation.field_name == "object_description")
        )
        assert observed.value == "Teste" and observed.source_record_id == detail.id


@pytest.mark.parametrize(
    "stop", ["cancel", "terminal", "expired", "owner", "generation", "missing"]
)
async def test_http_admission_refuses_cancelled_runs_and_lost_leases(database, stop):
    called = False

    async def handler(request):
        nonlocal called
        called = True
        return httpx.Response(200, json={})

    class Connector(StaticConnector):
        async def discover_procurements(self, filters):
            async with write_session(database.sessions) as session:
                current = await session.get_one(CrawlRun, run.id)
                lease = await session.get_one(JobLease, "crawl:pncp:MA")
                if stop == "cancel":
                    current.cancel_requested = True
                elif stop == "terminal":
                    current.status = CrawlRunStatus.FAILED
                elif stop == "expired":
                    lease.expires_at = datetime.now(UTC) - timedelta(seconds=1)
                elif stop == "owner":
                    lease.owner_id = "replacement"
                elif stop == "generation":
                    lease.version += 1
                else:
                    await session.delete(lease)
            await self._http.request_json("GET", "https://pncp.test/publicacao")
            return await super().discover_procurements(filters)

    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        source = Connector("pncp", _procurement("pncp", "one"))
        source._http = AsyncHTTPClient(settings, client=client)
        pipeline = IngestionPipeline(
            settings, session_factory=database.sessions, connectors={"pncp": source}
        )
        request = PipelineRequest(connector="pncp", process_documents=False)
        run = await pipeline.create_run(request)
        result = await pipeline.run(request, run_id=run.id)
    assert not called
    assert result.status is CrawlRunStatus.CANCELLED, result.diagnostics


@pytest.mark.parametrize("cancel", [False, True])
async def test_results_use_shared_capacity_and_keep_item_order_and_evidence(cancel):
    second = asyncio.Event()
    release = asyncio.Event()
    requested = []

    async def handler(request):
        if request.url.path.endswith("/itens"):
            return httpx.Response(
                200, json=[{"numeroItem": i, "temResultado": i < 5} for i in range(1, 6)]
            )
        number = int(request.url.path.split("/")[-2])
        requested.append(number)
        if number == 1:
            await second.wait()
        elif number == 2:
            second.set()
        if cancel:
            await release.wait()
        if number == 4:
            return httpx.Response(404, json={})
        row = {
            "numeroItem": number,
            "niFornecedor": "04252011000110",
            "nomeRazaoSocialFornecedor": "Empresa",
            "sequencialResultado": 1,
        }
        return httpx.Response(200, json=[row])

    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        http = AsyncHTTPClient(settings, client=client)
        source = PNCPConnector(settings, http_client=http)
        pending = asyncio.create_task(
            source.fetch_results(CONTROL_NUMBER, item_numbers={1, 2, 4, 5})
        )
        try:
            await asyncio.wait_for(second.wait(), 5)
            if cancel:
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
                assert requested == [1, 2]
            else:
                result = await pending
                assert requested == [1, 2, 4]
                assert result.partial and "404" in result.diagnostic
                assert [row.raw_payload["numeroItem"] for row in result.data] == [1, 2]
                assert [row.source_record_ref for row in result.data] == [
                    page.record_key for page in result.raw_records[1:3]
                ]
            assert http.active == 0 and http.peak == 2
        finally:
            release.set()
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
