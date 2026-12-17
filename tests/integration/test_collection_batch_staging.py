"""Staging keeps saved work and provenance while avoiding a database round trip per row."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import event, select

from app.config import Settings
from app.connectors.base import (
    ConnectorResult,
    DataAvailability,
    PaginationInfo,
    RawContract,
    RawPayment,
    RawSourceRecord,
)
from app.models import CollectionBatch, CollectionWorkItem, Contract, CrawlRun, SourceRecord
from app.services.ingestion.collection_batches import CollectionCoordinator, row_identity
from app.services.ingestion.continuation import create_continuation, pipeline_request_from_filters
from app.services.ingestion.pipeline import IngestionPipeline, PipelineRequest


async def test_stage_reuses_saved_work_and_hydrates_original_payment_sources(database):
    source = "municipal:imperatriz"
    raw = RawSourceRecord.build(
        source=source,
        endpoint="https://example.com/payments",
        request_parameters={"page": 1},
        raw_payload={"rows": []},
        http_status=200,
        collected_at=datetime.now(UTC),
    )
    async with database.sessions.begin() as session:
        run = CrawlRun(connector=source)
        original = SourceRecord(
            source=source, endpoint=raw.endpoint, response_hash=raw.response_hash
        )
        alternate = SourceRecord(source=source, endpoint=raw.endpoint, response_hash="a" * 64)
        session.add_all([run, original, alternate])
        await session.flush()
        run_id, source_id, alternate_id = run.id, original.id, alternate.id

    async def fence(_session):
        pass

    coordinator = CollectionCoordinator(database.sessions, run_id, fence)
    await coordinator.start({"connector": source}, {"connector": source})
    saved = RawPayment(source=source, external_id="saved")
    explicit = RawPayment(source=source, external_id="explicit", source_record_id=alternate_id)
    await coordinator.stage(
        source,
        ConnectorResult(
            data=[saved, explicit],
            availability=DataAvailability.AVAILABLE,
            raw_records=[raw],
            pagination=PaginationInfo(truncated=True, total_records=505),
        ),
        {raw.record_key: source_id},
    )
    saved_work_id = coordinator.items[row_identity(saved)]

    additions = [RawPayment(source=source, external_id=str(index)) for index in range(503)]
    statements = []

    def record_queries(_conn, _cursor, statement, _parameters, _context, _executemany):
        if "collection_work_items" in statement.lower():
            statements.append(statement)

    event.listen(database.engine.sync_engine, "before_cursor_execute", record_queries)
    try:
        await coordinator.stage(
            source,
            ConnectorResult(
                data=[
                    saved.model_copy(update={"source_record_id": alternate_id}),
                    additions[0],
                    additions[0].model_copy(update={"source_record_id": alternate_id}),
                    *additions[1:],
                ],
                availability=DataAvailability.AVAILABLE,
                raw_records=[raw],
            ),
            {raw.record_key: source_id},
        )
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", record_queries)
    assert len(statements) < 20

    async with database.sessions.begin() as session:
        item = await session.get_one(CollectionWorkItem, saved_work_id)
        # Older snapshots may keep provenance in the work item only.
        item.payload = {
            key: value for key, value in item.payload.items() if key != "source_record_id"
        }
        explicit_item = await session.get_one(
            CollectionWorkItem, coordinator.items[row_identity(explicit)]
        )
        explicit_item.source_record_id = source_id
        batch = await session.get_one(CollectionBatch, coordinator.batch_id)
        assert batch.cursors[source]["resumable"]
        assert batch.cursors[source]["total_records"] == 505

    replay = CollectionCoordinator(database.sessions, run_id, fence)
    replay.batch_id = coordinator.batch_id
    pending = await replay.pending_result(source, RawPayment)
    assert pending is not None
    assert [row.external_id for row in pending.data] == [
        "saved",
        "explicit",
        *(row.external_id for row in additions),
    ]
    assert [row.source_record_id for row in pending.data[:3]] == [
        source_id,
        alternate_id,
        source_id,
    ]
    assert replay.items[row_identity(saved)] == saved_work_id
    async with database.sessions() as session:
        assert (
            await session.scalars(
                select(CollectionWorkItem.position).order_by(CollectionWorkItem.position)
            )
        ).all() == list(range(1, 506))


async def test_pending_window_batches_distinct_pages_in_first_use_order(database):
    # A ordem dos UUIDs é inversa à fila. Uma resposta aparece em duas linhas.
    pages = [
        SourceRecord(
            id=UUID(int=600 - page),
            source="pncp",
            endpoint="https://example.com/contratos",
            request_parameters={"pagina": page},
            response_hash=f"{page:064x}",
            raw_payload={"pagina": page},
        )
        for page in range(504)
    ]
    async with database.sessions.begin() as session:
        run = CrawlRun(connector="pncp")
        session.add_all([run, *pages])

    async def fence(_session):
        pass

    coordinator = CollectionCoordinator(database.sessions, run.id, fence)
    await coordinator.start({"connector": "pncp"}, {"connector": "pncp"})
    rows = [
        RawPayment(source="pncp", external_id=str(index), source_record_id=page.id)
        for index, page in enumerate([pages[0], pages[1], *pages[1:]])
    ]
    await coordinator.stage(
        "pncp", ConnectorResult(data=rows, availability=DataAvailability.AVAILABLE), {}
    )
    exclude = {coordinator.items[row_identity(rows[0])]}
    queries = []

    def capture(_conn, _cursor, statement, params, _context, _many):
        queries.append((" ".join(statement.lower().split()), params))

    replay = CollectionCoordinator(database.sessions, run.id, fence)
    replay.batch_id = coordinator.batch_id
    event.listen(database.engine.sync_engine, "before_cursor_execute", capture)
    try:
        window = await replay.pending_result("pncp", RawPayment, limit=502, exclude=exclude)
        work, *sources = queries
        assert "from collection_work_items" in work[0] and "limit" in work[0]
        assert work[1][-2:] == (502, 0)
        assert len(sources) == 2
        assert all("from source_records" in sql for sql, _ in sources)
        assert sorted(len(params) for _, params in sources) == [1, 500]
        queries.clear()
        selection = await replay.select_records("pncp", RawPayment, limit=2, exclude=exclude)
        assert len(queries) == 1 and "from collection_work_items" in queries[0][0]
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", capture)

    assert window is not None
    assert window.data == rows[1:503]
    assert selection == window.data[:2]
    assert replay.saved_page_ids["pncp"] == [page.id for page in pages[1:502]]
    assert [raw.raw_payload for raw in window.raw_records] == [
        page.raw_payload for page in pages[1:502]
    ]


async def test_contract_pipeline_limits_saved_work_and_keeps_original_page_ids(database):
    page_numbers = [1, 1, 3, 2, 3, 4]
    pages = {
        page: RawSourceRecord.build(
            source="pncp",
            endpoint="https://example.com/contratos",
            request_parameters={"pagina": page},
            raw_payload={"pagina": page},
            http_status=200,
            collected_at=datetime.now(UTC),
        )
        for page in range(1, 5)
    }

    class Connector:
        name = "pncp"
        discoveries = 0

        async def discover_contracts(self, _filters):
            self.discoveries += 1
            return ConnectorResult(
                data=[
                    RawContract(
                        source=self.name,
                        external_id=str(index),
                        source_record_ref=pages[page].record_key,
                    )
                    for index, page in enumerate(page_numbers)
                ],
                availability=DataAvailability.AVAILABLE,
                raw_records=list(pages.values()),
            )

        async def aclose(self):
            pass

    connector = Connector()
    pipeline = IngestionPipeline(
        Settings(_env_file=None, crawl_max_records_per_source=2),
        session_factory=database.sessions,
        connectors={"pncp": connector},
    )
    first = await pipeline.run(
        PipelineRequest(connector="pncp", mode="contracts", contract_details=False)
    )
    assert first.records_created == 2, first.diagnostics
    async with database.sessions() as session:
        original = {
            page.request_parameters["pagina"]: page.id
            for page in await session.scalars(select(SourceRecord))
        }
    assert original.keys() == pages.keys()

    windows = []

    def capture(_conn, _cursor, statement, params, _context, _many):
        sql = " ".join(statement.lower().split())
        # Capture queue reads, excluding the separate per-ID confirmation
        # and response replay queries which also read the payload column.
        if (
            "from collection_work_items" in sql
            and "collection_work_items.payload" in sql
            and "record" in params
            and "pending" in params
        ):
            windows.append((sql, params))

    previous = first
    event.listen(database.engine.sync_engine, "before_cursor_execute", capture)
    try:
        for _ in range(2):
            async with database.sessions.begin() as session:
                child, filters = await create_continuation(session, previous.run_id)
            previous = await pipeline.run(pipeline_request_from_filters(filters), run_id=child.id)
            assert previous.records_created == 2, previous.diagnostics
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", capture)

    # Duas linhas de trabalho e uma de sinalização de que ainda há pendências.
    assert len(windows) == 2
    assert all("limit" in sql and params[-2:] == (3, 0) for sql, params in windows)
    assert connector.discoveries == 1
    async with database.sessions() as session:
        assert set(await session.scalars(select(SourceRecord.id))) == set(original.values())
        contracts = await session.scalars(select(Contract).order_by(Contract.external_id))
        assert [contract.source_record_id for contract in contracts] == [
            original[page] for page in page_numbers
        ]
        assert (await session.get_one(CollectionBatch, child.batch_id)).status == "complete"
