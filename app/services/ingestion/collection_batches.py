"""Durable, fenced snapshots and work queues for bounded collections."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from itertools import batched
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.connectors.base import ConnectorResult, DataAvailability, RawPayment, RawSourceRecord
from app.connectors.continuation import ResponseReplay, request_key
from app.connectors.http import response_validators
from app.database import write_session
from app.models import (
    CollectionBatch,
    CollectionWorkItem,
    CrawlRun,
    CrawlRunStatus,
    SourceRecord,
    SourceResponseValidator,
)

logger = logging.getLogger(__name__)


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str, ensure_ascii=False).encode()
    ).hexdigest()


def retained_response_fingerprint(run_id: UUID, raw: RawSourceRecord) -> str:
    """Identify the exact HTTP observation retained for continuation."""
    return digest([str(run_id), raw.record_key, raw.collected_at.isoformat()])


def stream_key(filters: dict[str, Any]) -> str:
    return digest(
        {
            key: value
            for key, value in filters.items()
            if key
            not in {
                "continuation_batch_id",
                "resume_automatically",
                "retry_of_run_id",
                "parent_run_id",
                "coverage_batch_id",
            }
            and not (key == "force_refresh" and value is False)
        }
    )


def row_identity(raw: Any) -> str:
    return _payload_identity(raw.model_dump(mode="json"))


def _payload_identity(payload: dict[str, Any]) -> str:
    data = dict(payload)
    for name in (
        "observed_at",
        "source_record_ref",
        "source_record_id",
        "source_url",
        "collection_work_id",
        "collection_stage",
    ):
        data.pop(name, None)
    return digest(data)


def _record_from_work_item(item: CollectionWorkItem, model: Any) -> Any:
    raw = model.model_validate(item.payload)
    if isinstance(raw, RawPayment) and raw.source_record_id is None and item.source_record_id:
        raw = raw.model_copy(update={"source_record_id": item.source_record_id})
    return raw


class CollectionCoordinator:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: UUID,
        fence: Callable[[AsyncSession], Awaitable[None]],
    ) -> None:
        self.sessions, self.run_id, self.fence = sessions, run_id, fence
        self.batch_id: UUID | None = None
        self.replays: dict[str, ResponseReplay] = {}
        self.items: dict[str, UUID] = {}
        self.retry_items: set[UUID] = set()
        self.saved_page_ids: dict[str, list[UUID]] = {}
        self._paged_sources: set[str] = set()
        self.current_item_id: UUID | None = None

    async def start(
        self, original: dict[str, Any], fixed: dict[str, Any], batch_id: UUID | None = None
    ) -> dict[str, Any]:
        async with write_session(self.sessions) as session:
            await self.fence(session)
            run = await session.get_one(CrawlRun, self.run_id)
            batch = (
                await session.get(CollectionBatch, batch_id, with_for_update=True)
                if batch_id
                else None
            )
            if batch_id and batch is None:
                raise ValueError("lote de coleta não encontrado")
            if (
                batch is not None
                and original.get("resume_automatically")
                and (
                    batch.status != "limited"
                    or batch.filters.get("resume_automatically") is not True
                )
            ):
                raise ValueError("o lote não permite continuação automática")
            if batch is None:
                batch = CollectionBatch(stream_key=stream_key(original), filters=fixed, cursors={})
                session.add(batch)
                await session.flush()
            batch.last_run_id = self.run_id
            batch.status = "running"
            run.batch_id = batch.id
            run.status = CrawlRunStatus.RUNNING
            run.started_at = run.started_at or datetime.now(UTC)
            run.heartbeat_at = datetime.now(UTC)
            self.batch_id = batch.id
            from app.services.ingestion.scheduled_collections import bind_sync_batch

            await bind_sync_batch(session, original, batch)
            if batch.filters.get("start_date") and batch.filters.get("end_date"):
                context = original.get("sync_context") or {}
                run.cursor = {
                    **(run.cursor or {}),
                    "collection": {
                        "strategy": context.get(
                            "strategy",
                            "manual_complete"
                            if original.get("force_refresh")
                            else "manual_versions",
                        ),
                        "phase": context.get("phase"),
                        "start_date": batch.filters["start_date"],
                        "end_date": batch.filters["end_date"],
                    },
                }
            return dict(batch.filters)

    async def attach(self, connector: Any, *, force_refresh: bool = False) -> None:
        transport = getattr(connector, "_http", None)
        if transport is None or not hasattr(transport, "request_json"):
            return
        source = connector.name
        from app.services.ingestion.verified_versions import adapter_key

        client_headers = getattr(getattr(transport, "_client", None), "headers", {})
        validator_base = digest(
            [
                "http-validator-v1",
                adapter_key(connector),
                client_headers.get("User-Agent"),
                client_headers.get("Accept"),
            ]
        )

        async def checkpoint() -> None:
            async with write_session(self.sessions) as session:
                await self.fence(session)
                run = await session.get_one(CrawlRun, self.run_id)
                run.heartbeat_at = datetime.now(UTC)

        transport.checkpoint = checkpoint
        async with self.sessions() as session:
            rows = list(
                (
                    await session.scalars(
                        select(CollectionWorkItem).where(
                            CollectionWorkItem.batch_id == self.batch_id,
                            CollectionWorkItem.source == source,
                            CollectionWorkItem.kind == "response",
                        )
                    )
                ).all()
            )
            records = [RawSourceRecord.model_validate(row.payload) for row in rows]

        async def save(raw: RawSourceRecord) -> None:
            snapshot_started = time.perf_counter()
            async with write_session(self.sessions) as session:
                await self.fence(session)
                run = await session.get_one(CrawlRun, self.run_id)
                now = datetime.now(UTC)
                run.heartbeat_at = now
                # Telemetry is owned by CrawlProgressRecorder. A response from
                # another concurrent operation must not reset its stage.
                fingerprint = retained_response_fingerprint(self.run_id, raw)
                record = await session.scalar(
                    select(SourceRecord).where(SourceRecord.fingerprint == fingerprint)
                )
                if record is None:
                    record = SourceRecord(
                        crawl_run_id=self.run_id,
                        source=raw.source,
                        endpoint=raw.endpoint,
                        request_parameters=raw.request_parameters,
                        response_hash=raw.response_hash,
                        raw_payload=raw.raw_payload,
                        http_status=raw.http_status,
                        availability=DataAvailability.AVAILABLE,
                        collected_at=raw.collected_at,
                        fingerprint=fingerprint,
                    )
                    session.add(record)
                    await session.flush()
                identity = request_key(raw.endpoint, raw.request_parameters)
                work = await session.scalar(
                    select(CollectionWorkItem).where(
                        CollectionWorkItem.batch_id == self.batch_id,
                        CollectionWorkItem.source == source,
                        CollectionWorkItem.kind == "response",
                        CollectionWorkItem.identity == identity,
                    )
                )
                if work is None:
                    work = CollectionWorkItem(
                        batch_id=self.batch_id,
                        source=source,
                        kind="response",
                        identity=identity,
                        payload={},
                    )
                    session.add(work)
                work.payload = raw.model_dump(mode="json")
                work.source_record_id = record.id
                if source in {"pncp", "compras_gov"}:
                    validator_key = digest([validator_base, identity])
                    validator = await session.scalar(
                        select(SourceResponseValidator).where(
                            SourceResponseValidator.validator_key == validator_key
                        )
                    )
                    etag, modified = (
                        raw.response_headers.get("etag"),
                        raw.response_headers.get("last-modified"),
                    )
                    if etag or modified:
                        if validator is None:
                            validator = SourceResponseValidator(
                                validator_key=validator_key, source=source
                            )
                            session.add(validator)
                        if (
                            validator.validated_at is None
                            or raw.collected_at >= validator.validated_at
                        ):
                            validator.source_record_id = record.id
                            validator.etag, validator.last_modified = etag, modified
                            validator.validated_at = raw.collected_at
                    elif validator is not None and raw.collected_at >= validator.validated_at:
                        await session.delete(validator)
            logger.info(
                "crawl_snapshot_timing",
                extra={
                    "context": {
                        "source": source,
                        "crawl_run_id": str(self.run_id),
                        "page": raw.request_parameters.get(
                            "pagina", raw.request_parameters.get("page")
                        ),
                        "snapshot_seconds": round(time.perf_counter() - snapshot_started, 6),
                    }
                },
            )

        async def invalidate() -> None:
            async with write_session(self.sessions) as session:
                await self.fence(session)
                await session.execute(
                    delete(CollectionWorkItem).where(
                        CollectionWorkItem.batch_id == self.batch_id,
                        CollectionWorkItem.source == source,
                        CollectionWorkItem.kind == "response",
                    )
                )
                batch = await session.get_one(CollectionBatch, self.batch_id)
                batch.cursors = {
                    **batch.cursors,
                    source: {"resumable": True, "discovery_complete": False},
                }

        async def invalidate_partition(operation: str) -> None:
            async with write_session(self.sessions) as session:
                await self.fence(session)
                responses = (
                    await session.scalars(
                        select(CollectionWorkItem).where(
                            CollectionWorkItem.batch_id == self.batch_id,
                            CollectionWorkItem.source == source,
                            CollectionWorkItem.kind == "response",
                        )
                    )
                ).all()
                refs: set[str] = set()
                source_ids: set[UUID] = set()
                for work in responses:
                    raw = RawSourceRecord.model_validate(work.payload)
                    if (
                        request_key(raw.endpoint, raw.request_parameters, operation=True)
                        == operation
                    ):
                        refs.add(raw.record_key)
                        if work.source_record_id:
                            source_ids.add(work.source_record_id)
                        await session.delete(work)
                rows = (
                    await session.scalars(
                        select(CollectionWorkItem).where(
                            CollectionWorkItem.batch_id == self.batch_id,
                            CollectionWorkItem.source == source,
                            CollectionWorkItem.kind == "record",
                        )
                    )
                ).all()
                for work in rows:
                    if (
                        work.source_record_id in source_ids
                        or work.payload.get("source_record_ref") in refs
                    ):
                        await session.delete(work)
                batch = await session.get_one(CollectionBatch, self.batch_id)
                batch.cursors = {
                    **batch.cursors,
                    source: {
                        **batch.cursors.get(source, {}),
                        "resumable": True,
                        "discovery_complete": False,
                    },
                }

        async def conditional_lookup(url: str, params: dict[str, Any]) -> Any:
            if force_refresh or source not in {"pncp", "compras_gov"}:
                return None
            key = digest([validator_base, request_key(url, params)])
            async with self.sessions() as session:
                validator = await session.scalar(
                    select(SourceResponseValidator).where(
                        SourceResponseValidator.validator_key == key
                    )
                )
                if validator is None:
                    return None
                stored = (
                    await session.get(SourceRecord, validator.source_record_id)
                    if validator and validator.source_record_id
                    else None
                )
                if (
                    stored is None
                    or stored.raw_payload is None
                    or not 200 <= (stored.http_status or 0) < 300
                ):
                    return None
                headers = (
                    {"If-None-Match": validator.etag}
                    if validator.etag
                    else {"If-Modified-Since": validator.last_modified}
                    if validator.last_modified
                    else {}
                )
                if not headers:
                    return None
                raw = RawSourceRecord(
                    source=stored.source,
                    endpoint=stored.endpoint,
                    request_parameters=stored.request_parameters,
                    raw_payload=stored.raw_payload,
                    response_hash=stored.response_hash,
                    http_status=stored.http_status,
                    collected_at=stored.collected_at,
                )
                return raw, headers, stored.id

        async def on_revalidated(raw: RawSourceRecord, response: Any, source_id: UUID) -> None:
            identity = request_key(raw.endpoint, raw.request_parameters)
            async with write_session(self.sessions) as session:
                await self.fence(session)
                if await session.get(SourceRecord, source_id) is None:
                    raise ValueError("evidência da resposta HTTP 304 foi removida")
                validator = await session.scalar(
                    select(SourceResponseValidator).where(
                        SourceResponseValidator.validator_key == digest([validator_base, identity])
                    )
                )
                if (
                    validator is not None
                    and validator.source_record_id == source_id
                    and response.collected_at >= validator.validated_at
                ):
                    headers = response_validators(
                        {
                            **({"etag": validator.etag} if validator.etag else {}),
                            **(
                                {"last-modified": validator.last_modified}
                                if validator.last_modified
                                else {}
                            ),
                            **dict(response.headers),
                        }
                    )
                    if headers:
                        validator.etag = headers.get("etag")
                        validator.last_modified = headers.get("last-modified")
                        validator.validated_at = response.collected_at
                    else:
                        await session.delete(validator)
                work = await session.scalar(
                    select(CollectionWorkItem).where(
                        CollectionWorkItem.batch_id == self.batch_id,
                        CollectionWorkItem.source == source,
                        CollectionWorkItem.kind == "response",
                        CollectionWorkItem.identity == identity,
                    )
                )
                if work is None:
                    work = CollectionWorkItem(
                        batch_id=self.batch_id,
                        source=source,
                        kind="response",
                        identity=identity,
                        payload={},
                    )
                    session.add(work)
                work.payload, work.source_record_id = raw.model_dump(mode="json"), source_id
                session.add(
                    CollectionWorkItem(
                        batch_id=self.batch_id,
                        source=source,
                        kind="validation",
                        status="succeeded",
                        identity=digest([identity, response.collected_at.isoformat()]),
                        source_record_id=source_id,
                        payload={
                            "http_status": 304,
                            "crawl_run_id": str(self.run_id),
                            "validated_at": response.collected_at.isoformat(),
                            "source_record_id": str(source_id),
                            "request_key": identity,
                        },
                    )
                )

        self.replays[source] = ResponseReplay(
            transport,
            records,
            save,
            invalidate,
            source=source,
            invalidate_partition=invalidate_partition,
            conditional_lookup=conditional_lookup,
            on_revalidated=on_revalidated,
        )

    async def pending_result(
        self,
        source: str,
        model: Any,
        *,
        limit: int = 0,
        exclude: set[UUID] | None = None,
        include_raw_records: bool = True,
    ) -> ConnectorResult[Any] | None:
        if include_raw_records:
            self.saved_page_ids[source] = []
        async with self.sessions() as session:
            query = (
                select(CollectionWorkItem)
                .where(
                    CollectionWorkItem.batch_id == self.batch_id,
                    CollectionWorkItem.source == source,
                    CollectionWorkItem.kind == "record",
                    CollectionWorkItem.status.in_(["pending", "details_pending"]),
                )
                .order_by(
                    CollectionWorkItem.status.desc(),
                    CollectionWorkItem.position,
                    CollectionWorkItem.id,
                )
            )
            if limit:
                query = query.limit(limit)
            if exclude:
                query = query.where(CollectionWorkItem.id.not_in(exclude))
            work = list((await session.scalars(query)).all())
            if not work:
                batch = await session.get_one(CollectionBatch, self.batch_id)
                if batch.cursors.get(source, {}).get("discovery_complete"):
                    return ConnectorResult(data=[], availability=DataAvailability.EMPTY)
                return None
            records = []
            data = []
            stored_by_id: dict[UUID, SourceRecord] = {}
            if include_raw_records:
                page_ids = dict.fromkeys(
                    item.source_record_id for item in work if item.source_record_id
                )
                for group in batched(page_ids, 500):
                    pages = await session.scalars(
                        select(SourceRecord).where(SourceRecord.id.in_(group))
                    )
                    stored_by_id.update((page.id, page) for page in pages)
            for item in work:
                raw = _record_from_work_item(item, model)
                data.append(raw)
                self.items[row_identity(raw)] = item.id
                if item.status == "pending" and item.attempts > 0:
                    self.retry_items.add(item.id)
                stored = (
                    stored_by_id.pop(item.source_record_id, None) if item.source_record_id else None
                )
                if stored is not None:
                    self.saved_page_ids[source].append(stored.id)
                    records.append(
                        RawSourceRecord(
                            source=stored.source,
                            endpoint=stored.endpoint,
                            request_parameters=stored.request_parameters,
                            response_hash=stored.response_hash,
                            raw_payload=stored.raw_payload,
                            http_status=stored.http_status or 200,
                            collected_at=stored.collected_at,
                        )
                    )
            return ConnectorResult(
                data=data, availability=DataAvailability.AVAILABLE, raw_records=records
            )

    async def stage(
        self,
        source: str,
        result: ConnectorResult[Any],
        mapping: dict[str, UUID],
        *,
        from_saved: bool = False,
    ) -> None:
        # Replaying a saved snapshot cannot establish new coverage. A fresh
        # response, even without pagination, must replace the prior failure.
        if from_saved:
            return
        default_source_id = next(iter(mapping.values())) if len(mapping) == 1 else None
        default_ref = result.raw_records[0].record_key if len(result.raw_records) == 1 else None
        prepared: dict[str, tuple[dict[str, Any], UUID | None]] = {}
        for raw in result.data:
            payload = raw.model_dump(mode="json")
            identity = _payload_identity(payload)
            if identity in prepared:
                continue
            source_id = getattr(raw, "source_record_id", None) or (
                mapping.get(raw.source_record_ref) if raw.source_record_ref else None
            )
            if not payload.get("source_record_ref") and default_ref is not None:
                payload["source_record_ref"] = default_ref
            prepared[identity] = (
                payload,
                source_id if source_id is not None else default_source_id,
            )

        item_ids: dict[str, UUID] = {}
        async with write_session(self.sessions) as session:
            await self.fence(session)
            batch = await session.get_one(CollectionBatch, self.batch_id)
            pagination = result.pagination
            continuation = pagination.continuation if pagination else None
            supported = not continuation or continuation.get("supported") is not False
            resumable = bool(
                pagination
                and pagination.truncated
                and supported
                and result.http_error_status is None
            )
            # Supplemental rows in this run cannot close a paged discovery.
            # A fresh attempt must, however, replace an older error.
            if pagination or source not in self._paged_sources or not result.is_complete:
                batch.cursors = {
                    **batch.cursors,
                    source: {
                        "discovery_complete": result.is_complete,
                        "has_records": bool(
                            result.data or batch.cursors.get(source, {}).get("has_records")
                        ),
                        "total_records": pagination.total_records if pagination else None,
                        "resumable": resumable,
                        "failed": not result.is_complete and not resumable and supported,
                        "continuation": continuation,
                    },
                }
            # Keep the lookup below SQLite's bind limit, without fetching saved payloads.
            for identities in batched(prepared, 500):
                existing = await session.execute(
                    select(CollectionWorkItem.identity, CollectionWorkItem.id).where(
                        CollectionWorkItem.batch_id == batch.id,
                        CollectionWorkItem.source == source,
                        CollectionWorkItem.kind == "record",
                        CollectionWorkItem.identity.in_(identities),
                    )
                )
                item_ids.update((identity, identifier) for identity, identifier in existing)
            missing = [identity for identity in prepared if identity not in item_ids]
            if missing:
                position = int(
                    await session.scalar(
                        select(func.max(CollectionWorkItem.position)).where(
                            CollectionWorkItem.batch_id == batch.id,
                            CollectionWorkItem.source == source,
                        )
                    )
                    or 0
                )
                items = [
                    CollectionWorkItem(
                        batch_id=batch.id,
                        source=source,
                        kind="record",
                        identity=identity,
                        payload=prepared[identity][0],
                        source_record_id=prepared[identity][1],
                        position=position + offset,
                    )
                    for offset, identity in enumerate(missing, start=1)
                ]
                session.add_all(items)
                await session.flush()
                item_ids.update((item.identity, item.id) for item in items)
        if pagination:
            self._paged_sources.add(source)
        self.items.update((identity, item_ids[identity]) for identity in prepared)

    async def discovery_complete(self, source: str) -> bool:
        async with self.sessions() as session:
            batch = await session.get_one(CollectionBatch, self.batch_id)
            return bool(batch.cursors.get(source, {}).get("discovery_complete"))

    async def discovery_total(self, source: str) -> int | None:
        async with self.sessions() as session:
            batch = await session.get_one(CollectionBatch, self.batch_id)
            return batch.cursors.get(source, {}).get("total_records")

    async def has_pending(self, source: str, *, exclude: set[UUID]) -> bool:
        async with self.sessions() as session:
            return (
                await session.scalar(
                    select(CollectionWorkItem.id)
                    .where(
                        CollectionWorkItem.batch_id == self.batch_id,
                        CollectionWorkItem.source == source,
                        CollectionWorkItem.kind == "record",
                        CollectionWorkItem.status.in_(["pending", "details_pending"]),
                        CollectionWorkItem.id.not_in(exclude),
                    )
                    .limit(1)
                )
                is not None
            )

    async def select_records(
        self, source: str, model: Any, *, limit: int = 0, exclude: set[UUID] | None = None
    ) -> list[Any]:
        result = await self.pending_result(
            source, model, limit=limit, exclude=exclude, include_raw_records=False
        )
        return result.data if result is not None else []

    async def confirm(
        self,
        session: AsyncSession,
        raw: Any,
        *,
        details_pending: bool = False,
        details_failed: bool = False,
        outside_scope: bool = False,
        work_id: UUID | None = None,
    ) -> None:
        identifier = work_id or self.current_item_id or self.items.get(row_identity(raw))
        if identifier is None:
            # Detail endpoints can enrich the discovery payload; match its official ID.
            for item_id in self.items.values():
                item = await session.get(CollectionWorkItem, item_id)
                if (
                    item is not None
                    and item.source == raw.source
                    and item.payload.get("external_id") == raw.external_id
                ):
                    identifier = item.id
                    break
        if identifier is not None:
            item = await session.get_one(CollectionWorkItem, identifier)
            item.status = (
                "failed"
                if details_failed
                else "staged"
                if getattr(raw, "collection_stage", False)
                else "details_pending"
                if details_pending
                else "outside_scope"
                if outside_scope
                else "succeeded"
            )
            item.attempts += 1

    async def failed_record(self, work_id: UUID | None = None) -> None:
        identifier = work_id or self.current_item_id
        if identifier is None:
            return
        async with write_session(self.sessions) as session:
            await self.fence(session)
            item = await session.get_one(CollectionWorkItem, identifier)
            item.status = "failed"
            item.attempts += 1

    async def failed_source(self, source: str) -> None:
        async with write_session(self.sessions) as session:
            await self.fence(session)
            batch = await session.get_one(CollectionBatch, self.batch_id)
            entry = {
                **batch.cursors.get(source, {}),
                "failed": True,
                "resumable": False,
                "discovery_complete": False,
            }
            batch.cursors = {**batch.cursors, source: entry}

    async def payment_slice(self, source: str, records: list[Any], limit: int) -> list[Any]:
        """New rows consume the budget; complete a staged commitment atomically."""
        from sqlalchemy import update

        selected = records[:limit] if limit else list(records)
        remainder = records[len(selected) :]
        cut_groups = {
            row.commitment_external_id
            for row in remainder
            if row.status == "detalhe_empenho" and row.commitment_external_id
        }
        ready_groups = {
            row.commitment_external_id
            for row in selected
            if row.status == "detalhe_empenho"
            and row.commitment_external_id
            and row.commitment_external_id not in cut_groups
        }
        prepared = []
        staging = []
        for raw in selected:
            work_id = self.items[row_identity(raw)]
            if raw.status == "detalhe_empenho" and raw.commitment_external_id in cut_groups:
                staging.append(work_id)
                continue
            prepared.append(raw.model_copy(update={"collection_work_id": str(work_id)}))
        if staging:
            # Never publish even an inactive row under an existing payment identity.
            # The original payload stays in the queue until the last installment.
            async with write_session(self.sessions) as session:
                await self.fence(session)
                for ids in batched(staging, 500):
                    await session.execute(
                        update(CollectionWorkItem)
                        .where(
                            CollectionWorkItem.batch_id == self.batch_id,
                            CollectionWorkItem.source == source,
                            CollectionWorkItem.id.in_(ids),
                        )
                        .values(status="staged", attempts=CollectionWorkItem.attempts + 1)
                    )
        if ready_groups:
            async with self.sessions() as session:
                rows = (
                    await session.scalars(
                        select(CollectionWorkItem).where(
                            CollectionWorkItem.batch_id == self.batch_id,
                            CollectionWorkItem.source == source,
                            CollectionWorkItem.kind == "record",
                            CollectionWorkItem.status == "staged",
                        )
                    )
                ).all()
                for item in rows:
                    if item.payload.get("commitment_external_id") in ready_groups:
                        raw = _record_from_work_item(item, RawPayment)
                        prepared.append(raw.model_copy(update={"collection_work_id": str(item.id)}))
        return prepared

    async def finish(self, status: CrawlRunStatus) -> None:
        async with write_session(self.sessions) as session:
            await self.fence(session)
            await self.finish_in_session(session, status)

    async def finish_in_session(self, session: AsyncSession, status: CrawlRunStatus) -> None:
        batch = await session.get_one(CollectionBatch, self.batch_id)
        remaining = await session.scalar(
            select(CollectionWorkItem.id)
            .where(
                CollectionWorkItem.batch_id == batch.id,
                CollectionWorkItem.kind == "record",
                CollectionWorkItem.status.in_(["pending", "details_pending"]),
            )
            .limit(1)
        )
        cursors = dict(batch.cursors)
        for source, replay in self.replays.items():
            entry = dict(cursors.get(source, {}))
            entry["resumable"] = bool(entry.get("resumable") or replay.invalidated)
            if replay.invalidated:
                entry["discovery_complete"] = False
            cursors[source] = entry
        batch.cursors = cursors
        limited = bool(remaining or any(item.get("resumable") for item in cursors.values()))
        failed = await session.scalar(
            select(CollectionWorkItem.id)
            .where(
                CollectionWorkItem.batch_id == batch.id,
                CollectionWorkItem.kind == "record",
                CollectionWorkItem.status.in_(["failed"] if limited else ["failed", "staged"]),
            )
            .limit(1)
        )
        batch.status = (
            "suspended"
            if status is CrawlRunStatus.CANCELLED
            else "failed"
            if status is CrawlRunStatus.FAILED
            else "failed"
            if failed
            or (
                batch.filters.get("mode") != "payment_import"
                and any(item.get("failed") for item in cursors.values())
            )
            else "limited"
            if limited
            else "complete"
        )


async def limited_snapshot(
    sessions: async_sessionmaker[AsyncSession], filters: dict[str, Any]
) -> CollectionBatch | None:
    """Retain the last run as a generation token for scheduler admission."""
    async with sessions() as session:
        return await session.scalar(
            select(CollectionBatch)
            .where(
                CollectionBatch.stream_key == stream_key(filters),
                CollectionBatch.status == "limited",
                CollectionBatch.filters["resume_automatically"].as_boolean().is_(True),
            )
            .order_by(CollectionBatch.created_at)
            .limit(1)
        )


async def latest_limited_batch(
    sessions: async_sessionmaker[AsyncSession], filters: dict[str, Any]
) -> UUID | None:
    batch = await limited_snapshot(sessions, filters)
    return batch.id if batch is not None else None
