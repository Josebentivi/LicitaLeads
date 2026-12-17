"""Payment ingestion with explicit matching and provenance."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import String, cast, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import load_only

from app.config import Settings, get_settings
from app.connectors.base import ConnectorResult, DataAvailability, RawPayment, RawSourceRecord
from app.connectors.federal_payment_identity import (
    creditor_list_code,
    federal_payment_identity,
    siafi_payment_document,
)
from app.connectors.transparencia import TransparenciaPaymentsConnector
from app.database import async_session_factory
from app.models import (
    CollectionBatch,
    Company,
    Contract,
    CrawlRun,
    CrawlRunStatus,
    FieldObservation,
    FieldValueStatus,
    JobLease,
    Payment,
    Procurement,
    SourceRecord,
)
from app.models import DataAvailability as StoredAvailability
from app.repositories.crawls import JobLeaseRepository
from app.services.identifiers import is_valid_cnpj, normalize_cnpj, normalize_company_name
from app.services.ingestion.collection_batches import (
    CollectionCoordinator,
    latest_limited_batch,
    row_identity,
)
from app.services.ingestion.field_updates import AuditTracker, install_audit
from app.services.ingestion.pipeline import stable_fingerprint


@dataclass(slots=True)
class PaymentIngestionSummary:
    availability: DataAvailability = DataAvailability.EMPTY
    payments_created: int = 0
    payments_updated: int = 0
    payments_changed: int = 0
    payments_unchanged: int = 0
    payments_stale_ignored: int = 0
    payments_conflicted: int = 0
    payments_linked: int = 0
    payments_unlinked: int = 0
    diagnostic: str | None = None
    crawl_run_id: UUID | None = None
    can_continue: bool = False
    status: CrawlRunStatus | None = None
    batch_status: str | None = None


@dataclass(frozen=True, slots=True)
class _PaymentLease:
    name: str
    owner: str
    generation: int


class PaymentIngestionService:
    def __init__(
        self,
        settings: Settings | None = None,
        *,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        connector: TransparenciaPaymentsConnector | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.session_factory = session_factory or async_session_factory
        self.connector = connector or TransparenciaPaymentsConnector(self.settings)
        self._collection_run: ContextVar[UUID | None] = ContextVar(
            "payment_collection_run", default=None
        )
        self._coordinator: ContextVar[CollectionCoordinator | None] = ContextVar(
            "payment_coordinator", default=None
        )
        self._lease_context: ContextVar[_PaymentLease | None] = ContextVar(
            "payment_ingestion_lease", default=None
        )

    @asynccontextmanager
    async def ingestion_lease(self) -> AsyncIterator[None]:
        """Keep imports and federal ingestion mutually exclusive with maintenance."""
        if self._lease_context.get() is not None:
            yield
            return
        owner = f"payments:{uuid4()}"
        name = owner
        now = datetime.now(UTC)
        async with self.session_factory() as session, session.begin():
            repository = JobLeaseRepository(session)
            if not await repository.acquire(
                name=name, owner_id=owner, now=now, expires_at=now + timedelta(hours=2)
            ):
                raise RuntimeError("ingestão de pagamentos bloqueada por manutenção")
            generation = int(
                await session.scalar(select(JobLease.version).where(JobLease.name == name)) or 1
            )
        lease = _PaymentLease(name, owner, generation)
        token = self._lease_context.set(lease)
        worker = asyncio.current_task()

        async def renew() -> None:
            try:
                while True:
                    await asyncio.sleep(60)
                    moment = datetime.now(UTC)
                    async with self.session_factory() as session, session.begin():
                        renewed = await JobLeaseRepository(session).renew(
                            name=name,
                            owner_id=owner,
                            generation=generation,
                            now=moment,
                            expires_at=moment + timedelta(hours=2),
                        )
                    if not renewed:
                        if worker is not None:
                            worker.cancel()
                        return
            except Exception:
                if worker is not None:
                    worker.cancel()
                raise

        heartbeat = asyncio.create_task(renew(), name=f"payment-heartbeat:{owner}")
        try:
            yield
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await heartbeat
            try:
                async with self.session_factory() as session, session.begin():
                    await JobLeaseRepository(session).release(
                        name=name, owner_id=owner, generation=generation
                    )
            finally:
                self._lease_context.reset(token)

    async def assert_ingestion_fence(self, session: AsyncSession) -> None:
        lease = self._lease_context.get()
        if lease is not None and not await JobLeaseRepository(session).fence(
            name=lease.name,
            owner_id=lease.owner,
            generation=lease.generation,
            now=datetime.now(UTC),
        ):
            raise asyncio.CancelledError("lease de pagamentos perdida")

    async def run(
        self,
        *,
        company_cnpj: str,
        year: int,
        phase: str | None = None,
        resume_automatically: bool = False,
        parent_run_id: UUID | None = None,
        coverage_batch_id: UUID | None = None,
    ) -> PaymentIngestionSummary:
        filters = {
            "connector": "payments:transparencia",
            "mode": "payments",
            "source": self.connector.name,
            "company_cnpj": company_cnpj,
            "year": year,
            "phase": phase,
        }
        if parent_run_id is not None:
            filters["parent_run_id"] = str(parent_run_id)
        if coverage_batch_id is not None:
            filters["coverage_batch_id"] = str(coverage_batch_id)

        async def fetch() -> ConnectorResult[list[RawPayment]]:
            return await self.connector.discover_payments(
                company_cnpj=company_cnpj, year=year, phase=phase
            )

        return await self.collect_result(filters, fetch, resume_automatically=resume_automatically)

    async def continue_collection(
        self, run_id: UUID, filters: dict[str, Any]
    ) -> PaymentIngestionSummary:
        async def fetch() -> ConnectorResult[list[RawPayment]]:
            if filters.get("mode") == "payment_import":
                raise ValueError("Arquivo sem linhas pendentes para continuar")
            return await self.connector.discover_payments(
                company_cnpj=filters["company_cnpj"],
                year=int(filters["year"]),
                phase=filters.get("phase"),
            )

        return await self.collect_result(filters, fetch, run_id=run_id)

    async def _collection_checkpoint(self, session: AsyncSession) -> None:
        await self.assert_ingestion_fence(session)
        run_id = self._collection_run.get()
        if run_id:
            run = await session.get(CrawlRun, run_id)
            if (
                run is None
                or run.cancel_requested
                or run.status not in {CrawlRunStatus.PENDING, CrawlRunStatus.RUNNING}
            ):
                raise asyncio.CancelledError("coleta de pagamentos encerrada")

    async def collect_result(
        self,
        filters: dict[str, Any],
        fetch: Callable[[], Awaitable[ConnectorResult[list[RawPayment]]]],
        *,
        run_id: UUID | None = None,
        resume_automatically: bool = False,
    ) -> PaymentIngestionSummary:
        filters = {**filters, "resume_automatically": resume_automatically}
        async with self.ingestion_lease():
            lease = self._lease_context.get()
            assert lease is not None
            batch_id = (
                UUID(str(filters["continuation_batch_id"]))
                if filters.get("continuation_batch_id")
                else None
            )
            if batch_id is None and resume_automatically:
                batch_id = await latest_limited_batch(self.session_factory, filters)
            async with self.session_factory() as session, session.begin():
                await self.assert_ingestion_fence(session)
                run = await session.get(CrawlRun, run_id) if run_id else None
                if run is None:
                    run = CrawlRun(
                        connector=filters["connector"],
                        status=CrawlRunStatus.RUNNING,
                        filters={**filters, "lease_name": lease.name},
                        counting_version=2,
                        records_changed=0,
                        records_unchanged=0,
                        records_stale_ignored=0,
                        records_conflicted=0,
                        batch_id=batch_id,
                        started_at=datetime.now(UTC),
                        heartbeat_at=datetime.now(UTC),
                    )
                    session.add(run)
                    await session.flush()
                else:
                    run.filters = {**filters, "lease_name": lease.name}
                    run.status = CrawlRunStatus.RUNNING
                    run.started_at = datetime.now(UTC)
                run_id = run.id
            token = self._collection_run.set(run_id)
            coordinator = CollectionCoordinator(
                self.session_factory, run_id, self._collection_checkpoint
            )
            coordinator_token = self._coordinator.set(coordinator)
            summary = PaymentIngestionSummary(crawl_run_id=run_id)
            status = CrawlRunStatus.COMPLETED
            try:
                await coordinator.start(filters, filters, batch_id)
                if filters.get("mode") != "payment_import":
                    await coordinator.attach(self.connector)
                source = filters["source"]
                result = await coordinator.pending_result(source, RawPayment)
                if result is not None and batch_id and filters.get("mode") == "payments":
                    # The saved prefix can contain pending rows AND a failed next page.
                    # On explicit retry, replay cached pages and retry the missing response.
                    async with self.session_factory() as session:
                        batch = await session.get_one(CollectionBatch, batch_id)
                        if batch.cursors.get(source, {}).get("failed"):
                            result = None
                if result is None:
                    result = await fetch()
                    async with self.session_factory() as session, session.begin():
                        await self._collection_checkpoint(session)
                        ids = []
                        for raw in result.raw_records:
                            record = await self._source_record(
                                session,
                                raw,
                                result.availability,
                                result.diagnostic,
                                collection_complete=result.is_complete,
                                pagination_metadata=result.pagination.model_dump()
                                if result.pagination
                                else None,
                            )
                            ids.append(record.id)
                    attached = self._attach_source_records(result.data, result.raw_records, ids)
                    result = result.model_copy(update={"data": attached})
                    await coordinator.stage(
                        source,
                        result,
                        {
                            raw.record_key: value
                            for raw, value in zip(result.raw_records, ids, strict=True)
                        },
                    )
                records = await coordinator.select_records(source, RawPayment)
                limit = self.settings.crawl_max_records_per_source
                selected = await coordinator.payment_slice(source, records, limit)
                summary = await self.persist_raw_payments(
                    selected, checkpoint=self._collection_checkpoint
                )
                summary.crawl_run_id = run_id
                summary.availability = result.availability
                summary.diagnostic = result.diagnostic
                if limit and len(records) > limit:
                    summary.can_continue = True
                    summary.diagnostic = (
                        summary.diagnostic + "; " if summary.diagnostic else ""
                    ) + f"limite atingido: {len(records) - limit} registro(s) pendentes"
                if not result.is_complete or summary.can_continue:
                    status = CrawlRunStatus.PARTIAL
                if result.availability not in {DataAvailability.AVAILABLE, DataAvailability.EMPTY}:
                    status = CrawlRunStatus.FAILED
            except asyncio.CancelledError:
                status = CrawlRunStatus.CANCELLED
                summary.diagnostic = "coleta de pagamentos cancelada"
                raise
            except Exception as exc:
                status = CrawlRunStatus.FAILED
                summary.availability = DataAvailability.TEMPORARY_ERROR
                summary.diagnostic = str(exc)
                raise
            finally:
                try:
                    async with self.session_factory() as session, session.begin():
                        await self.assert_ingestion_fence(session)
                        run = await session.get_one(CrawlRun, run_id)
                        if run.status in {CrawlRunStatus.PENDING, CrawlRunStatus.RUNNING}:
                            # Counts are committed with each domain batch, including on failure.
                            summary.payments_created = run.records_created or 0
                            summary.payments_updated = run.records_updated or 0
                            summary.payments_changed = run.records_changed or 0
                            summary.payments_unchanged = run.records_unchanged or 0
                            summary.payments_stale_ignored = run.records_stale_ignored or 0
                            summary.payments_conflicted = run.records_conflicted or 0
                            # A rejected automatic admission never owned the earlier batch.
                            if coordinator.batch_id is not None:
                                await coordinator.finish_in_session(session, status)
                                batch = await session.get_one(CollectionBatch, coordinator.batch_id)
                                summary.batch_status = batch.status
                                summary.can_continue = batch.status in {
                                    "limited",
                                    "failed",
                                    "suspended",
                                }
                                if (
                                    batch.status in {"limited", "failed"}
                                    and status is CrawlRunStatus.COMPLETED
                                ):
                                    status = CrawlRunStatus.PARTIAL
                                    summary.diagnostic = summary.diagnostic or (
                                        "O lote ainda contém páginas ou registros pendentes."
                                    )
                            run.status, run.finished_at = status, datetime.now(UTC)
                            run.records_created, run.records_updated = (
                                summary.payments_created,
                                summary.payments_updated,
                            )
                            run.records_found = summary.payments_created + summary.payments_updated
                            run.records_changed, run.records_unchanged = (
                                summary.payments_changed,
                                summary.payments_unchanged,
                            )
                            run.records_stale_ignored, run.records_conflicted = (
                                summary.payments_stale_ignored,
                                summary.payments_conflicted,
                            )
                            run.diagnostic = summary.diagnostic
                        summary.status = run.status
                finally:
                    self._collection_run.reset(token)
                    self._coordinator.reset(coordinator_token)
            return summary

    @staticmethod
    def _attach_source_records(
        payments: list[RawPayment],
        raw_records: list[RawSourceRecord],
        source_ids: list[UUID],
    ) -> list[RawPayment]:
        """Resolve each payment to the response that actually contains its row."""

        mapping = {
            raw.record_key: source_id
            for raw, source_id in zip(raw_records, source_ids, strict=False)
        }
        fallback = source_ids[0] if len(source_ids) == 1 else None
        attached: list[RawPayment] = []
        source_id: UUID | None
        for payment in payments:
            if payment.source_record_ref:
                if payment.source_record_ref not in mapping:
                    raise ValueError("source_record_ref sem resposta correspondente")
                source_id = mapping[payment.source_record_ref]
            else:
                if payment.source_record_id is None and len(source_ids) > 1:
                    raise ValueError("proveniência ambígua do pagamento")
                source_id = payment.source_record_id or fallback
            observed = next(
                (
                    raw.collected_at
                    for raw in raw_records
                    if raw.record_key == payment.source_record_ref
                ),
                None,
            )
            attached.append(
                payment.model_copy(
                    update={
                        "source_record_id": source_id,
                        "observed_at": observed or datetime.now(UTC),
                    }
                )
            )
        return attached

    async def persist_raw_payments(
        self,
        payments: list[RawPayment],
        *,
        source_record_id: UUID | None = None,
        progress_callback: Callable[[int, int], None] | None = None,
        session: AsyncSession | None = None,
        checkpoint: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> PaymentIngestionSummary:
        """Persist already-normalized payments, sharing the matching rules.

        ``session`` allows the caller to replace aggregates and persist the new
        detail rows in one atomic transaction.
        """

        total = len(payments)
        if session is None and self._lease_context.get() is None:
            async with self.ingestion_lease():
                return await self.persist_raw_payments(
                    payments,
                    source_record_id=source_record_id,
                    progress_callback=progress_callback,
                    checkpoint=checkpoint,
                )
        if progress_callback is not None:
            progress_callback(0, total)
        if session is not None:
            return await self._persist_in_session(
                session,
                payments,
                source_record_id=source_record_id,
                progress_callback=progress_callback,
                checkpoint=checkpoint,
            )
        summary = PaymentIngestionSummary()
        batch_size = self.settings.payment_ingestion_batch_size
        for offset in range(0, total, batch_size):
            async with self.session_factory() as own_session, own_session.begin():
                batch = await self._persist_in_session(
                    own_session,
                    payments[offset : offset + batch_size],
                    source_record_id=source_record_id,
                    progress_callback=None,
                    checkpoint=checkpoint,
                )
            for key in (
                "payments_created",
                "payments_updated",
                "payments_changed",
                "payments_unchanged",
                "payments_stale_ignored",
                "payments_conflicted",
                "payments_linked",
                "payments_unlinked",
            ):
                setattr(summary, key, getattr(summary, key) + getattr(batch, key))
            if progress_callback is not None:
                progress_callback(min(offset + batch_size, total), total)
        return summary

    async def _persist_in_session(
        self,
        session: AsyncSession,
        payments: list[RawPayment],
        *,
        source_record_id: UUID | None,
        progress_callback: Callable[[int, int], None] | None,
        checkpoint: Callable[[AsyncSession], Awaitable[None]] | None = None,
    ) -> PaymentIngestionSummary:
        summary = PaymentIngestionSummary()
        run_id = self._collection_run.get() or session.info.get("crawl_run_id")
        session.info["crawl_run_id"] = run_id
        total = len(payments)
        if any(payment.source == "transparencia" for payment in payments):
            # The same transaction gate already protects API and scheduled
            # ingestion. Take it also for direct writes through this service.
            await JobLeaseRepository(session).lock_acquisitions()
        # Many payments share a single portal page. Keep its audit metadata in
        # the identity map for this block without decoding the saved response.
        payment_sources: dict[UUID, SourceRecord | None] = {}
        for index, payment in enumerate(payments, start=1):
            await self.assert_ingestion_fence(session)
            if checkpoint is not None:
                await checkpoint(session)
            payment_source: SourceRecord | None = None
            linked_source_id = payment.source_record_id or source_record_id
            if linked_source_id:
                if linked_source_id not in payment_sources:
                    payment_sources[linked_source_id] = await session.get(
                        SourceRecord,
                        linked_source_id,
                        options=[
                            load_only(
                                SourceRecord.id,
                                SourceRecord.source,
                                SourceRecord.collected_at,
                                SourceRecord.collection_complete,
                                SourceRecord.request_parameters,
                            )
                        ],
                    )
                payment_source = payment_sources[linked_source_id]
            tracker = install_audit(
                session,
                payment,
                run_id=run_id,
                source_record_id=linked_source_id,
                complete=bool(payment_source and payment_source.collection_complete),
            )
            created, linked = await self._persist_payment(session, payment, payment_source)
            if coordinator := session.info.get("collection_coordinator") or self._coordinator.get():
                work_id = getattr(payment, "collection_work_id", None)
                coordinator.current_item_id = (
                    UUID(str(work_id)) if work_id else coordinator.items.get(row_identity(payment))
                )
                await coordinator.confirm(session, payment)
            if created is None:
                summary.payments_conflicted += 1
                continue
            if payment.federal_identity_conflict is True:
                tracker.outcome.conflicted = True
            tracker.outcome.count(summary, created, prefix="payments")
            summary.payments_created += int(created)
            summary.payments_updated += int(not created)
            summary.payments_linked += int(linked)
            summary.payments_unlinked += int(not linked)
            if progress_callback is not None and (index % 25 == 0 or index == total):
                progress_callback(index, total)
        if run_id and total:
            run = await session.get(CrawlRun, run_id)
            if run is not None and run.status in {CrawlRunStatus.PENDING, CrawlRunStatus.RUNNING}:
                run.counting_version = 2
                run.records_created = (run.records_created or 0) + summary.payments_created
                run.records_updated = (run.records_updated or 0) + summary.payments_updated
                run.records_found = run.records_created + run.records_updated
                run.records_changed = (run.records_changed or 0) + summary.payments_changed
                run.records_unchanged = (run.records_unchanged or 0) + summary.payments_unchanged
                run.records_stale_ignored = (
                    run.records_stale_ignored or 0
                ) + summary.payments_stale_ignored
                run.records_conflicted = (run.records_conflicted or 0) + summary.payments_conflicted
                run.heartbeat_at = datetime.now(UTC)
        return summary

    async def _source_record(
        self,
        session: AsyncSession,
        raw: RawSourceRecord,
        availability: DataAvailability,
        diagnostic: str | None,
        *,
        collection_complete: bool | None = None,
        pagination_metadata: dict[str, Any] | None = None,
    ) -> SourceRecord:
        await self.assert_ingestion_fence(session)
        fingerprint = stable_fingerprint(
            "payment_source", raw.source, raw.record_key, collection_complete, pagination_metadata
        )
        existing = await session.scalar(
            select(SourceRecord).where(SourceRecord.fingerprint == fingerprint)
        )
        if existing is not None:
            return existing
        stored = StoredAvailability.AVAILABLE
        try:
            stored = StoredAvailability(availability.value)
        except ValueError:
            pass
        entity = SourceRecord(
            crawl_run_id=None,
            source=raw.source,
            endpoint=raw.endpoint,
            request_parameters=raw.request_parameters,
            response_hash=raw.response_hash,
            raw_payload=raw.raw_payload,
            http_status=raw.http_status,
            availability=stored,
            collected_at=raw.collected_at or datetime.now(UTC),
            diagnostic=diagnostic,
            collection_complete=collection_complete,
            pagination_metadata=pagination_metadata,
            fingerprint=fingerprint,
        )
        session.add(entity)
        await session.flush()
        return entity

    async def _persist_payment(
        self,
        session: AsyncSession,
        raw: RawPayment,
        source: SourceRecord | None,
    ) -> tuple[bool | None, bool]:
        raw_document = normalize_cnpj(raw.supplier_cnpj)
        cnpj = raw_document if is_valid_cnpj(raw_document) else None
        if (
            raw.source.startswith("municipal:")
            and not cnpj
            and not (raw.supplier_name or "").strip()
        ):
            raise ValueError("Pagamento municipal sem CNPJ válido ou nome do fornecedor")
        fingerprint = stable_fingerprint("payment", raw.source, raw.external_id)
        identity = None
        role = raw.federal_beneficiary_role
        phase = (raw.phase or "").strip().lower()
        is_payment = raw.source == "transparencia" and (
            phase in {"pagamento", "3"}
            or (
                not phase
                and source is not None
                and str(source.request_parameters.get("fase")) == "3"
            )
        )
        if role is None and is_payment:
            # A pending row retained before the migration lacks the new role fields.
            if federal_payment_identity(raw.document_number, cnpj, "issued") is not None:
                role = "issued"
        if role is not None:
            if is_payment:
                identity = federal_payment_identity(
                    raw.document_number, cnpj, role, raw.federal_creditor_list
                )
            if identity is None:
                return None, False
            candidates = await self._federal_payment_candidates(session, raw, cnpj, identity)
            if len(candidates) > 1:
                await self._record_federal_identity_conflict(
                    session, candidates, identity, source, "multiple_records"
                )
                return None, False
            payment = next(iter(candidates), None)
            if payment is not None and not await self._has_observed_phase(session, payment):
                await self._record_federal_identity_conflict(
                    session, candidates, identity, source, "legacy_phase_unknown"
                )
                return None, False
        else:
            payment = await session.scalar(
                select(Payment).where(Payment.fingerprint == fingerprint)
            )
        created = payment is None
        if payment is None:
            payment = Payment(
                source=raw.source,
                external_id=raw.external_id,
                fingerprint=fingerprint,
            )
            session.add(payment)
        if role is not None:
            payment.federal_identity = identity
            payment.federal_beneficiary_role = role
        for name, value in {
            "source_record_id": source.id if source else None,
            "contract_number": raw.contract_number,
            "contract_control_number": raw.contract_control_number,
            "procurement_control_number": raw.procurement_control_number,
            "agency_name": raw.agency_name,
            "agency_cnpj": normalize_cnpj(raw.agency_cnpj),
            "uasg": raw.uasg,
            "process_number": raw.process_number,
            "payment_date": raw.payment_date,
            "amount": raw.amount,
            "phase": raw.phase or ("Pagamento" if role is not None else None),
            "document_number": raw.document_number,
            "federal_creditor_list": creditor_list_code(raw.federal_creditor_list),
            # Evidence of a creditor list survives a less specific API response.
            "federal_intermediary": (
                True if payment.federal_intermediary is True else raw.federal_intermediary
            ),
            "federal_identity_conflict": raw.federal_identity_conflict,
            "commitment_number": raw.commitment_number,
            "commitment_external_id": raw.commitment_external_id,
            "is_current": bool(getattr(raw, "is_current", True)),
            "status": raw.status,
            "supplier_cnpj": cnpj,
            "source_url": raw.source_url,
        }.items():
            if value is not None or name in raw.cleared_fields:
                setattr(payment, name, value)
        await session.flush()
        if identity is not None and source is not None:
            await self._observe_federal_identity(
                session,
                payment,
                identity,
                source,
                reason="ambiguous_final_amount" if raw.federal_identity_conflict else None,
            )
        if (raw.supplier_name is not None or "supplier_name" in raw.cleared_fields) and (
            not raw.supplier_cnpj or normalize_cnpj(raw.supplier_cnpj) == payment.supplier_cnpj
        ):
            payment.supplier_name = raw.supplier_name
            await session.flush()
        accepted = raw.model_copy(
            update={
                name: getattr(payment, name)
                for name in (
                    "supplier_cnpj",
                    "supplier_name",
                    "agency_cnpj",
                    "contract_number",
                    "contract_control_number",
                    "process_number",
                    "payment_date",
                    "procurement_control_number",
                )
            }
        )
        cnpj = normalize_cnpj(payment.supplier_cnpj)
        company = await self._company(session, cnpj, payment.supplier_name)
        routed_federal_payment = role == "final" or payment.federal_intermediary is True
        if routed_federal_payment:
            contract, confidence, match_reason, ambiguous = (
                None,
                None,
                "federal intermediary or final beneficiary requires exact official linkage",
                False,
            )
            procurement = None
        else:
            contract, confidence, match_reason, ambiguous = await self._match_contract(
                session, accepted, cnpj
            )
            procurement = await self._match_procurement(session, accepted)
        if (
            procurement
            and payment.agency_cnpj
            and normalize_cnpj(procurement.agency_cnpj) != normalize_cnpj(payment.agency_cnpj)
        ):
            procurement = None
        payment.match_status = (
            "linked"
            if contract
            else (
                "ambiguous" if ambiguous else ("procurement_linked" if procurement else "unlinked")
            )
        )
        # Never keep a stale link when a later run cannot reproduce the match.
        payment.contract_id = contract.id if contract else None
        payment.procurement_id = procurement.id if procurement else None
        payment.company_id = company.id if company else None
        payment.match_confidence = confidence
        payment.match_reason = match_reason
        payment.requires_manual_review = contract is None
        await session.flush()
        return created, contract is not None

    @staticmethod
    async def _federal_payment_candidates(
        session: AsyncSession,
        raw: RawPayment,
        cnpj: str | None,
        identity: str,
    ) -> list[Payment]:
        statement = select(Payment)
        exact = Payment.federal_identity == identity
        if raw.federal_beneficiary_role == "issued":
            # Existing records used an ID containing mutable ancillary fields.
            # Only the complete published document identifies a legacy match.
            legacy = (
                (Payment.source == "transparencia")
                # A NULL search on the unique identity index scans the entire
                # non-federal ledger on SQLite. Let the legacy index drive it.
                & cast(Payment.federal_identity, String).is_(None)
                & Payment.federal_beneficiary_role.is_(None)
                & (Payment.supplier_cnpj == cnpj)
                & (
                    func.upper(func.trim(Payment.document_number))
                    == siafi_payment_document(raw.document_number)
                )
                & or_(
                    Payment.phase.is_(None),
                    func.lower(func.trim(Payment.phase)).in_(("", "pagamento", "3")),
                )
            )
            statement = statement.where(or_(exact, legacy))
        else:
            statement = statement.where(exact)
        return list((await session.scalars(statement)).all())

    @staticmethod
    async def _has_observed_phase(session: AsyncSession, payment: Payment) -> bool:
        if payment.federal_identity or (payment.phase and payment.phase.strip()):
            return True
        source = (
            await session.get(SourceRecord, payment.source_record_id)
            if payment.source_record_id
            else None
        )
        return bool(source and str(source.request_parameters.get("fase")) == "3")

    @staticmethod
    async def _record_federal_identity_conflict(
        session: AsyncSession,
        payments: list[Payment],
        identity: str,
        source: SourceRecord | None,
        reason: str,
    ) -> None:
        for payment in payments:
            payment.federal_identity_conflict = True
            if source is not None:
                await PaymentIngestionService._observe_federal_identity(
                    session, payment, identity, source, reason=reason
                )

    @staticmethod
    async def _observe_federal_identity(
        session: AsyncSession,
        payment: Payment,
        identity: str,
        source: SourceRecord,
        *,
        reason: str | None = None,
    ) -> None:
        fingerprint = stable_fingerprint("federal_payment_identity", payment.id, source.id, reason)
        if await session.scalar(
            select(FieldObservation.id).where(FieldObservation.fingerprint == fingerprint)
        ):
            return
        session.add(
            FieldObservation(
                entity_type="payment",
                entity_id=payment.id,
                field_name="federal_identity",
                value={"identity": identity, **({"reason": reason} if reason else {})},
                value_status=(
                    FieldValueStatus.REQUIRES_MANUAL_REVIEW if reason else FieldValueStatus.OBSERVED
                ),
                source=source.source,
                source_record_id=source.id,
                collected_at=source.collected_at,
                fingerprint=fingerprint,
            )
        )

    async def _company(
        self, session: AsyncSession, cnpj: str | None, name: str | None
    ) -> Company | None:
        if cnpj and is_valid_cnpj(cnpj):
            company = await session.scalar(select(Company).where(Company.cnpj == cnpj))
            if company is None:
                company = Company(
                    cnpj=cnpj,
                    legal_name=name,
                    normalized_name=normalize_company_name(name) or cnpj,
                    fingerprint=f"company:{cnpj}",
                )
                session.add(company)
                await session.flush()
            elif name:
                if not company.legal_name:
                    company.legal_name = name
                if not company.normalized_name or company.normalized_name == cnpj:
                    company.normalized_name = normalize_company_name(name) or cnpj
            return company
        return None

    async def _match_contract(
        self, session: AsyncSession, raw: RawPayment, cnpj: str | None
    ) -> tuple[Contract | None, Decimal | None, str, bool]:
        return await self._find_contract(session, raw, cnpj, self.settings.timezone)

    @staticmethod
    async def _find_contract(
        session: AsyncSession, raw: RawPayment | Payment, cnpj: str | None, timezone: str
    ) -> tuple[Contract | None, Decimal | None, str, bool]:
        """Match only an unambiguous contract and a proven supplier."""

        if not (raw.contract_control_number or raw.contract_number or raw.process_number):
            return None, None, "no exact contract match", False
        if not is_valid_cnpj(cnpj):
            return None, None, "missing supplier CNPJ; manual review required", False
        if raw.payment_date is None:
            return None, None, "missing payment date; manual review required", False

        # A process number must never rescue a missing or contradictory contract.
        base = select(Contract).where(Contract.supplier_cnpj == cnpj)
        if raw.contract_control_number:
            base = base.where(Contract.pncp_control_number == raw.contract_control_number)
            confidence, reason = Decimal("1"), "pncp_contract_control+supplier+agency+validity"
        elif raw.contract_number:
            base = base.where(Contract.contract_number == raw.contract_number)
            confidence, reason = Decimal("0.99"), "contract_number+validity+agency+supplier"
        else:
            base = base.where(Contract.process_number == raw.process_number)
            confidence, reason = Decimal("0.85"), "process+supplier"
        agency_cnpj = normalize_cnpj(raw.agency_cnpj)
        if agency_cnpj:
            base = base.where(Contract.agency_cnpj == agency_cnpj)

        # Filter by the civil day before limiting, so that a second valid
        # candidate cannot be hidden behind expired contracts.
        zone = ZoneInfo(timezone)
        paid_at = raw.payment_date
        day = paid_at.astimezone(zone).date() if paid_at.tzinfo else paid_at.date()
        day_start = datetime.combine(day, datetime.min.time(), tzinfo=zone)
        day_end = datetime.combine(day, datetime.max.time(), tzinfo=zone)
        base = base.where(
            or_(Contract.valid_from.is_(None), Contract.valid_from <= day_end),
            or_(Contract.valid_until.is_(None), Contract.valid_until >= day_start),
        )
        matches = (await session.scalars(base.limit(2))).all()
        if not matches:
            return None, None, "no exact contract match within validity", False
        if len(matches) > 1:
            return None, None, "multiple valid contracts match the payment", True

        contract = matches[0]
        for name in ("contract_number", "process_number", "procurement_control_number"):
            supplied, published = getattr(raw, name), getattr(contract, name)
            if supplied and published and supplied != published:
                return None, None, f"payment and contract disagree on {name}", False
        return contract, confidence, reason, False

    @staticmethod
    def contract_identity(contract: Contract) -> tuple[Any, ...]:
        """Only accepted changes to matching fields can invalidate previous links."""
        return (
            contract.pncp_control_number,
            contract.supplier_cnpj,
            contract.agency_cnpj,
            contract.contract_number,
            contract.process_number,
            contract.procurement_control_number,
            contract.valid_from,
            contract.valid_until,
        )

    @classmethod
    async def revalidate_contract_payments(
        cls, session: AsyncSession, contract: Contract, tracker: AuditTracker, timezone: str
    ) -> None:
        """Retire an invalid association without rewriting the original payment evidence."""
        payments = await session.scalars(
            select(Payment).where(Payment.contract_id == contract.id).with_for_update()
        )
        for payment in payments:
            matched, _, _, ambiguous = await cls._find_contract(
                session, payment, normalize_cnpj(payment.supplier_cnpj), timezone
            )
            if matched is not None and matched.id == contract.id:
                continue
            # The contract response is not an observation of the payment's source fields.
            tracker.register(payment, None)
            payment.contract_id = None
            payment.match_confidence = None
            payment.match_status = "procurement_linked" if payment.procurement_id else "unlinked"
            if ambiguous:
                payment.match_status = "ambiguous"
            payment.match_reason = (
                "O contrato foi alterado na fonte. Revise o vínculo do pagamento."
            )
            payment.requires_manual_review = True
            if tracker.source_record_id:
                fingerprint = stable_fingerprint(
                    "contract_link_review", contract.id, payment.id, tracker.source_record_id
                )
                if not await session.scalar(
                    select(FieldObservation.id).where(FieldObservation.fingerprint == fingerprint)
                ):
                    session.add(
                        FieldObservation(
                            entity_type="payment",
                            entity_id=payment.id,
                            field_name="contract_id",
                            value={"previous": str(contract.id), "reason": payment.match_reason},
                            value_status=FieldValueStatus.REQUIRES_MANUAL_REVIEW,
                            source=tracker.raw.source,
                            source_record_id=tracker.source_record_id,
                            collected_at=tracker.observed_at,
                            fingerprint=fingerprint,
                        )
                    )

    async def _match_procurement(
        self, session: AsyncSession, raw: RawPayment
    ) -> Procurement | None:
        if raw.procurement_control_number and is_valid_cnpj(raw.supplier_cnpj):
            return await session.scalar(
                select(Procurement).where(
                    Procurement.pncp_control_number == raw.procurement_control_number
                )
            )
        return None

    async def aclose(self) -> None:
        await self.connector.aclose()
