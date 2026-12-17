"""Destructive maintenance operations guarded by explicit confirmation."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.database import create_session_factory, is_sqlite_busy, sqlite_writer_lock, write_session
from app.models import Base, CrawlRun, CrawlRunStatus, JobLease
from app.repositories.crawls import MAINTENANCE_LEASE, JobLeaseRepository, MaintenanceInProgress
from app.runtime_control import local_scheduler_log
from app.services.scheduler_control import set_scheduler_paused
from app.services.sqlite_compaction import (
    COMPACTION_WARNINGS,
    CompactionStatus,
    compact_after_reset,
)

_LEASE_DURATION = timedelta(minutes=5)
_HEARTBEAT_SECONDS = 30

COUNT_TABLE_LABELS: dict[str, str] = {
    "llm_suggestions": "Sugestões de IA para revisão",
    "llm_event_citations": "Citações dos eventos de IA",
    "participant_values": "Valores documentais das participantes",
    "fact_verifications": "Verificação dos fatos",
    "document_identities": "Identidades oficiais de documentos",
    "document_aliases": "Endereços e versões documentais",
    "reconciliation_runs": "Execuções de reconciliação",
    "lead_score_requests": "Solicitações de recálculo dos leads",
    "lead_score_revisions": "Histórico de pontuação dos leads",
    "llm_batches": "Lotes de análise de IA",
    "llm_demands": "Solicitações de análise de IA",
    "llm_work_items": "Fila de análise de IA",
    "llm_results": "Resultados de IA validados",
    "llm_attempts": "Chamadas e custos de IA",
    "llm_provider_states": "Bloqueios da análise de IA",
    "collection_recheck_states": "Rotação de conferências",
    "collection_sync_states": "Cobertura incremental",
    "verified_collection_versions": "Versões verificadas",
    "source_response_validators": "Validadores de respostas oficiais",
    "procurements": "Contratações",
    "documents": "Documentos",
    "document_chunks": "Trechos extraídos",
    "procurement_events": "Eventos",
    "deadlines": "Prazos",
    "leads": "Leads",
    "lead_reviews": "Revisões de lead",
    "outreach_drafts": "Rascunhos de contato",
    "companies": "Empresas",
    "company_contacts": "Contatos",
    "participants": "Participantes",
    "price_registries": "Atas de registro de preços",
    "price_registry_items": "Itens de ata",
    "price_registry_units": "Unidades/saldos de ata",
    "price_registry_commitments": "Empenhos de ata",
    "price_registry_adhesions": "Adesões de ata",
    "contracts": "Contratos",
    "contract_items": "Itens de contrato",
    "contract_terms": "Termos/aditivos de contrato",
    "payments": "Pagamentos",
    "payment_tracking_targets": "CNPJs em acompanhamento federal",
    "evidence": "Evidências",
    "source_records": "Registros de fonte",
    "field_observations": "Observações de campo",
    "crawl_runs": "Coletas",
    "field_states": "Proveniência atual dos campos",
    "field_changes": "Histórico de alterações",
    "collection_batches": "Lotes de coleta",
    "collection_work_items": "Fila de continuação",
}


async def run_blocking_maintenance[T](operation: Callable[[], T]) -> T:
    """Do not release the maintenance gate while its filesystem thread survives."""
    task = asyncio.create_task(asyncio.to_thread(operation))
    cancellation: asyncio.CancelledError | None = None
    while True:
        try:
            result = await asyncio.shield(task)
            break
        except asyncio.CancelledError as exc:
            if task.cancelled():
                raise
            cancellation = exc
    if cancellation is not None:
        raise cancellation
    return result


class MaintenanceBlocked(RuntimeError):
    """Raised when active work prevents a destructive maintenance operation."""


class MaintenanceBusy(MaintenanceBlocked):
    """SQLite could not admit the reset before the lock timeout."""


async def _renew_maintenance(session: AsyncSession, owner: str, generation: int) -> None:
    now = datetime.now(UTC)
    if not await JobLeaseRepository(session).renew(
        name=MAINTENANCE_LEASE,
        owner_id=owner,
        generation=generation,
        now=now,
        expires_at=now + _LEASE_DURATION,
    ):
        raise MaintenanceBlocked("a manutenção perdeu a propriedade da lease")


@asynccontextmanager
async def exclusive_maintenance(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[str]:
    """Exclude collectors and other maintenance from backup through final commit."""
    owner = str(uuid4())
    async with write_session(session_factory) as session:
        now = datetime.now(UTC)
        repository = JobLeaseRepository(session)
        if not await repository.acquire(
            name=MAINTENANCE_LEASE,
            owner_id=owner,
            now=now,
            expires_at=now + _LEASE_DURATION,
        ):
            reason = await maintenance_blocked_reason(session)
            raise MaintenanceBlocked(reason or "outra manutenção está em andamento")
        lease = await session.get(JobLease, MAINTENANCE_LEASE)
        assert lease is not None
        generation = lease.version

    async def heartbeat() -> None:
        while True:
            await asyncio.sleep(_HEARTBEAT_SECONDS)
            async with write_session(session_factory) as session:
                await _renew_maintenance(session, owner, generation)

    task = asyncio.create_task(heartbeat(), name="maintenance-heartbeat")
    try:
        yield owner
    finally:
        task.cancel()
        try:
            with suppress(asyncio.CancelledError):
                await task
        finally:

            async def release() -> None:
                async with write_session(session_factory) as session:
                    await JobLeaseRepository(session).release(
                        name=MAINTENANCE_LEASE, owner_id=owner, generation=generation
                    )

            release_task = asyncio.create_task(release())
            try:
                await asyncio.shield(release_task)
            except asyncio.CancelledError:
                await release_task
                raise


async def fence_maintenance(session: AsyncSession, owner: str) -> int:
    lease = await session.get(JobLease, MAINTENANCE_LEASE, populate_existing=True)
    if lease is None or not await JobLeaseRepository(session).fence(
        name=MAINTENANCE_LEASE,
        owner_id=owner,
        generation=lease.version,
        now=datetime.now(UTC),
    ):
        raise MaintenanceBlocked("manutenção exclusiva ausente ou expirada")
    return lease.version


@dataclass(slots=True)
class ClearDataResult:
    """Rows and files removed by the reset."""

    counts: dict[str, int] = field(default_factory=dict)
    files_removed: int = 0
    scheduler_paused: bool = False
    sqlite_compaction: CompactionStatus | None = None
    warning: str | None = None

    @property
    def total_records(self) -> int:
        return sum(self.counts.values())


async def maintenance_blocked_reason(
    session: AsyncSession,
    *,
    now: datetime | None = None,
) -> str | None:
    """Explain why the reset cannot run right now, or return ``None``.

    Only unexpired leases count: rows left behind by a killed process are
    inert and must not block the operator forever. Crawl leases are covered by
    the active-run check, so they never block by themselves.
    """

    moment = now or datetime.now(UTC)
    active = int(
        await session.scalar(
            select(func.count())
            .select_from(CrawlRun)
            .where(CrawlRun.status.in_([CrawlRunStatus.PENDING, CrawlRunStatus.RUNNING]))
        )
        or 0
    )
    if active:
        return f"{active} coleta(s) em andamento — encerre em /crawls antes de apagar os dados"
    leases = list(
        (await session.scalars(select(JobLease).where(JobLease.expires_at > moment))).all()
    )
    if any(lease.name == MAINTENANCE_LEASE for lease in leases):
        return "aguarde a liberação da trava de manutenção"
    if any(not lease.name.startswith("crawl:") for lease in leases):
        return "um job do scheduler está em andamento — tente novamente em alguns minutos"
    return None


async def active_leases(
    session: AsyncSession,
    *,
    now: datetime | None = None,
) -> list[tuple[str, datetime]]:
    """Return unexpired leases as ``(name, expires_at)`` for diagnosis."""

    moment = now or datetime.now(UTC)
    rows = await session.scalars(
        select(JobLease)
        .where(JobLease.expires_at > moment)
        .order_by(JobLease.expires_at, JobLease.name)
    )
    return [(lease.name, lease.expires_at) for lease in rows.all()]


async def data_counts(session: AsyncSession) -> dict[str, int]:
    """Count the user-visible rows shown in the settings danger zone."""

    counts: dict[str, int] = {}
    for table_name in COUNT_TABLE_LABELS:
        table = Base.metadata.tables[table_name]
        counts[table_name] = int(await session.scalar(select(func.count()).select_from(table)) or 0)
    return counts


async def clear_all_data(
    session: AsyncSession,
    *,
    settings: Settings | None = None,
) -> ClearDataResult:
    """Delete every collected row and stored file, preserving configuration.

    Refuses to run while a crawl or scheduler job is active.
    """

    selected = settings or get_settings()
    assert session.bind is not None
    bound_engine = (
        session.bind.engine if isinstance(session.bind, AsyncConnection) else session.bind
    )
    factory = create_session_factory(bound_engine)
    result = None
    try:
        await JobLeaseRepository(session).purge_stale(now=datetime.now(UTC))
        await session.commit()
        async with exclusive_maintenance(factory) as owner:
            result = await _clear_under_maintenance(factory, owner, selected)
    except (OperationalError, MaintenanceBlocked, MaintenanceInProgress) as exc:
        if isinstance(exc, OperationalError) and not is_sqlite_busy(exc):
            raise
        if result is None:
            await session.rollback()
            if isinstance(exc, OperationalError):
                raise MaintenanceBusy(
                    "O banco de dados está ocupado. A limpeza não foi concluída. "
                    "Aguarde o fim das gravações e tente novamente."
                ) from exc
            if isinstance(exc, MaintenanceInProgress):
                raise MaintenanceBlocked(str(exc)) from exc
            raise
        # The SQL commit and file cleanup both finished before the gate failed
        # to close. Never tell the operator to repeat a completed deletion.
        release_warning = (
            "Os dados foram apagados, mas não foi possível confirmar o encerramento "
            "da manutenção. Confira as travas em Configurações. Não repita a limpeza."
        )
        result.warning = " ".join(filter(None, (result.warning, release_warning)))
    return result


async def _clear_under_maintenance(
    factory: async_sessionmaker[AsyncSession], owner: str, selected: Settings
) -> ClearDataResult:
    # Share SQLite's writer queue with the heartbeat. Release the writer before
    # removing files so the heartbeat can renew throughout that phase.
    async with write_session(factory) as session:
        session.info["maintenance_owner"] = owner
        generation = await fence_maintenance(session, owner)
        connection = await session.connection()
        engine = connection.engine
        # The session can be bound to a different database than the settings URL.
        # In-memory SQLite returns an empty filename. Never open a fallback path.
        database_path = None
        if engine.dialect.name == "sqlite":
            databases = await connection.exec_driver_sql("PRAGMA database_list")
            filename = next(
                (row["file"] for row in databases.mappings() if row["name"] == "main"), ""
            )
            if filename:
                database_path = Path(filename)
        await run_blocking_maintenance(lambda: set_scheduler_paused(True, settings=selected))
        result = await _clear_rows(session, owner, generation)

    def remove_files_and_log() -> int:
        removed = _remove_stored_files(
            [selected.document_storage_path, selected.raw_data_storage_path],
            settings=selected,
            bound_database=database_path,
        )
        _truncate_scheduler_log(
            selected.document_storage_path.resolve().parent / "scheduler.log", database_path
        )
        _truncate_scheduler_log(local_scheduler_log(selected.database_url), database_path)
        return removed

    result.files_removed = await run_blocking_maintenance(remove_files_and_log)
    if database_path is not None:
        # VACUUM requires autocommit. Keep the heartbeat from writing or
        # checkpointing concurrently, including while cancellation is pending.
        async with sqlite_writer_lock(engine):
            status = await run_blocking_maintenance(
                lambda: compact_after_reset(database_path, owner, generation)
            )
        result.sqlite_compaction = status
        result.warning = COMPACTION_WARNINGS.get(status)
    return result


async def _clear_rows(session: AsyncSession, owner: str, generation: int) -> ClearDataResult:
    result = ClearDataResult(scheduler_paused=True)
    interval = timedelta(seconds=_HEARTBEAT_SECONDS)
    renew_at = datetime.now(UTC) + interval
    for table in reversed(Base.metadata.sorted_tables):
        count_query = select(func.count()).select_from(table)
        deletion = delete(table)
        if table.name == "job_leases":
            count_query = count_query.where(table.c.name != MAINTENANCE_LEASE)
            deletion = deletion.where(table.c.name != MAINTENANCE_LEASE)
        count = int(await session.scalar(count_query) or 0)
        if datetime.now(UTC) >= renew_at:
            await _renew_maintenance(session, owner, generation)
            renew_at = datetime.now(UTC) + interval
        if not count:
            continue
        result.counts[table.name] = count
        await session.execute(deletion)
    # Validate ownership again and publish a fresh expiry with the deletion.
    await _renew_maintenance(session, owner, generation)
    return result


def _sqlite_path(database_url: str) -> Path | None:
    if not database_url.startswith("sqlite") or ":memory:" in database_url:
        return None
    fragment = database_url.split("///", 1)
    if len(fragment) != 2 or not fragment[1]:
        return None
    return Path(fragment[1].split("?", 1)[0]).resolve()


def _safe_storage_root(root: Path, settings: Settings) -> Path | None:
    resolved = root.expanduser().resolve()
    if not resolved.is_dir() or len(resolved.parts) <= 1:
        return None
    repo = Path.cwd().resolve()
    home = Path.home().resolve()
    if repo.is_relative_to(resolved) or home.is_relative_to(resolved):
        return None
    if any(
        (resolved / marker).exists()
        for marker in (".git", ".env", "pyproject.toml", "alembic.ini", "app", "migrations")
    ):
        return None
    database_path = _sqlite_path(settings.database_url)
    if database_path is not None and (
        database_path == resolved or database_path.is_relative_to(resolved)
    ):
        return None
    return resolved


def _remove_stored_files(
    roots: list[Path], *, settings: Settings, bound_database: Path | None = None
) -> int:
    """Remove only validated storage roots, keeping .gitkeep."""

    removed = 0
    for root in roots:
        resolved = _safe_storage_root(root, settings)
        if resolved is None or (
            bound_database is not None and bound_database.resolve().is_relative_to(resolved)
        ):
            continue
        for entry in resolved.iterdir():
            if entry.name == ".gitkeep":
                continue
            removed += _remove_entry(entry)
    return removed


def _remove_entry(entry: Path) -> int:
    """Delete a file, symlink, or directory tree and count removed files."""

    try:
        is_junction = getattr(entry, "is_junction", lambda: False)()
        if entry.is_symlink() or is_junction:
            entry.unlink()
            return 1
        if entry.is_dir():
            removed = 0
            for child in entry.iterdir():
                removed += _remove_entry(child)
            entry.rmdir()
            return removed
        entry.unlink()
        return 1
    except OSError:
        return 0


def _truncate_scheduler_log(path: Path, bound_database: Path | None = None) -> None:
    """Best-effort truncation; the scheduler may hold the file open."""

    with suppress(OSError):
        if not path.is_file() or path.is_symlink() or path.stat().st_nlink > 1:
            return
        if bound_database is not None and path.samefile(bound_database):
            return
        path.write_text("", encoding="utf-8")
