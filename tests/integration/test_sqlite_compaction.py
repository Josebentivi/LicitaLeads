"""Reset compaction only touches the bound file and never replays a deletion."""

import asyncio
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

import pytest

from app.database import (
    create_database_engine,
    create_schema,
    create_session_factory,
    sqlite_writer_lock,
)
from app.services import maintenance, sqlite_compaction

from .test_maintenance import _seed, _settings


@pytest.fixture
def isolated_settings(monkeypatch, tmp_path):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    settings = _settings(tmp_path)
    settings.database_url = f"sqlite:///{(tmp_path / 'different.sqlite3').as_posix()}"
    monkeypatch.setattr(maintenance, "get_settings", lambda: settings)
    monkeypatch.setattr(sqlite_compaction, "_BUSY_TIMEOUT_SECONDS", 0.05)
    return settings


async def test_reset_shrinks_bound_database_and_wal_and_preserves_revision(
    api_client, database, isolated_settings, tmp_path
):
    await _seed(database)
    other = tmp_path / "different.sqlite3"
    with closing(sqlite3.connect(other)) as untouched:
        untouched.execute("CREATE TABLE keep_me(id INTEGER PRIMARY KEY)")
    original = other.read_bytes()
    path = Path(database.engine.url.database)
    wal = path.with_name(path.name + "-wal")
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("CREATE TABLE alembic_version(version_num TEXT PRIMARY KEY)")
        db.execute("INSERT INTO alembic_version VALUES ('test-revision')")
        db.execute("UPDATE procurements SET object_description=hex(zeroblob(2097152))")
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
        before = path.stat().st_size
        db.execute("UPDATE procurements SET object_complement=hex(zeroblob(1048576))")
        assert wal.stat().st_size > 2_000_000

        response = await api_client.post("/api/maintenance/clear-data", json={"confirm": True})

        assert response.status_code == 200
        result = response.json()
        assert result["counts"]["procurements"] == 1
        assert result["sqlite_compaction"] == "completed"
        assert "warning" not in result
        assert path.stat().st_size < before - 3_000_000
        # Releasing the maintenance lease can append a few frames after TRUNCATE.
        assert wal.stat().st_size < 100_000
        assert db.execute("PRAGMA freelist_count").fetchone() == (0,)
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert db.execute("SELECT * FROM alembic_version").fetchall() == [("test-revision",)]
        assert db.execute("SELECT count(*) FROM job_leases").fetchone() == (0,)
    assert other.read_bytes() == original


async def test_pinned_reader_keeps_its_snapshot_and_reports_pending_compaction(
    api_client, database, isolated_settings
):
    await _seed(database)
    with closing(sqlite3.connect(database.engine.url.database)) as reader:
        reader.execute("BEGIN")
        assert reader.execute("SELECT count(*) FROM procurements").fetchone() == (1,)
        response = await api_client.post("/settings/clear-data", data={"confirmo": "on"})
        assert response.status_code == 303
        page = await api_client.get(response.headers["location"])
        assert "compactação do banco ficou pendente" in page.text
        assert "Não repita a limpeza" in page.text
        assert reader.execute("SELECT count(*) FROM procurements").fetchone() == (1,)
        reader.rollback()
        assert reader.execute("SELECT count(*) FROM procurements").fetchone() == (0,)
        assert reader.execute("PRAGMA integrity_check").fetchall() == [("ok",)]


async def test_storage_cleanup_also_protects_the_bound_database_directory(
    api_client, database, isolated_settings
):
    path = Path(database.engine.url.database)
    isolated_settings.document_storage_path = path.parent
    sentinel = path.parent / "protected.txt"
    sentinel.write_bytes(b"keep")
    await _seed(database)
    response = await api_client.post("/api/maintenance/clear-data", json={"confirm": True})
    assert response.json()["sqlite_compaction"] == "completed"
    assert path.is_file()
    assert sentinel.read_bytes() == b"keep"


async def test_cancellation_keeps_writer_and_lease_until_compaction_finishes(
    database, isolated_settings, monkeypatch
):
    started = threading.Event()
    finish = threading.Event()

    def wait_for_release(*args):
        started.set()
        assert finish.wait(10)
        return "completed"

    monkeypatch.setattr(maintenance, "compact_after_reset", wait_for_release)
    async with database.sessions() as session:
        task = asyncio.create_task(maintenance.clear_all_data(session))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            assert sqlite_writer_lock(database.engine).locked()
            with closing(sqlite3.connect(database.engine.url.database)) as db:
                assert db.execute("SELECT count(*) FROM job_leases").fetchone() == (1,)
        finally:
            finish.set()
            await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled()
        assert not sqlite_writer_lock(database.engine).locked()
        with closing(sqlite3.connect(database.engine.url.database)) as db:
            assert db.execute("SELECT count(*) FROM job_leases").fetchone() == (0,)


async def test_failed_foreign_key_check_prevents_vacuum_and_warns(
    api_client, database, isolated_settings
):
    await _seed(database)
    with closing(sqlite3.connect(database.engine.url.database, isolation_level=None)) as db:
        # A pre-existing violation outside the app's managed tables.
        db.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        db.execute("CREATE TABLE child(id INTEGER REFERENCES parent(id))")
        db.execute("INSERT INTO child VALUES (1)")
        version = db.execute("PRAGMA schema_version").fetchone()
        response = await api_client.post("/api/maintenance/clear-data", json={"confirm": True})
        assert response.status_code == 200
        assert response.json()["sqlite_compaction"] == "unverified"
        assert "integridade" in response.json()["warning"]
        assert db.execute("PRAGMA schema_version").fetchone() == version
        assert db.execute("SELECT * FROM child").fetchall() == [(1,)]
        assert db.execute("SELECT count(*) FROM procurements").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM job_leases").fetchone() == (0,)


async def test_lost_lease_or_missing_file_cannot_start_compaction(database, tmp_path):
    path = Path(database.engine.url.database)
    async with maintenance.exclusive_maintenance(database.sessions) as owner:
        with closing(sqlite3.connect(path)) as reader:
            version = reader.execute("PRAGMA schema_version").fetchone()
            for wrong_owner, generation in (("another-owner", 1), (owner, 2)):
                status = await asyncio.to_thread(
                    sqlite_compaction.compact_after_reset, path, wrong_owner, generation
                )
                assert status == "pending"
            assert reader.execute("PRAGMA schema_version").fetchone() == version
    missing = tmp_path / "missing.sqlite3"
    assert sqlite_compaction.compact_after_reset(missing, owner, 1) == "pending"
    assert not missing.exists()


async def test_in_memory_reset_skips_file_compaction(isolated_settings, monkeypatch):
    def unexpected(*args):
        pytest.fail("An in-memory reset must never open a database file")

    monkeypatch.setattr(maintenance, "compact_after_reset", unexpected)
    engine = create_database_engine("sqlite+aiosqlite:///:memory:")
    try:
        await create_schema(engine)
        async with create_session_factory(engine)() as session:
            result = await maintenance.clear_all_data(session)
            assert result.sqlite_compaction is None
            assert result.warning is None
    finally:
        await engine.dispose()
