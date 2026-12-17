"""The real API can read, but neither the API nor its scheduler can write early."""

import asyncio
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import OperationalError

from app import main, sqlite_integrity
from app.config import Settings
from app.database import create_database_engine
from app.runtime_control import OwnedRuntime
from app.sqlite_integrity import database_stamp


@pytest.mark.parametrize("outcome", ["ready", "failed", "error", "changed", "cancelled"])
async def test_verification_controls_actual_api_pool_and_scheduler(
    outcome, api_client, database, tmp_path, monkeypatch
):
    app = main.app
    path = Path(database.engine.url.database)
    # Close the schema creator's last writer and checkpoint its WAL before preflight.
    await database.engine.dispose()
    settings = Settings(
        _env_file=None,
        database_url=str(database.engine.url),
        document_storage_path=tmp_path / "documents",
        raw_data_storage_path=tmp_path / "raw",
    )
    monkeypatch.setattr(main, "engine", database.engine)
    monkeypatch.setattr(main, "get_settings", lambda: settings)
    monkeypatch.setattr(main, "configure_logging", lambda level: None)
    reconcile = AsyncMock()
    monkeypatch.setattr(main, "reconcile_stale_crawls", reconcile)
    monkeypatch.setattr(app.state, "pending_integrity", (path, database_stamp(path)), raising=False)
    monkeypatch.setattr(app.state, "integrity_phase", "ready", raising=False)
    monkeypatch.setattr(app.state, "shutdown", None, raising=False)
    monkeypatch.setenv("LICITA_CONTROL_OPEN_PANEL", "1")
    started, finish, stopped = threading.Event(), threading.Event(), threading.Event()

    def scan(target, stop, *, expected):
        assert target == path
        assert expected == database_stamp(path)
        started.set()
        try:
            while not finish.wait(0.02):
                if stop.is_set():
                    return "cancelled"
            if outcome == "error":
                raise OSError("private details")
            if outcome == "changed":
                path.touch()
                return "ready"
            return outcome
        finally:
            stopped.set()

    monkeypatch.setattr(main, "verify_database", scan)
    runtime = OwnedRuntime(tmp_path / "shutdown.json", settings.database_url)
    for key, value in runtime.environment.items():
        monkeypatch.setenv(key, value)

    async def current_phase():
        status = await api_client.get("/api/application/integrity")
        assert status.headers["cache-control"] == "no-store"
        return status.json()["phase"]

    async def write():
        async with database.engine.begin() as connection:
            await connection.exec_driver_sql("CREATE TABLE test_permission (id integer)")

    try:
        async with main.lifespan(app):
            assert await current_phase() == "checking"
            assert not started.is_set()
            dashboard = await api_client.get("/dashboard")
            assert dashboard.status_code == 200 and "integrity-banner" in dashboard.text
            assert await asyncio.to_thread(started.wait, 5)
            assert (await api_client.post("/api/probe")).status_code == 503
            assert (await api_client.post("/crawls/collect")).status_code == 503
            with pytest.raises(OperationalError, match="readonly"):
                await write()
            reconcile.assert_not_awaited()
            assert runtime.channel.read("startup") == {}
            if outcome != "cancelled":
                finish.set()
                await asyncio.wait_for(app.state.verification, timeout=10)
                assert await current_phase() == outcome
                if outcome == "ready":
                    reconcile.assert_awaited_once()
                    assert runtime.channel.read("startup")["phase"] == "ready"
                    assert (await api_client.post("/api/probe")).status_code == 404
                    await write()
                else:
                    assert (await api_client.post("/api/probe")).status_code == 503
                    with pytest.raises(OperationalError, match="readonly"):
                        await write()
                    reconcile.assert_not_awaited()
                    assert runtime.channel.read("startup") == {}
        assert stopped.is_set()
    finally:
        finish.set()
        runtime.close()


async def test_headless_corrupt_page_stays_read_only_without_browser(
    api_client, tmp_path, monkeypatch
):
    path = tmp_path / "damaged.sqlite3"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE sample (id INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO sample VALUES (1)")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
    # The schema on page one remains readable. Only the table page is damaged.
    with path.open("r+b") as handle:
        handle.seek(page_size)
        handle.write(bytes(32))
    damaged = path.read_bytes()
    settings = Settings(
        _env_file=None,
        database_url=f"sqlite:///{path.as_posix()}",
        document_storage_path=tmp_path / "documents",
        raw_data_storage_path=tmp_path / "raw",
    )
    runtime = OwnedRuntime(tmp_path / "shutdown.json", settings.database_url)
    for key, value in runtime.environment.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("LICITA_CONTROL_OPEN_PANEL", "0")
    monkeypatch.setattr(sqlite_integrity, "local_application_dir", lambda: tmp_path)
    engine = create_database_engine(settings.database_url)
    monkeypatch.setattr(main, "engine", engine)
    monkeypatch.setattr(main, "get_settings", lambda: settings)
    monkeypatch.setattr(main, "configure_logging", lambda level: None)
    monkeypatch.setattr(main, "reconcile_stale_crawls", AsyncMock())
    state = main.app.state
    monkeypatch.setattr(state, "pending_integrity", (path, database_stamp(path)), raising=False)
    monkeypatch.setattr(state, "integrity_phase", "ready", raising=False)
    monkeypatch.setattr(state, "shutdown", None, raising=False)
    try:
        async with main.lifespan(main.app):
            await asyncio.wait_for(state.verification, timeout=5)
            status = await api_client.get("/api/application/integrity")
            assert status.json() == {"phase": "failed"}
            assert (await api_client.post("/api/probe")).status_code == 503
            assert runtime.channel.read("startup") == {}
            main.reconcile_stale_crawls.assert_not_awaited()
            assert not sqlite_integrity.integrity_receipt(path).exists()
        assert path.read_bytes() == damaged
    finally:
        runtime.close()
        await engine.dispose()
