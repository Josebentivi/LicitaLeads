"""A inicialização valida o banco temporário antes de liberar o servidor."""

import sqlite3
import sys
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import run
from app import database, sqlite_integrity
from app.config import Settings
from app.runtime_control import ROLE_ENV, OwnedRuntime


def _set_revision(path, revision):
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("CREATE TABLE IF NOT EXISTS alembic_version (version_num TEXT)")
        connection.execute("DELETE FROM alembic_version")
        if revision is not None:
            connection.execute("INSERT INTO alembic_version VALUES (?)", (revision,))


@pytest.fixture
def startup(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "startup.sqlite3"
    url = f"sqlite:///{path.as_posix()}"
    monkeypatch.setenv("DATABASE_URL", url)
    settings = Settings(_env_file=None, database_url=url)
    monkeypatch.setattr(run, "get_settings", lambda: settings)
    monkeypatch.setattr(database, "engine", database.create_database_engine(url))
    head = Mock(return_value="current")
    monkeypatch.setattr(
        run.ScriptDirectory, "from_config", lambda config: SimpleNamespace(get_current_head=head)
    )
    migrate = Mock(side_effect=lambda: _set_revision(path, "current"))
    monkeypatch.setattr(run, "_run_migrations", migrate)
    monkeypatch.setattr(sys, "argv", ["run.py", "--migrate", "--reload"])
    monkeypatch.setattr(run, "configure_uvicorn_loop", Mock(return_value="none"))
    server = Mock()
    monkeypatch.setattr(run, "uvicorn", server)
    return SimpleNamespace(path=path, settings=settings, migrate=migrate, head=head, server=server)


def test_current_database_skips_alembic_and_preserves_reload(startup):
    _set_revision(startup.path, "current")
    run.main()
    startup.migrate.assert_not_called()
    startup.head.assert_called_once_with()
    run.configure_uvicorn_loop.assert_called_once_with(startup.settings.database_url)
    startup.server.run.assert_called_once_with(
        "app.main:app",
        host=startup.settings.app_host,
        port=startup.settings.app_port,
        reload=True,
        loop="none",
    )


@pytest.mark.parametrize("initial", ["missing", None, "old"])
def test_migrate_upgrades_empty_or_outdated_database(startup, initial):
    if initial != "missing":
        _set_revision(startup.path, initial)
    run.main()
    startup.migrate.assert_called_once_with()
    startup.head.assert_called_once_with()
    startup.server.run.assert_called_once()


def test_failed_revalidation_blocks_startup_even_after_successful_command(startup):
    _set_revision(startup.path, "old")
    startup.migrate.side_effect = None
    with pytest.raises(SystemExit, match="old.*current"):
        run.main()
    startup.migrate.assert_called_once_with()
    startup.server.run.assert_not_called()


def test_migration_failure_blocks_startup(startup):
    startup.migrate.side_effect = RuntimeError("Database migration failed")
    with pytest.raises(SystemExit, match="Database migration failed"):
        run.main()
    startup.migrate.assert_called_once_with()
    startup.server.run.assert_not_called()


@pytest.mark.parametrize("initial", ["missing", "old"])
def test_without_migrate_missing_or_outdated_revision_is_blocked(startup, initial, monkeypatch):
    if initial != "missing":
        _set_revision(startup.path, initial)
    monkeypatch.setattr(sys, "argv", ["run.py", "--reload"])
    with pytest.raises(SystemExit, match="--migrate"):
        run.main()
    startup.migrate.assert_not_called()
    startup.server.run.assert_not_called()


def test_inaccessible_database_never_triggers_migration(startup, monkeypatch):
    # Reject a directory before starting the driver's background connection thread.
    startup.path.mkdir()
    connect = Mock(side_effect=AssertionError("invalid database path"))
    monkeypatch.setattr(database.engine.dialect, "connect", connect)
    with pytest.raises(SystemExit, match="(?i)acesso.*pasta"):
        run.main()
    connect.assert_not_called()
    startup.migrate.assert_not_called()
    startup.server.run.assert_not_called()


def test_plain_startup_keeps_launcher_shutdown_callback(startup, monkeypatch):
    _set_revision(startup.path, "current")
    monkeypatch.setattr(sys, "argv", ["run.py"])
    app = SimpleNamespace(state=SimpleNamespace())
    monkeypatch.setitem(sys.modules, "app.main", SimpleNamespace(app=app))
    run.main()
    startup.migrate.assert_not_called()
    startup.server.Config.assert_called_once_with(
        app, host=startup.settings.app_host, port=startup.settings.app_port, loop="none"
    )
    server = startup.server.Server.return_value
    server.run.assert_called_once()
    app.state.request_server_exit()
    assert server.should_exit is True


@pytest.fixture
def managed(startup, monkeypatch, tmp_path):
    runtime = OwnedRuntime(tmp_path / "shutdown.json", startup.settings.database_url)
    for key, value in runtime.environment.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv(ROLE_ENV, "api")
    monkeypatch.setenv("LICITA_CONTROL_INTEGRITY", "auto")
    monkeypatch.setattr(sqlite_integrity, "local_application_dir", lambda: tmp_path / "local")
    monkeypatch.setattr(sqlite_integrity, "INTEGRITY_CACHE_MIN_BYTES", 1)
    try:
        yield startup
    finally:
        runtime.close()


def test_managed_current_schema_defers_full_scan_and_force_revokes_cache(managed, monkeypatch):
    _set_revision(managed.path, "current")
    scan = Mock(side_effect=AssertionError("preflight must not scan this database"))
    monkeypatch.setattr(run, "verify_database", scan)
    expected = (managed.path, run.database_stamp(managed.path))
    assert run.run_database_async(run._check_database_schema(migrate=True)) == expected
    assert sqlite_integrity.verify_database(managed.path, run.threading.Event()) == "ready"
    assert run.run_database_async(run._check_database_schema(migrate=True)) is None
    monkeypatch.setenv("LICITA_CONTROL_INTEGRITY", "force")
    assert run.run_database_async(run._check_database_schema(migrate=True)) == expected
    assert not run.integrity_receipt(managed.path).exists()
    managed.migrate.assert_not_called()
    scan.assert_not_called()


@pytest.mark.parametrize("outcome", ["ready", "changed", "failed", "error"])
def test_managed_migration_requires_prior_approval(managed, monkeypatch, outcome):
    _set_revision(managed.path, "old")

    def check(path, stop, *, expected):
        managed.migrate.assert_not_called()
        assert expected == run.database_stamp(path)
        return outcome

    monkeypatch.setattr(run, "verify_database", check)
    if outcome == "ready":
        assert run.run_database_async(run._check_database_schema(migrate=True)) is None
        managed.migrate.assert_called_once_with()
    else:
        with pytest.raises(RuntimeError, match="Migração cancelada"):
            run.run_database_async(run._check_database_schema(migrate=True))
        managed.migrate.assert_not_called()


def test_unreadable_header_is_preserved_and_never_migrated(managed):
    contents = b"not an SQLite database" * 100
    managed.path.write_bytes(contents)
    with pytest.raises(RuntimeError, match="preservado"):
        run.run_database_async(run._check_database_schema(migrate=True))
    managed.migrate.assert_not_called()
    assert managed.path.read_bytes() == contents


def test_managed_schema_check_rejects_missing_control_channel(managed, monkeypatch):
    _set_revision(managed.path, "current")
    monkeypatch.delenv("LICITA_CONTROL_INSTANCE")
    with pytest.raises(RuntimeError, match="difere"):
        run.run_database_async(run._check_database_schema(migrate=True))
    managed.migrate.assert_not_called()
