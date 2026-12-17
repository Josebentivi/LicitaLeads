"""Unit tests for the one-click launcher helpers."""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import sqlite_integrity
from app.runtime_control import RuntimeChannel, atomic_json

LAUNCHER_PATH = Path(__file__).resolve().parents[2] / "scripts" / "launcher.py"


def _load_launcher() -> object:
    spec = importlib.util.spec_from_file_location("licita_launcher", LAUNCHER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


launcher = _load_launcher()


def test_control_file_retries_windows_reader_conflict(monkeypatch, tmp_path):
    path = tmp_path / "launcher.json"
    atomic_json(path, {"phase": "cancelling"})
    replace = os.replace
    attempts = 0

    def conflicting_replace(source, target):
        nonlocal attempts
        if target == path:
            attempts += 1
            if attempts == 1:
                error = PermissionError("arquivo aberto por um leitor")
                error.winerror = 5
                raise error
        replace(source, target)

    monkeypatch.setattr(os, "replace", conflicting_replace)
    atomic_json(path, {"phase": "complete"})

    assert attempts == 2
    assert json.loads(path.read_text(encoding="utf-8")) == {"phase": "complete"}
    assert not list(tmp_path.glob(".control-*"))


def test_shutdown_supervisor_keeps_request_and_writes_only_phase_changes(monkeypatch, tmp_path):
    channel = RuntimeChannel(tmp_path, "instance")
    receipt = tmp_path / "receipt.json"
    channel.write("manifest", {"receipt": str(receipt)})
    channel.write("request", {"requested_at": 100})
    channel.write("api", {"phase": "drained"})
    atomic_json(receipt, {"cleanup_complete": True})
    read, write = channel.read, channel.write
    request_reads = 0
    phases = []
    clock = 100.0

    def read_once(name):
        nonlocal request_reads
        if name == "request":
            request_reads += 1
            if request_reads > 1:
                return {}
        return read(name)

    def record(name, value):
        phases.append(value["phase"])
        write(name, value)

    def sleep(seconds):
        nonlocal clock
        clock += seconds

    monkeypatch.setattr(channel, "read", read_once)
    monkeypatch.setattr(channel, "write", record)
    monkeypatch.setattr(
        launcher, "time", SimpleNamespace(time=lambda: clock, monotonic=lambda: clock, sleep=sleep)
    )
    process = SimpleNamespace(
        poll=lambda: 0 if channel.read("launcher").get("phase") == "exit" else None
    )

    assert launcher._wait_for_server(process, SimpleNamespace(channel=channel), None) == 0
    assert request_reads == 1
    assert phases == ["complete", "exit"]
    stored = channel.receipt()
    assert stored["cleanup_complete"] and stored["forced"] == [] and stored["finished_at"] > 100


def test_venv_python_path_matches_platform() -> None:
    path = launcher._venv_python_path(Path("repo/.venv"))
    expected_directory = "Scripts" if os.name == "nt" else "bin"
    assert path.parent.name == expected_directory
    assert path.name.startswith("python")


def test_hash_inputs_tracks_pyproject_and_python_version(tmp_path: Path) -> None:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text("[project]\nname = 'a'\n", encoding="utf-8")
    first = launcher._hash_inputs(pyproject, (3, 12, 0))
    assert first == launcher._hash_inputs(pyproject, (3, 12, 0))
    assert first != launcher._hash_inputs(pyproject, (3, 12, 1))
    pyproject.write_text("[project]\nname = 'b'\n", encoding="utf-8")
    assert first != launcher._hash_inputs(pyproject, (3, 12, 0))


def test_needs_install_compares_hash_and_optional_extras(tmp_path: Path) -> None:
    state = tmp_path / ".bootstrap-state.json"
    assert launcher._needs_install(state, "abc")
    state.write_text(json.dumps({"inputs_sha256": "abc"}), encoding="utf-8")
    assert not launcher._needs_install(state, "abc")
    assert launcher._needs_install(state, "other")
    assert launcher._needs_install(state, "abc", include_dev=True)
    assert launcher._needs_install(state, "abc", include_ocr=True)
    state.write_text(
        json.dumps({"inputs_sha256": "abc", "include_dev": True, "include_ocr": True}),
        encoding="utf-8",
    )
    assert not launcher._needs_install(state, "abc", include_dev=True, include_ocr=True)
    state.write_text("not-json", encoding="utf-8")
    assert launcher._needs_install(state, "abc")


def test_confirm_accepts_portuguese_answers() -> None:
    assert launcher._confirm("?", input_fn=lambda _: "")
    assert launcher._confirm("?", input_fn=lambda _: "s")
    assert launcher._confirm("?", input_fn=lambda _: "SIM")
    assert launcher._confirm("?", input_fn=lambda _: "yes")
    assert not launcher._confirm("?", input_fn=lambda _: "n")
    assert not launcher._confirm("?", input_fn=lambda _: "nao")


def test_browser_host_maps_wildcards_to_localhost() -> None:
    assert launcher._browser_host("") == "127.0.0.1"
    assert launcher._browser_host("0.0.0.0") == "127.0.0.1"  # noqa: S104
    assert launcher._browser_host("::") == "127.0.0.1"
    assert launcher._browser_host("localhost") == "localhost"


def test_sqlite_database_path_resolution(tmp_path: Path) -> None:
    assert launcher._sqlite_database_path("sqlite:///./data/app.db", tmp_path) == (
        tmp_path / "data" / "app.db"
    )
    assert (
        launcher._sqlite_database_path("sqlite+aiosqlite:///./data/app.db", tmp_path)
        == tmp_path / "data" / "app.db"
    )
    assert launcher._sqlite_database_path("postgresql+psycopg://u:p@host/db", tmp_path) is None
    assert launcher._sqlite_database_path("sqlite://", tmp_path) is None
    assert launcher._sqlite_database_path("sqlite:///:memory:", tmp_path) is None


def test_synced_location_detection() -> None:
    assert launcher._looks_like_cloud_sync_path(Path("G:/Meu Drive/projetos/LicitaLeads"))
    assert launcher._looks_like_cloud_sync_path(Path("C:/Users/x/My Drive/LicitaLeads"))
    assert launcher._looks_like_cloud_sync_path(Path("D:/Google Drive/LicitaLeads"))
    assert launcher._looks_like_cloud_sync_path(Path("C:/Users/x/OneDrive/LicitaLeads"))
    assert launcher._looks_like_cloud_sync_path(Path("C:/Users/x/OneDrive - Contoso/LicitaLeads"))
    assert launcher._looks_like_cloud_sync_path(Path("C:/Users/x/onedrive/licitaleads"))
    assert not launcher._looks_like_cloud_sync_path(Path("C:/dev/licitaleads"))
    assert not launcher._looks_like_cloud_sync_path(Path("C:/dev/onedrive-tools"))


def test_is_synced_location_detects_onedrive_environment(monkeypatch, tmp_path: Path) -> None:
    root = tmp_path / "sync" / "LicitaLeads"
    root.mkdir(parents=True)
    monkeypatch.setenv("OneDrive", str(tmp_path / "sync"))
    monkeypatch.delenv("OneDriveConsumer", raising=False)
    monkeypatch.delenv("OneDriveCommercial", raising=False)
    assert launcher._is_synced_location(root)


def test_relative_sqlite_filename_detection() -> None:
    assert launcher._relative_sqlite_filename("sqlite:///./data/app.db") == "app.db"
    assert launcher._relative_sqlite_filename("sqlite+aiosqlite:///./data/app.db") == "app.db"
    assert launcher._relative_sqlite_filename("postgresql+psycopg://u:p@host/db") is None
    assert launcher._relative_sqlite_filename("sqlite:///:memory:") is None
    assert launcher._relative_sqlite_filename("sqlite://") is None
    absolute = Path("C:/app/app.db") if os.name == "nt" else Path("/opt/app/app.db")
    assert launcher._relative_sqlite_filename(f"sqlite:///{absolute.as_posix()}") is None


def test_database_override_redirects_only_relative_sqlite(monkeypatch) -> None:
    monkeypatch.setattr(launcher, "_is_synced_location", lambda root: True)
    override, notice = launcher._database_override(
        {"database_url": "sqlite:///./data/app.db"},
        migrate=False,
    )
    assert override["DATABASE_URL"].endswith("/app.db")
    assert notice and "disco local" in notice
    assert launcher._database_override(
        {"database_url": "postgresql+psycopg://u:p@host/db"},
        migrate=False,
    ) == ({}, None)
    absolute = Path("C:/app/app.db") if os.name == "nt" else Path("/opt/app/app.db")
    assert launcher._database_override(
        {"database_url": f"sqlite:///{absolute.as_posix()}"},
        migrate=False,
    ) == ({}, None)


def _make_database(path: Path, *, rows: int = 1) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    try:
        connection.execute("CREATE TABLE sample (value TEXT)")
        connection.executemany(
            "INSERT INTO sample (value) VALUES (?)",
            [(f"dados-{index}",) for index in range(rows)],
        )
        connection.commit()
    finally:
        connection.close()


def _corrupt_database(path: Path) -> None:
    with path.open("r+b") as handle:
        handle.write(b"\x00" * 100)


def test_migrate_database_copies_without_overwriting(tmp_path: Path) -> None:
    source = tmp_path / "repo.db"
    _make_database(source)
    with sqlite3.connect(source) as connection:
        connection.execute("UPDATE sample SET value = 'dados'")
    destination = tmp_path / "local" / "local.db"
    assert launcher._migrate_database(source, destination)
    with sqlite3.connect(destination) as connection:
        assert connection.execute("SELECT value FROM sample").fetchone() == ("dados",)
    assert not launcher._migrate_database(source, destination)
    assert not launcher._migrate_database(tmp_path / "missing.db", tmp_path / "other.db")


def test_sqlite_integrity_check_detects_corruption(tmp_path: Path) -> None:
    healthy = tmp_path / "healthy.db"
    _make_database(healthy)
    assert launcher._sqlite_integrity_ok(healthy)
    corrupt = tmp_path / "corrupt.db"
    _make_database(corrupt)
    _corrupt_database(corrupt)
    assert not launcher._sqlite_integrity_ok(corrupt)
    assert not launcher._sqlite_integrity_ok(tmp_path / "missing.db")


@pytest.fixture
def verified_database(tmp_path, monkeypatch):
    """Exercise the large-file path with real SQLite and a local receipt."""
    path = tmp_path / "example.db"
    _make_database(path, rows=1500)
    monkeypatch.setattr(sqlite_integrity, "INTEGRITY_CACHE_MIN_BYTES", 1)
    monkeypatch.setattr(sqlite_integrity, "local_application_dir", lambda: tmp_path)
    statements = []
    connect = sqlite3.connect

    def traced(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(launcher.sqlite3, "connect", traced)
    assert launcher._repair_local_database(path) is None
    assert statements.count("PRAGMA integrity_check") == 1
    statements.clear()
    return path, statements


def test_unchanged_database_reuses_check_but_still_reads_schema(verified_database):
    path, statements = verified_database
    assert launcher._repair_local_database(path) is None
    assert "PRAGMA integrity_check" not in statements
    assert any("sqlite_schema" in sql for sql in statements)
    assert launcher._repair_local_database(path, force_check=True) is None
    assert statements.count("PRAGMA integrity_check") == 1


@pytest.mark.parametrize("change", ["write", "missing", "expired", "invalid", "future", "replace"])
def test_only_a_recent_check_of_this_file_is_reused(verified_database, change):
    path, statements = verified_database
    receipt = sqlite_integrity.integrity_receipt(path)
    if change == "write":
        with closing(sqlite3.connect(path)) as db:
            db.execute("UPDATE sample SET value = 'changed' WHERE rowid = 1")
            db.commit()
    elif change == "replace":
        copy = path.with_suffix(".other")
        copy.write_bytes(path.read_bytes())
        copy.replace(path)
    elif change == "missing":
        receipt.unlink()
    elif change == "invalid":
        receipt.write_text("{", encoding="utf-8")
    else:
        data = json.loads(receipt.read_text(encoding="utf-8"))
        data["checked_at"] = 0 if change == "expired" else data["checked_at"] + 3600
        atomic_json(receipt, data)
    assert launcher._repair_local_database(path) is None
    assert statements.count("PRAGMA integrity_check") == 1


def test_partial_corruption_invalidates_prior_check(verified_database):
    path, statements = verified_database
    timestamp = path.stat().st_mtime_ns
    with closing(sqlite3.connect(path)) as db:
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
    with path.open("r+b") as handle:
        handle.seek(page_size * 2)
        handle.write(bytes(32))
    os.utime(path, ns=(timestamp, timestamp + 2_000_000_000))
    assert not launcher._sqlite_integrity_ok(path, reuse_verified=True)
    assert "PRAGMA integrity_check" in statements


def test_uncheckpointed_changes_prevent_reuse(verified_database):
    path, statements = verified_database
    with closing(sqlite3.connect(path)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("INSERT INTO sample VALUES ('new')")
        writer.commit()
        assert sqlite_integrity.database_signature(path) is None
        assert launcher._repair_local_database(path) is None
        assert statements.count("PRAGMA integrity_check") == 1


def test_io_failure_does_not_quarantine_a_database(verified_database, monkeypatch):
    path, _ = verified_database

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("unavailable")

    monkeypatch.setattr(launcher.sqlite3, "connect", fail)
    with pytest.raises(launcher.LauncherError, match="preservado"):
        launcher._repair_local_database(path)
    assert path.is_file() and not list(path.parent.glob("*.corrupt-*"))


def test_recover_sqlite_rebuilds_readable_data(tmp_path: Path) -> None:
    source = tmp_path / "source.db"
    _make_database(source, rows=3)
    destination = tmp_path / "local" / "recovered.db"
    assert launcher._recover_sqlite(source, destination)
    with sqlite3.connect(destination) as connection:
        assert connection.execute("SELECT COUNT(*) FROM sample").fetchone() == (3,)
    assert not launcher._recover_sqlite(tmp_path / "missing.db", tmp_path / "never.db")
    assert not (tmp_path / "never.db").exists()


def test_repair_local_database_quarantines_unrecoverable(tmp_path: Path) -> None:
    database = tmp_path / "data" / "app.db"
    _make_database(database)
    assert launcher._repair_local_database(database) is None
    _corrupt_database(database)
    notice = launcher._repair_local_database(database)
    assert notice is not None and "nao pode ser recuperado" in notice
    assert not database.exists()
    assert len(list(database.parent.glob("app.corrupt-*.db"))) == 1


def test_database_override_quarantines_corrupt_legacy(monkeypatch, tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    local = tmp_path / "local"
    legacy = repo / "data" / "app.db"
    _make_database(legacy)
    _corrupt_database(legacy)
    monkeypatch.setattr(launcher, "REPO_ROOT", repo)
    monkeypatch.setattr(launcher, "_is_synced_location", lambda root: True)
    monkeypatch.setattr(launcher, "_local_data_dir", lambda: local)
    override, notice = launcher._database_override(
        {"database_url": "sqlite:///./data/app.db"},
        migrate=True,
    )
    assert override["DATABASE_URL"] == f"sqlite:///{(local / 'app.db').as_posix()}"
    assert notice is not None and "corrompido" in notice
    assert not legacy.exists()
    assert len(list(legacy.parent.glob("app.corrupt-*.db"))) == 1
    assert not (local / "app.db").exists()


def test_parse_args_defaults_and_flags() -> None:
    defaults = launcher._parse_args([])
    assert not defaults.check
    assert not defaults.verify_db
    assert launcher._parse_args(["--verify-db"]).verify_db
    assert not defaults.no_browser
    assert not defaults.no_scheduler
    assert defaults.dev
    assert defaults.ocr
    assert defaults.venv is None
    flags = launcher._parse_args(
        ["--check", "--no-scheduler", "--no-dev", "--no-ocr", "--venv", "C:/tmp/venv"]
    )
    assert flags.check
    assert flags.no_scheduler
    assert not flags.dev
    assert not flags.ocr
    assert flags.venv == Path("C:/tmp/venv")
    explicit = launcher._parse_args(["--dev", "--ocr"])
    assert explicit.dev and explicit.ocr


def test_stop_orphan_scheduler_removes_dead_pidfile(tmp_path: Path, monkeypatch) -> None:
    pidfile = tmp_path / "scheduler.pid"
    pidfile.write_text("424242", encoding="utf-8")
    monkeypatch.setattr(launcher, "SCHEDULER_PID", pidfile)
    monkeypatch.setattr(launcher, "_pid_is_python", lambda pid: False)

    launcher._stop_orphan_scheduler()

    assert not pidfile.exists()


def test_stop_orphan_scheduler_kills_live_python(tmp_path: Path, monkeypatch) -> None:
    pidfile = tmp_path / "scheduler.pid"
    pidfile.write_text("424242", encoding="utf-8")
    monkeypatch.setattr(launcher, "SCHEDULER_PID", pidfile)
    monkeypatch.setattr(launcher, "_pid_is_python", lambda pid: True)
    commands: list[list[str]] = []

    def fake_run(args: list[str], **_kwargs: object) -> SimpleNamespace:
        commands.append(args)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(launcher.subprocess, "run", fake_run)

    launcher._stop_orphan_scheduler()

    assert commands and "424242" in commands[0]
    assert not pidfile.exists()


def test_scheduler_stop_removes_its_own_pidfile(tmp_path: Path, monkeypatch) -> None:
    pidfile = tmp_path / "scheduler.pid"
    pidfile.write_text("424242", encoding="utf-8")
    monkeypatch.setattr(launcher, "SCHEDULER_PID", pidfile)
    scheduler = launcher._Scheduler()
    scheduler.process = SimpleNamespace(pid=424242, poll=lambda: 0)

    scheduler.stop()

    assert not pidfile.exists()


def test_scheduler_needs_ready_signal_from_its_own_api(tmp_path, monkeypatch):
    channel = RuntimeChannel(tmp_path, "current")
    scheduler = launcher._Scheduler()
    scheduler.pending = (tmp_path / "python", {})
    starts = []
    monkeypatch.setattr(scheduler, "start", lambda python, env: starts.append(python))
    scheduler.start_if_ready(channel)
    RuntimeChannel(tmp_path, "stale").write("startup", {"phase": "ready"})
    scheduler.start_if_ready(channel)
    channel.write("startup", {"phase": "failed"})
    scheduler.start_if_ready(channel)
    assert not starts
    channel.write("startup", {"phase": "ready"})
    scheduler.start_if_ready(channel)
    scheduler.start_if_ready(channel)
    assert starts == [tmp_path / "python"]


@pytest.mark.parametrize("replaced", [True, False])
def test_scheduler_pid_cleanup_rechecks_ownership_after_sharing_violation(
    tmp_path, monkeypatch, replaced
):
    marker = tmp_path / "scheduler.pid"
    marker.write_text("424242", encoding="utf-8")
    monkeypatch.setattr(launcher, "SCHEDULER_PID", marker)
    unlink = Path.unlink
    busy = True

    def synced_unlink(path, *args, **kwargs):
        nonlocal busy
        if path == marker and busy:
            busy = False
            if replaced:
                marker.write_text("123456", encoding="utf-8")
            raise PermissionError("sharing violation")
        return unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", synced_unlink)
    scheduler = launcher._Scheduler()
    scheduler.process = SimpleNamespace(pid=424242, poll=lambda: 0)
    scheduler.stop()
    assert marker.exists() is replaced
    if replaced:
        assert marker.read_text(encoding="utf-8") == "123456"


def test_ocr_extra_check_runs_import_in_venv(monkeypatch, tmp_path: Path) -> None:
    commands: list[str] = []

    def fake_snippet(venv_python: Path, snippet: str, **_kwargs: object) -> SimpleNamespace:
        commands.append(snippet)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(launcher, "_run_snippet", fake_snippet)

    assert launcher._ocr_extra_ok(tmp_path / "python")
    assert commands == ["import PIL, pytesseract"]


def test_tesseract_lookup_accepts_common_windows_path(monkeypatch, tmp_path: Path) -> None:
    executable = tmp_path / "Tesseract-OCR" / "tesseract.exe"
    executable.parent.mkdir()
    executable.write_text("", encoding="utf-8")
    monkeypatch.setattr(launcher.shutil, "which", lambda _name: None)
    monkeypatch.setattr(launcher, "TESSERACT_FALLBACK_PATHS", ())
    monkeypatch.setenv("ProgramFiles", str(tmp_path))

    assert launcher._tesseract_command() == str(executable)


def test_check_does_not_provision_python(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(launcher, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(launcher.sys, "version_info", (3, 13, 0))
    monkeypatch.setattr(launcher, "_default_venv_dir", lambda: tmp_path / "missing-venv")
    monkeypatch.setattr(
        launcher,
        "_ensure_python312",
        lambda: (_ for _ in ()).throw(AssertionError("installer must not run")),
    )
    monkeypatch.chdir(tmp_path)
    assert launcher.main(["--check"]) == 1
    assert not list(tmp_path.iterdir())
    assert "nenhuma instalacao" in capsys.readouterr().out


def test_database_diagnostic_does_not_create_wal_sidecars(tmp_path):
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    database = tmp_path / "diagnostic.sqlite3"
    head = ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE alembic_version (version_num TEXT)")
        connection.execute("INSERT INTO alembic_version VALUES (?)", (head,))
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    result = launcher._run_snippet(
        Path(sys.executable),
        launcher.DATABASE_SNIPPET,
        env={
            "APP_ENV": "test",
            "DATABASE_URL": f"sqlite:///{database.as_posix()}",
            "PYTHONDONTWRITEBYTECODE": "1",
        },
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before


def test_database_diagnostic_does_not_open_missing_database(tmp_path):
    database = tmp_path / "missing-parent" / "missing.sqlite3"
    result = launcher._run_snippet(
        Path(sys.executable),
        launcher.DATABASE_SNIPPET,
        env={
            "APP_ENV": "test",
            "DATABASE_URL": f"sqlite:///{database.as_posix()}",
            "PYTHONDONTWRITEBYTECODE": "1",
        },
    )
    assert result.returncode == 1
    assert not database.parent.exists()


def test_database_diagnostic_reports_active_wal_without_opening_it(tmp_path):
    database = tmp_path / "active.sqlite3"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE sentinel (value TEXT)")
        connection.commit()
        before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
        result = launcher._run_snippet(
            Path(sys.executable),
            launcher.DATABASE_SNIPPET,
            env={
                "APP_ENV": "test",
                "DATABASE_URL": f"sqlite:///{database.as_posix()}",
                "PYTHONDONTWRITEBYTECODE": "1",
            },
        )
        assert result.returncode == 1
        assert "WAL ativo" in result.stdout
        assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before
