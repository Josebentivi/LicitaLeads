"""Offline SQLite checks. Databases and receipts always live under tmp_path."""

import hashlib
import json
import sqlite3
import threading
import time
from contextlib import closing

import pytest

from app import sqlite_integrity as integrity


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setattr(integrity, "local_application_dir", lambda: tmp_path / "cache")
    monkeypatch.setattr(integrity, "INTEGRITY_CACHE_MIN_BYTES", 1)
    path = tmp_path / "coleta #1.db"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE sample (value TEXT)")
        db.executemany("INSERT INTO sample VALUES (?)", [(f"row-{i}",) for i in range(1500)])
    return path


def verified_receipt(database):
    assert integrity.verify_database(database, threading.Event()) == "ready"
    receipt = integrity.integrity_receipt(database)
    assert receipt.is_file()
    return receipt


def test_full_read_only_scan_uses_launcher_signature_and_rechecks_on_demand(database, monkeypatch):
    info = database.stat()
    identity = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
    original = database.read_bytes()
    expected = hashlib.sha256(repr(identity).encode("ascii") + original[:100]).hexdigest()
    assert integrity.database_signature(database) == expected
    receipt = verified_receipt(database)
    assert receipt.parent == database.parent / "cache" / "integrity"
    assert integrity.recent_check(receipt, expected)
    assert not integrity.recent_check(receipt, "different")
    connect = sqlite3.connect
    statements = []

    def traced(url, **options):
        assert not receipt.exists()
        assert url == database.resolve().as_uri() + "?mode=ro"
        assert options["uri"] and options["timeout"] <= 1
        db = connect(url, **options)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(integrity.sqlite3, "connect", traced)
    assert verified_receipt(database) == receipt
    assert statements.count("PRAGMA data_version") == 2
    assert "PRAGMA query_only=ON" in statements
    assert "PRAGMA mmap_size=0" in statements
    assert statements.count("PRAGMA integrity_check") == 1
    assert "PRAGMA quick_check" not in statements
    assert database.read_bytes() == original


def test_legacy_quick_check_receipts_cannot_authorize_reuse(database):
    receipt = verified_receipt(database)
    signature = integrity.database_signature(database)
    data = json.loads(receipt.read_text(encoding="utf-8"))
    assert data.pop("check") == "integrity_check"
    for legacy in (data, {**data, "check": "quick_check"}):
        receipt.write_text(json.dumps(legacy), encoding="utf-8")
        assert not integrity.recent_check(receipt, signature)


def test_receipt_rejects_expired_future_and_malformed_data(database):
    receipt = verified_receipt(database)
    signature = integrity.database_signature(database)
    data = json.loads(receipt.read_text(encoding="utf-8"))
    assert data["check"] == "integrity_check"
    for at in (time.time() - 7 * 86400, time.time() + 120, "today", False):
        receipt.write_text(json.dumps({**data, "checked_at": at}), encoding="utf-8")
        assert not integrity.recent_check(receipt, signature)
    receipt.write_text("{", encoding="utf-8")
    assert not integrity.recent_check(receipt, signature)


def test_small_database_and_empty_wal_have_stable_stamp_but_no_receipt(database, monkeypatch):
    receipt = verified_receipt(database)
    monkeypatch.setattr(integrity, "INTEGRITY_CACHE_MIN_BYTES", 64 * 1024 * 1024)
    before = integrity.database_stamp(database)
    assert before is not None and integrity.database_signature(database) is None
    assert integrity.verify_database(database, threading.Event()) == "ready"
    assert not receipt.exists()
    database.with_suffix(".db-wal").touch()
    database.with_suffix(".db-shm").write_bytes(b"shared memory")
    assert integrity.database_stamp(database) == before
    database.with_suffix(".db-journal").write_bytes(b"pending journal")
    assert integrity.database_stamp(database) != before


def test_stable_uncheckpointed_wal_is_checked_but_never_cached(database):
    receipt = verified_receipt(database)
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("INSERT INTO sample VALUES ('new')")
        writer.commit()
        before = integrity.database_stamp(database)
        assert before and before.wal and integrity.database_signature(database) is None
        assert integrity.verify_database(database, threading.Event(), expected=before) == "ready"
        assert before == integrity.database_stamp(database)
        assert not receipt.exists()


def test_expected_stamp_mismatch_invalidates_receipt_before_scanning(database, monkeypatch):
    receipt = verified_receipt(database)
    expected = integrity.database_stamp(database)
    assert expected is not None
    with closing(sqlite3.connect(database)) as writer, writer:
        writer.execute("INSERT INTO sample VALUES ('after startup')")
    assert integrity.database_stamp(database) != expected

    def unexpected_scan(path, stop):
        pytest.fail("A changed database must be rejected before starting the scan")

    monkeypatch.setattr(integrity, "_scan", unexpected_scan)
    assert integrity.verify_database(database, threading.Event(), expected=expected) == "changed"
    assert not receipt.exists()


def test_data_version_detects_wal_commit_even_if_file_metadata_looks_unchanged(
    database, monkeypatch
):
    receipt = verified_receipt(database)
    connect = sqlite3.connect
    with closing(connect(database)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("INSERT INTO sample VALUES ('before')")
        writer.commit()
        stamp = integrity.database_stamp(database)
        monkeypatch.setattr(integrity, "database_stamp", lambda path: stamp)

        def on_statement(statement):
            if statement == "PRAGMA integrity_check":
                writer.execute("INSERT INTO sample VALUES ('during')")
                writer.commit()

        def traced(*args, **options):
            db = connect(*args, **options)
            db.set_trace_callback(on_statement)
            return db

        monkeypatch.setattr(integrity.sqlite3, "connect", traced)
        assert integrity.verify_database(database, threading.Event()) == "changed"
        assert writer.execute("SELECT count(*) FROM sample WHERE value='during'").fetchone() == (1,)
        assert not receipt.exists()


@pytest.mark.parametrize("sidecar", [False, True], ids=["replacement", "wal"])
def test_file_change_invalidates_scan_even_after_success(database, monkeypatch, sidecar):
    receipt = verified_receipt(database)
    scan = integrity._scan

    def change(path, stop):
        result = scan(path, stop)
        if sidecar:
            path.with_suffix(".db-wal").write_bytes(b"new WAL")
        else:
            copy = path.with_suffix(".replacement")
            copy.write_bytes(path.read_bytes())
            copy.replace(path)
        return result

    monkeypatch.setattr(integrity, "_scan", change)
    assert integrity.verify_database(database, threading.Event()) == "changed"
    assert not receipt.exists()


@pytest.mark.parametrize("header", [True, False], ids=["invalid-header", "damaged-page"])
def test_corruption_is_detected_without_repair_or_receipt(database, header):
    receipt = verified_receipt(database)
    with closing(sqlite3.connect(database)) as db:
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
    with database.open("r+b") as stream:
        stream.seek(0 if header else page_size * 2)
        stream.write(bytes(32))
    damaged = database.read_bytes()
    assert integrity.verify_database(database, threading.Event()) == "failed"
    assert database.read_bytes() == damaged and not receipt.exists()


def test_integrity_check_catches_index_mismatch_that_quick_check_misses(database):
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE labels (name TEXT NOT NULL)")
        db.execute("INSERT INTO labels VALUES ('stored-A')")
        db.execute("CREATE INDEX ix_labels_name ON labels(name)")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        root_page = db.execute(
            "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='labels'"
        ).fetchone()[0]
    receipt = verified_receipt(database)

    # The one-row table fits in its root page. Change only its value, preserving
    # the byte length, page structure and original index entry.
    offset = (root_page - 1) * page_size
    with database.open("r+b") as stream:
        stream.seek(offset)
        page = stream.read(page_size)
        assert page.count(b"stored-A") == 1
        stream.seek(offset + page.index(b"stored-A"))
        stream.write(b"stored-B")

    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT name FROM labels NOT INDEXED").fetchone() == ("stored-B",)
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert any("ix_labels_name" in row[0] for row in db.execute("PRAGMA integrity_check"))
    assert integrity.verify_database(database, threading.Event()) == "failed"
    assert not receipt.exists()


def test_lock_or_missing_file_is_not_corruption(database):
    receipt = verified_receipt(database)
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("BEGIN EXCLUSIVE")
        assert integrity.verify_database(database, threading.Event()) == "error"
        assert not receipt.exists()
    missing = database.with_suffix(".missing")
    assert integrity.verify_database(missing, threading.Event()) == "error"
    assert not missing.exists()


def test_cancellation_before_start_discards_old_receipt(database):
    receipt = verified_receipt(database)
    stop = threading.Event()
    stop.set()
    assert integrity.verify_database(database, stop) == "cancelled"
    assert not receipt.exists()


def test_progress_handler_interrupts_the_scan(database, monkeypatch):
    receipt = verified_receipt(database)
    stop = threading.Event()
    connect = sqlite3.connect

    class InterruptingConnection(sqlite3.Connection):
        def set_progress_handler(self, handler, steps):
            def cancel():
                stop.set()
                return handler()

            super().set_progress_handler(cancel, steps)

    def interruptible(*args, **options):
        return connect(*args, factory=InterruptingConnection, **options)

    monkeypatch.setattr(integrity.sqlite3, "connect", interruptible)
    assert integrity.verify_database(database, stop) == "cancelled"
    assert stop.is_set() and not receipt.exists()


def test_cancellation_during_atomic_publication_discards_receipt(database, monkeypatch):
    stop = threading.Event()
    publish = integrity.atomic_json

    def cancel(receipt, data):
        stop.set()
        publish(receipt, data)

    monkeypatch.setattr(integrity, "atomic_json", cancel)
    assert integrity.verify_database(database, stop) == "cancelled"
    assert not integrity.integrity_receipt(database).exists()
