"""Read-only SQLite validation shared with the stdlib-only launcher."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from app.runtime_control import atomic_json, local_application_dir

INTEGRITY_CACHE_MIN_BYTES = 64 * 1024 * 1024
INTEGRITY_CACHE_SECONDS = 7 * 24 * 60 * 60


# The stdlib launcher imports these before switching to Python 3.12.
@dataclass(frozen=True)
class _FileStamp:
    identity: tuple[int, int, int, int, int]
    header: bytes


@dataclass(frozen=True)
class DatabaseStamp:
    """Comparable even for small files or databases with uncheckpointed writes."""

    main: _FileStamp
    wal: _FileStamp | None
    journal: _FileStamp | None

    @property
    def signature(self) -> str | None:
        """Reuse only standalone database files, in the original launcher format."""
        _, inode, size, _, _ = self.main.identity
        header = self.main.header
        if (
            self.wal
            or self.journal
            or not inode
            or size < INTEGRITY_CACHE_MIN_BYTES
            or len(header) != 100
            or not header.startswith(b"SQLite format 3\0")
        ):
            return None
        return hashlib.sha256(repr(self.main.identity).encode("ascii") + header).hexdigest()


def _file_stamp(path: Path, info: os.stat_result, header_size: int) -> _FileStamp:
    with path.open("rb") as stream:
        header = stream.read(header_size)
    return _FileStamp(
        (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns), header
    )


def _sidecar(path: Path, suffix: str) -> _FileStamp | None:
    sidecar = path.with_name(path.name + suffix)
    try:
        info = sidecar.stat()
    except FileNotFoundError:
        return None
    # Opening a WAL database for reading can create an empty WAL and a shared-memory file.
    return _file_stamp(sidecar, info, 32) if info.st_size else None


def database_stamp(path: Path) -> DatabaseStamp | None:
    """Return None if the files cannot be inspected. Never equate two missing stamps."""
    try:
        return DatabaseStamp(
            _file_stamp(path, path.stat(), 100),
            _sidecar(path, "-wal"),
            _sidecar(path, "-journal"),
        )
    except OSError:
        return None


def database_signature(path: Path) -> str | None:
    stamp = database_stamp(path)
    return stamp.signature if stamp else None


def integrity_receipt(path: Path) -> Path:
    key = hashlib.sha256(os.fsencode(path.resolve())).hexdigest()
    return local_application_dir() / "integrity" / f"{key}.json"


def recent_check(receipt: Path, signature: str | None) -> bool:
    if not signature:
        return False
    try:
        data = json.loads(receipt.read_text(encoding="utf-8"))
        return (
            isinstance(data, dict)
            and data.get("check") == "integrity_check"
            and data.get("signature") == signature
            and type(data.get("checked_at")) in (int, float)
            and 0 <= time.time() - data["checked_at"] < INTEGRITY_CACHE_SECONDS
        )
    except (OSError, ValueError, OverflowError):
        return False


def _scan(path: Path, stop: threading.Event) -> str:
    try:
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
            db.set_progress_handler(stop.is_set, 1000)
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA mmap_size=0")
            # Read on the same connection, outside the scan's read transaction.
            version = db.execute("PRAGMA data_version").fetchone()
            if stop.is_set():
                return "cancelled"
            # Index-to-table consistency checks benefit from a larger private cache.
            db.execute("PRAGMA cache_size=-65536")
            rows = db.execute("PRAGMA integrity_check").fetchall()
            if stop.is_set():
                return "cancelled"
            if db.execute("PRAGMA data_version").fetchone() != version:
                return "changed"
            if not rows or version is None:
                return "error"
            return "ready" if rows == [("ok",)] else "failed"
    except sqlite3.Error as exc:
        if stop.is_set():
            return "cancelled"
        # Locks, permissions and I/O failures never establish corruption.
        code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            return "failed"
        return "error"


def verify_database(
    path: Path, stop: threading.Event, *, expected: DatabaseStamp | None = None
) -> str:
    """Perform a fresh integrity_check. The caller owns the worker thread."""
    try:
        receipt = integrity_receipt(path)
        receipt.unlink(missing_ok=True)
        if stop.is_set():
            return "cancelled"
        before = database_stamp(path)
        if before is None:
            return "error"
        if expected is not None and before != expected:
            return "changed"
        result = _scan(path, stop)
        if stop.is_set():
            return "cancelled"
        if database_stamp(path) != before:
            return "changed"
        signature = before.signature
        if result == "ready" and signature:
            atomic_json(
                receipt,
                {"check": "integrity_check", "signature": signature, "checked_at": time.time()},
            )
            # Publishing can take time on Windows. Do not leave a stale receipt if
            # a writer or a shutdown request arrived while the file was replaced.
            if stop.is_set() or database_stamp(path) != before:
                receipt.unlink(missing_ok=True)
                return "cancelled" if stop.is_set() else "changed"
        return result
    except OSError:
        return "cancelled" if stop.is_set() else "error"
