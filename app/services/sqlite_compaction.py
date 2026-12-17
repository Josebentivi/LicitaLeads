"""Reclaim disk space after a committed reset, without replacing the live file."""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal

from app.repositories.crawls import MAINTENANCE_LEASE

CompactionStatus = Literal["completed", "pending", "unverified"]
COMPACTION_WARNINGS = {
    "pending": (
        "Os dados foram apagados, mas a compactação do banco ficou pendente. "
        "Verifique se o banco está em uso ou se falta espaço em disco. Não repita a limpeza."
    ),
    "unverified": (
        "Os dados foram apagados, mas a integridade do banco não pôde ser confirmada. "
        "Mantenha as coletas pausadas e verifique o banco antes de continuar. "
        "Não repita a limpeza."
    ),
}
_BUSY_TIMEOUT_SECONDS = 3
_log = logging.getLogger(__name__)


class _VerificationFailed(Exception):
    """The database did not pass the preflight or final checks."""


def _verified_schema(db: sqlite3.Connection) -> tuple[list[tuple], list[tuple]]:
    if db.execute("PRAGMA main.integrity_check").fetchall() != [("ok",)]:
        raise _VerificationFailed
    if db.execute("PRAGMA main.foreign_key_check").fetchone() is not None:
        raise _VerificationFailed
    schema = db.execute(
        "SELECT type, name, tbl_name, sql FROM main.sqlite_schema "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
    ).fetchall()
    revisions = []
    if any(name == "alembic_version" for _, name, _, _ in schema):
        revisions = db.execute("SELECT version_num FROM alembic_version ORDER BY 1").fetchall()
    return schema, revisions


def _owns_maintenance(db: sqlite3.Connection, owner: str, generation: int) -> bool:
    return (
        db.execute(
            "SELECT 1 FROM job_leases WHERE name=? AND owner_id=? AND version=? "
            "AND julianday(expires_at) > julianday('now')",
            (MAINTENANCE_LEASE, owner, generation),
        ).fetchone()
        is not None
    )


def _checkpoint(db: sqlite3.Connection) -> bool:
    # A pinned reader can make TRUNCATE report busy without raising an exception.
    row = db.execute("PRAGMA main.wal_checkpoint(TRUNCATE)").fetchone()
    return row is not None and row[0] == 0


def compact_after_reset(path: Path, owner: str, generation: int) -> CompactionStatus:
    """Called under the writer lock and maintenance lease, outside any transaction."""
    try:
        # mode=rw cannot create a new file if the original has disappeared.
        with closing(
            sqlite3.connect(
                path.as_uri() + "?mode=rw",
                uri=True,
                isolation_level=None,
                timeout=_BUSY_TIMEOUT_SECONDS,
            )
        ) as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            if not _owns_maintenance(db, owner, generation):
                return "pending"
            before = _verified_schema(db)
            if not _owns_maintenance(db, owner, generation) or not _checkpoint(db):
                return "pending"
            if not _owns_maintenance(db, owner, generation):
                return "pending"
            db.execute("VACUUM main")
            flushed = _owns_maintenance(db, owner, generation) and _checkpoint(db)
            if _verified_schema(db) != before:
                raise _VerificationFailed
            return "completed" if flushed else "pending"
    except _VerificationFailed:
        _log.error("A verificação de integridade ou estrutura do SQLite falhou na compactação.")
        return "unverified"
    except (sqlite3.Error, OSError) as exc:
        code = getattr(exc, "sqlite_errorcode", 0) or 0
        _log.warning(
            "Compactação do SQLite interrompida (%s, código %d).", type(exc).__name__, code
        )
        if code & 255 in {
            sqlite3.SQLITE_ERROR,
            sqlite3.SQLITE_CORRUPT,
            sqlite3.SQLITE_NOTADB,
            sqlite3.SQLITE_IOERR,
        }:
            return "unverified"
        return "pending"
