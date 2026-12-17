"""Convenient local launcher for LicitaLead Monitor."""

from __future__ import annotations

import argparse
import asyncio
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
from contextlib import closing
from pathlib import Path

import uvicorn
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy.exc import SQLAlchemyError

from app.async_runtime import configure_uvicorn_loop, run_database_async
from app.config import get_settings
from app.runtime_control import ROLE_ENV, RuntimeChannel, database_key
from app.sqlite_integrity import (
    DatabaseStamp,
    database_stamp,
    integrity_receipt,
    recent_check,
    verify_database,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Start LicitaLead Monitor")
    parser.add_argument("--reload", action="store_true", help="reload on source changes")
    parser.add_argument("--migrate", action="store_true", help="apply Alembic migrations first")
    return parser.parse_args()


def _run_migrations() -> None:
    alembic = shutil.which("alembic")
    if not alembic:
        raise RuntimeError("Alembic is not installed. Run: pip install -e .")
    result = subprocess.run([alembic, "upgrade", "head"], check=False)
    if result.returncode:
        raise RuntimeError("Database migration failed")


async def _database_revision() -> str | None:
    """Read the effective database, releasing all handles before a possible upgrade."""
    from app.database import dispose_database, engine  # noqa: PLC0415

    if (
        engine.dialect.name == "sqlite"
        and engine.url.database
        and Path(engine.url.database).is_dir()
    ):
        raise RuntimeError("Falha de acesso. O caminho do banco SQLite aponta para uma pasta.")
    try:
        async with engine.connect() as connection:
            # Alembic returns None for a missing or empty version table.
            return await connection.run_sync(
                lambda sync: MigrationContext.configure(sync).get_current_revision()
            )
    finally:
        await dispose_database()


def _inspect_sqlite(path: Path, *, force: bool) -> tuple[str | None, DatabaseStamp | None]:
    """Read the schema without activating the normal read/write connection pool."""
    stamp = database_stamp(path)
    if stamp is None:
        raise RuntimeError("Banco SQLite inacessível. Arquivo preservado.")
    if force:
        # Even an interrupted forced check must invalidate the prior approval.
        integrity_receipt(path).unlink(missing_ok=True)
    try:
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as connection:
            connection.execute("PRAGMA query_only=ON")
            version_table = connection.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='alembic_version'"
            ).fetchone()
            rows = (
                connection.execute("SELECT version_num FROM alembic_version").fetchmany(2)
                if version_table
                else []
            )
    except sqlite3.Error as exc:
        raise RuntimeError("Falha ao ler o esquema SQLite. Arquivo preservado.") from exc
    if len(rows) > 1 or database_stamp(path) != stamp:
        raise RuntimeError("Revisão SQLite ambígua ou arquivo alterado durante a abertura.")
    revision = rows[0][0] if rows else None
    signature = stamp.signature
    if not force and signature and recent_check(integrity_receipt(path), signature):
        print("[ok] SQLite sem alteracoes desde a ultima verificacao completa.")
        return revision, None
    return revision, stamp


async def _check_database_schema(*, migrate: bool = False) -> tuple[Path, DatabaseStamp] | None:
    """Upgrade only when needed and require the installed revision to match the head."""
    config = Config(str(Path(__file__).with_name("alembic.ini")))
    expected_revision = ScriptDirectory.from_config(config).get_current_head()
    if expected_revision is None:
        raise RuntimeError("No Alembic head was found")
    mode = os.environ.get("LICITA_CONTROL_INTEGRITY")
    if mode and os.environ.get(ROLE_ENV) == "api":
        from app.database import engine

        channel = RuntimeChannel.from_environment()
        database = engine.url.database
        if (
            not channel
            or channel.read("manifest").get("database") != database_key(get_settings().database_url)
            or engine.dialect.name != "sqlite"
            or not database
        ):
            raise RuntimeError("O banco efetivo difere do banco do inicializador.")
        path = Path(database).resolve()
        current_revision, pending = _inspect_sqlite(path, force=mode == "force")
        if pending is not None:
            if current_revision == expected_revision:
                return path, pending
            # An older schema must not be served or migrated before checking it.
            if migrate:
                print("Verificando a integridade do SQLite antes da migracao...")
                result = await asyncio.to_thread(
                    verify_database, path, threading.Event(), expected=pending
                )
                if result != "ready" or database_stamp(path) != pending:
                    raise RuntimeError("Integridade do SQLite não confirmada. Migração cancelada.")
    else:
        current_revision = await _database_revision()
    if current_revision != expected_revision and migrate:
        await asyncio.to_thread(_run_migrations)
        current_revision = await _database_revision()
    if current_revision != expected_revision:
        raise RuntimeError(
            f"database revision is {current_revision!r}; expected {expected_revision!r}"
        )
    return None


def main() -> None:
    """Validate the local environment and start Uvicorn."""
    args = _parse_args()
    if sys.version_info[:2] != (3, 12):
        print(
            f"Warning: Python 3.12 is the supported version; running {sys.version.split()[0]}",
            file=sys.stderr,
        )
    env_path = Path(".env")
    if not env_path.exists():
        print("Warning: .env not found; using safe development defaults", file=sys.stderr)
    settings = get_settings()
    settings.ensure_directories()

    try:
        pending = run_database_async(_check_database_schema(migrate=args.migrate))
    except SQLAlchemyError as exc:
        raise SystemExit(
            "Falha de acesso ao banco ao consultar a revisão. "
            "Confira a conexão, as permissões e a configuração de DATABASE_URL."
        ) from exc
    except Exception as exc:
        if os.environ.get("LICITA_CONTROL_INTEGRITY") and os.environ.get(ROLE_ENV) == "api":
            raise SystemExit(
                "Não foi possível iniciar com segurança. Preserve o banco e confira o "
                f"diagnóstico do inicializador (--check). Detalhes: {exc}"
            ) from exc
        raise SystemExit(
            "Database is not ready. Run `alembic upgrade head` or `python run.py --migrate`. "
            f"Details: {exc}"
        ) from exc

    if pending and args.reload:
        raise SystemExit("O modo de verificação do inicializador exige execução sem --reload.")
    loop = configure_uvicorn_loop(settings.database_url)
    if not args.reload:
        from app.main import app

        app.state.pending_integrity = pending
        server = uvicorn.Server(
            uvicorn.Config(app, host=settings.app_host, port=settings.app_port, loop=loop)
        )
        app.state.request_server_exit = lambda: setattr(server, "should_exit", True)
        server.run()
        return
    uvicorn.run(
        "app.main:app",
        host=settings.app_host,
        port=settings.app_port,
        reload=args.reload,
        loop=loop,
    )


if __name__ == "__main__":
    main()
elif __name__ == "__mp_main__":
    # Uvicorn reload uses spawn. The child needs the same loop policy before
    # the server starts, since multiprocessing does not inherit the policy.
    configure_uvicorn_loop(get_settings().database_url)
