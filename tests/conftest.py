"""Isolate every pytest entry point before application modules are imported.

This also protects plain ``pytest``: constructor-only Settings overrides do
not replace app.database's import-time engine and session factory.
"""

from __future__ import annotations

import ast
import asyncio
import gc
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

from app.testing_workspace import TemporaryWorkspace

_REPO_ROOT = Path(__file__).resolve().parents[1]
_ORIGINAL_ENVIRONMENT = os.environ.copy()
_ORIGINAL_TEMPDIR = tempfile.tempdir
_ORIGINAL_BYTECODE = sys.dont_write_bytecode
_TEST_DIRECTORY = TemporaryWorkspace()
_TEST_ROOT = _TEST_DIRECTORY.path
_SCRATCH = _TEST_ROOT / "tmp"
_SCRATCH.mkdir()
_ISOLATED_ENVIRONMENT = {
    "TEMP": str(_SCRATCH),
    "TMP": str(_SCRATCH),
    "TMPDIR": str(_SCRATCH),
    "PYTEST_DEBUG_TEMPROOT": str(_SCRATCH),
    "LICITA_CONTROL_DIRECTORY": "",
    "LICITA_CONTROL_INSTANCE": "",
    "LICITA_CONTROL_ROLE": "",
    "APP_ENV": "test",
    "DATABASE_URL": f"sqlite:///{(_TEST_ROOT / 'global.sqlite3').as_posix()}",
    "DOCUMENT_STORAGE_PATH": str(_TEST_ROOT / "documents"),
    "DOCUMENT_DOWNLOAD_CONCURRENCY": "4",
    "DOCUMENT_PROCESS_CONCURRENCY": "2",
    "RAW_DATA_STORAGE_PATH": str(_TEST_ROOT / "raw"),
    "HOLIDAY_CALENDAR_PATH": str(_TEST_ROOT / "holidays.csv"),
    "LLM_ENABLED": "false",
    "LLM_PROVIDER": "none",
    "LLM_API_KEY": "",
    "LLM_MODEL": "",
    "CONTACT_SEARCH_ENABLED": "false",
    "CONTACT_SEARCH_PROVIDER": "none",
    "CONTACT_SEARCH_API_KEY": "",
    "CONTACT_DOMAIN_DISCOVERY_ENABLED": "false",
    "TRANSPARENCIA_API_KEY": "",
    "OCR_ENABLED": "false",
    "OCR_PROVIDER": "none",
    "ALLOWED_HOSTS": "testserver,localhost,127.0.0.1",
    "PYTHONDONTWRITEBYTECODE": "1",
    "RUN_LIVE_CONTRACT_TESTS": "false",
}
os.environ.update(_ISOLATED_ENVIRONMENT)
# Python may have cached the system temp path before conftest was imported.
tempfile.tempdir = str(_SCRATCH)
sys.dont_write_bytecode = True
(_TEST_ROOT / "documents").mkdir()
(_TEST_ROOT / "raw").mkdir()
if (_REPO_ROOT / "data" / "holidays.csv").is_file():
    shutil.copy2(_REPO_ROOT / "data" / "holidays.csv", _TEST_ROOT / "holidays.csv")


def _explicit_live_marker(expression: str) -> bool:
    """Require a positive live marker in the explicit -m expression."""
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError:
        return False

    def positive(node: ast.AST, negated: bool = False) -> bool:
        if isinstance(node, ast.Name):
            return node.id == "live" and not negated
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return positive(node.operand, not negated)
        return any(positive(child, negated) for child in ast.iter_child_nodes(node))

    return positive(tree)


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    # The tmpdir plugin reads this option during configuration and would clear
    # an existing base. Hand it a fresh child even for a user-supplied parent.
    root = _TEST_ROOT
    if config.option.basetemp is not None:
        parent = Path(config.option.basetemp)
        parent.mkdir(parents=True, exist_ok=True)
        cases = TemporaryWorkspace(parent=parent)
        config.add_cleanup(cases.cleanup)
        root = cases.path
    config.option.basetemp = str(root / "cases")
    live = _ORIGINAL_ENVIRONMENT.get(
        "RUN_LIVE_CONTRACT_TESTS", ""
    ).lower() == "true" and _explicit_live_marker(config.getoption("markexpr"))
    os.environ["RUN_LIVE_CONTRACT_TESTS"] = "true" if live else "false"
    # The temporary settings already apply here. Use the same migration chain
    # without starting a second interpreter or replacing pytest's logging.
    migration = Config()
    migration.set_main_option("script_location", str(_REPO_ROOT / "migrations").replace("%", "%%"))
    try:
        command.upgrade(migration, "head")
    except Exception as exc:
        raise pytest.UsageError(f"Falha ao preparar o banco temporário do pytest: {exc}") from exc


def pytest_unconfigure(config: pytest.Config) -> None:
    # Modules may hold pooled SQLite handles even when their per-test fixtures
    # used another database. Drain the global pool before removing its tree.
    database = sys.modules.get("app.database")
    try:
        if database is not None:
            asyncio.run(database.dispose_database())
    finally:
        tempfile.tempdir = _ORIGINAL_TEMPDIR
        sys.dont_write_bytecode = _ORIGINAL_BYTECODE
        for key in _ISOLATED_ENVIRONMENT:
            if key in _ORIGINAL_ENVIRONMENT:
                os.environ[key] = _ORIGINAL_ENVIRONMENT[key]
            else:
                os.environ.pop(key, None)
        # sqlite3 connections can retain file handles in a cycle on Windows.
        gc.collect()
        _TEST_DIRECTORY.cleanup()
