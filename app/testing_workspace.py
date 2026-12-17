"""Private scratch space shared by the test runner and the early pytest hooks.

Keep this module stdlib-only. Pytest needs it before the application imports
settings, creates a database engine or opens any storage.
"""

from __future__ import annotations

import asyncio
import atexit
import logging
import os
import tempfile
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

logger = logging.getLogger(__name__)


class TemporaryWorkspace:
    """Only the directory created by this instance can be cleaned up."""

    def __init__(self, *, parent: Path | None = None) -> None:
        # A caller may supply a parent containing reports or unrelated files.
        # Never use that parent itself as pytest's disposable --basetemp.
        self._directory = tempfile.TemporaryDirectory(prefix="ll-test-", dir=parent, delete=False)
        self.path = Path(self._directory.name)
        self._identity = self.path.lstat()
        # Also cover failures while pytest is still registering its hooks.
        atexit.register(self.cleanup)

    def cleanup(self) -> None:
        """Retry short Windows handle delays without masking the suite outcome."""
        atexit.unregister(self.cleanup)
        for delay in (0.0, 0.05, 0.2, 0.5):
            if delay:
                time.sleep(delay)
            try:
                if (
                    not os.path.samestat(self._identity, self.path.lstat())
                    or self.path.is_symlink()
                    or self.path.is_junction()
                ):
                    logger.warning(
                        "A pasta temporária de testes foi substituída. Limpeza ignorada."
                    )
                    return
                self._directory.cleanup()
                return
            except FileNotFoundError:
                return
            except OSError:
                continue
        logger.warning("Não foi possível remover todos os temporários de %s.", self.path.name)


@asynccontextmanager
async def suite_directory() -> AsyncIterator[Path]:
    """Drain child processes first, then clean their files off the API loop."""
    workspace = TemporaryWorkspace()
    try:
        yield workspace.path
    finally:
        cleanup = asyncio.create_task(asyncio.to_thread(workspace.cleanup))
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            await cleanup
            raise
