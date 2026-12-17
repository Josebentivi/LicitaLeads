"""Encerramento durante a verificação, usando apenas arquivos temporários."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.config import Settings
from app.runtime_control import CONTROL_ENV, INSTANCE_ENV, RuntimeChannel, atomic_json, read_json
from app.services.application_shutdown import ApplicationShutdown
from app.services.scheduler_control import control_state


@pytest.fixture
def shutdown(tmp_path, monkeypatch):
    channel = RuntimeChannel(tmp_path / "controle", "consulta")
    channel.write("manifest", {"receipt": str(tmp_path / "encerramento.json")})
    monkeypatch.setenv(CONTROL_ENV, str(channel.directory))
    monkeypatch.setenv(INSTANCE_ENV, channel.instance)
    settings = Settings(
        _env_file=None,
        app_env="test",
        database_url=f"sqlite:///{(tmp_path / 'proibido.db').as_posix()}",
        document_storage_path=tmp_path / "docs",
        raw_data_storage_path=tmp_path / "raw",
    )
    factory = Mock(side_effect=AssertionError("Não deve abrir sessão no banco"))
    service = ApplicationShutdown(settings, factory=factory)
    assert not service.read_only and not service.verification_stop.is_set()
    service.read_only = True
    yield service
    factory.assert_not_called()


@pytest.mark.parametrize("previous_complete", [None, False, True])
async def test_request_preserves_pending_receipt_and_pauses_both(shutdown, previous_complete):
    channel = shutdown.channel
    path = channel.receipt_path
    if previous_complete is not None:
        atomic_json(
            path,
            {"instance": "anterior", "cleanup_complete": previous_complete, "run_ids": ["123"]},
        )
        original = path.read_bytes()
    replies = await asyncio.gather(shutdown.request(), shutdown.request())
    assert replies[0]["id"] == replies[1]["id"] == channel.instance
    assert shutdown.verification_stop.is_set()
    assert control_state(shutdown.settings) == {"collections": True, "llm": True}
    request = channel.read("request")
    assert request["read_only"] is True and request["instance"] == channel.instance
    if previous_complete is False:
        assert path.read_bytes() == original
    else:
        assert read_json(path) == request
        assert request["cleanup_complete"] is True and request["leases"] == []


async def test_watch_waits_for_launcher_without_database_cleanup(shutdown, monkeypatch):
    channel = shutdown.channel
    previous = {"instance": "anterior", "cleanup_complete": False, "leases": [{"name": "job"}]}
    atomic_json(channel.receipt_path, previous)
    cancel, finalize = AsyncMock(), AsyncMock()
    monkeypatch.setattr(shutdown, "cancel_persisted", cancel)
    monkeypatch.setattr(shutdown, "finalize", finalize)
    callback = Mock()
    app = SimpleNamespace(state=SimpleNamespace(request_server_exit=callback))
    await shutdown.request()
    shutdown.task = asyncio.create_task(shutdown.watch(app))
    try:
        async with asyncio.timeout(5):
            while not channel.read("api"):  # noqa: ASYNC110 - protocolo por arquivos
                await asyncio.sleep(0.02)
            assert channel.read("api")["phase"] == "drained"
            callback.assert_not_called()
            channel.write("launcher", {"phase": "exit"})
            await shutdown.task
        callback.assert_called_once_with()
        cancel.assert_not_called()
        finalize.assert_not_called()
        assert channel.receipt() == previous
    finally:
        await shutdown.close()


async def test_close_stops_verification_without_a_shutdown_request(shutdown):
    await shutdown.close()
    assert shutdown.verification_stop.is_set()
    assert not shutdown.channel.requested
    assert not shutdown.channel.receipt_path.exists()


async def test_failed_request_does_not_strand_the_verifier(shutdown, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(shutdown.channel, "write", Mock(side_effect=OSError("unavailable")))
        with pytest.raises(OSError):
            await shutdown.request()
    assert not shutdown.channel.requested
    assert not shutdown.verification_stop.is_set()
    await shutdown.request()
    assert shutdown.channel.requested and shutdown.verification_stop.is_set()
