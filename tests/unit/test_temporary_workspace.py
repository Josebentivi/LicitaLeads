"""A test run can reclaim only its own scratch space."""

from pathlib import Path

import pytest

from app.testing_workspace import TemporaryWorkspace


def test_cleanup_preserves_sibling_run_and_external_link_targets(tmp_path: Path):
    reports = tmp_path / "reports"
    reports.mkdir()
    report = reports / "test-report-full.json"
    report.write_bytes(b"preserve")
    first = TemporaryWorkspace(parent=tmp_path)
    second = TemporaryWorkspace(parent=tmp_path)
    database = second.path / "suite.sqlite3"
    database.write_bytes(b"still in use")
    try:
        try:
            (first.path / "external").symlink_to(reports, target_is_directory=True)
        except OSError:
            pytest.skip("Criação de link simbólico indisponível neste ambiente")
        first.cleanup()
        first.cleanup()
        assert not first.path.exists()
        assert report.read_bytes() == b"preserve"
        assert database.read_bytes() == b"still in use"
    finally:
        first.cleanup()
        second.cleanup()


def test_cleanup_refuses_replacement_at_the_same_path(tmp_path: Path, caplog):
    workspace = TemporaryWorkspace(parent=tmp_path)
    workspace.path.rename(tmp_path / "original")
    workspace.path.mkdir()
    marker = workspace.path / "test-report.json"
    marker.write_bytes(b"unrelated")
    workspace.cleanup()
    assert marker.read_bytes() == b"unrelated"
    assert "Limpeza ignorada" in caplog.text


def test_cleanup_retries_a_temporarily_locked_file(tmp_path: Path, monkeypatch):
    workspace = TemporaryWorkspace(parent=tmp_path)
    (workspace.path / "suite.sqlite3-wal").touch()
    cleanup = workspace._directory.cleanup
    attempts = 0

    def busy_once():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise PermissionError("busy")
        cleanup()

    monkeypatch.setattr(workspace._directory, "cleanup", busy_once)
    workspace.cleanup()
    assert attempts == 2
    assert not workspace.path.exists()
