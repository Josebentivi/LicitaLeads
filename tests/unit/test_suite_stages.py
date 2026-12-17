"""Stage failures do not hide independent checks or missing prerequisites."""

import asyncio
import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.config import Settings
from app.services.application_tests import ApplicationTestService, TestResult, TestRunState
from app.services.test_reports import save_report
from app.services.test_suite import run_suite


@pytest.mark.parametrize("dependencies", [True, False])
async def test_sequential_stages_inventory_quality_failure_and_pending_dependencies(
    tmp_path, monkeypatch, dependencies
):
    service = ApplicationTestService(
        Settings(_env_file=None, raw_data_storage_path=tmp_path / "raw")
    )
    service._state = TestRunState("controlled", "full", datetime.now(UTC))
    invoked = []

    async def prepare(environment):
        assert "suite.sqlite3" in environment["DATABASE_URL"]

    async def command(argv, environment, time_limit):
        invoked.append(tuple(argv))
        assert environment["LLM_ENABLED"] == environment["OCR_ENABLED"] == "false"
        assert environment["RUN_LIVE_CONTRACT_TESTS"] == "false"
        if "--collect-only" in argv:
            directory = Path(environment["LICITA_TEST_PROGRESS_DIR"])
            (directory / "inventory.json").write_text(
                json.dumps(
                    [
                        {"nodeid": key, "stage": key}
                        for key in ("core", "system", "ocr_real", "browser")
                    ]
                )
            )
        if "json" in argv:
            target = Path(argv[argv.index("-o") + 1])
            target.write_text(json.dumps({"totals": {"percent_covered": 90}, "files": {}}))
        return (1 if "check" in argv and "--check" not in argv else 0), b"controlled lint failure"

    async def pytest_phase(identifier, *, directory, environment, expression, time_limit):
        invoked.append((identifier, expression))
        assert "not live" in expression and time_limit > 0
        (directory / ".coverage").touch()
        return [TestResult(identifier, "Controle", identifier, "passed", "ok", 0)], {
            "total": 1,
            "passed": 1,
            "failed": 0,
            "skipped": 0,
        }

    monkeypatch.setattr(service, "_prepare_suite_database", prepare)
    monkeypatch.setattr(service, "_run_process", command)
    monkeypatch.setattr(service, "_run_pytest", pytest_phase)
    monkeypatch.setattr(
        "app.services.test_browser.browser_readiness",
        lambda: {"available": dependencies, "detail": "missing browser"},
    )
    monkeypatch.setattr(
        "app.services.test_suite.ocr_readiness",
        lambda: {"available": dependencies, "detail": "missing OCR"},
    )
    results, counts = await run_suite(service, "controlled")
    assert next(item for item in results if item.key == "ruff").status == "failed"
    assert any("mypy" in call for call in invoked)
    assert counts["discovered"] == 4
    assert counts["executed"] == (4 if dependencies else 2)
    assert counts["not_executed"] == (0 if dependencies else 2)
    assert sum(item.status == "warning" for item in results) == (0 if dependencies else 2)
    assert service.current_state.coverage["totals"]["percent_covered"] == 90


@pytest.mark.parametrize("outcome", ["passed", "failed", "timeout", "cancelled"])
async def test_full_suite_removes_only_owned_temporaries_after_reading_results(
    tmp_path, monkeypatch, outcome
):
    # The caller's temporary tree can contain other tests and persistent reports.
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    temp_keys = (
        "TEMP",
        "TMP",
        "TMPDIR",
        "PYTEST_DEBUG_TEMPROOT",
        "MYPY_CACHE_DIR",
        "RUFF_CACHE_DIR",
    )
    for key in temp_keys:
        monkeypatch.setenv(key, str(tmp_path))
    operator = tmp_path / "operator"
    settings = Settings(
        _env_file=None,
        database_url=f"sqlite:///{(operator / 'operator.sqlite3').as_posix()}",
        raw_data_storage_path=operator / "raw",
        document_storage_path=operator / "documents",
    )
    service = ApplicationTestService(settings)
    save_report(service.report_path, {"mode": "quick", "run_id": "previous"})
    sentinels = [
        operator / "operator.sqlite3",
        operator / "documents" / "original.pdf",
        operator / "raw" / "source.json",
        tmp_path / "pytest-of-user" / "pytest-0" / "integration.sqlite3",
    ]
    for path in sentinels:
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(b"preserve")
    sentinels.extend(
        [operator / "test-report-quick.json", operator / "test-report-history" / "previous.json"]
    )
    before = {path: path.read_bytes() for path in sentinels}
    roots = []
    stages = ("core", "system", "ocr_real", "browser")

    async def acquire(_identifier):
        return "controlled", "controlled"

    async def release(*_args):
        pass

    async def command(argv, environment, _timeout):
        if "--collect-only" in argv:
            root = Path(environment["LICITA_TEST_PROGRESS_DIR"])
            roots.append(root)
            for key in temp_keys:
                assert Path(environment[key]).resolve().is_relative_to(root.resolve())
            (root / "inventory.json").write_text(json.dumps([{"stage": key} for key in stages]))
        elif "pytest" in argv:
            stage = Path(environment["LICITA_TEST_PROGRESS_DIR"])
            scratch = Path(environment["TEMP"])
            for key in temp_keys:
                assert Path(environment[key]).resolve().is_relative_to(roots[0].resolve())
            pending = scratch / "pytest-of-user" / stage.name / "integration.sqlite3"
            pending.parent.mkdir(parents=True)
            pending.write_bytes(b"isolated")
            if stage.name == "core" and outcome in {"timeout", "cancelled"}:
                (stage / "events.jsonl").write_text(
                    json.dumps({"nodeid": "already_done", "outcome": "passed"}) + "\n"
                )
                if outcome == "timeout":
                    raise TimeoutError
                assert service.cancel()
                await asyncio.sleep(0)
            junit = Path(
                next(arg.split("=", 1)[1] for arg in argv if arg.startswith("--junitxml="))
            )
            failure = '<failure message="controlled"/>' if outcome == "failed" else ""
            junit.write_text(
                f'<testsuite><testcase classname="sample" name="check">{failure}</testcase></testsuite>'
            )
            Path(environment["COVERAGE_FILE"]).touch()
            return int(bool(failure)), b""
        elif "combine" in argv:
            assert all(Path(f).is_file() for f in argv[argv.index("--keep") + 1 :])
        elif "json" in argv:
            Path(argv[argv.index("-o") + 1]).write_text(
                json.dumps({"totals": {"percent_covered": 91}, "files": {}})
            )
        return 0, b""

    monkeypatch.setattr(service, "_acquire_run_lease", acquire)
    monkeypatch.setattr(service, "_release_run_lease", release)
    monkeypatch.setattr(service, "_run_process", command)
    monkeypatch.setattr("app.services.test_browser.browser_readiness", lambda: {"available": True})
    monkeypatch.setattr("app.services.test_suite.ocr_readiness", lambda: {"available": True})
    monkeypatch.setattr(
        "app.services.application_tests.code_identity",
        lambda _: {"sha256": "test", "environment_sha256": "local"},
    )
    state = service.start("full", object())
    if outcome == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await service._task
    else:
        await service._task

    assert len(roots) == 1 and not roots[0].exists()
    assert {path: path.read_bytes() for path in sentinels} == before
    report = json.loads(service.report_path.read_text(encoding="utf-8"))
    for target in (
        operator / "test-report-full.json",
        operator / "test-report-history" / f"{state.run_id}.json",
    ):
        assert json.loads(target.read_text(encoding="utf-8")) == report
    expected = {"passed": "completed", "cancelled": "cancelled"}.get(outcome, "failed")
    assert report["status"] == expected
    keys = {item["key"] for item in report["results"]}
    if outcome in {"timeout", "cancelled"}:
        assert "partial:already_done" in keys
        if outcome == "timeout":
            assert "pytest:timeout" in keys
    else:
        assert report["test_counts"][outcome] == len(stages)
        assert report["coverage"]["totals"]["percent_covered"] == 91
