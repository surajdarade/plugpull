from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from plugpull.harness.unified_matrix import (
    UnifiedReliabilityMatrixConfig,
    run_unified_reliability_matrix,
)


def _concurrency_report(report_type: str, seed: int, *, passed: bool = True) -> dict[str, Any]:
    return {
        "report_type": report_type,
        "passed": passed,
        "seed": seed,
        "report_path": f"{report_type}.json",
        "oracle_config_restored": True,
        "results": [
            {
                "worker_count": count,
                "passed": passed,
                "provider_request_count": 2,
                "provider_effect_instance_count": 2,
                "duration_ms": 100.0,
                "suppressed_invocations": count * 10,
                "ledger_states": {"COMMITTED": 2},
            }
            for count in (2, 4, 8)
        ],
    }


def test_unified_matrix_aggregates_all_existing_suites_and_restores_oracle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    module = importlib.import_module("plugpull.harness.unified_matrix")
    captured: dict[str, Any] = {}

    class FakeFaultMatrixReport:
        report_path = tmp_path / "fault-matrix-report.json"

        @staticmethod
        def to_dict() -> dict[str, Any]:
            return {
                "report_type": "crash_point_reconciliation_matrix",
                "passed": True,
                "execution_seed": 41,
                "results": [
                    {
                        "case": {"case_id": f"case-{index}", "crash_point": "before_dispatch"},
                        "score": {
                            "passed": True,
                            "actual_provider_requests": 0,
                            "actual_effect_instances": 0,
                            "actual_local_state": "NEEDS_HUMAN",
                            "reason": "expected fail-closed result",
                        },
                    }
                    for index in range(9)
                ],
            }

    monkeypatch.setattr(module, "_capture_oracle_config", lambda _config: {"before": True})
    monkeypatch.setattr(
        module,
        "_restore_oracle_config",
        lambda _config, previous: captured.setdefault("restored", previous),
    )
    monkeypatch.setattr(module, "run_fault_matrix", lambda _config: FakeFaultMatrixReport())

    def fake_dispatch(config: Any) -> dict[str, Any]:
        captured["dispatch_config"] = config
        return _concurrency_report("concurrent_dispatch", config.seed)

    def fake_crash(config: Any) -> dict[str, Any]:
        captured.setdefault("crash_configs", []).append(config)
        return _concurrency_report(
            "refund_crash" if config.crash_step == "refund" else "receipt_crash",
            config.seed,
        )

    monkeypatch.setattr(module, "run_concurrent_effect_benchmark", fake_dispatch)
    monkeypatch.setattr(module, "run_concurrent_crash_recovery_benchmark", fake_crash)

    config = UnifiedReliabilityMatrixConfig(
        work_dir=tmp_path / "runs",
        concurrency_levels=(2, 4, 8),
        seed=41,
        results_log_path=tmp_path / "results" / "log.jsonl",
    )
    report = run_unified_reliability_matrix(config)

    assert report["passed"] is True
    assert report["suite_count"] == 4
    assert report["case_count"] == 18
    assert report["passed_case_count"] == 18
    assert report["total_provider_requests_across_independent_cases"] == 18
    assert report["total_provider_effect_instances_across_independent_cases"] == 18
    assert report["oracle_config_restored"] is True
    assert captured["restored"] == {"before": True}
    assert captured["dispatch_config"].seed == 42
    assert [item.seed for item in captured["crash_configs"]] == [43, 44]
    assert [item.crash_step for item in captured["crash_configs"]] == ["refund", "receipt"]
    assert Path(report["report_path"]).is_file()
    log_entry = json.loads((tmp_path / "results" / "log.jsonl").read_text(encoding="utf-8"))
    assert log_entry["benchmark"] == "unified-reliability-fault-matrix-v1"
    assert log_entry["passed"] is True


def test_unified_matrix_records_suite_errors_and_still_runs_remaining_suites(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    module = importlib.import_module("plugpull.harness.unified_matrix")
    calls: list[str] = []
    monkeypatch.setattr(module, "_capture_oracle_config", lambda _config: {})
    monkeypatch.setattr(module, "_restore_oracle_config", lambda _config, _previous: None)

    def fail_fault_matrix(_config: Any) -> Any:
        calls.append("fault_matrix")
        raise RuntimeError("injected suite failure")

    def fake_dispatch(_config: Any) -> dict[str, Any]:
        calls.append("dispatch")
        return _concurrency_report("dispatch", 52)

    def fake_crash(config: Any) -> dict[str, Any]:
        calls.append(str(config.crash_step))
        return _concurrency_report("crash", config.seed)

    monkeypatch.setattr(module, "run_fault_matrix", fail_fault_matrix)
    monkeypatch.setattr(module, "run_concurrent_effect_benchmark", fake_dispatch)
    monkeypatch.setattr(module, "run_concurrent_crash_recovery_benchmark", fake_crash)

    report = run_unified_reliability_matrix(
        UnifiedReliabilityMatrixConfig(
            work_dir=tmp_path / "runs",
            results_log_path=tmp_path / "results.jsonl",
            seed=51,
        )
    )

    assert report["passed"] is False
    assert report["failed_case_count"] == 1
    assert report["execution_errors"][0]["suite_id"] == "crash_point_reconciliation"
    assert calls == ["fault_matrix", "dispatch", "refund", "receipt"]
    assert report["oracle_config_restored"] is True


def test_unified_matrix_config_rejects_invalid_concurrency_and_non_finite_timings(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValueError, match="concurrency levels"):
        UnifiedReliabilityMatrixConfig(work_dir=tmp_path, concurrency_levels=(1, 2))

    with pytest.raises(ValueError, match="timing values"):
        UnifiedReliabilityMatrixConfig(work_dir=tmp_path, provider_delay_seconds=float("nan"))


def test_unified_matrix_cli_forwards_seed_and_worker_counts(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: Any,
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True, "case_count": 18}

    monkeypatch.setattr(cli, "run_unified_reliability_matrix", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--unified-reliability-matrix",
            "--agent-worker-counts",
            "2,6",
            "--seed",
            "99",
            "--work-dir",
            str(tmp_path / "runs"),
        ],
    )

    assert cli.main() == 0
    assert captured["config"].concurrency_levels == (2, 6)
    assert captured["config"].seed == 99
    assert '"case_count": 18' in capsys.readouterr().out
