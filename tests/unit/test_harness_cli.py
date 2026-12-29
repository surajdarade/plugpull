from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any


def test_fault_matrix_cli_forwards_dedicated_writer_strategy(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    class Report:
        passed = True

        @staticmethod
        def to_dict() -> dict[str, Any]:
            return {"passed": True}

    def fake_run_fault_matrix(config: Any) -> Report:
        captured["config"] = config
        return Report()

    monkeypatch.setattr(cli, "run_fault_matrix", fake_run_fault_matrix)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--fault-matrix",
            "--sqlite-writer-coordination",
            "dedicated_queue",
            "--oracle-url",
            "http://127.0.0.1:8765",
            "--work-dir",
            str(tmp_path / "runs"),
        ],
    )

    assert cli.main() == 0
    assert captured["config"].storage_writer_coordination == "dedicated_queue"
    assert '"passed": true' in capsys.readouterr().out


def test_agent_reliability_cli_forwards_framework_selection(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run_agent_benchmark(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(cli, "run_agent_reliability_benchmark", fake_run_agent_benchmark)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--agent-reliability-benchmark",
            "--agent-frameworks",
            "langgraph,mcp",
            "--work-dir",
            str(tmp_path / "runs"),
            "--seed",
            "17",
        ],
    )

    assert cli.main() == 0
    assert captured["config"].frameworks == ("langgraph", "mcp")
    assert captured["config"].seed == 17
    assert '"passed": true' in capsys.readouterr().out


def test_agent_session_reliability_cli_forwards_framework_selection(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run_session_benchmark(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(
        cli,
        "run_agent_session_reliability_benchmark",
        fake_run_session_benchmark,
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--agent-session-reliability-benchmark",
            "--agent-frameworks",
            "langgraph,mcp",
            "--work-dir",
            str(tmp_path / "session-runs"),
            "--seed",
            "29",
        ],
    )

    assert cli.main() == 0
    assert captured["config"].frameworks == ("langgraph", "mcp")
    assert captured["config"].seed == 29
    assert '"passed": true' in capsys.readouterr().out


def test_concurrent_effect_benchmark_cli_forwards_configuration(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run_concurrent_benchmark(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(cli, "run_concurrent_effect_benchmark", fake_run_concurrent_benchmark)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--concurrent-effect-benchmark",
            "--agent-worker-counts",
            "2,6",
            "--provider-delay-seconds",
            "0.35",
            "--agent-process-timeout",
            "90",
            "--agent-http-timeout",
            "10",
            "--agent-step-timeout",
            "20",
            "--work-dir",
            str(tmp_path / "concurrent-runs"),
            "--seed",
            "123",
        ],
    )

    assert cli.main() == 0
    config = captured["config"]
    assert config.concurrency_levels == (2, 6)
    assert config.provider_delay_seconds == 0.35
    assert config.process_timeout_seconds == 90.0
    assert config.http_timeout_seconds == 10.0
    assert config.step_timeout_seconds == 20.0
    assert config.seed == 123
    assert '"passed": true' in capsys.readouterr().out


def test_concurrent_crash_recovery_cli_forwards_configuration(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run_concurrent_crash_benchmark(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(
        cli,
        "run_concurrent_crash_recovery_benchmark",
        fake_run_concurrent_crash_benchmark,
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--concurrent-crash-recovery-benchmark",
            "--agent-worker-counts",
            "2,5",
            "--concurrent-crash-lease-ttl",
            "2.5",
            "--concurrent-crash-provider-start-delay",
            "0.6",
            "--agent-process-timeout",
            "100",
            "--agent-http-timeout",
            "8",
            "--agent-step-timeout",
            "30",
            "--work-dir",
            str(tmp_path / "crash-runs"),
            "--seed",
            "321",
        ],
    )

    assert cli.main() == 0
    config = captured["config"]
    assert config.concurrency_levels == (2, 5)
    assert config.lease_ttl_seconds == 2.5
    assert config.provider_start_delay_seconds == 0.6
    assert config.process_timeout_seconds == 100.0
    assert config.http_timeout_seconds == 8.0
    assert config.step_timeout_seconds == 30.0
    assert config.seed == 321
    assert '"passed": true' in capsys.readouterr().out


def test_multi_step_crash_recovery_cli_selects_receipt_boundary(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    cli = importlib.import_module("plugpull.harness.__main__")
    captured: dict[str, Any] = {}

    def fake_run_concurrent_crash_benchmark(config: Any) -> dict[str, Any]:
        captured["config"] = config
        return {"passed": True}

    monkeypatch.setattr(
        cli, "run_concurrent_crash_recovery_benchmark", fake_run_concurrent_crash_benchmark
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "plugpull.harness",
            "--multi-step-crash-recovery-benchmark",
            "--agent-worker-counts",
            "2,4",
            "--work-dir",
            str(tmp_path / "multi-step-runs"),
        ],
    )

    assert cli.main() == 0
    config = captured["config"]
    assert config.crash_step == "receipt"
    assert config.concurrency_levels == (2, 4)
    assert config.seed == 20261232
    assert '"passed": true' in capsys.readouterr().out
