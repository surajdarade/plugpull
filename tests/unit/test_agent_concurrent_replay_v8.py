from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from plugpull.harness import agent_concurrent_replay_v8 as benchmark


def _config(tmp_path: Path, **overrides: Any) -> benchmark.AgentConcurrentReplayV8Config:
    values: dict[str, Any] = {
        "work_dir": tmp_path,
        "frameworks": ("langgraph", "openai-agents", "mcp"),
        "agents_per_framework": 2,
        "seed": 20261230,
    }
    values.update(overrides)
    return benchmark.AgentConcurrentReplayV8Config(**values)


def test_v8_config_requires_multiple_frameworks() -> None:
    with pytest.raises(ValueError, match="at least two"):
        benchmark.AgentConcurrentReplayV8Config(frameworks=("langgraph",))


def test_v8_config_validates_agent_replica_count() -> None:
    with pytest.raises(ValueError, match="agents_per_framework"):
        benchmark.AgentConcurrentReplayV8Config(agents_per_framework=0)
    with pytest.raises(ValueError, match="agents_per_framework"):
        benchmark.AgentConcurrentReplayV8Config(agents_per_framework=True)  # type: ignore[arg-type]


def test_v8_worker_count_and_cohort_size_are_derived_from_frameworks() -> None:
    config = benchmark.AgentConcurrentReplayV8Config(
        frameworks=("langgraph", "mcp"),
        agents_per_framework=3,
    )
    assert config.worker_count == 6


def test_durable_effect_key_matches_the_v7_managed_tool_identity_contract() -> None:
    import json

    expected = [
        "run-v8",
        "agent/session-reliability-benchmark/payments",
        "payments.refund",
        "refund-order-1",
    ]
    encoded = json.dumps(expected, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert benchmark._durable_logical_id_v2("run-v8", "refund-order-1") == (
        f"plugpull-tool-v1:{encoded}"
    )


def test_worker_output_parser_uses_last_json_object() -> None:
    parsed = benchmark._parse_worker_output(
        "diagnostic line\n{not-json}\n{\"status\":\"completed\",\"receipt_status\":\"sent\"}\n"
    )
    assert parsed == {"status": "completed", "receipt_status": "sent"}


def test_shared_identity_race_requires_one_winner_and_all_other_sessions_suppressed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config = _config(tmp_path)
    monkeypatch.setattr(benchmark, "_initialize_runtime_db", lambda _path: None)

    workers = []
    for index in range(config.worker_count):
        status = "committed" if index == 0 else "already_committed"
        workers.append(
            {
                "framework": config.frameworks[index // config.agents_per_framework],
                "worker_id": f"worker-{index}",
                "return_code": 0,
                "passed": True,
                "output": {
                    "session_id": f"session-{index}",
                    "refund_status": status,
                    "receipt_status": "sent",
                },
            }
        )
    monkeypatch.setattr(benchmark, "_run_concurrent_cohort", lambda *_args, **_kwargs: workers)
    monkeypatch.setattr(
        benchmark,
        "_shared_effect_result",
        lambda **_kwargs: {"passed": True, "ledger": {"state": "COMMITTED"}},
    )

    result = benchmark._run_competing_identity_scenario(config, "exec-v8")

    assert result["passed"] is True
    assert result["worker_count"] == 6
    assert result["unique_session_count"] == 6
    assert result["committed_workers"] == 1
    assert result["replay_suppressed_workers"] == 5


def test_shared_identity_race_rejects_multiple_provider_winners(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config = _config(tmp_path)
    monkeypatch.setattr(benchmark, "_initialize_runtime_db", lambda _path: None)
    workers = [
        {
            "framework": "langgraph",
            "worker_id": f"worker-{index}",
            "return_code": 0,
            "passed": True,
            "output": {
                "session_id": f"session-{index}",
                "refund_status": "committed",
                "receipt_status": "sent",
            },
        }
        for index in range(config.worker_count)
    ]
    monkeypatch.setattr(benchmark, "_run_concurrent_cohort", lambda *_args, **_kwargs: workers)
    monkeypatch.setattr(benchmark, "_shared_effect_result", lambda **_kwargs: {"passed": True})

    result = benchmark._run_competing_identity_scenario(config, "exec-v8-multiple-winners")
    assert result["passed"] is False
    assert result["committed_workers"] == config.worker_count


def test_report_restores_oracle_and_marks_a_failed_scenario(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config = _config(tmp_path)
    restored: list[bool] = []
    monkeypatch.setattr(benchmark, "_configure_oracle", lambda _config: {"idempotency_mode": "old"})
    monkeypatch.setattr(
        benchmark,
        "_restore_oracle_config",
        lambda *_args: restored.append(True),
    )
    monkeypatch.setattr(
        benchmark,
        "_run_competing_identity_scenario",
        lambda *_args: {"scenario": "race", "passed": True},
    )
    monkeypatch.setattr(
        benchmark,
        "_run_crash_recovery_replay_scenario",
        lambda *_args: {"scenario": "recovery", "passed": False},
    )

    report = benchmark.run_agent_concurrent_replay_v8(config)

    assert report["passed"] is False
    assert report["scenario_count"] == 2
    assert report["passed_scenarios"] == 1
    assert report["failed_scenarios"] == 1
    assert restored == [True]
    assert Path(report["report_path"]).is_file()


def test_crash_recovery_scenario_requires_reconciliation_and_concurrent_suppression(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from types import SimpleNamespace

    config = _config(tmp_path)
    monkeypatch.setattr(benchmark, "_initialize_runtime_db", lambda _path: None)
    monkeypatch.setattr(
        benchmark,
        "_truth_counts",
        lambda _truth: {"provider_requests": 1, "effect_instances": 1},
    )
    monkeypatch.setattr(benchmark, "_oracle_truth", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(
        benchmark,
        "_read_local_effect_snapshot",
        lambda *_args, **_kwargs: {"state": "EXECUTING", "attempt_count": 1},
    )
    monkeypatch.setattr(
        benchmark,
        "_reconcile_after_crash",
        lambda *_args, **_kwargs: {"state": "COMMITTED", "oracle_lookup_status": "FOUND"},
    )
    monkeypatch.setattr(benchmark, "_final_ledger_matches_crash_phase", lambda *_args: True)
    monkeypatch.setattr(
        benchmark,
        "_shared_effect_result",
        lambda **_kwargs: {
            "passed": True,
            "ledger": {"state": "COMMITTED", "event_types": ["RECONCILE_COMMITTED"]},
        },
    )

    def fake_run_worker(_config, *, mode: str, **_kwargs):
        if mode == "crash":
            return SimpleNamespace(
                return_code=86,
                output=None,
                to_dict=lambda: {"return_code": 86, "mode": "crash"},
            )
        return SimpleNamespace(
            return_code=0,
            output={"status": "recovered", "receipt_status": "sent"},
            to_dict=lambda: {"return_code": 0, "mode": "recover"},
        )

    monkeypatch.setattr(benchmark, "_run_worker", fake_run_worker)
    monkeypatch.setattr(
        benchmark,
        "_run_concurrent_cohort",
        lambda *_args, **_kwargs: [
            {
                "worker_id": f"replay-{index}",
                "passed": True,
                "output": {
                    "session_id": f"replay-session-{index}",
                    "refund_status": "already_committed",
                    "receipt_status": "sent",
                },
            }
            for index in range(config.worker_count)
        ],
    )

    result = benchmark._run_crash_recovery_replay_scenario(config, "exec-v8-crash")

    assert result["passed"] is True
    assert result["crash_observed"] is True
    assert result["concurrent_worker_count"] == config.worker_count
    assert result["terminal_event_validation"] is True
