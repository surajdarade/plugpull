from __future__ import annotations

from types import SimpleNamespace

import pytest

from plugpull.core.state_machine import EffectState
from plugpull.harness import agent_reliability as benchmark
from plugpull.harness.agent_reliability import (
    AgentReliabilityBenchmarkConfig,
    AgentWorkerResult,
    _durable_logical_id,
    parse_agent_frameworks,
)


def test_parse_agent_frameworks_accepts_all_supported_adapters() -> None:
    assert parse_agent_frameworks("langgraph,openai-agents,mcp") == (
        "langgraph",
        "openai-agents",
        "mcp",
    )


def test_parse_agent_frameworks_rejects_unknown_and_duplicate_values() -> None:
    with pytest.raises(ValueError, match="unsupported agent frameworks"):
        parse_agent_frameworks("langgraph,unknown")
    with pytest.raises(ValueError, match="must not contain duplicates"):
        parse_agent_frameworks("mcp,mcp")
    with pytest.raises(ValueError, match="comma-separated names"):
        parse_agent_frameworks(" , ")


def test_agent_benchmark_config_rejects_invalid_timings() -> None:
    with pytest.raises(ValueError, match="timing values"):
        AgentReliabilityBenchmarkConfig(lease_ttl_seconds=0)


def test_durable_logical_id_uses_same_identity_tuple_as_managed_tool() -> None:
    run_id = "benchmark-run"
    effect_key = "refund-order-1"
    result = _durable_logical_id(run_id, effect_key)

    assert result.startswith("plugpull-tool-v1:")
    assert '"agent/reliability-benchmark/payments"' in result
    assert '"payments.refund"' in result
    assert '"refund-order-1"' in result



def test_oracle_configuration_is_restored_after_benchmark(monkeypatch, tmp_path) -> None:
    config = AgentReliabilityBenchmarkConfig(work_dir=tmp_path)
    original = {
        "idempotency_mode": "ignore",
        "idempotency_ttl_seconds": 30.0,
        "lookup_mode": "eventual",
        "lookup_lag_seconds": 2.0,
        "default_fault": "slow",
        "default_delay_seconds": 0.25,
    }
    post_payloads: list[dict[str, object]] = []

    def fake_request_json(method, url, *, headers=None, timeout):
        if url.endswith("/health"):
            return 200, {"status": "ok"}
        if url.endswith("/admin/config"):
            return 200, {"config": original}
        raise AssertionError(f"Unexpected GET: {url}")

    def fake_post_json(url, payload, *, headers, timeout):
        post_payloads.append(payload)
        return 200, {"status": "configured"}

    monkeypatch.setattr(benchmark, "_request_json", fake_request_json)
    monkeypatch.setattr(benchmark, "_post_json", fake_post_json)

    saved = benchmark._configure_oracle(config)
    benchmark._restore_oracle_config(config, saved)

    assert saved == original
    assert post_payloads[0] == {
        "idempotency_mode": "honor",
        "lookup_mode": "strong",
        "lookup_lag_seconds": 0.0,
        "default_fault": "none",
        "default_delay_seconds": 0.0,
    }
    assert post_payloads[1] == original


def test_reconciliation_queries_oracle_with_durable_logical_id(monkeypatch, tmp_path) -> None:
    run_id = "stable-run"
    effect_key = "refund-order-9"
    logical_id = _durable_logical_id(run_id, effect_key)
    effect = SimpleNamespace(
        run_id=run_id,
        effect_id="effect-1",
        effect_key=logical_id,
        state=EffectState.UNKNOWN,
    )
    captured: dict[str, object] = {}

    class FakeStorage:
        def __init__(self, *args, **kwargs):
            pass

        def initialize(self):
            pass

        def due_work(self, *, limit):
            assert limit == 100
            return (effect,)

        def close(self):
            captured["closed"] = True

    class FakeRuntime:
        def __init__(self, storage, *, worker_id, lease_ttl):
            pass

        def expire_stale_executions(self, *, limit):
            return 1

        def reconcile_lookup(self, effect_id, observation, *, expected_logical_id, reconcile_ttl):
            captured["effect_id"] = effect_id
            captured["expected_logical_id"] = expected_logical_id
            return SimpleNamespace(
                effect_id=effect_id,
                effect_key=logical_id,
                state=EffectState.COMMITTED,
            )

    def fake_lookup(oracle_url, looked_up_logical_id, *, timeout):
        captured["lookup_logical_id"] = looked_up_logical_id
        return {"status": "FOUND", "effects": [{"effect_id": "provider-1"}]}

    monkeypatch.setattr(benchmark, "SQLiteStorage", FakeStorage)
    monkeypatch.setattr(benchmark, "EffectRuntime", FakeRuntime)
    monkeypatch.setattr(benchmark, "_oracle_lookup", fake_lookup)
    monkeypatch.setattr(benchmark.time, "sleep", lambda _seconds: None)

    result = benchmark._reconcile_after_crash(
        tmp_path / "runtime.sqlite3",
        run_id=run_id,
        logical_id=logical_id,
        oracle_url="http://127.0.0.1:8765",
        lease_ttl_seconds=0.1,
        http_timeout_seconds=2.0,
    )

    assert captured["lookup_logical_id"] == logical_id
    assert captured["expected_logical_id"] == logical_id
    assert result["state"] == EffectState.COMMITTED.value
    assert captured["closed"] is True


def test_baseline_invocations_use_isolated_identity_and_database_namespaces(
    monkeypatch, tmp_path
) -> None:
    config = AgentReliabilityBenchmarkConfig(work_dir=tmp_path)
    observed: list[tuple[str, str, str]] = []

    def fake_worker(config, *, framework, mode, db_path, run_id, effect_key, order_id):
        observed.append((run_id, effect_key, str(db_path)))
        return AgentWorkerResult(
            return_code=0,
            elapsed_ms=1.0,
            output={"status": "completed"},
            stdout="",
            stderr="",
        )

    monkeypatch.setattr(benchmark, "_run_worker", fake_worker)
    monkeypatch.setattr(
        benchmark,
        "_oracle_truth",
        lambda *args, **kwargs: {"request_count": 1, "effect_instance_count": 1},
    )

    first = benchmark._run_baseline(config, "langgraph", "execution-a")
    second = benchmark._run_baseline(config, "langgraph", "execution-b")

    assert first["passed"] is True
    assert second["passed"] is True
    assert len(observed) == 2
    assert observed[0][0] != observed[1][0]
    assert observed[0][1] != observed[1][1]
    assert observed[0][2] != observed[1][2]



def test_benchmark_uses_unique_execution_ids_and_restores_oracle_config(
    monkeypatch, tmp_path
) -> None:
    restored: list[dict[str, object]] = []
    monkeypatch.setattr(benchmark, "_configure_oracle", lambda _config: {"prior": True})
    monkeypatch.setattr(
        benchmark, "_restore_oracle_config", lambda _config, previous: restored.append(previous)
    )
    monkeypatch.setattr(
        benchmark,
        "_run_baseline",
        lambda _config, _framework, _execution_id: {"passed": True},
    )
    monkeypatch.setattr(
        benchmark,
        "_run_crash_recovery",
        lambda _config, _framework, _execution_id: {"passed": True},
    )
    config = AgentReliabilityBenchmarkConfig(
        work_dir=tmp_path,
        frameworks=("langgraph",),
    )

    first = benchmark.run_agent_reliability_benchmark(config)
    second = benchmark.run_agent_reliability_benchmark(config)

    assert first["passed"] is True
    assert second["passed"] is True
    assert first["execution_id"] != second["execution_id"]
    assert first["oracle_config_restored"] is True
    assert second["oracle_config_restored"] is True
    assert restored == [{"prior": True}, {"prior": True}]
