from __future__ import annotations

import json
from typing import Any

import pytest

from plugpull.core.state_machine import EffectState
from plugpull.harness import agent_session_reliability as benchmark
from plugpull.harness.agent_session_reliability import (
    AgentSessionReliabilityBenchmarkConfig,
    SessionWorkerResult,
    _durable_logical_id_v2,
    _run_checkpoint_session_recovery,
    _write_mcp_recovery_envelope,
)


def test_session_benchmark_config_rejects_invalid_frameworks_and_timings() -> None:
    with pytest.raises(ValueError, match="frameworks must not contain duplicates"):
        AgentSessionReliabilityBenchmarkConfig(frameworks=("mcp", "mcp"))
    with pytest.raises(ValueError, match="frameworks must be selected"):
        AgentSessionReliabilityBenchmarkConfig(frameworks=("unknown",))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="timing values"):
        AgentSessionReliabilityBenchmarkConfig(process_timeout_seconds=0)


def test_v2_logical_id_uses_the_v2_managed_tool_scope() -> None:
    logical_id = _durable_logical_id_v2("run-1", "refund-order-1")

    assert logical_id.startswith("plugpull-tool-v1:")
    assert '"agent/session-reliability-benchmark/payments"' in logical_id
    assert '"payments.refund"' in logical_id
    assert '"refund-order-1"' in logical_id


def test_mcp_recovery_envelope_persists_trusted_business_identity(tmp_path) -> None:
    path = tmp_path / "mcp-recovery-envelope.json"
    _write_mcp_recovery_envelope(
        path,
        run_id="trusted-run",
        effect_key="refund-order-9",
        session_id="mcp-session-9",
        order_id="order-9",
        amount=19.5,
    )

    envelope = json.loads(path.read_text(encoding="utf-8"))
    assert envelope == {
        "schema_version": 1,
        "run_id": "trusted-run",
        "effect_key": "refund-order-9",
        "session_id": "mcp-session-9",
        "order_id": "order-9",
        "amount": 19.5,
    }


def test_checkpoint_recovery_requires_reconciliation_and_replay_suppression(
    monkeypatch: Any,
    tmp_path,
) -> None:
    config = AgentSessionReliabilityBenchmarkConfig(
        work_dir=tmp_path,
        frameworks=("langgraph",),
        lease_ttl_seconds=0.01,
    )
    workers: list[tuple[str, str]] = []

    def fake_worker(
        _config,
        *,
        framework,
        mode,
        runtime_db_path,
        state_db_path,
        pid_file,
        run_id,
        effect_key,
        session_id,
        order_id,
        transport_call_id,
    ):
        workers.append((mode, transport_call_id))
        if mode == "crash":
            return SessionWorkerResult(86, 1.0, None, "", "provider committed")
        return SessionWorkerResult(
            0,
            1.0,
            {
                "status": "recovered",
                "state_restored": True,
                "refund_status": "already_committed",
                "receipt_status": "sent",
                "transport_call_id": transport_call_id,
            },
            "",
            "",
        )

    monkeypatch.setattr(benchmark, "_run_worker", fake_worker)
    monkeypatch.setattr(
        benchmark,
        "_oracle_truth",
        lambda *_args, **_kwargs: {"request_count": 1, "effect_instance_count": 1},
    )
    monkeypatch.setattr(
        benchmark,
        "_reconcile_after_crash",
        lambda *_args, **_kwargs: {
            "state": EffectState.COMMITTED.value,
            "oracle_lookup_status": "FOUND",
            "oracle_effect_count": 1,
        },
    )

    result = _run_checkpoint_session_recovery(config, "langgraph", "execution-1")

    assert result["passed"] is True
    assert result["recovery_state"]["restored"] is True
    assert result["recovery_state"]["effect_replay_suppressed"] is True
    assert result["recovery_state"]["receipt_step_completed"] is True
    assert workers[0][0] == "crash"
    assert workers[1][0] == "recover"
    assert workers[0][1] != workers[1][1]


def test_checkpoint_recovery_fails_when_receipt_step_is_not_completed(
    monkeypatch: Any,
    tmp_path,
) -> None:
    config = AgentSessionReliabilityBenchmarkConfig(
        work_dir=tmp_path,
        frameworks=("langgraph",),
        lease_ttl_seconds=0.01,
    )
    outputs = [
        SessionWorkerResult(86, 1.0, None, "", "provider committed"),
        SessionWorkerResult(
            0,
            1.0,
            {
                "status": "recovered",
                "state_restored": True,
                "refund_status": "already_committed",
                "receipt_status": "missing",
                "transport_call_id": "tool-call-recovered-execution",
            },
            "",
            "",
        ),
    ]
    monkeypatch.setattr(benchmark, "_run_worker", lambda *_args, **_kwargs: outputs.pop(0))
    monkeypatch.setattr(
        benchmark,
        "_oracle_truth",
        lambda *_args, **_kwargs: {"request_count": 1, "effect_instance_count": 1},
    )
    monkeypatch.setattr(
        benchmark,
        "_reconcile_after_crash",
        lambda *_args, **_kwargs: {
            "state": EffectState.COMMITTED.value,
            "oracle_lookup_status": "FOUND",
            "oracle_effect_count": 1,
        },
    )

    result = _run_checkpoint_session_recovery(config, "langgraph", "execution")
    assert result["passed"] is False
