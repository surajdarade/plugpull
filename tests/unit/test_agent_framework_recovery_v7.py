from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness import agent_framework_recovery_v7 as benchmark
from plugpull.harness.agent_session_crash_hooks import CrashAfterManagedCommitTool
from plugpull.harness.agent_session_reliability import (
    _final_ledger_matches_crash_phase,
    _read_local_effect_snapshot,
)
from plugpull.harness.agent_session_reliability import AgentSessionReliabilityBenchmarkConfig
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class _CrashRequested(Exception):
    def __init__(self, exit_code: int) -> None:
        self.exit_code = exit_code
        super().__init__(f"simulated process exit {exit_code}")


def test_v7_runs_both_crash_phases_for_every_selected_framework(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config = AgentSessionReliabilityBenchmarkConfig(
        work_dir=tmp_path,
        frameworks=("langgraph", "openai-agents", "mcp"),
        seed=20261230,
    )
    observed: list[tuple[str, str]] = []
    monkeypatch.setattr(
        benchmark,
        "_configure_oracle",
        lambda _config: {"idempotency_mode": "honor"},
    )
    monkeypatch.setattr(benchmark, "_restore_oracle_config", lambda *_args: None)

    def fake_scenario(_config, framework, execution_id, *, crash_phase, verify_pre_recovery_ledger):
        assert verify_pre_recovery_ledger is True
        observed.append((framework, crash_phase))
        return {"passed": True, "scenario": "checkpoint-session-recovery"}

    monkeypatch.setattr(benchmark, "_run_checkpoint_session_recovery", fake_scenario)

    report = benchmark.run_agent_framework_recovery_v7(config)

    assert report["passed"] is True
    assert report["scenario_count"] == 6
    assert report["passed_scenarios"] == 6
    assert set(observed) == {
        (framework, phase)
        for framework in config.frameworks
        for phase in benchmark.CRASH_PHASES
    }
    report_path = Path(report["report_path"])
    assert report_path.is_file()
    persisted = json.loads(report_path.read_text(encoding="utf-8"))
    assert persisted["report_type"] == "plugpull_real_agent_cross_framework_recovery_v7"
    assert persisted["passed"] is True


def test_v7_marks_a_failed_framework_phase_as_failed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config = AgentSessionReliabilityBenchmarkConfig(
        work_dir=tmp_path,
        frameworks=("mcp",),
    )
    monkeypatch.setattr(benchmark, "_configure_oracle", lambda _config: {})
    monkeypatch.setattr(benchmark, "_restore_oracle_config", lambda *_args: None)
    monkeypatch.setattr(
        benchmark,
        "_run_checkpoint_session_recovery",
        lambda *_args, **_kwargs: {"passed": False, "failure": "injected test failure"},
    )

    report = benchmark.run_agent_framework_recovery_v7(config)

    assert report["passed"] is False
    assert report["passed_scenarios"] == 0
    assert report["failed_scenarios"] == 2


def test_managed_commit_crash_hook_terminates_only_after_durable_commit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    database = tmp_path / "managed-commit-crash.sqlite3"
    storage = SQLiteStorage(database, settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(storage, worker_id="v7-test-worker", lease_ttl=5.0)
    tool = CrashAfterManagedCommitTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/v7-test",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=lambda _arguments, _context: {"provider_effect_id": "provider-v7-1"},
        provider_reference=lambda value: str(value["provider_effect_id"]),
    )
    tool.crash_after_managed_commit = True
    observed_exit_codes: list[int] = []

    def fake_exit(exit_code: int) -> None:
        observed_exit_codes.append(exit_code)
        raise _CrashRequested(exit_code)

    monkeypatch.setattr("plugpull.harness.agent_session_crash_hooks.os._exit", fake_exit)
    try:
        with pytest.raises(_CrashRequested) as raised:
            tool.execute(
                run_id="v7-run",
                effect_key="refund-order-v7",
                arguments={"order_id": "order-v7", "amount": 42.0},
                policy=PolicyDecision(PolicyDecisionKind.ALLOW, "v7-test"),
            )
        assert raised.value.exit_code == 86
        assert observed_exit_codes == [86]
        with storage.connection() as connection:
            row = connection.execute(
                "SELECT state, attempt_count FROM pp_effects WHERE run_id = ?",
                ("v7-run",),
            ).fetchone()
        assert row is not None
        assert row["state"] == "COMMITTED"
        assert row["attempt_count"] == 1
        durable_key = tool._durable_effect_key("v7-run", "refund-order-v7")
        snapshot = _read_local_effect_snapshot(database, durable_key)
        assert snapshot is not None
        assert snapshot["state"] == "COMMITTED"
        assert snapshot["attempt_count"] == 1
        assert "EXECUTION_COMMITTED" in snapshot["event_types"]
    finally:
        storage.close()


def test_provider_commit_crash_hook_is_not_used_by_acknowledgement_phase(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    database = tmp_path / "managed-commit-normal.sqlite3"
    storage = SQLiteStorage(database, settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(storage, worker_id="v7-test-worker", lease_ttl=5.0)
    tool = CrashAfterManagedCommitTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/v7-test",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=lambda _arguments, _context: {"provider_effect_id": "provider-v7-2"},
    )
    tool.crash_after_managed_commit = False
    monkeypatch.setattr(
        "plugpull.harness.agent_session_crash_hooks.os._exit",
        lambda _exit_code: pytest.fail("crash hook must remain disabled"),
    )
    try:
        outcome = tool.execute(
            run_id="v7-run-2",
            effect_key="refund-order-v7-2",
            arguments={"order_id": "order-v7-2", "amount": 42.0},
            policy=PolicyDecision(PolicyDecisionKind.ALLOW, "v7-test"),
        )
        assert outcome.executed is True
        assert outcome.effect.state.value == "COMMITTED"
    finally:
        storage.close()


def test_provider_commit_crash_requires_reconciliation_terminal_event() -> None:
    ledger = {
        "state": "COMMITTED",
        "attempt_count": 1,
        "event_types": [
            "INTENT_RECORDED",
            "POLICY_ALLOWED",
            "EXECUTION_CLAIMED",
            "LEASE_EXPIRED",
            "RECONCILE_CLAIMED",
            "RECONCILE_COMMITTED",
        ],
    }

    assert _final_ledger_matches_crash_phase(
        ledger, "provider_commit_before_local_completion"
    )
    assert not _final_ledger_matches_crash_phase(
        {**ledger, "event_types": [*ledger["event_types"], "EXECUTION_COMMITTED"]},
        "provider_commit_before_local_completion",
    )


def test_framework_ack_crash_requires_runtime_commit_terminal_event() -> None:
    ledger = {
        "state": "COMMITTED",
        "attempt_count": 1,
        "event_types": [
            "INTENT_RECORDED",
            "POLICY_ALLOWED",
            "EXECUTION_CLAIMED",
            "EXECUTION_COMMITTED",
        ],
    }

    assert _final_ledger_matches_crash_phase(ledger, "managed_commit_before_framework_ack")
    assert not _final_ledger_matches_crash_phase(
        {**ledger, "event_types": [*ledger["event_types"], "RECONCILE_COMMITTED"]},
        "managed_commit_before_framework_ack",
    )


def test_final_ledger_validation_rejects_wrong_state_or_attempt_count() -> None:
    committed = {
        "state": "COMMITTED",
        "attempt_count": 1,
        "event_types": ["EXECUTION_COMMITTED"],
    }

    assert not _final_ledger_matches_crash_phase(
        {**committed, "state": "EXECUTING"},
        "managed_commit_before_framework_ack",
    )
    assert not _final_ledger_matches_crash_phase(
        {**committed, "attempt_count": 2},
        "managed_commit_before_framework_ack",
    )
    assert not _final_ledger_matches_crash_phase(
        committed, "unknown-phase"
    )
