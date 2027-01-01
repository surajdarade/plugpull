from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Mapping

import pytest

from plugpull.core.errors import ArgsConflict
from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    ContractClass,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.integrations import (
    ManagedTool,
    ToolExecutionContext,
    ToolInvocationError,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@pytest.fixture
def runtime(tmp_path):
    storage = SQLiteStorage(tmp_path / "managed-tool.sqlite3", settle_window_seconds=0.0)
    storage.initialize()
    instance = EffectRuntime(storage, worker_id="managed-tool-test", lease_ttl=10.0)
    try:
        yield instance
    finally:
        storage.close()


def _allow() -> PolicyDecision:
    return PolicyDecision(PolicyDecisionKind.ALLOW, "test-policy-v1")


def _tool(
    runtime: EffectRuntime,
    provider_call,
    *,
    contract_class: ContractClass = ContractClass.IDEMPOTENT_KEYED,
    provider_lookup=None,
    failure_classifier=None,
    arguments_redactor=None,
    result_redactor=None,
    lease_heartbeat_interval_seconds=None,
    request_timeout_seconds=None,
) -> ManagedTool:
    return ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/root/refunds",
        contract_class=contract_class,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        failure_classifier=failure_classifier,
        arguments_redactor=arguments_redactor,
        result_redactor=result_redactor,
        lease_heartbeat_interval_seconds=lease_heartbeat_interval_seconds,
        request_timeout_seconds=request_timeout_seconds,
    )


def test_managed_tool_persists_and_executes_one_effect(runtime: EffectRuntime) -> None:
    calls: list[tuple[dict[str, object], ToolExecutionContext]] = []

    def provider_call(arguments: Mapping[str, object], context: ToolExecutionContext):
        calls.append((dict(arguments), context))
        return {"refund_id": "provider-refund-1", "status": "committed"}

    tool = _tool(runtime, provider_call)
    first = tool.execute(
        run_id="agent-run-1",
        effect_key="refund-order-123",
        arguments={"order_id": "123", "amount": 45},
        policy=_allow(),
    )

    assert first.executed is True
    assert first.effect.state is EffectState.COMMITTED
    assert first.value == {"refund_id": "provider-refund-1", "status": "committed"}
    assert first.context is not None
    assert first.context.idempotency_key.startswith("pp_")
    assert first.context.fence == 1
    assert len(calls) == 1


def test_repeated_effect_key_does_not_dispatch_provider_twice(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    first = tool.execute(
        run_id="agent-run-1",
        effect_key="send-invoice-123",
        arguments={"invoice_id": "123"},
        policy=_allow(),
    )
    second = tool.execute(
        run_id="agent-run-1",
        effect_key="send-invoice-123",
        arguments={"invoice_id": "123"},
        policy=_allow(),
    )

    assert first.executed is True
    assert second.executed is False
    assert second.effect.state is EffectState.COMMITTED
    assert second.reason == "effect_not_intended:COMMITTED"
    assert calls == 1


def test_same_effect_key_with_changed_arguments_is_rejected(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    tool.execute(
        run_id="agent-run-1",
        effect_key="charge-123",
        arguments={"amount": 10},
        policy=_allow(),
    )

    with pytest.raises(ArgsConflict):
        tool.execute(
            run_id="agent-run-1",
            effect_key="charge-123",
            arguments={"amount": 100},
            policy=_allow(),
        )

    assert calls == 1


def test_policy_denial_prevents_provider_dispatch(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    result = tool.execute(
        run_id="agent-run-1",
        effect_key="restricted-operation",
        arguments={"target": "production"},
        policy=PolicyDecision(PolicyDecisionKind.DENY, "deny-policy-v1", "not permitted"),
    )

    assert result.executed is False
    assert result.effect.state is EffectState.DENIED
    assert calls == 0


def test_ambiguous_provider_exception_is_not_retried(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        raise TimeoutError("provider response timed out")

    tool = _tool(runtime, provider_call)
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="refund-timeout-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.UNKNOWN
    assert "Do not blindly resubmit" in str(captured.value)

    second = tool.execute(
        run_id="agent-run-1",
        effect_key="refund-timeout-1",
        arguments={"order_id": "123"},
        policy=_allow(),
    )
    assert second.executed is False
    assert second.effect.state is EffectState.UNKNOWN
    assert calls == 1


def test_ambiguous_failure_reconciles_one_committed_provider_effect(
    runtime: EffectRuntime,
) -> None:
    def provider_call(arguments, context):
        raise TimeoutError("acknowledgement lost after commit")

    def provider_lookup(context: ToolExecutionContext):
        return {
            "status": "FOUND",
            "effects": [
                {
                    "effect_id": "provider-effect-123",
                    "logical_id": context.logical_id,
                    "status": "COMMITTED",
                }
            ],
        }

    tool = _tool(
        runtime,
        provider_call,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_lookup=provider_lookup,
    )
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="refund-lookup-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.COMMITTED


def test_inconclusive_lookup_fails_closed_to_needs_human(runtime: EffectRuntime) -> None:
    def provider_call(arguments, context):
        raise TimeoutError("provider outcome unknown")

    def provider_lookup(context: ToolExecutionContext):
        return {"status": "NOT_FOUND", "effects": []}

    tool = _tool(
        runtime,
        provider_call,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_lookup=provider_lookup,
    )
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="refund-not-found-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.NEEDS_HUMAN


def test_lookup_contract_requires_lookup_callback(runtime: EffectRuntime) -> None:
    with pytest.raises(ValueError, match="require provider_lookup"):
        _tool(
            runtime,
            lambda arguments, context: {"ok": True},
            contract_class=ContractClass.LOOKUP_RECONCILABLE,
        )


def test_explicit_definite_failure_classifier_records_failed_state(
    runtime: EffectRuntime,
) -> None:
    def provider_call(arguments, context):
        raise ValueError("provider rejected request before execution")

    tool = _tool(
        runtime,
        provider_call,
        failure_classifier=lambda error: OutcomeKind.FAILED,
    )
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="known-rejected-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.FAILED


def test_non_json_arguments_are_rejected_before_provider_call(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    with pytest.raises(ValueError, match="JSON-compatible"):
        tool.execute(
            run_id="agent-run-1",
            effect_key="invalid-input-1",
            arguments={"unsupported": object()},  # type: ignore[dict-item]
            policy=_allow(),
        )

    assert calls == 0


def test_non_json_provider_result_is_treated_as_ambiguous(runtime: EffectRuntime) -> None:
    tool = _tool(runtime, lambda arguments, context: object())

    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="non-json-result-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.UNKNOWN


def test_read_only_contract_is_rejected(runtime: EffectRuntime) -> None:
    with pytest.raises(ValueError, match="side-effecting tools"):
        _tool(
            runtime,
            lambda arguments, context: {"ok": True},
            contract_class=ContractClass.READ_ONLY,
        )


def test_redactors_are_supported_for_persisted_arguments_and_results(
    runtime: EffectRuntime,
) -> None:
    tool = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/root/refunds",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=lambda arguments, context: {
            "refund_id": "provider-1",
            "access_token": "sensitive-result",
        },
        arguments_redactor=lambda arguments: {"order_id": arguments["order_id"]},
        result_redactor=lambda value: {"refund_id": value["refund_id"]},
    )
    result = tool.execute(
        run_id="agent-run-1",
        effect_key="redacted-refund-1",
        arguments={"order_id": "123", "access_token": "sensitive-input"},
        policy=_allow(),
    )

    assert result.executed is True
    assert result.value == {
        "refund_id": "provider-1",
        "access_token": "sensitive-result",
    }
    database = runtime.storage.database
    with sqlite3.connect(database) as connection:
        row = connection.execute(
            "SELECT args_redacted, result FROM pp_effects WHERE effect_id = ?",
            (result.effect.effect_id,),
        ).fetchone()
    assert row is not None
    assert json.loads(row[0]) == {"order_id": "123"}
    assert json.loads(row[1]) == {"refund_id": "provider-1"}


def test_provider_lookup_exception_fails_closed(runtime: EffectRuntime) -> None:
    def provider_call(arguments, context):
        raise TimeoutError("provider response unavailable")

    def provider_lookup(context: ToolExecutionContext):
        raise ConnectionError("lookup endpoint unavailable")

    tool = _tool(
        runtime,
        provider_call,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_lookup=provider_lookup,
    )
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="agent-run-1",
            effect_key="lookup-error-1",
            arguments={"order_id": "123"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.NEEDS_HUMAN
    assert "provider lookup raised ConnectionError" in str(captured.value)


def test_long_provider_call_keeps_execution_lease_alive(runtime: EffectRuntime) -> None:
    short_lease_runtime = EffectRuntime(
        runtime.storage, worker_id="heartbeat-worker", lease_ttl=0.12
    )
    provider_started = threading.Event()
    provider_release = threading.Event()
    provider_finished = threading.Event()
    renewals = 0
    original_renew = short_lease_runtime.renew_lease

    def tracked_renew(effect_id: str, fence: int) -> bool:
        nonlocal renewals
        result = original_renew(effect_id, fence)
        renewals += 1
        return result

    short_lease_runtime.renew_lease = tracked_renew  # type: ignore[method-assign]

    def provider_call(arguments, context):
        provider_started.set()
        if not provider_release.wait(timeout=2.0):
            raise TimeoutError("test did not release provider")
        provider_finished.set()
        return {"ok": True}

    tool = _tool(
        short_lease_runtime,
        provider_call,
        lease_heartbeat_interval_seconds=0.02,
    )
    result_holder: list[object] = []
    error_holder: list[BaseException] = []

    def execute() -> None:
        try:
            result_holder.append(
                tool.execute(
                    run_id="heartbeat-run",
                    effect_key="heartbeat-effect",
                    arguments={"order_id": "heartbeat-order"},
                    policy=_allow(),
                )
            )
        except BaseException as exc:
            error_holder.append(exc)

    worker = threading.Thread(target=execute)
    worker.start()
    assert provider_started.wait(timeout=1.0)

    sweeper_stop = threading.Event()

    def sweep() -> None:
        while not sweeper_stop.wait(0.01):
            short_lease_runtime.expire_stale_executions(limit=10)

    sweeper = threading.Thread(target=sweep)
    sweeper.start()
    time.sleep(0.28)
    provider_release.set()
    worker.join(timeout=2.0)
    sweeper_stop.set()
    sweeper.join(timeout=2.0)

    assert provider_finished.is_set()
    assert not worker.is_alive()
    assert not error_holder
    assert len(result_holder) == 1
    assert result_holder[0].effect.state is EffectState.COMMITTED  # type: ignore[union-attr]
    assert renewals >= 2


def test_lost_lease_forces_ambiguous_outcome_even_with_definite_failure_classifier(
    runtime: EffectRuntime,
) -> None:
    def provider_call(arguments, context):
        time.sleep(0.05)
        return {"ok": True}

    runtime.renew_lease = lambda _effect_id, _fence: False  # type: ignore[method-assign]
    tool = _tool(
        runtime,
        provider_call,
        failure_classifier=lambda _error: OutcomeKind.FAILED,
        lease_heartbeat_interval_seconds=0.01,
    )
    with pytest.raises(ToolInvocationError) as captured:
        tool.execute(
            run_id="lost-lease-run",
            effect_key="lost-lease-effect",
            arguments={"order_id": "lost-lease-order"},
            policy=_allow(),
        )

    assert captured.value.effect.state is EffectState.UNKNOWN
    assert isinstance(captured.value.cause, RuntimeError)


def test_provider_request_timeout_is_exposed_in_execution_context(runtime: EffectRuntime) -> None:
    seen: list[ToolExecutionContext] = []
    tool = _tool(
        runtime,
        lambda _arguments, context: seen.append(context) or {"ok": True},
        request_timeout_seconds=2.5,
    )

    tool.execute(
        run_id="timeout-context-run",
        effect_key="timeout-context-effect",
        arguments={"order_id": "timeout-context-order"},
        policy=_allow(),
    )

    assert seen[0].request_timeout_seconds == 2.5


@pytest.mark.parametrize("timeout", [True, False, 0, -1, float("nan"), float("inf"), 9.0])
def test_provider_request_timeout_must_leave_completion_margin(
    runtime: EffectRuntime, timeout: float | bool
) -> None:
    with pytest.raises(ValueError, match="request_timeout_seconds"):
        _tool(runtime, lambda _arguments, _context: {"ok": True}, request_timeout_seconds=timeout)


def test_stale_lease_error_reports_latest_unknown_effect(tmp_path) -> None:
    class TestClock:
        def __init__(self) -> None:
            self.value = 1_000.0

        def now(self) -> float:
            return self.value

        def advance(self, seconds: float) -> None:
            self.value += seconds

    clock = TestClock()
    storage = SQLiteStorage(
        tmp_path / "heartbeat-expired.db",
        clock=clock,
        settle_window_seconds=0,
    )
    storage.initialize()
    runtime = EffectRuntime(storage, worker_id="heartbeat-expired-worker", lease_ttl=0.1)
    provider_started = threading.Event()
    provider_release = threading.Event()
    lease_expired = threading.Event()

    def expire_on_heartbeat(effect_id: str, fence: int) -> bool:
        clock.advance(1.0)
        assert storage.expire_leases(limit=10) == 1
        lease_expired.set()
        return False

    runtime.renew_lease = expire_on_heartbeat  # type: ignore[method-assign]

    def provider_call(arguments, context):
        provider_started.set()
        if not provider_release.wait(timeout=2.0):
            raise TimeoutError("test did not release provider")
        return {"ok": True}

    tool = _tool(
        runtime,
        provider_call,
        lease_heartbeat_interval_seconds=0.01,
    )
    errors: list[BaseException] = []

    def execute() -> None:
        try:
            tool.execute(
                run_id="expired-heartbeat-run",
                effect_key="expired-heartbeat-effect",
                arguments={"order_id": "expired-heartbeat-order"},
                policy=_allow(),
            )
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=execute)
    worker.start()
    assert provider_started.wait(timeout=1.0)
    assert lease_expired.wait(timeout=1.0)
    provider_release.set()
    worker.join(timeout=2.0)

    assert not worker.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], ToolInvocationError)
    assert errors[0].effect.state is EffectState.UNKNOWN
    assert errors[0].effect.fence == 2
    assert runtime.get_effect(errors[0].effect.effect_id).state is EffectState.UNKNOWN
    assert storage.verify_integrity().ok
    storage.close()
