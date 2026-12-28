from __future__ import annotations

import json
import sqlite3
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
