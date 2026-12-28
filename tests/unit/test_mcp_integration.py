from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest

from plugpull.core.errors import ArgsConflict
from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    ContractClass,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.integrations.mcp import (
    MCPIdentityError,
    MCPManagedTool,
    MCPManagedToolNotExecuted,
)
from plugpull.integrations.tool import (
    ManagedTool,
    ToolExecutionContext,
    ToolInvocationError,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class RefundInput:
    """Placeholder type; unit tests do not need to import the optional MCP/Pydantic stack."""


class FakeMCPContext:
    """Small stand-in for SDK Context; request_id is intentionally ephemeral."""

    def __init__(self, request_id: int = 1) -> None:
        self.request_id = request_id
        self.headers = {"x-run-id": "untrusted-client-value"}


@pytest.fixture
def runtime(tmp_path):
    storage = SQLiteStorage(
        tmp_path / "mcp-managed-tool.sqlite3",
        settle_window_seconds=0.0,
    )
    storage.initialize()
    instance = EffectRuntime(
        storage,
        worker_id="mcp-managed-tool-test",
        lease_ttl=10.0,
    )
    try:
        yield instance
    finally:
        storage.close()


def _allow() -> PolicyDecision:
    return PolicyDecision(PolicyDecisionKind.ALLOW, "mcp-test-policy-v1")


_DEFAULT_POLICY = _allow()


def _tool(
    runtime: EffectRuntime,
    provider_call,
    *,
    policy: Any = _DEFAULT_POLICY,
    run_id_resolver=None,
    effect_key_resolver=None,
) -> MCPManagedTool:
    return MCPManagedTool(
        ManagedTool(
            runtime,
            name="payments.refund",
            version="1",
            scope_path="mcp/payments/refunds",
            contract_class=ContractClass.IDEMPOTENT_KEYED,
            provider_call=provider_call,
        ),
        input_model=RefundInput,
        description="Issue a refund for an order.",
        policy=policy,
        run_id_resolver=run_id_resolver or (lambda _ctx: "tenant-1/workflow-1"),
        effect_key_resolver=effect_key_resolver
        or (lambda arguments, _ctx: f"refund:{arguments['order_id']}"),
    )


def test_mcp_requires_explicit_durable_identity_resolvers(
    runtime: EffectRuntime,
) -> None:
    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="mcp/payments/refunds",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=lambda _arguments, _context: {"ok": True},
    )

    with pytest.raises(TypeError, match="run_id_resolver is required"):
        MCPManagedTool(
            managed,
            input_model=RefundInput,
            description="Refund an order.",
            policy=_allow(),
            run_id_resolver=None,  # type: ignore[arg-type]
            effect_key_resolver=lambda _args, _ctx: "refund-1",
        )

    with pytest.raises(TypeError, match="effect_key_resolver is required"):
        MCPManagedTool(
            managed,
            input_model=RefundInput,
            description="Refund an order.",
            policy=_allow(),
            run_id_resolver=lambda _ctx: "run-1",
            effect_key_resolver=None,  # type: ignore[arg-type]
        )


def test_managed_mcp_tool_executes_with_trusted_resolved_identity(
    runtime: EffectRuntime,
) -> None:
    calls: list[tuple[dict[str, object], ToolExecutionContext]] = []

    def provider_call(
        arguments: Mapping[str, object],
        context: ToolExecutionContext,
    ):
        calls.append((dict(arguments), context))
        return {"refund_id": "provider-refund-1", "status": "committed"}

    tool = _tool(runtime, provider_call)
    result = tool.invoke(
        {"order_id": "order-123", "amount": 45.0},
        FakeMCPContext(),
    )

    assert result["effect_state"] == EffectState.COMMITTED.value
    assert result["effect_id"]
    assert result["result"] == {
        "refund_id": "provider-refund-1",
        "status": "committed",
    }
    assert len(calls) == 1
    assert calls[0][1].run_id == "tenant-1/workflow-1"
    assert calls[0][1].effect_key.endswith('"refund:order-123"]')


def test_protocol_request_id_is_not_used_as_durable_run_identity(
    runtime: EffectRuntime,
) -> None:
    seen_run_ids: list[str] = []

    def provider_call(_arguments, context: ToolExecutionContext):
        seen_run_ids.append(context.run_id)
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    tool.invoke(
        {"order_id": "order-1", "amount": 10.0},
        FakeMCPContext(request_id=101),
    )
    tool.invoke(
        {"order_id": "order-2", "amount": 11.0},
        FakeMCPContext(request_id=202),
    )

    assert seen_run_ids == ["tenant-1/workflow-1", "tenant-1/workflow-1"]


def test_same_business_effect_is_never_dispatched_twice(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    arguments = {"order_id": "order-123", "amount": 45.0}
    first = tool.invoke(arguments, FakeMCPContext(request_id=1))

    with pytest.raises(MCPManagedToolNotExecuted) as captured:
        tool.invoke(arguments, FakeMCPContext(request_id=2))

    assert first["effect_state"] == EffectState.COMMITTED.value
    assert captured.value.effect_state == EffectState.COMMITTED.value
    assert calls == 1


def test_same_business_effect_with_changed_arguments_is_rejected(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)
    tool.invoke(
        {"order_id": "order-123", "amount": 45.0},
        FakeMCPContext(),
    )

    with pytest.raises(ArgsConflict):
        tool.invoke(
            {"order_id": "order-123", "amount": 450.0},
            FakeMCPContext(),
        )

    assert calls == 1


def test_policy_denial_prevents_provider_dispatch(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    denied = PolicyDecision(
        PolicyDecisionKind.DENY,
        "refund-deny-v1",
        "not authorised",
    )
    tool = _tool(runtime, provider_call, policy=denied)

    with pytest.raises(MCPManagedToolNotExecuted) as captured:
        tool.invoke(
            {"order_id": "order-123", "amount": 45.0},
            FakeMCPContext(),
        )

    assert captured.value.effect_state == EffectState.DENIED.value
    assert calls == 0


def test_ambiguous_provider_failure_is_not_retried(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        raise TimeoutError("sensitive provider response detail")

    tool = _tool(runtime, provider_call)
    arguments = {"order_id": "order-123", "amount": 45.0}

    with pytest.raises(ToolInvocationError) as captured:
        tool.invoke(arguments, FakeMCPContext())

    assert captured.value.effect.state is EffectState.UNKNOWN
    assert "sensitive provider response detail" not in str(captured.value)

    with pytest.raises(MCPManagedToolNotExecuted):
        tool.invoke(arguments, FakeMCPContext(request_id=99))

    assert calls == 1


def test_empty_trusted_run_identity_is_rejected_before_provider_call(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(
        runtime,
        provider_call,
        run_id_resolver=lambda _ctx: " ",
    )

    with pytest.raises(MCPIdentityError, match="run_id"):
        tool.invoke(
            {"order_id": "order-1", "amount": 5.0},
            FakeMCPContext(),
        )

    assert calls == 0


def test_trusted_identity_values_are_trimmed_before_persistence(
    runtime: EffectRuntime,
) -> None:
    seen: list[str] = []

    def provider_call(_arguments, context: ToolExecutionContext):
        seen.append(context.run_id)
        return {"ok": True}

    tool = _tool(
        runtime,
        provider_call,
        run_id_resolver=lambda _ctx: "  tenant-1/workflow-1  ",
    )
    tool.invoke(
        {"order_id": "order-trim", "amount": 5.0},
        FakeMCPContext(),
    )

    assert seen == ["tenant-1/workflow-1"]


def test_non_json_arguments_are_rejected_before_provider_call(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    tool = _tool(runtime, provider_call)

    with pytest.raises(ValueError, match="JSON-compatible"):
        tool.invoke(
            {"order_id": "order-1", "amount": float("nan")},
            FakeMCPContext(),
        )

    assert calls == 0
