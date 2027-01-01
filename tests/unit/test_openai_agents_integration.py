from __future__ import annotations

import asyncio
import sys
import threading
from collections.abc import Mapping
from types import ModuleType, SimpleNamespace

import pytest

from plugpull.core.state_machine import EffectState
from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.integrations import ManagedTool, ToolExecutionContext, ToolInvocationError
from plugpull.integrations.openai_agents import (
    OpenAIAgentsIdentityError,
    OpenAIAgentsManagedTool,
    OpenAIAgentsManagedToolNotExecuted,
    OpenAIAgentsRunContext,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@pytest.fixture
def runtime(tmp_path):
    storage = SQLiteStorage(
        tmp_path / "openai-agents-managed-tool.sqlite3", settle_window_seconds=0
    )
    storage.initialize()
    instance = EffectRuntime(storage, worker_id="openai-agents-adapter-test", lease_ttl=10)
    try:
        yield instance
    finally:
        storage.close()


def _allow() -> PolicyDecision:
    return PolicyDecision(PolicyDecisionKind.ALLOW, "openai-agents-test-policy-v1")


def _tool_context(
    *,
    run_context: OpenAIAgentsRunContext | None = None,
    tool_call_id: str | None = "call-001",
    tool_name: str = "payments_refund",
) -> SimpleNamespace:
    return SimpleNamespace(
        context=run_context or OpenAIAgentsRunContext("run-001", _allow()),
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        tool_arguments='{"order_id":"order-1","amount":10.0}',
    )


def _managed_tool(runtime: EffectRuntime, provider_call) -> ManagedTool:
    return ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/root/payments",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=provider_call,
    )


def _adapter(runtime: EffectRuntime, provider_call, **kwargs) -> OpenAIAgentsManagedTool:
    return OpenAIAgentsManagedTool(
        _managed_tool(runtime, provider_call),
        description="Issue a refund for an order.",
        params_json_schema={
            "type": "object",
            "properties": {
                "order_id": {"type": "string"},
                "amount": {"type": "number"},
            },
            "required": ["order_id", "amount"],
            "additionalProperties": False,
        },
        **kwargs,
    )


def test_agents_adapter_executes_through_managed_tool(runtime: EffectRuntime) -> None:
    calls: list[tuple[dict[str, object], ToolExecutionContext]] = []

    def provider_call(arguments: Mapping[str, object], context: ToolExecutionContext):
        calls.append((dict(arguments), context))
        return {"refund_id": "provider-1", "status": "committed"}

    adapter = _adapter(runtime, provider_call)
    result = adapter.invoke(
        _tool_context(),
        '{"order_id":"order-1","amount":25.0}',
    )

    assert result == {"refund_id": "provider-1", "status": "committed"}
    assert len(calls) == 1
    assert calls[0][1].run_id == "run-001"
    assert "openai-agents-tool-call:call-001" in calls[0][1].effect_key
    assert calls[0][1].idempotency_key.startswith("pp_")


def test_sdk_call_replay_does_not_dispatch_provider_twice(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    tool_context = _tool_context(tool_call_id="same-sdk-call")
    arguments = '{"order_id":"order-2","amount":50.0}'

    assert adapter.invoke(tool_context, arguments) == {"ok": True}
    with pytest.raises(OpenAIAgentsManagedToolNotExecuted) as captured:
        adapter.invoke(tool_context, arguments)

    assert captured.value.effect_state == EffectState.COMMITTED.value
    assert captured.value.tool_call_id == "same-sdk-call"
    assert calls == 1


def test_business_effect_key_resolver_deduplicates_regenerated_calls(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(
        runtime,
        provider_call,
        effect_key_resolver=lambda arguments, _run, _tool: f"refund:{arguments['order_id']}",
    )
    arguments = '{"order_id":"order-business-key","amount":10.0}'

    adapter.invoke(_tool_context(tool_call_id="model-call-a"), arguments)
    with pytest.raises(OpenAIAgentsManagedToolNotExecuted):
        adapter.invoke(_tool_context(tool_call_id="model-call-b"), arguments)

    assert calls == 1


def test_policy_resolver_receives_trusted_application_context(runtime: EffectRuntime) -> None:
    calls = 0
    seen: list[object] = []

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    def policy_resolver(_arguments, context):
        seen.append(context.application_context)
        return PolicyDecision(PolicyDecisionKind.DENY, "tenant-policy-v1", "not authorized")

    run_context = OpenAIAgentsRunContext(
        "run-restricted",
        policy_resolver,
        application_context={"tenant": "tenant-a"},
    )
    adapter = _adapter(runtime, provider_call)

    with pytest.raises(OpenAIAgentsManagedToolNotExecuted) as captured:
        adapter.invoke(
            _tool_context(run_context=run_context),
            '{"order_id":"restricted","amount":99}',
        )

    assert seen == [{"tenant": "tenant-a"}]
    assert captured.value.effect_state == EffectState.DENIED.value
    assert calls == 0


def test_missing_run_context_fails_before_preparing_effect(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    invalid_context = SimpleNamespace(
        context={"run_id": "model-controlled"},
        tool_call_id="call-1",
        tool_name="payments_refund",
    )

    with pytest.raises(OpenAIAgentsIdentityError, match="OpenAIAgentsRunContext"):
        adapter.invoke(invalid_context, '{"order_id":"order-3","amount":5}')
    assert calls == 0


def test_missing_sdk_tool_call_id_fails_closed(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    with pytest.raises(OpenAIAgentsIdentityError, match="tool_call_id"):
        adapter.invoke(
            _tool_context(tool_call_id=None),
            '{"order_id":"order-4","amount":1}',
        )


def test_invalid_arguments_are_rejected_before_effect_creation(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    with pytest.raises(ValueError, match="invalid tool argument JSON"):
        adapter.invoke(_tool_context(), "not-json")
    with pytest.raises(TypeError, match="JSON object"):
        adapter.invoke(_tool_context(), '["not", "an", "object"]')
    with pytest.raises(ValueError, match="invalid tool argument JSON"):
        adapter.invoke(_tool_context(), '{"order_id":"A1","amount":NaN}')


def test_ambiguous_provider_failure_is_preserved(runtime: EffectRuntime) -> None:
    def provider_call(_arguments, _context):
        raise TimeoutError("response lost after provider commit")

    adapter = _adapter(runtime, provider_call)
    with pytest.raises(ToolInvocationError) as captured:
        adapter.invoke(_tool_context(), '{"order_id":"order-5","amount":2}')

    assert captured.value.effect.state is EffectState.UNKNOWN


def test_async_invocation_uses_same_durable_guard(runtime: EffectRuntime) -> None:
    calls: list[ToolExecutionContext] = []

    def provider_call(_arguments, context):
        calls.append(context)
        return {"refund_id": "provider-async"}

    adapter = _adapter(runtime, provider_call)
    output = asyncio.run(adapter.ainvoke(_tool_context(), '{"order_id":"order-6","amount":4}'))

    assert output == '{"refund_id":"provider-async"}'
    assert len(calls) == 1


def test_string_provider_output_is_returned_as_text(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: "refund queued")
    output = asyncio.run(adapter.ainvoke(_tool_context(), '{"order_id":"order-7","amount":3}'))
    assert output == "refund queued"


def test_invalid_context_policy_is_rejected() -> None:
    with pytest.raises(TypeError, match="policy must"):
        OpenAIAgentsRunContext("run-1", "ALLOW")  # type: ignore[arg-type]


def test_tool_name_is_normalized_for_function_tool_schema(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    assert adapter.name == "payments_refund"

    with pytest.raises(ValueError, match="64 characters"):
        OpenAIAgentsManagedTool(
            _managed_tool(runtime, lambda _arguments, _context: {"ok": True}),
            description="Long tool name.",
            params_json_schema={"type": "object", "properties": {}},
            name="x" * 65,
        )


def test_as_tool_reports_missing_optional_dependency_cleanly(runtime: EffectRuntime) -> None:
    try:
        import agents  # noqa: F401
    except ImportError:
        adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
        with pytest.raises(ImportError, match=r"plugpull\[openai-agents\]"):
            adapter.as_tool()
    else:
        pytest.skip(
            "OpenAI Agents SDK is installed; real FunctionTool is covered by integration test"
        )


def test_as_tool_builds_lazy_function_tool_and_invokes_callback(
    runtime: EffectRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[ToolExecutionContext] = []

    def provider_call(_arguments, context):
        calls.append(context)
        return {"ok": True}

    captured: dict[str, object] = {}

    class FakeFunctionTool:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    fake_agents = ModuleType("agents")
    fake_agents.FunctionTool = FakeFunctionTool  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "agents", fake_agents)

    adapter = _adapter(runtime, provider_call)
    tool = adapter.as_tool()

    assert isinstance(tool, FakeFunctionTool)
    assert captured["name"] == "payments_refund"
    assert captured["strict_json_schema"] is True
    assert captured["params_json_schema"] == adapter.params_json_schema

    callback = captured["on_invoke_tool"]
    assert callable(callback)
    output = asyncio.run(
        callback(  # type: ignore[operator]
            _tool_context(),
            '{"order_id":"order-as-tool","amount":12.0}',
        )
    )
    assert output == '{"ok":true}'
    assert len(calls) == 1


def test_ainvoke_waits_for_managed_execution_to_finish_before_propagating_cancellation(
    runtime: EffectRuntime,
) -> None:
    provider_entered = threading.Event()
    release_provider = threading.Event()
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        provider_entered.set()

        if not release_provider.wait(timeout=3):
            raise TimeoutError("test did not release provider")

        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    tool_context = _tool_context(tool_call_id="cancelled-call-1")
    arguments = '{"order_id":"cancel-order-1","amount":25.0}'

    async def exercise_cancellation() -> None:
        task = asyncio.create_task(adapter.ainvoke(tool_context, arguments))

        entered = await asyncio.to_thread(provider_entered.wait, 2.0)
        if not entered:
            release_provider.set()
            await task
            pytest.fail("provider call did not start")

        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)

        cancellation_returned_before_provider_release = task.done()

        release_provider.set()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert not cancellation_returned_before_provider_release

    asyncio.run(exercise_cancellation())

    with pytest.raises(OpenAIAgentsManagedToolNotExecuted) as captured:
        adapter.invoke(tool_context, arguments)

    assert captured.value.effect_state == EffectState.COMMITTED.value
    assert calls == 1


def test_ainvoke_persists_unknown_outcome_when_cancelled_provider_fails(
    runtime: EffectRuntime,
) -> None:
    import threading

    provider_entered = threading.Event()
    release_provider = threading.Event()
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        provider_entered.set()

        if not release_provider.wait(timeout=3):
            raise TimeoutError("test did not release provider")

        raise TimeoutError("response lost after provider commit")

    adapter = _adapter(runtime, provider_call)
    tool_context = _tool_context(tool_call_id="cancelled-unknown-call-1")
    arguments = '{"order_id":"cancel-unknown-1","amount":25.0}'

    async def exercise_cancellation() -> None:
        task = asyncio.create_task(adapter.ainvoke(tool_context, arguments))

        entered = await asyncio.to_thread(provider_entered.wait, 2.0)
        if not entered:
            release_provider.set()
            await task
            pytest.fail("provider call did not start")

        task.cancel()
        await asyncio.sleep(0)

        release_provider.set()

        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(exercise_cancellation())

    with pytest.raises(OpenAIAgentsManagedToolNotExecuted) as captured:
        adapter.invoke(tool_context, arguments)

    assert captured.value.effect_state == EffectState.UNKNOWN.value
    assert calls == 1
