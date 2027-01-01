from __future__ import annotations

import asyncio
import threading
from collections.abc import Mapping
from types import SimpleNamespace

import pytest

from plugpull.core.state_machine import EffectState
from plugpull.core.types import (
    ContractClass,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.integrations import ManagedTool, ToolExecutionContext, ToolInvocationError
from plugpull.integrations.langgraph import (
    LangGraphIdentityError,
    LangGraphManagedTool,
    LangGraphManagedToolNotExecuted,
)
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@pytest.fixture
def runtime(tmp_path):
    storage = SQLiteStorage(tmp_path / "langgraph-managed-tool.sqlite3", settle_window_seconds=0)
    storage.initialize()
    instance = EffectRuntime(storage, worker_id="langgraph-adapter-test", lease_ttl=10)
    try:
        yield instance
    finally:
        storage.close()


def _allow() -> PolicyDecision:
    return PolicyDecision(PolicyDecisionKind.ALLOW, "langgraph-test-policy-v1")


def _langgraph_runtime(
    *,
    thread_id: str | None = "thread-001",
    tool_call_id: str | None = "call-001",
    context: object | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        execution_info=SimpleNamespace(thread_id=thread_id, run_id="ephemeral-run-id"),
        config={"configurable": {"thread_id": thread_id}} if thread_id else {},
        tool_call_id=tool_call_id,
        context=context,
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


def _adapter(
    runtime: EffectRuntime,
    provider_call,
    **kwargs,
) -> LangGraphManagedTool:
    return LangGraphManagedTool(
        _managed_tool(runtime, provider_call),
        policy=kwargs.pop("policy", _allow()),
        description="Issue a refund for an order.",
        args_schema={
            "type": "object",
            "properties": {
                "order_id": {"type": "string"},
                "amount": {"type": "number"},
            },
            "required": ["order_id", "amount"],
        },
        **kwargs,
    )


def test_langgraph_adapter_executes_through_managed_tool(runtime: EffectRuntime) -> None:
    calls: list[tuple[dict[str, object], ToolExecutionContext]] = []

    def provider_call(arguments: Mapping[str, object], context: ToolExecutionContext):
        calls.append((dict(arguments), context))
        return {"refund_id": "provider-1", "status": "committed"}

    adapter = _adapter(runtime, provider_call)
    result = adapter.invoke(
        {"order_id": "order-1", "amount": 25.0},
        _langgraph_runtime(),
    )

    assert result == {"refund_id": "provider-1", "status": "committed"}
    assert len(calls) == 1
    assert calls[0][1].run_id == "thread-001"
    assert "langgraph-tool-call:call-001" in calls[0][1].effect_key
    assert calls[0][1].idempotency_key.startswith("pp_")


def test_checkpoint_replay_of_same_tool_call_does_not_dispatch_twice(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    arguments = {"order_id": "order-2", "amount": 50.0}
    langgraph_runtime = _langgraph_runtime(tool_call_id="checkpointed-call-7")

    assert adapter.invoke(arguments, langgraph_runtime) == {"ok": True}
    with pytest.raises(LangGraphManagedToolNotExecuted) as captured:
        adapter.invoke(arguments, langgraph_runtime)

    assert captured.value.effect_state == EffectState.COMMITTED.value
    assert captured.value.tool_call_id == "checkpointed-call-7"
    assert calls == 1


def test_business_effect_key_resolver_deduplicates_regenerated_tool_call_ids(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(
        runtime,
        provider_call,
        effect_key_resolver=lambda arguments, _runtime: f"refund:{arguments['order_id']}",
    )
    arguments = {"order_id": "order-business-key", "amount": 10.0}

    adapter.invoke(arguments, _langgraph_runtime(tool_call_id="model-call-a"))
    with pytest.raises(LangGraphManagedToolNotExecuted):
        adapter.invoke(arguments, _langgraph_runtime(tool_call_id="model-call-b"))

    assert calls == 1


def test_policy_resolver_receives_trusted_runtime_context(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    seen: list[object] = []

    def policy_resolver(arguments, langgraph_runtime):
        seen.append(langgraph_runtime.context)
        return PolicyDecision(PolicyDecisionKind.DENY, "context-policy-v1", "not authorized")

    adapter = _adapter(runtime, provider_call, policy=policy_resolver)
    with pytest.raises(LangGraphManagedToolNotExecuted) as captured:
        adapter.invoke(
            {"order_id": "restricted", "amount": 99.0},
            _langgraph_runtime(context={"tenant": "tenant-a"}),
        )

    assert seen == [{"tenant": "tenant-a"}]
    assert captured.value.effect_state == EffectState.DENIED.value
    assert calls == 0


def test_missing_stable_thread_id_fails_before_creating_an_effect(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    with pytest.raises(LangGraphIdentityError, match="stable LangGraph thread_id"):
        adapter.invoke(
            {"order_id": "order-3", "amount": 5.0},
            _langgraph_runtime(thread_id=None),
        )
    assert calls == 0


def test_explicit_run_id_resolver_supports_non_checkpointed_graphs(
    runtime: EffectRuntime,
) -> None:
    calls: list[ToolExecutionContext] = []

    def provider_call(arguments, context):
        calls.append(context)
        return {"ok": True}

    adapter = _adapter(
        runtime,
        provider_call,
        run_id_resolver=lambda graph_runtime: graph_runtime.context["durable_run_id"],
    )
    adapter.invoke(
        {"order_id": "order-4", "amount": 1.0},
        _langgraph_runtime(thread_id=None, context={"durable_run_id": "workflow-2026-01"}),
    )

    assert calls[0].run_id == "workflow-2026-01"


def test_missing_tool_call_id_fails_closed(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    with pytest.raises(LangGraphIdentityError, match="tool_call_id"):
        adapter.invoke(
            {"order_id": "order-5", "amount": 2.0},
            _langgraph_runtime(tool_call_id=None),
        )


def test_async_invocation_uses_same_durable_guard(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    result = asyncio.run(
        adapter.ainvoke(
            {"order_id": "order-6", "amount": 4.0},
            _langgraph_runtime(),
        )
    )

    assert result == {"ok": True}
    assert calls == 1


def test_ainvoke_waits_for_managed_execution_to_finish_before_propagating_cancellation(
    runtime: EffectRuntime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider_entered = threading.Event()
    release_provider = threading.Event()
    invocation_finished = threading.Event()
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        provider_entered.set()

        if not release_provider.wait(timeout=3):
            raise TimeoutError("test did not release provider")

        return {"ok": True}

    adapter = _adapter(runtime, provider_call)

    original_invoke = adapter.invoke

    def tracked_invoke(arguments, langgraph_runtime):
        try:
            return original_invoke(arguments, langgraph_runtime)
        finally:
            invocation_finished.set()

    monkeypatch.setattr(adapter, "invoke", tracked_invoke)

    arguments = {"order_id": "cancel-order-1", "amount": 25.0}
    langgraph_runtime = _langgraph_runtime(tool_call_id="cancelled-call-1")

    async def exercise_cancellation() -> None:
        task = asyncio.create_task(adapter.ainvoke(arguments, langgraph_runtime))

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

        assert await asyncio.to_thread(invocation_finished.wait, 2.0)
        assert not cancellation_returned_before_provider_release

    asyncio.run(exercise_cancellation())

    with pytest.raises(LangGraphManagedToolNotExecuted) as captured:
        adapter.invoke(arguments, langgraph_runtime)

    assert captured.value.effect_state == EffectState.COMMITTED.value
    assert calls == 1


def test_invalid_policy_resolver_result_fails_before_provider_call(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call, policy=lambda _args, _runtime: "ALLOW")
    with pytest.raises(TypeError, match="must return a PolicyDecision"):
        adapter.invoke(
            {"order_id": "order-7", "amount": 3.0},
            _langgraph_runtime(),
        )
    assert calls == 0


def test_adapter_requires_explicit_schema_and_policy(runtime: EffectRuntime) -> None:
    managed = _managed_tool(runtime, lambda _arguments, _context: {"ok": True})
    with pytest.raises(ValueError, match="args_schema is required"):
        LangGraphManagedTool(
            managed,
            policy=_allow(),
            description="Refund an order.",
            args_schema=None,
        )
    with pytest.raises(TypeError, match="policy must"):
        LangGraphManagedTool(
            managed,
            policy="ALLOW",  # type: ignore[arg-type]
            description="Refund an order.",
            args_schema={"type": "object"},
        )


def test_model_facing_tool_name_is_provider_safe(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    assert adapter.name == "payments_refund"

    explicitly_named = _adapter(
        runtime,
        lambda _arguments, _context: {"ok": True},
        name="refund_v2",
    )
    assert explicitly_named.name == "refund_v2"


def test_provider_failure_keeps_plugpull_ambiguity_semantics(runtime: EffectRuntime) -> None:
    def provider_call(arguments, context):
        raise TimeoutError("response lost after provider commit")

    adapter = _adapter(runtime, provider_call)
    with pytest.raises(ToolInvocationError) as captured:
        adapter.invoke(
            {"order_id": "order-8", "amount": 7.0},
            _langgraph_runtime(),
        )

    assert captured.value.effect.state is EffectState.UNKNOWN


def test_as_tool_reports_missing_optional_dependency_cleanly(runtime: EffectRuntime) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    try:
        import langchain_core  # noqa: F401
        import langgraph  # noqa: F401
    except ImportError:
        with pytest.raises(ImportError, match=r"plugpull\[langgraph\]"):
            adapter.as_tool()
    else:
        pytest.skip("LangGraph is installed; the optional integration test covers as_tool().")


def test_as_tool_builds_structured_tool_with_injected_runtime(
    runtime: EffectRuntime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    from types import ModuleType

    captured: dict[str, object] = {}

    class FakeToolRuntime:
        pass

    class FakeStructuredTool:
        @classmethod
        def from_function(cls, **kwargs):
            captured.update(kwargs)
            return SimpleNamespace(**kwargs)

    langchain_core_module = ModuleType("langchain_core")
    langchain_core_module.__path__ = []  # type: ignore[attr-defined]
    langchain_tools_module = ModuleType("langchain_core.tools")
    langchain_tools_module.StructuredTool = FakeStructuredTool  # type: ignore[attr-defined]
    langgraph_module = ModuleType("langgraph")
    langgraph_module.__path__ = []  # type: ignore[attr-defined]
    langgraph_prebuilt_module = ModuleType("langgraph.prebuilt")
    langgraph_prebuilt_module.ToolRuntime = FakeToolRuntime  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "langchain_core", langchain_core_module)
    monkeypatch.setitem(sys.modules, "langchain_core.tools", langchain_tools_module)
    monkeypatch.setitem(sys.modules, "langgraph", langgraph_module)
    monkeypatch.setitem(sys.modules, "langgraph.prebuilt", langgraph_prebuilt_module)

    calls = 0

    def provider_call(arguments, context):
        nonlocal calls
        calls += 1
        return {"ok": True, "order_id": arguments["order_id"]}

    adapter = _adapter(runtime, provider_call)
    tool = adapter.as_tool()

    assert tool.name == "payments_refund"
    assert tool.description == "Issue a refund for an order."
    assert tool.args_schema is adapter.args_schema
    assert captured["func"].__annotations__["runtime"] is FakeToolRuntime
    assert captured["coroutine"].__annotations__["runtime"] is FakeToolRuntime

    graph_runtime = _langgraph_runtime()
    assert tool.func(graph_runtime, order_id="order-9", amount=9.0) == {
        "ok": True,
        "order_id": "order-9",
    }
    assert asyncio.run(
        tool.coroutine(
            _langgraph_runtime(tool_call_id="async-call-10"),
            order_id="order-10",
            amount=10.0,
        )
    ) == {"ok": True, "order_id": "order-10"}
    assert calls == 2


def test_ainvoke_persists_unknown_outcome_when_cancelled_provider_fails(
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

        raise TimeoutError("response lost after provider commit")

    adapter = _adapter(runtime, provider_call)
    arguments = {"order_id": "cancel-unknown-1", "amount": 25.0}
    graph_runtime = _langgraph_runtime(tool_call_id="cancelled-unknown-call-1")

    async def exercise_cancellation() -> None:
        task = asyncio.create_task(adapter.ainvoke(arguments, graph_runtime))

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

    with pytest.raises(LangGraphManagedToolNotExecuted) as captured:
        adapter.invoke(arguments, graph_runtime)

    assert captured.value.effect_state == EffectState.UNKNOWN.value
    assert calls == 1
