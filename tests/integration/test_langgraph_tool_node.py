from __future__ import annotations

from collections.abc import Mapping

import pytest


def test_tool_node_executes_managed_tool_with_checkpoint_identity(tmp_path) -> None:
    pytest.importorskip("langgraph")
    pytest.importorskip("langchain_core")

    from langchain_core.messages import AIMessage, ToolMessage
    from langgraph.checkpoint.memory import InMemorySaver
    from langgraph.graph import END, START, MessagesState, StateGraph
    from langgraph.prebuilt import ToolNode
    from pydantic import BaseModel

    from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
    from plugpull.integrations import ManagedTool, ToolExecutionContext
    from plugpull.integrations.langgraph import LangGraphManagedTool
    from plugpull.runtime import EffectRuntime
    from plugpull.storage.sqlite import SQLiteStorage

    class RefundArguments(BaseModel):
        """Arguments accepted by the demo refund tool."""

        order_id: str
        amount: float

    storage = SQLiteStorage(tmp_path / "langgraph-tool-node.sqlite3", settle_window_seconds=0)
    storage.initialize()
    runtime = EffectRuntime(storage, worker_id="langgraph-tool-node-test", lease_ttl=10)
    provider_calls: list[ToolExecutionContext] = []

    def provider_call(arguments: Mapping[str, object], context: ToolExecutionContext):
        provider_calls.append(context)
        return {"refund_id": "provider-refund-1", "status": "committed"}

    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/root/payments",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=provider_call,
    )
    adapter = LangGraphManagedTool(
        managed,
        policy=PolicyDecision(PolicyDecisionKind.ALLOW, "integration-test-policy"),
        description="Issue a refund for an order.",
        args_schema=RefundArguments,
    )

    builder = StateGraph(MessagesState)
    builder.add_node("tools", ToolNode([adapter.as_tool()], handle_tool_errors=False))
    builder.add_edge(START, "tools")
    builder.add_edge("tools", END)
    graph = builder.compile(checkpointer=InMemorySaver())

    state = {
        "messages": [
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "payments_refund",
                        "args": {"order_id": "order-42", "amount": 42.0},
                        "id": "tool-call-refund-42",
                        "type": "tool_call",
                    }
                ],
            )
        ]
    }

    try:
        result = graph.invoke(
            state,
            config={"configurable": {"thread_id": "customer-thread-42"}},
        )
        tool_message = result["messages"][-1]

        assert isinstance(tool_message, ToolMessage)
        assert tool_message.name == "payments_refund"
        assert len(provider_calls) == 1
        assert provider_calls[0].run_id == "customer-thread-42"
        assert "langgraph-tool-call:tool-call-refund-42" in provider_calls[0].effect_key
        assert provider_calls[0].idempotency_key.startswith("pp_")
    finally:
        storage.close()
