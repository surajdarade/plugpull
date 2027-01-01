from __future__ import annotations

import asyncio

import pytest


def test_agents_sdk_runs_real_function_tool_pipeline_through_plugpull(tmp_path) -> None:
    pytest.importorskip("agents")
    pytest.importorskip("agents.testing")

    from agents import Agent, RunConfig, Runner
    from agents.testing import ScriptedModel, assistant_message, function_call

    from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
    from plugpull.integrations import ManagedTool, ToolExecutionContext
    from plugpull.integrations.openai_agents import (
        OpenAIAgentsManagedTool,
        OpenAIAgentsRunContext,
    )
    from plugpull.runtime import EffectRuntime
    from plugpull.storage.sqlite import SQLiteStorage

    storage = SQLiteStorage(
        tmp_path / "openai-agents-function-tool.sqlite3", settle_window_seconds=0
    )
    storage.initialize()
    runtime = EffectRuntime(storage, worker_id="openai-agents-sdk-test", lease_ttl=10)
    provider_calls: list[ToolExecutionContext] = []

    def provider_call(arguments, execution_context):
        provider_calls.append(execution_context)
        return {"refund_id": "provider-refund-1", "status": "committed"}

    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/root/payments",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=provider_call,
    )
    adapter = OpenAIAgentsManagedTool(
        managed,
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
    )
    model = ScriptedModel(
        [
            [
                function_call(
                    "payments_refund",
                    {"order_id": "order-42", "amount": 42.0},
                    call_id="agents-tool-call-42",
                )
            ],
            [assistant_message("The refund was committed.")],
        ]
    )
    agent = Agent(
        name="Refund assistant",
        instructions="Use the refund tool when asked to issue a refund.",
        model=model,
        tools=[adapter.as_tool()],
    )
    run_context = OpenAIAgentsRunContext(
        run_id="customer-workflow-42",
        policy=PolicyDecision(PolicyDecisionKind.ALLOW, "refund-policy-v1"),
        application_context={"tenant_id": "tenant-a"},
    )

    try:
        result = asyncio.run(
            Runner.run(
                agent,
                "Issue a refund for order 42 for 42 dollars.",
                context=run_context,
                run_config=RunConfig(tracing_disabled=True),
            )
        )

        assert result.final_output == "The refund was committed."
        assert len(provider_calls) == 1
        assert provider_calls[0].run_id == "customer-workflow-42"
        assert "openai-agents-tool-call:agents-tool-call-42" in provider_calls[0].effect_key
        assert provider_calls[0].idempotency_key.startswith("pp_")
        model.assert_complete()
    finally:
        storage.close()
