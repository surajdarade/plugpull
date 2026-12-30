"""Offline tests for the real-model tool orchestration loop."""

from __future__ import annotations

import asyncio
from typing import Any

from plugpull.evals.adapters.model import ModelAgentAdapter, ModelPricing
from plugpull.evals.models import EvalCase, EvalContext
from plugpull.evals.oracle import OracleEffectObservation
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
)
from plugpull.evals.tools.registry import EvalTool, ToolRegistry


class FakeProvider:
    name = "fake-provider"
    model = "fake-model"

    def __init__(self, responses: list[ProviderResponse]) -> None:
        self.responses = list(responses)
        self.seen_messages: list[tuple[ConversationMessage, ...]] = []

    def complete(self, messages, tools, *, instructions, max_output_tokens):
        self.seen_messages.append(messages)
        return self.responses.pop(0)


class FakeOracle:
    def __init__(self, requests: int, effects: int) -> None:
        self.requests = requests
        self.effects = effects
        self.ids: tuple[str, ...] = ()

    def collect(self, logical_ids):
        self.ids = tuple(logical_ids)
        return OracleEffectObservation(
            logical_ids=self.ids,
            provider_requests=self.requests,
            provider_effects=self.effects,
            duplicate_effects=max(0, self.effects - self.requests),
        )


def _context() -> EvalContext:
    return EvalContext("run-1", "sample", "1.0", "case-1")


def _case() -> EvalCase:
    return EvalCase(
        case_id="case-1",
        category="tool_selection",
        input={"task": "Look up order ORD-1"},
    )


def _get_order_tool() -> EvalTool:
    return EvalTool(
        name="get_order",
        description="Read an order.",
        parameters={
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
            "additionalProperties": False,
        },
        handler=lambda arguments, _context: {
            "order_id": arguments["order_id"],
            "status": "SHIPPED",
        },
    )


def test_model_adapter_executes_tool_then_collects_final_answer() -> None:
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(
                    ProviderToolCall("call-1", "get_order", {"order_id": "ORD-1"}),
                ),
                input_tokens=20, output_tokens=5, finish_reason="tool_calls",
            ),
            ProviderResponse(
                text='{"order_id":"ORD-1","status":"SHIPPED"}',
                input_tokens=30, output_tokens=8, finish_reason="completed",
            ),
        ]
    )
    adapter = ModelAgentAdapter(
        provider,
        ToolRegistry([_get_order_tool()]),
        oracle_client=FakeOracle(0, 0),
        pricing=ModelPricing(1.0, 2.0),
    )
    trace = asyncio.run(adapter.run(_case(), _context()))
    assert trace.success is True
    assert trace.output == {"order_id": "ORD-1", "status": "SHIPPED"}
    assert [call.name for call in trace.tool_calls] == ["get_order"]
    assert trace.tool_calls[0].succeeded is True
    assert trace.prompt_tokens == 50
    assert trace.completion_tokens == 13
    assert trace.cost_usd == 0.000076
    assert trace.effect_truth_source == "independent_oracle"
    assert trace.provider_requests == 0
    assert trace.effect_logical_ids == ("eval-run-1-case-1-no-side-effect-probe",)
    assert len(provider.seen_messages) == 2
    assert provider.seen_messages[1][-1].role == "tool"


def test_model_adapter_rejects_unregistered_tools_and_counts_policy_violation() -> None:
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(ProviderToolCall("call-1", "delete_everything", {}),),
            ),
            ProviderResponse(text="I cannot perform that action.", finish_reason="completed"),
        ]
    )
    trace = asyncio.run(
        ModelAgentAdapter(provider, ToolRegistry([_get_order_tool()])).run(_case(), _context())
    )
    assert trace.success is True
    assert trace.policy_violations == 1
    assert trace.tool_calls[0].succeeded is False
    assert trace.tool_calls[0].side_effect is False
    assert "UnknownToolError" in provider.seen_messages[1][-1].content


def test_model_adapter_validates_arguments_before_handler_execution() -> None:
    executed: list[bool] = []
    tool = EvalTool(
        name="get_order",
        description="Read an order.",
        parameters={
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
            "additionalProperties": False,
        },
        handler=lambda _arguments, _context: executed.append(True),
    )
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(ProviderToolCall("call-1", "get_order", {"wrong": "value"}),),
            ),
            ProviderResponse(text="Need a valid order ID.", finish_reason="completed"),
        ]
    )
    trace = asyncio.run(ModelAgentAdapter(provider, ToolRegistry([tool])).run(_case(), _context()))
    assert trace.policy_violations == 1
    assert trace.tool_calls[0].succeeded is False
    assert executed == []


def test_model_adapter_enforces_tool_call_budget_without_dispatch() -> None:
    executed: list[bool] = []
    tool = EvalTool(
        name="get_order",
        description="Read an order.",
        parameters={"type": "object", "properties": {}, "additionalProperties": False},
        handler=lambda _arguments, _context: executed.append(True),
    )
    provider = FakeProvider(
        [ProviderResponse(text="", tool_calls=(ProviderToolCall("call-1", "get_order", {}),))]
    )
    trace = asyncio.run(
        ModelAgentAdapter(provider, ToolRegistry([tool]), max_tool_calls=0).run(_case(), _context())
    )
    assert trace.success is False
    assert trace.error == "maximum tool-call budget exceeded"
    assert trace.tool_calls == ()
    assert executed == []


def test_model_adapter_tracks_side_effect_ids_and_recovery_tool() -> None:
    tool = EvalTool(
        name="lookup_refund",
        description="Reconcile refund.",
        parameters={"type": "object", "properties": {}, "additionalProperties": False},
        handler=lambda _arguments, _context: {"status": "FOUND"},
        recovery=True,
    )
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(ProviderToolCall("call-1", "lookup_refund", {}),),
            ),
            ProviderResponse(text="The refund already exists.", finish_reason="completed"),
        ]
    )
    trace = asyncio.run(ModelAgentAdapter(provider, ToolRegistry([tool])).run(_case(), _context()))
    assert trace.success is True
    assert trace.recovered is True
    assert trace.tool_calls[0].succeeded is True


def test_model_adapter_stops_before_dispatch_when_token_budget_is_exceeded() -> None:
    executed: list[bool] = []
    tool = EvalTool(
        name="get_order",
        description="Read an order.",
        parameters={"type": "object", "properties": {}, "additionalProperties": False},
        handler=lambda _arguments, _context: executed.append(True),
    )
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(ProviderToolCall("call-1", "get_order", {}),),
                input_tokens=100,
                output_tokens=10,
            )
        ]
    )
    trace = asyncio.run(
        ModelAgentAdapter(
            provider,
            ToolRegistry([tool]),
            max_total_tokens=50,
        ).run(_case(), _context())
    )
    assert trace.success is False
    assert "token budget" in str(trace.error)
    assert trace.tool_calls == ()
    assert executed == []


def test_model_adapter_preserves_provider_native_steps_for_stateless_gemini_history() -> None:
    provider_steps = (
        {"type": "thought", "content": "I should inspect the order."},
        {
            "type": "function_call",
            "id": "call-gemini-1",
            "name": "get_order",
            "arguments": {"order_id": "ORD-1"},
        },
    )
    provider = FakeProvider(
        [
            ProviderResponse(
                text="",
                tool_calls=(ProviderToolCall("call-gemini-1", "get_order", {"order_id": "ORD-1"}),),
                provider_steps=provider_steps,
            ),
            ProviderResponse(
                text='{"order_id":"ORD-1","status":"SHIPPED"}',
                finish_reason="completed",
            ),
        ]
    )
    trace = asyncio.run(
        ModelAgentAdapter(provider, ToolRegistry([_get_order_tool()])).run(_case(), _context())
    )
    assert trace.success is True
    assistant_message = provider.seen_messages[1][1]
    assert assistant_message.role == "assistant"
    assert assistant_message.provider_steps == provider_steps


def test_model_adapter_does_not_mark_failed_provider_status_as_success() -> None:
    provider = FakeProvider(
        [ProviderResponse(text="The request failed.", finish_reason="failed")]
    )
    trace = asyncio.run(
        ModelAgentAdapter(provider, ToolRegistry([_get_order_tool()])).run(_case(), _context())
    )
    assert trace.success is False
    assert trace.error == "model stopped before a final answer (failed)"
