"""Offline contract tests for provider-specific model API clients."""

from __future__ import annotations

from typing import Any

from plugpull.evals.providers import (
    AnthropicMessagesProvider,
    GeminiInteractionsProvider,
    OpenAIResponsesProvider,
    ProviderToolDefinition,
)
from plugpull.evals.providers.types import ConversationMessage, ProviderToolCall


class FakeTransport:
    def __init__(self, response: dict[str, Any]) -> None:
        self.response = response
        self.url = ""
        self.headers: dict[str, str] = {}
        self.payload: dict[str, Any] = {}
        self.provider = ""
        self.secret = ""

    def post(
        self,
        url: str,
        *,
        headers: dict[str, str],
        payload: dict[str, Any],
        provider: str,
        secret: str,
    ) -> dict[str, Any]:
        self.url = url
        self.headers = headers
        self.payload = payload
        self.provider = provider
        self.secret = secret
        return self.response


def _tool() -> ProviderToolDefinition:
    return ProviderToolDefinition(
        name="get_order",
        description="Look up an order.",
        parameters={
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
            "additionalProperties": False,
        },
    )


def test_openai_responses_parses_function_call_and_usage() -> None:
    transport = FakeTransport(
        {
            "id": "resp_1",
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "call_id": "call_1",
                    "name": "get_order",
                    "arguments": '{"order_id":"ORD-1"}',
                }
            ],
            "usage": {"input_tokens": 21, "output_tokens": 5},
        }
    )
    provider = OpenAIResponsesProvider("test-model", api_key="secret", transport=transport)
    response = provider.complete(
        (ConversationMessage("user", "Look up order ORD-1"),),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert response.tool_calls == (
        ProviderToolCall("call_1", "get_order", {"order_id": "ORD-1"}),
    )
    assert response.total_tokens == 26
    assert transport.url.endswith("/v1/responses")
    assert transport.payload["tools"][0]["name"] == "get_order"
    assert transport.payload["input"][0]["role"] == "user"
    assert transport.payload["store"] is False
    assert transport.payload["parallel_tool_calls"] is False


def test_openai_serializes_tool_results_using_call_id() -> None:
    transport = FakeTransport({"status": "completed", "output": [], "usage": {}})
    provider = OpenAIResponsesProvider("test-model", api_key="secret", transport=transport)
    provider.complete(
        (
            ConversationMessage("user", "Run tool"),
            ConversationMessage(
                "assistant",
                tool_calls=(ProviderToolCall("call-9", "get_order", {"order_id": "ORD-9"}),),
            ),
            ConversationMessage(
                "tool",
                '{"status":"SHIPPED"}',
                tool_call_id="call-9",
                tool_name="get_order",
            ),
        ),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert transport.payload["input"][-1] == {
        "type": "function_call_output",
        "call_id": "call-9",
        "output": '{"status":"SHIPPED"}',
    }


def test_anthropic_parses_tool_use_blocks_and_maps_tool_results() -> None:
    transport = FakeTransport(
        {
            "id": "msg_1",
            "stop_reason": "tool_use",
            "content": [
                {"type": "text", "text": "Checking."},
                {
                    "type": "tool_use",
                    "id": "tu_1",
                    "name": "get_order",
                    "input": {"order_id": "O-1"},
                },
            ],
            "usage": {"input_tokens": 30, "output_tokens": 12},
        }
    )
    provider = AnthropicMessagesProvider(
        "claude-test", api_key="secret", api_version="2026-10-21", transport=transport
    )
    response = provider.complete(
        (ConversationMessage("user", "Look up O-1"),),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert response.text == "Checking."
    assert response.tool_calls[0].name == "get_order"
    assert response.input_tokens == 30
    assert transport.headers["anthropic-version"] == "2026-10-21"
    assert transport.payload["tools"][0]["input_schema"]["type"] == "object"

    second_transport = FakeTransport({"content": [], "usage": {}})
    provider2 = AnthropicMessagesProvider(
        "claude-test", api_key="secret", transport=second_transport
    )
    provider2.complete(
        (
            ConversationMessage("assistant", tool_calls=(response.tool_calls[0],)),
            ConversationMessage(
                "tool", '{"status":"SHIPPED"}',
                tool_call_id="tu_1", tool_name="get_order"
            ),
        ),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert second_transport.payload["messages"][-1]["role"] == "user"
    assert second_transport.payload["messages"][-1]["content"][0]["type"] == "tool_result"


def test_gemini_interactions_parses_function_call_and_usage() -> None:
    thought_step = {"type": "thought", "content": "Checking order state."}
    function_step = {
        "type": "function_call",
        "id": "fc_1",
        "name": "get_order",
        "arguments": {"order_id": "O-2"},
    }
    transport = FakeTransport(
        {
            "id": "gem_1",
            "status": "requires_action",
            "steps": [thought_step, function_step],
            "usage": {"total_input_tokens": 25, "total_output_tokens": 7},
        }
    )
    provider = GeminiInteractionsProvider("gemini-test", api_key="secret", transport=transport)
    response = provider.complete(
        (ConversationMessage("user", "Look up O-2"),),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert response.tool_calls == (
        ProviderToolCall("fc_1", "get_order", {"order_id": "O-2"}),
    )
    assert response.total_tokens == 32
    assert transport.url == "https://generativelanguage.googleapis.com/v1beta/interactions"
    assert transport.headers["x-goog-api-key"] == "secret"
    assert "secret" not in transport.url
    assert transport.payload["store"] is False
    assert transport.payload["tools"][0]["name"] == "get_order"
    assert response.provider_steps == (thought_step, function_step)


def test_gemini_interactions_replays_exact_model_steps_and_tool_result() -> None:
    thought_step = {
        "type": "thought",
        "content": "Planning the next tool call.",
        "signature": "opaque-provider-signature",
    }
    function_step = {
        "type": "function_call",
        "id": "g-1",
        "name": "get_order",
        "arguments": {"order_id": "O-1"},
    }
    transport = FakeTransport(
        {
            "id": "gem_2",
            "status": "completed",
            "steps": [
                {
                    "type": "model_output",
                    "content": [{"type": "text", "text": "Order found."}],
                }
            ],
            "output_text": "Order found.",
            "usage": {"total_input_tokens": 20, "total_output_tokens": 4},
        }
    )
    provider = GeminiInteractionsProvider("gemini-test", api_key="secret", transport=transport)
    provider.complete(
        (
            ConversationMessage("user", "Look up O-1"),
            ConversationMessage(
                "assistant",
                provider_steps=(thought_step, function_step),
            ),
            ConversationMessage(
                "tool",
                '{"status":"SHIPPED"}',
                tool_call_id="g-1",
                tool_name="get_order",
            ),
        ),
        (_tool(),),
        instructions="Use tools.",
        max_output_tokens=100,
    )
    assert transport.payload["input"] == [
        {"type": "user_input", "content": "Look up O-1"},
        thought_step,
        function_step,
        {
            "type": "function_result",
            "name": "get_order",
            "call_id": "g-1",
            "result": [{"type": "text", "text": '{"status":"SHIPPED"}'}],
        },
    ]
    assert transport.payload["system_instruction"] == "Use tools."
    assert transport.payload["generation_config"]["max_output_tokens"] == 100


def test_gemini_interactions_extracts_final_text_without_output_text_field() -> None:
    transport = FakeTransport(
        {
            "status": "completed",
            "steps": [
                {
                    "type": "model_output",
                    "content": [{"type": "text", "text": "Final answer."}],
                }
            ],
            "usage": {},
        }
    )
    provider = GeminiInteractionsProvider("gemini-test", api_key="secret", transport=transport)
    response = provider.complete(
        (ConversationMessage("user", "Say hello"),),
        (),
        instructions="Be concise.",
        max_output_tokens=100,
    )
    assert response.text == "Final answer."
    assert response.finish_reason == "completed"


