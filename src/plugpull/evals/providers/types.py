"""Normalized provider-neutral messages and tool-calling response values."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, cast

from plugpull.core.types import JSONValue


def _json_object(value: Any, name: str) -> dict[str, JSONValue]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{name} must be a JSON object")
    try:
        return cast(dict[str, JSONValue], json.loads(json.dumps(value, allow_nan=False)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must contain JSON-compatible values") from exc


@dataclass(frozen=True, slots=True)
class ProviderToolDefinition:
    """JSON-Schema tool definition sent to a model provider."""

    name: str
    description: str
    parameters: dict[str, JSONValue]

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("tool name must be non-empty")
        if not self.description or not self.description.strip():
            raise ValueError("tool description must be non-empty")
        object.__setattr__(self, "parameters", _json_object(self.parameters, "parameters"))
        if self.parameters.get("type") != "object":
            raise ValueError("tool parameters must use a JSON Schema object")


@dataclass(frozen=True, slots=True)
class ProviderToolCall:
    """A normalized function call emitted by a model."""

    call_id: str
    name: str
    arguments: dict[str, JSONValue]

    def __post_init__(self) -> None:
        if not self.call_id or not self.call_id.strip():
            raise ValueError("call_id must be non-empty")
        if not self.name or not self.name.strip():
            raise ValueError("tool call name must be non-empty")
        object.__setattr__(self, "arguments", _json_object(self.arguments, "arguments"))


@dataclass(frozen=True, slots=True)
class ConversationMessage:
    """Provider-independent conversation turn, including tool hand-offs."""

    role: str
    content: str = ""
    tool_calls: tuple[ProviderToolCall, ...] = ()
    tool_call_id: str | None = None
    tool_name: str | None = None
    provider_steps: tuple[dict[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if self.role not in {"user", "assistant", "tool"}:
            raise ValueError("conversation role must be user, assistant, or tool")
        if not isinstance(self.content, str):
            raise ValueError("message content must be a string")
        calls = tuple(self.tool_calls)
        if not all(isinstance(call, ProviderToolCall) for call in calls):
            raise TypeError("tool_calls must contain ProviderToolCall values")
        object.__setattr__(self, "tool_calls", calls)
        steps = tuple(_json_object(step, "provider step") for step in self.provider_steps)
        object.__setattr__(self, "provider_steps", steps)
        if steps and self.role != "assistant":
            raise ValueError("provider_steps may only be attached to assistant messages")
        if self.role == "tool" and (not self.tool_call_id or not self.tool_name):
            raise ValueError("tool messages require tool_call_id and tool_name")
        if self.role != "assistant" and calls:
            raise ValueError("only assistant messages may contain tool calls")


@dataclass(frozen=True, slots=True)
class ProviderResponse:
    """Normalized result from one provider API round trip."""

    text: str
    tool_calls: tuple[ProviderToolCall, ...] = ()
    input_tokens: int | None = None
    output_tokens: int | None = None
    finish_reason: str | None = None
    refusal: bool = False
    request_id: str | None = None
    raw_response: dict[str, Any] = field(default_factory=dict, repr=False)
    provider_steps: tuple[dict[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.text, str):
            raise ValueError("response text must be a string")
        for name in ("input_tokens", "output_tokens"):
            value = getattr(self, name)
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ValueError(f"{name} must be a non-negative integer or None")
        if not isinstance(self.refusal, bool):
            raise ValueError("refusal must be a boolean")
        calls = tuple(self.tool_calls)
        if not all(isinstance(call, ProviderToolCall) for call in calls):
            raise TypeError("tool_calls must contain ProviderToolCall values")
        object.__setattr__(self, "tool_calls", calls)
        steps = tuple(_json_object(step, "provider step") for step in self.provider_steps)
        object.__setattr__(self, "provider_steps", steps)

    @property
    def total_tokens(self) -> int | None:
        if self.input_tokens is None or self.output_tokens is None:
            return None
        return self.input_tokens + self.output_tokens
