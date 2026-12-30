"""OpenAI Responses API function-calling client."""

from __future__ import annotations

import json
import os
from typing import Any

from plugpull.evals.providers.http import UrllibJsonTransport
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)


class OpenAIResponsesProvider:
    """OpenAI Responses API provider using first-party function-call items."""

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.openai.com/v1/responses",
        timeout_seconds: float = 60.0,
        transport: UrllibJsonTransport | None = None,
    ) -> None:
        self._model = _required(model, "model")
        self._api_key = _required(api_key or os.getenv("OPENAI_API_KEY"), "OPENAI_API_KEY")
        self._base_url = _required(base_url, "base_url").rstrip("/")
        self._transport = transport or UrllibJsonTransport(timeout_seconds)

    @property
    def name(self) -> str:
        return "openai-responses"

    @property
    def model(self) -> str:
        return self._model

    def complete(
        self,
        messages: tuple[ConversationMessage, ...],
        tools: tuple[ProviderToolDefinition, ...],
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse:
        input_items: list[dict[str, Any]] = []
        for message in messages:
            if message.role in {"user", "assistant"}:
                if message.content:
                    input_items.append({"role": message.role, "content": message.content})
                for call in message.tool_calls:
                    input_items.append(
                        {
                            "type": "function_call",
                            "call_id": call.call_id,
                            "name": call.name,
                            "arguments": json.dumps(call.arguments, separators=(",", ":")),
                        }
                    )
            elif message.role == "tool":
                input_items.append(
                    {
                        "type": "function_call_output",
                        "call_id": message.tool_call_id,
                        "output": message.content,
                    }
                )

        payload: dict[str, Any] = {
            "model": self._model,
            "instructions": instructions,
            "input": input_items,
            "max_output_tokens": max_output_tokens,
            "store": False,
            "parallel_tool_calls": False,
        }
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                    "strict": False,
                }
                for tool in tools
            ]
            payload["tool_choice"] = "auto"
        value = self._transport.post(
            self._base_url,
            headers={
                "Authorization": f"Bearer {self._api_key}",
                "Content-Type": "application/json",
            },
            payload=payload,
            provider=self.name,
            secret=self._api_key,
        )
        text_parts: list[str] = []
        calls: list[ProviderToolCall] = []
        refusal = False
        output = value.get("output", [])
        if not isinstance(output, list):
            raise ValueError("OpenAI Responses response is missing output items")
        for index, item in enumerate(output):
            if not isinstance(item, dict):
                continue
            item_type = item.get("type")
            if item_type == "function_call":
                arguments_raw = item.get("arguments", "{}")
                arguments = _parse_object(arguments_raw, "OpenAI function arguments")
                calls.append(
                    ProviderToolCall(
                        call_id=str(item.get("call_id") or item.get("id") or f"openai-{index}"),
                        name=str(item.get("name", "")),
                        arguments=arguments,
                    )
                )
            elif item_type == "message":
                content = item.get("content", [])
                if isinstance(content, list):
                    for part in content:
                        if isinstance(part, dict):
                            if part.get("type") == "output_text" and isinstance(
                                part.get("text"), str
                            ):
                                text_parts.append(part["text"])
                            if part.get("type") == "refusal":
                                refusal = True
                                if isinstance(part.get("refusal"), str):
                                    text_parts.append(part["refusal"])
        usage = value.get("usage", {})
        usage = usage if isinstance(usage, dict) else {}
        incomplete = value.get("incomplete_details")
        incomplete = incomplete if isinstance(incomplete, dict) else {}
        finish_reason = value.get("status") or incomplete.get("reason")
        return ProviderResponse(
            text="\n".join(text_parts),
            tool_calls=tuple(calls),
            input_tokens=_optional_int(usage.get("input_tokens")),
            output_tokens=_optional_int(usage.get("output_tokens")),
            finish_reason=str(finish_reason) if finish_reason else None,
            refusal=refusal,
            request_id=str(value.get("id")) if value.get("id") else None,
            raw_response=value,
        )


def _required(value: str | None, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be configured")
    return value.strip()


def _parse_object(value: Any, name: str) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{name} must contain valid JSON") from exc
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{name} must be a JSON object")
    return value


def _optional_int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None
