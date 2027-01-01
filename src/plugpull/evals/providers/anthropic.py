"""Anthropic Messages API tool-use client."""

from __future__ import annotations

import os
import uuid
from typing import Any

from plugpull.evals.providers.http import UrllibJsonTransport
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)


class AnthropicMessagesProvider:
    """Anthropic Messages API provider with client-executed tool-use turns."""

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.anthropic.com/v1/messages",
        api_version: str = "2026-10-21",
        timeout_seconds: float = 60.0,
        transport: UrllibJsonTransport | None = None,
    ) -> None:
        self._model = _required(model, "model")
        self._api_key = _required(api_key or os.getenv("ANTHROPIC_API_KEY"), "ANTHROPIC_API_KEY")
        self._base_url = _required(base_url, "base_url").rstrip("/")
        self._api_version = _required(api_version, "api_version")
        self._transport = transport or UrllibJsonTransport(timeout_seconds)

    @property
    def name(self) -> str:
        return "anthropic-messages"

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
        api_messages: list[dict[str, Any]] = []
        for message in messages:
            if message.role == "tool":
                block = {
                    "type": "tool_result",
                    "tool_use_id": message.tool_call_id,
                    "content": message.content,
                }
                if api_messages and api_messages[-1].get("role") == "user":
                    api_messages[-1]["content"].append(block)
                else:
                    api_messages.append({"role": "user", "content": [block]})
                continue
            if message.role == "user":
                api_messages.append({"role": "user", "content": message.content})
                continue
            blocks: list[dict[str, Any]] = []
            if message.content:
                blocks.append({"type": "text", "text": message.content})
            for call in message.tool_calls:
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": call.call_id,
                        "name": call.name,
                        "input": call.arguments,
                    }
                )
            api_messages.append({"role": "assistant", "content": blocks or ""})

        payload: dict[str, Any] = {
            "model": self._model,
            "system": instructions,
            "messages": api_messages,
            "max_tokens": max_output_tokens,
        }
        if tools:
            payload["tools"] = [
                {
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool.parameters,
                }
                for tool in tools
            ]
            payload["tool_choice"] = {"type": "auto"}
        value = self._transport.post(
            self._base_url,
            headers={
                "x-api-key": self._api_key,
                "anthropic-version": self._api_version,
                "content-type": "application/json",
            },
            payload=payload,
            provider=self.name,
            secret=self._api_key,
        )
        text_parts: list[str] = []
        calls: list[ProviderToolCall] = []
        for index, item in enumerate(value.get("content", [])):
            if not isinstance(item, dict):
                continue
            if item.get("type") == "text" and isinstance(item.get("text"), str):
                text_parts.append(item["text"])
            elif item.get("type") == "tool_use":
                arguments = item.get("input", {})
                if not isinstance(arguments, dict):
                    raise ValueError("Anthropic tool input must be a JSON object")
                calls.append(
                    ProviderToolCall(
                        call_id=str(item.get("id") or f"anthropic-{uuid.uuid4().hex}-{index}"),
                        name=str(item.get("name", "")),
                        arguments=arguments,
                    )
                )
        usage = value.get("usage", {})
        usage = usage if isinstance(usage, dict) else {}
        return ProviderResponse(
            text="\n".join(text_parts),
            tool_calls=tuple(calls),
            input_tokens=_optional_int(usage.get("input_tokens")),
            output_tokens=_optional_int(usage.get("output_tokens")),
            finish_reason=str(value.get("stop_reason")) if value.get("stop_reason") else None,
            refusal=value.get("stop_reason") == "refusal",
            request_id=str(value.get("id")) if value.get("id") else None,
            raw_response=value,
        )


def _required(value: str | None, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be configured")
    return value.strip()


def _optional_int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None
