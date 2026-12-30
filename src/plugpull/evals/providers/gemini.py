"""Google Gemini Interactions API function-calling client."""

from __future__ import annotations

import os
from typing import Any

from plugpull.evals.providers.http import UrllibJsonTransport
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)


class GeminiInteractionsProvider:
    """Gemini Interactions API client using stateless, replayable history.

    Stateless mode is deliberate: each request includes the original user input,
    every model-generated step (including hidden/thought steps), and each tool
    result exactly as returned/created. This prevents provider-side session state
    from leaking between concurrent evaluation cases.
    """

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str = "https://generativelanguage.googleapis.com/v1beta/interactions",
        timeout_seconds: float = 60.0,
        transport: UrllibJsonTransport | None = None,
    ) -> None:
        self._model = _required(model, "model")
        self._api_key = _required(
            api_key or os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY"),
            "GEMINI_API_KEY or GOOGLE_API_KEY",
        )
        self._base_url = _required(base_url, "base_url").rstrip("/")
        self._transport = transport or UrllibJsonTransport(timeout_seconds)

    @property
    def name(self) -> str:
        return "gemini-interactions"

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
        input_steps: list[dict[str, Any]] = []
        for message in messages:
            if message.role == "user":
                input_steps.append({"type": "user_input", "content": message.content})
            elif message.role == "assistant":
                if message.provider_steps:
                    # Google requires exact preservation of all generated steps.
                    input_steps.extend(dict(step) for step in message.provider_steps)
                elif message.content:
                    input_steps.append(
                        {
                            "type": "model_output",
                            "content": [{"type": "text", "text": message.content}],
                        }
                    )
            elif message.role == "tool":
                input_steps.append(
                    {
                        "type": "function_result",
                        "name": message.tool_name,
                        "call_id": message.tool_call_id,
                        "result": [{"type": "text", "text": message.content}],
                    }
                )

        payload: dict[str, Any] = {
            "model": self._model,
            "store": False,
            "system_instruction": instructions,
            "input": input_steps,
            "generation_config": {"max_output_tokens": max_output_tokens},
        }
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                }
                for tool in tools
            ]

        value = self._transport.post(
            self._base_url,
            headers={"x-goog-api-key": self._api_key, "Content-Type": "application/json"},
            payload=payload,
            provider=self.name,
            secret=self._api_key,
        )
        raw_steps = value.get("steps", [])
        if not isinstance(raw_steps, list):
            raise ValueError("Gemini Interactions response is missing steps")

        text_parts: list[str] = []
        calls: list[ProviderToolCall] = []
        for index, step in enumerate(raw_steps):
            if not isinstance(step, dict):
                continue
            if step.get("type") == "function_call":
                arguments = step.get("arguments", {})
                if not isinstance(arguments, dict):
                    raise ValueError("Gemini function arguments must be a JSON object")
                calls.append(
                    ProviderToolCall(
                        call_id=str(step.get("id") or f"gemini-{index}"),
                        name=str(step.get("name", "")),
                        arguments=arguments,
                    )
                )
            elif step.get("type") in {"model_output", "text"}:
                text_parts.extend(_step_text(step.get("content")))

        output_text = value.get("output_text")
        text = output_text if isinstance(output_text, str) else "\n".join(text_parts)
        usage = value.get("usage", {})
        usage = usage if isinstance(usage, dict) else {}
        status = value.get("status")
        finish_reason = str(status) if isinstance(status, str) else None
        return ProviderResponse(
            text=text,
            tool_calls=tuple(calls),
            input_tokens=_first_int(
                usage.get("total_input_tokens"), usage.get("input_tokens")
            ),
            output_tokens=_first_int(
                usage.get("total_output_tokens"), usage.get("output_tokens")
            ),
            finish_reason=finish_reason,
            refusal=bool(value.get("is_refusal", False)),
            request_id=str(value.get("id")) if value.get("id") else None,
            raw_response=value,
            provider_steps=tuple(step for step in raw_steps if isinstance(step, dict)),
        )


def _required(value: str | None, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be configured")
    return value.strip()


def _first_int(*values: Any) -> int | None:
    for value in values:
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
    return None


def _step_text(content: Any) -> list[str]:
    if isinstance(content, str):
        return [content]
    if not isinstance(content, list):
        return []
    return [
        part["text"]
        for part in content
        if isinstance(part, dict) and isinstance(part.get("text"), str)
    ]
