"""Privacy-conscious JSONL recording and deterministic replay for model responses.

Cassettes persist normalized provider responses and a SHA-256 fingerprint of each
request. Raw prompts, provider request payloads, credentials, and provider
raw-response objects are deliberately not written to disk. Generated tool-call
arguments and provider steps are model outputs and are stored for faithful replay.
"""

from __future__ import annotations

import hashlib
import json
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from plugpull.evals.providers.protocol import ModelProvider
from plugpull.evals.providers.types import (
    ConversationMessage,
    ProviderResponse,
    ProviderToolCall,
    ProviderToolDefinition,
)

_CASSETTE_SCHEMA_VERSION = "1.0"


class CassetteError(RuntimeError):
    """Base error for malformed, mismatched, or incomplete model cassettes."""


class CassetteMismatchError(CassetteError):
    """Raised when a replay request differs from the recorded request."""


class RecordingModelProvider:
    """Record normalized responses from a live provider into a new JSONL file."""

    def __init__(
        self,
        provider: ModelProvider,
        cassette_path: str | Path,
        *,
        run_id: str | None = None,
    ) -> None:
        if run_id is not None and (not isinstance(run_id, str) or not run_id.strip()):
            raise ValueError("run_id must be a non-empty string when provided")
        self._provider = provider
        self.run_id = run_id
        self._path = Path(cassette_path)
        self._lock = threading.Lock()
        self._count = 0
        self._path.parent.mkdir(parents=True, exist_ok=True)
        header = {
            "type": "plugpull_model_cassette",
            "schema_version": _CASSETTE_SCHEMA_VERSION,
            "provider": provider.name,
            "model": provider.model,
            "run_id": run_id,
            "created_at": datetime.now(UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
        }
        try:
            with self._path.open("x", encoding="utf-8", newline="\n") as stream:
                stream.write(_json_line(header))
                stream.flush()
        except FileExistsError as exc:
            raise FileExistsError(f"refusing to overwrite model cassette: {self._path}") from exc

    @property
    def name(self) -> str:
        return self._provider.name

    @property
    def model(self) -> str:
        return self._provider.model

    @property
    def recorded_responses(self) -> int:
        return self._count

    def complete(
        self,
        messages: tuple[ConversationMessage, ...],
        tools: tuple[ProviderToolDefinition, ...],
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse:
        response = self._provider.complete(
            messages,
            tools,
            instructions=instructions,
            max_output_tokens=max_output_tokens,
        )
        entry = {
            "type": "response",
            "request_sha256": _request_fingerprint(
                self.name, self.model, messages, tools, instructions, max_output_tokens
            ),
            "response": _serialize_response(response),
        }
        with self._lock:
            with self._path.open("a", encoding="utf-8", newline="\n") as stream:
                stream.write(_json_line(entry))
                stream.flush()
            self._count += 1
        return response


class ReplayModelProvider:
    """Replay a cassette without constructing a live provider or requiring API keys."""

    def __init__(
        self,
        cassette_path: str | Path,
        *,
        expected_provider: str | None = None,
        expected_model: str | None = None,
    ) -> None:
        self._path = Path(cassette_path)
        try:
            lines = [line for line in self._path.read_text(encoding="utf-8").splitlines() if line]
        except OSError as exc:
            raise CassetteError(f"could not read model cassette {self._path}: {exc}") from exc
        if not lines:
            raise CassetteError("model cassette is empty")
        header = _parse_json_line(lines[0], line_number=1)
        if (
            header.get("type") != "plugpull_model_cassette"
            or header.get("schema_version") != _CASSETTE_SCHEMA_VERSION
        ):
            raise CassetteError("unsupported model cassette header or schema version")
        provider = header.get("provider")
        model = header.get("model")
        if not isinstance(provider, str) or not provider:
            raise CassetteError("cassette provider identity is missing")
        if not isinstance(model, str) or not model:
            raise CassetteError("cassette model identity is missing")
        if expected_provider is not None and provider != expected_provider:
            raise CassetteMismatchError(
                f"cassette provider mismatch: expected {expected_provider!r}, got {provider!r}"
            )
        if expected_model is not None and model != expected_model:
            raise CassetteMismatchError(
                f"cassette model mismatch: expected {expected_model!r}, got {model!r}"
            )
        self._name = provider
        self._model = model
        run_id = header.get("run_id")
        if run_id is not None and (not isinstance(run_id, str) or not run_id.strip()):
            raise CassetteError("cassette run_id must be a non-empty string when provided")
        self.run_id = run_id
        self._entries = tuple(
            _validate_entry(_parse_json_line(line, line_number=index + 2))
            for index, line in enumerate(lines[1:])
        )
        self._index = 0
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def model(self) -> str:
        return self._model

    @property
    def consumed_responses(self) -> int:
        return self._index

    @property
    def remaining_responses(self) -> int:
        return len(self._entries) - self._index

    def complete(
        self,
        messages: tuple[ConversationMessage, ...],
        tools: tuple[ProviderToolDefinition, ...],
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse:
        fingerprint = _request_fingerprint(
            self.name, self.model, messages, tools, instructions, max_output_tokens
        )
        with self._lock:
            if self._index >= len(self._entries):
                raise CassetteError("model cassette exhausted before evaluation completed")
            entry = self._entries[self._index]
            if entry["request_sha256"] != fingerprint:
                raise CassetteMismatchError(
                    f"model cassette request mismatch at response {self._index + 1}; "
                    "provider/model, messages, tools, instructions, or token limit changed"
                )
            self._index += 1
            return _deserialize_response(entry["response"])

    def assert_consumed(self) -> None:
        """Fail when the evaluation did not consume every recorded provider response."""

        if self.remaining_responses:
            raise CassetteError(f"model cassette has {self.remaining_responses} unused response(s)")


def _request_fingerprint(
    provider: str,
    model: str,
    messages: tuple[ConversationMessage, ...],
    tools: tuple[ProviderToolDefinition, ...],
    instructions: str,
    max_output_tokens: int,
) -> str:
    payload = {
        "provider": provider,
        "model": model,
        "messages": [_serialize_message(message) for message in messages],
        "tools": [
            {"name": tool.name, "description": tool.description, "parameters": tool.parameters}
            for tool in tools
        ],
        "instructions": instructions,
        "max_output_tokens": max_output_tokens,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _serialize_message(message: ConversationMessage) -> dict[str, Any]:
    return {
        "role": message.role,
        "content": message.content,
        "tool_calls": [
            {"call_id": call.call_id, "name": call.name, "arguments": call.arguments}
            for call in message.tool_calls
        ],
        "tool_call_id": message.tool_call_id,
        "tool_name": message.tool_name,
        "provider_steps": list(message.provider_steps),
    }


def _serialize_response(response: ProviderResponse) -> dict[str, Any]:
    return {
        "text": response.text,
        "tool_calls": [
            {"call_id": call.call_id, "name": call.name, "arguments": call.arguments}
            for call in response.tool_calls
        ],
        "input_tokens": response.input_tokens,
        "output_tokens": response.output_tokens,
        "finish_reason": response.finish_reason,
        "refusal": response.refusal,
        "request_id": response.request_id,
        "provider_steps": list(response.provider_steps),
    }


def _deserialize_response(value: dict[str, Any]) -> ProviderResponse:
    try:
        calls = tuple(
            ProviderToolCall(
                call_id=item["call_id"], name=item["name"], arguments=item["arguments"]
            )
            for item in value["tool_calls"]
        )
        steps = value.get("provider_steps", [])
        if not isinstance(steps, list):
            raise ValueError("provider_steps must be an array")
        return ProviderResponse(
            text=value["text"],
            tool_calls=calls,
            input_tokens=value.get("input_tokens"),
            output_tokens=value.get("output_tokens"),
            finish_reason=value.get("finish_reason"),
            refusal=value.get("refusal", False),
            request_id=value.get("request_id"),
            provider_steps=tuple(steps),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise CassetteError(f"invalid normalized provider response in cassette: {exc}") from exc


def _validate_entry(value: dict[str, Any]) -> dict[str, Any]:
    if value.get("type") != "response":
        raise CassetteError("cassette contains an unknown entry type")
    fingerprint = value.get("request_sha256")
    response = value.get("response")
    if (
        not isinstance(fingerprint, str)
        or len(fingerprint) != 64
        or any(character not in "0123456789abcdef" for character in fingerprint)
    ):
        raise CassetteError("cassette entry has an invalid request fingerprint")
    if not isinstance(response, dict):
        raise CassetteError("cassette entry response must be an object")
    # Validate the normalized response before the entry is used.
    _deserialize_response(response)
    return {"request_sha256": fingerprint, "response": response}


def _parse_json_line(line: str, *, line_number: int) -> dict[str, Any]:
    try:
        value = json.loads(line)
    except json.JSONDecodeError as exc:
        raise CassetteError(f"invalid JSON on cassette line {line_number}: {exc.msg}") from exc
    if not isinstance(value, dict):
        raise CassetteError(f"cassette line {line_number} must be a JSON object")
    return value


def _json_line(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
