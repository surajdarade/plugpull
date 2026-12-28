"""Oracle HTTP callbacks shared by the real-agent reliability workers."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.types import JSONValue
from plugpull.integrations.tool import ToolExecutionContext

CRASH_EXIT_CODE = 86


class AgentProviderError(RuntimeError):
    """Provider HTTP request failed or returned an invalid response."""


def build_oracle_callbacks(
    oracle_url: str,
    *,
    timeout_seconds: float,
    framework: str,
    seed: int,
    crash_after_commit: bool = False,
) -> tuple[
    Callable[[Mapping[str, JSONValue], ToolExecutionContext], JSONValue],
    Callable[[ToolExecutionContext], Mapping[str, JSONValue]],
]:
    """Build provider execution and strong-lookup callbacks for the test Oracle.

    The crash hook calls ``os._exit`` only after the Oracle has returned a
    successful, committed provider result and before ManagedTool can persist
    its local completion transition.
    """

    base = oracle_url.rstrip("/")

    def provider_call(
        arguments: Mapping[str, JSONValue],
        context: ToolExecutionContext,
    ) -> JSONValue:
        payload: dict[str, Any] = {
            "logical_id": context.logical_id,
            "order_id": arguments["order_id"],
            "amount": arguments["amount"],
            "currency": "USD",
            "reason": "PlugPull real-agent reliability benchmark",
        }
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        request = Request(
            f"{base}/refunds",
            data=body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": context.idempotency_key,
                "X-PP-Agent-Framework": framework,
                "X-PP-Seed": str(seed),
            },
            method="POST",
        )
        try:
            response = urlopen(request, timeout=timeout_seconds)
        except (HTTPError, URLError, OSError) as exc:
            raise AgentProviderError(
                f"Oracle provider request failed: {type(exc).__name__}"
            ) from exc

        with response:
            status = int(response.status)
            raw = response.read()

        if not 200 <= status < 300:
            raise AgentProviderError(f"Oracle returned HTTP {status}")
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise AgentProviderError("Oracle returned an invalid JSON response") from exc
        if not isinstance(decoded, dict) or not isinstance(decoded.get("result"), dict):
            raise AgentProviderError("Oracle returned an invalid provider result")

        if crash_after_commit:
            os.write(2, b"PLUGPULL_AGENT_BENCHMARK: provider committed; terminating worker\n")
            os._exit(CRASH_EXIT_CODE)

        return cast(JSONValue, decoded["result"])

    def provider_lookup(context: ToolExecutionContext) -> Mapping[str, JSONValue]:
        query = urlencode({"logical_id": context.logical_id})
        request = Request(f"{base}/lookup?{query}", method="GET")
        try:
            with urlopen(request, timeout=timeout_seconds) as response:
                raw = response.read()
                status = int(response.status)
        except (HTTPError, URLError, OSError) as exc:
            raise AgentProviderError(
                f"Oracle lookup failed: {type(exc).__name__}"
            ) from exc
        if status != 200:
            raise AgentProviderError(f"Oracle lookup returned HTTP {status}")
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise AgentProviderError("Oracle lookup returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise AgentProviderError("Oracle lookup returned a non-object response")
        return cast(Mapping[str, JSONValue], decoded)

    return provider_call, provider_lookup
