"""Minimal JSON-over-HTTP transport with bounded, redacted provider errors."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class ProviderAPIError(RuntimeError):
    """A provider API request failed; credentials and raw response bodies are omitted."""

    def __init__(self, provider: str, status_code: int | None, message: str) -> None:
        self.provider = provider
        self.status_code = status_code
        self.message = message
        status = f" HTTP {status_code}" if status_code is not None else ""
        super().__init__(f"{provider} API request failed{status}: {message}")


@dataclass(frozen=True, slots=True)
class UrllibJsonTransport:
    """Standard-library transport; no provider SDK is required by PlugPull."""

    timeout_seconds: float = 60.0

    def __post_init__(self) -> None:
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")

    def post(
        self,
        url: str,
        *,
        headers: dict[str, str],
        payload: dict[str, Any],
        provider: str,
        secret: str,
    ) -> dict[str, Any]:
        body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        request = Request(url, data=body, headers=headers, method="POST")
        try:
            with urlopen(request, timeout=self.timeout_seconds) as response:
                decoded = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            message = self._error_message(exc.read())
            raise ProviderAPIError(provider, exc.code, self._redact(message, secret)) from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ProviderAPIError(
                provider,
                None,
                f"transport error ({type(exc).__name__}); automatic retries are disabled",
            ) from exc
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProviderAPIError(provider, None, "provider returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise ProviderAPIError(provider, None, "provider response must be a JSON object")
        return decoded

    @staticmethod
    def _error_message(raw: bytes) -> str:
        try:
            value = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return "request rejected; response body omitted"
        if not isinstance(value, dict):
            return "request rejected; response body omitted"
        error = value.get("error", value)
        if isinstance(error, dict):
            message = error.get("message") or error.get("detail") or error.get("code")
            if isinstance(message, str) and message.strip():
                return message[:300]
        return "request rejected; response body omitted"

    @staticmethod
    def _redact(message: str, secret: str) -> str:
        return message.replace(secret, "<redacted>") if secret else message
