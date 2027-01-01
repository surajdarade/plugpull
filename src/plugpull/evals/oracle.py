"""Independent Effect Oracle evidence collection for evaluation traces."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, replace
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.evals.models import AgentTrace


class OracleEvidenceError(RuntimeError):
    """Raised when independent Effect Oracle evidence cannot be verified."""


@dataclass(frozen=True, slots=True)
class OracleEffectObservation:
    """Aggregated request/effect counts read from independent Oracle truth."""

    logical_ids: tuple[str, ...]
    provider_requests: int
    provider_effects: int
    duplicate_effects: int

    def __post_init__(self) -> None:
        if not self.logical_ids or any(
            not isinstance(item, str) or not item.strip() for item in self.logical_ids
        ):
            raise ValueError("logical_ids must contain non-empty values")
        if len(self.logical_ids) != len(set(self.logical_ids)):
            raise ValueError("logical_ids must be unique")
        for name in ("provider_requests", "provider_effects", "duplicate_effects"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer")

    def apply(self, trace: AgentTrace) -> AgentTrace:
        """Return a trace carrying Oracle-derived side-effect counts and provenance."""

        if not isinstance(trace, AgentTrace):
            raise TypeError("trace must be an AgentTrace")
        return replace(
            trace,
            provider_requests=self.provider_requests,
            provider_effects=self.provider_effects,
            duplicate_effects=self.duplicate_effects,
            effect_truth_source="independent_oracle",
            effect_logical_ids=self.logical_ids,
        )


class EffectOracleClient:
    """Read per-logical-effect truth from PlugPull's independent Effect Oracle.

    The client uses only the Python standard library. Configure an admin token
    when the Oracle is started with ``PLUGPULL_ORACLE_ADMIN_TOKEN``.
    """

    def __init__(
        self,
        base_url: str,
        *,
        admin_token: str | None = None,
        timeout_seconds: float = 5.0,
    ) -> None:
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError("base_url must be a non-empty URL")
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must use http or https")
        if admin_token is not None and (
            not isinstance(admin_token, str) or not admin_token.strip()
        ):
            raise ValueError("admin_token must be non-empty when provided")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(float(timeout_seconds))
            or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be a finite positive number")
        self._base_url = base_url.rstrip("/")
        self._admin_token = admin_token
        self._timeout_seconds = float(timeout_seconds)

    def collect(self, logical_ids: tuple[str, ...] | list[str]) -> OracleEffectObservation:
        """Collect and cross-check Oracle request/effect rows for logical IDs."""

        if not isinstance(logical_ids, (tuple, list)):
            raise TypeError("logical_ids must be a list or tuple of strings")
        ids = tuple(logical_ids)
        if not ids:
            raise ValueError("at least one logical ID is required")
        if any(not isinstance(item, str) or not item.strip() for item in ids):
            raise ValueError("logical IDs must be non-empty strings")
        if len(ids) != len(set(ids)):
            raise ValueError("logical IDs must be unique")

        request_total = 0
        effect_total = 0
        duplicate_total = 0
        for logical_id in ids:
            truth = self._read_truth(logical_id)
            request_rows = truth.get("requests")
            effect_rows = truth.get("effects")
            logical_counts = truth.get("logical_effect_counts")
            if not isinstance(request_rows, list) or not isinstance(effect_rows, list):
                raise OracleEvidenceError("Oracle truth is missing request/effect arrays")
            if not isinstance(logical_counts, dict):
                raise OracleEvidenceError("Oracle truth is missing logical_effect_counts")
            if any(not isinstance(item, dict) for item in request_rows + effect_rows):
                raise OracleEvidenceError("Oracle truth contains malformed request/effect rows")
            request_summary = truth.get("request_count")
            effect_summary = truth.get("effect_instance_count")
            if (
                isinstance(request_summary, bool)
                or not isinstance(request_summary, int)
                or isinstance(effect_summary, bool)
                or not isinstance(effect_summary, int)
                or request_summary != len(request_rows)
                or effect_summary != len(effect_rows)
            ):
                raise OracleEvidenceError("Oracle summary counts do not match request/effect rows")

            matching_requests = [
                item for item in request_rows if item.get("logical_id") == logical_id
            ]
            matching_effects = [
                item for item in effect_rows if item.get("logical_id") == logical_id
            ]
            count = logical_counts.get(logical_id, 0)
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise OracleEvidenceError("Oracle logical effect count is invalid")
            if len(matching_requests) != len(request_rows):
                raise OracleEvidenceError(
                    "Oracle returned requests outside the requested logical ID"
                )
            if len(matching_effects) != len(effect_rows):
                raise OracleEvidenceError(
                    "Oracle returned effects outside the requested logical ID"
                )
            if count != len(matching_effects):
                raise OracleEvidenceError("Oracle effect count does not match its effect rows")

            request_total += len(matching_requests)
            effect_total += count
            duplicate_total += max(0, count - 1)

        return OracleEffectObservation(
            logical_ids=ids,
            provider_requests=request_total,
            provider_effects=effect_total,
            duplicate_effects=duplicate_total,
        )

    def reset(self) -> None:
        """Clear Oracle request/effect evidence while preserving configuration.

        This is destructive to all evidence in the Oracle database and should
        only be used when the Oracle is dedicated to the current evaluation.
        """
        request = Request(
            f"{self._base_url}/admin/reset",
            data=json.dumps({"preserve_config": True}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        if self._admin_token is not None:
            request.add_header("X-PP-Admin-Token", self._admin_token)

        try:
            with urlopen(request, timeout=self._timeout_seconds) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except (
            HTTPError,
            URLError,
            TimeoutError,
            OSError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            raise OracleEvidenceError(
                f"could not reset Effect Oracle: {type(exc).__name__}"
            ) from exc

        if not isinstance(payload, dict) or payload.get("status") != "reset":
            raise OracleEvidenceError("Effect Oracle returned an invalid reset response")
        if payload.get("preserved_config") is not True:
            raise OracleEvidenceError("Effect Oracle did not confirm configuration preservation")

    def _read_truth(self, logical_id: str) -> dict[str, Any]:
        query = urlencode({"logical_id": logical_id})
        request = Request(f"{self._base_url}/admin/truth?{query}", method="GET")
        if self._admin_token is not None:
            request.add_header("X-PP-Admin-Token", self._admin_token)
        try:
            with urlopen(request, timeout=self._timeout_seconds) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except (
            HTTPError,
            URLError,
            TimeoutError,
            OSError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            raise OracleEvidenceError(
                f"could not read independent Oracle truth for {logical_id!r}: {type(exc).__name__}"
            ) from exc
        if not isinstance(payload, dict):
            raise OracleEvidenceError("Oracle truth response must be a JSON object")
        return payload
