"""Typed contracts for the independent effect oracle."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class IdempotencyMode(StrEnum):
    HONOR = "honor"
    IGNORE = "ignore"
    HONOR_WITH_TTL = "honor_with_ttl"
    HONOR_BUT_HASH_CONFLICT = "honor_but_hash_conflict"


class LookupMode(StrEnum):
    STRONG = "strong"
    EVENTUAL = "eventual"
    ABSENT = "absent"


class FaultMode(StrEnum):
    NONE = "none"
    DROP_REQUEST = "drop_request"
    DROP_RESPONSE_AFTER_COMMIT = "drop_response_after_commit"
    DELAY_COMMIT = "delay_commit"
    DUPLICATE_DELIVERY = "duplicate_delivery"
    FIVE_XX_AFTER_COMMIT = "5xx_after_commit"
    SLOW = "slow"
    KILL_CLIENT_AFTER_COMMIT = "kill_client_after_commit"
    PARTIAL = "partial"


@dataclass(frozen=True, slots=True)
class OracleConfig:
    idempotency_mode: IdempotencyMode = IdempotencyMode.HONOR
    idempotency_ttl_seconds: float = 86_400.0
    lookup_mode: LookupMode = LookupMode.STRONG
    lookup_lag_seconds: float = 0.0
    default_fault: FaultMode = FaultMode.NONE
    default_delay_seconds: float = 0.0

    def __post_init__(self) -> None:
        numeric_values = {
            "idempotency_ttl_seconds": self.idempotency_ttl_seconds,
            "lookup_lag_seconds": self.lookup_lag_seconds,
            "default_delay_seconds": self.default_delay_seconds,
        }
        for field_name, value in numeric_values.items():
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{field_name} must be finite and non-negative")
        if self.default_delay_seconds > 300:
            raise ValueError("default_delay_seconds must not exceed 300 seconds")

    def to_dict(self) -> dict[str, str | float]:
        return {
            "idempotency_mode": self.idempotency_mode.value,
            "idempotency_ttl_seconds": self.idempotency_ttl_seconds,
            "lookup_mode": self.lookup_mode.value,
            "lookup_lag_seconds": self.lookup_lag_seconds,
            "default_fault": self.default_fault.value,
            "default_delay_seconds": self.default_delay_seconds,
        }


@dataclass(frozen=True, slots=True)
class OracleReply:
    status_code: int
    body: dict[str, Any]
    headers: dict[str, str]
