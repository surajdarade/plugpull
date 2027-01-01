"""Workload-aware, construction-time SQLite architecture selection.

The policy selects an architecture once when a storage instance is created.
It never migrates live transactions between connection/writer strategies.
SQLite's native WAL locks remain authoritative across processes.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal

ConnectionMode = Literal["thread_local"]
WriterCoordinationMode = Literal["sqlite_native", "dedicated_queue"]


@dataclass(frozen=True, slots=True)
class AdaptiveSQLiteDecision:
    """Immutable and auditable architecture decision for one storage instance."""

    policy_version: str
    expected_concurrency: int
    dedicated_queue_min_concurrency: int
    connection_mode: ConnectionMode
    writer_coordination: WriterCoordinationMode
    writer_queue_capacity: int
    writer_queue_admission_timeout_seconds: float
    strategy: str
    reason: str

    def to_dict(self) -> dict[str, str | int | float]:
        return {
            "policy_version": self.policy_version,
            "expected_concurrency": self.expected_concurrency,
            "dedicated_queue_min_concurrency": self.dedicated_queue_min_concurrency,
            "connection_mode": self.connection_mode,
            "writer_coordination": self.writer_coordination,
            "writer_queue_capacity": self.writer_queue_capacity,
            "writer_queue_admission_timeout_seconds": (self.writer_queue_admission_timeout_seconds),
            "strategy": self.strategy,
            "reason": self.reason,
        }


@dataclass(frozen=True, slots=True)
class AdaptiveSQLitePolicy:
    """Select a storage architecture from a declared concurrency hint.

    The policy is intentionally deterministic and evaluated once at storage
    construction. Benchmark v3 showed thread-local connections consistently
    reduced connection churn. The dedicated queue is selected at/above the
    measured high-contention threshold; native SQLite locking is retained below
    it to avoid serialization overhead for small workloads.
    """

    dedicated_queue_min_concurrency: int = 10
    queue_capacity_per_worker: int = 2
    minimum_queue_capacity: int = 16
    maximum_queue_capacity: int = 256
    queue_admission_timeout_seconds: float = 30.0
    policy_version: str = "adaptive-sqlite-v1"

    def __post_init__(self) -> None:
        for name, value, minimum in (
            ("dedicated_queue_min_concurrency", self.dedicated_queue_min_concurrency, 2),
            ("queue_capacity_per_worker", self.queue_capacity_per_worker, 1),
            ("minimum_queue_capacity", self.minimum_queue_capacity, 1),
            ("maximum_queue_capacity", self.maximum_queue_capacity, 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")
        if self.maximum_queue_capacity < self.minimum_queue_capacity:
            raise ValueError("maximum_queue_capacity must be >= minimum_queue_capacity")
        if (
            isinstance(self.queue_admission_timeout_seconds, bool)
            or not math.isfinite(self.queue_admission_timeout_seconds)
            or self.queue_admission_timeout_seconds <= 0
        ):
            raise ValueError("queue_admission_timeout_seconds must be finite and positive")
        if not self.policy_version.strip():
            raise ValueError("policy_version must not be empty")

    def select(self, expected_concurrency: int) -> AdaptiveSQLiteDecision:
        """Return the fixed architecture for the declared workload size."""

        if (
            isinstance(expected_concurrency, bool)
            or not isinstance(expected_concurrency, int)
            or not 1 <= expected_concurrency <= 1000
        ):
            raise ValueError("expected_concurrency must be an integer between 1 and 1000")

        queue_capacity = min(
            self.maximum_queue_capacity,
            max(
                self.minimum_queue_capacity,
                expected_concurrency * self.queue_capacity_per_worker,
            ),
        )
        if expected_concurrency >= self.dedicated_queue_min_concurrency:
            writer_coordination: WriterCoordinationMode = "dedicated_queue"
            reason = (
                "expected concurrency meets the configured high-contention threshold; "
                "use a bounded dedicated writer while retaining SQLite native locking"
            )
        else:
            writer_coordination = "sqlite_native"
            reason = (
                "expected concurrency is below the dedicated-writer threshold; "
                "avoid serialized-writer overhead for a small workload"
            )

        return AdaptiveSQLiteDecision(
            policy_version=self.policy_version,
            expected_concurrency=expected_concurrency,
            dedicated_queue_min_concurrency=self.dedicated_queue_min_concurrency,
            connection_mode="thread_local",
            writer_coordination=writer_coordination,
            writer_queue_capacity=queue_capacity,
            writer_queue_admission_timeout_seconds=self.queue_admission_timeout_seconds,
            strategy=f"thread_local+{writer_coordination}",
            reason=reason,
        )
