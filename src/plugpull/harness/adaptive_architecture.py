"""Benchmark the workload-aware SQLite architecture policy."""

from __future__ import annotations

import json
import platform
import random
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from plugpull.harness.scaling import ScalabilityBenchmarkConfig
from plugpull.harness.sqlite_architecture import (
    _compare_with_baseline,
    _run_strategy_level,
    _startup_benchmark,
)
from plugpull.storage.adaptive import AdaptiveSQLitePolicy


@dataclass(frozen=True, slots=True)
class AdaptiveSQLiteBenchmarkConfig:
    """Controls baseline, fixed-queue, and adaptive policy comparisons."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (1, 10, 50, 100)
    operations_per_worker: int = 5
    warmup_operations_per_worker: int = 1
    startup_samples: int = 5
    sqlite_busy_timeout_ms: int = 30_000
    seed: int = 20261228
    lease_ttl_seconds: float = 30.0
    http_timeout_seconds: float = 30.0
    dedicated_queue_min_concurrency: int = 10
    queue_capacity_per_worker: int = 2
    minimum_queue_capacity: int = 16
    maximum_queue_capacity: int = 256
    queue_admission_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        ScalabilityBenchmarkConfig(
            oracle_url=self.oracle_url,
            work_dir=self.work_dir,
            concurrency_levels=self.concurrency_levels,
            operations_per_worker=self.operations_per_worker,
            warmup_operations_per_worker=self.warmup_operations_per_worker,
            startup_samples=self.startup_samples,
            seed=self.seed,
            sqlite_busy_timeout_ms=self.sqlite_busy_timeout_ms,
            lease_ttl_seconds=self.lease_ttl_seconds,
            http_timeout_seconds=self.http_timeout_seconds,
        )
        AdaptiveSQLitePolicy(
            dedicated_queue_min_concurrency=self.dedicated_queue_min_concurrency,
            queue_capacity_per_worker=self.queue_capacity_per_worker,
            minimum_queue_capacity=self.minimum_queue_capacity,
            maximum_queue_capacity=self.maximum_queue_capacity,
            queue_admission_timeout_seconds=self.queue_admission_timeout_seconds,
        )

    def policy(self) -> AdaptiveSQLitePolicy:
        return AdaptiveSQLitePolicy(
            dedicated_queue_min_concurrency=self.dedicated_queue_min_concurrency,
            queue_capacity_per_worker=self.queue_capacity_per_worker,
            minimum_queue_capacity=self.minimum_queue_capacity,
            maximum_queue_capacity=self.maximum_queue_capacity,
            queue_admission_timeout_seconds=self.queue_admission_timeout_seconds,
        )

    def base_config(self) -> ScalabilityBenchmarkConfig:
        return ScalabilityBenchmarkConfig(
            oracle_url=self.oracle_url,
            work_dir=self.work_dir,
            concurrency_levels=self.concurrency_levels,
            operations_per_worker=self.operations_per_worker,
            warmup_operations_per_worker=self.warmup_operations_per_worker,
            startup_samples=self.startup_samples,
            seed=self.seed,
            sqlite_busy_timeout_ms=self.sqlite_busy_timeout_ms,
            lease_ttl_seconds=self.lease_ttl_seconds,
            http_timeout_seconds=self.http_timeout_seconds,
        )


def run_adaptive_sqlite_benchmark(
    config: AdaptiveSQLiteBenchmarkConfig,
) -> dict[str, Any]:
    """Compare native baseline, fixed queue, and adaptive selection per level."""

    started_unix = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    benchmark_id = uuid.uuid4().hex
    root = config.work_dir / f"adaptive-sqlite-benchmark-{benchmark_id}"
    root.mkdir(parents=True, exist_ok=False)
    base = config.base_config()
    policy = config.policy()
    startup = _startup_benchmark(base, root)

    workload_modes = ["baseline", "fixed_queue", "adaptive"]
    results: list[dict[str, Any]] = []
    for concurrency in config.concurrency_levels:
        ordered_modes = list(workload_modes)
        random.Random(config.seed + concurrency).shuffle(ordered_modes)
        for mode in ordered_modes:
            adaptive_policy = policy if mode == "adaptive" else None
            writer_coordination = "dedicated_queue" if mode == "fixed_queue" else "sqlite_native"
            result = _run_strategy_level(
                base=base,
                root=root,
                benchmark_id=benchmark_id,
                connection_mode="thread_local",
                writer_coordination=writer_coordination,  # type: ignore[arg-type]
                writer_queue_capacity=min(
                    config.maximum_queue_capacity,
                    max(
                        config.minimum_queue_capacity,
                        concurrency * config.queue_capacity_per_worker,
                    ),
                ),
                writer_queue_admission_timeout_seconds=(config.queue_admission_timeout_seconds),
                concurrency=concurrency,
                adaptive_policy=adaptive_policy,
            )
            result["benchmark_role"] = mode
            results.append(result)

    baseline_strategy = "thread_local+sqlite_native"
    comparisons = _compare_with_baseline(results, baseline_strategy)
    adaptive_results = [item for item in results if item["benchmark_role"] == "adaptive"]
    policy_decisions = [
        {
            "concurrency": item["concurrency"],
            **(item["architecture"]["adaptive_decision"] or {}),
        }
        for item in adaptive_results
    ]
    selection_is_valid = all(
        decision.get("expected_concurrency") == decision.get("concurrency")
        and decision.get("strategy")
        == (
            "thread_local+dedicated_queue"
            if decision.get("concurrency", 0) >= config.dedicated_queue_min_concurrency
            else "thread_local+sqlite_native"
        )
        for decision in policy_decisions
    )
    passed = bool(results) and all(item["passed"] for item in results) and selection_is_valid
    completed_unix = time.time()
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_adaptive_sqlite_architecture_benchmark",
        "started_at_unix": started_unix,
        "completed_at_unix": completed_unix,
        "duration_seconds": round(completed_unix - started_unix, 3),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
        },
        "configuration": asdict(config) | {"work_dir": str(config.work_dir)},
        "startup": startup,
        "baseline_strategy": baseline_strategy,
        "compared_roles": workload_modes,
        "policy_decisions": policy_decisions,
        "policy_selection_valid": selection_is_valid,
        "results": results,
        "comparisons": comparisons,
        "interpretation": {
            "selection_lifecycle": (
                "The policy is evaluated once when a SQLiteStorage instance is created. "
                "It does not switch an active storage instance or migrate live transactions."
            ),
            "low_concurrency": (
                "Below the threshold, select thread-local connections with SQLite "
                "native WAL locking."
            ),
            "high_concurrency": (
                "At or above the threshold, select thread-local connections with a bounded "
                "dedicated writer queue. SQLite native locking remains authoritative "
                "across processes."
            ),
            "queue_capacity": (
                "Capacity is derived from expected concurrency times queue_capacity_per_worker, "
                "clamped between configured minimum and maximum values."
            ),
            "limitations": (
                "This is a same-host workload-hint policy benchmark, not a live auto-tuning "
                "controller. Thresholds must be recalibrated for the deployment environment."
            ),
        },
        "passed": passed,
    }
    report_path = root / "adaptive-sqlite-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report
