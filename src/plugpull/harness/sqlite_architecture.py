"""Compare SQLite connection-lifecycle and writer-coordination strategies.

The benchmark holds the workload, Oracle contract, durability settings, and
concurrency sweep constant while varying only SQLite connection reuse and
in-process writer coordination.
"""

from __future__ import annotations

import json
import math
import platform
import random
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from plugpull.harness.matrix import _configure_oracle
from plugpull.harness.scaling import (
    ScalabilityBenchmarkConfig,
    _matrix_config,
    _oracle_truth_summary,
    _run_parallel_workload,
    _summarize_workload,
)
from plugpull.harness.scaling import _startup_benchmark as _startup_benchmark
from plugpull.storage.adaptive import AdaptiveSQLitePolicy
from plugpull.storage.sqlite import SQLiteStorage

ConnectionMode = Literal["ephemeral", "thread_local"]
WriterCoordinationMode = Literal["sqlite_native", "process_gate", "dedicated_queue"]

_CONNECTION_MODES = {"ephemeral", "thread_local"}
_WRITER_COORDINATION_MODES = {
    "sqlite_native",
    "process_gate",
    "dedicated_queue",
}


@dataclass(frozen=True, slots=True)
class SQLiteArchitectureBenchmarkConfig:
    """Controls the SQLite architecture comparison workload."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (1, 10, 50, 100)
    operations_per_worker: int = 5
    warmup_operations_per_worker: int = 1
    startup_samples: int = 5
    connection_modes: tuple[ConnectionMode, ...] = ("ephemeral", "thread_local")
    writer_coordination_modes: tuple[WriterCoordinationMode, ...] = (
        "sqlite_native",
        "process_gate",
        "dedicated_queue",
    )
    writer_queue_capacity: int = 128
    writer_queue_admission_timeout_seconds: float = 30.0
    sqlite_busy_timeout_ms: int = 30_000
    seed: int = 20261228
    lease_ttl_seconds: float = 30.0
    http_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        if not self.concurrency_levels:
            raise ValueError("concurrency_levels must contain at least one level")
        if len(set(self.concurrency_levels)) != len(self.concurrency_levels):
            raise ValueError("concurrency_levels must not contain duplicates")
        if any(
            isinstance(level, bool) or not isinstance(level, int) or not 1 <= level <= 1000
            for level in self.concurrency_levels
        ):
            raise ValueError("concurrency levels must be integers between 1 and 1000")

        for name, values, allowed in (
            ("connection_modes", self.connection_modes, _CONNECTION_MODES),
            (
                "writer_coordination_modes",
                self.writer_coordination_modes,
                _WRITER_COORDINATION_MODES,
            ),
        ):
            if not values:
                raise ValueError(f"{name} must contain at least one strategy")
            if len(set(values)) != len(values):
                raise ValueError(f"{name} must not contain duplicates")
            invalid = set(values) - allowed
            if invalid:
                raise ValueError(f"unsupported {name}: {sorted(invalid)!r}")

        if (
            "ephemeral" not in self.connection_modes
            or "sqlite_native" not in self.writer_coordination_modes
        ):
            raise ValueError(
                "benchmark must include ephemeral connections with sqlite_native coordination "
                "as the comparison baseline"
            )

        for name, value, minimum in (
            ("operations_per_worker", self.operations_per_worker, 1),
            ("startup_samples", self.startup_samples, 1),
            ("sqlite_busy_timeout_ms", self.sqlite_busy_timeout_ms, 0),
            ("writer_queue_capacity", self.writer_queue_capacity, 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")

        if (
            isinstance(self.warmup_operations_per_worker, bool)
            or not isinstance(self.warmup_operations_per_worker, int)
            or self.warmup_operations_per_worker < 0
        ):
            raise ValueError("warmup_operations_per_worker must be a non-negative integer")

        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")

        if (
            not math.isfinite(self.writer_queue_admission_timeout_seconds)
            or self.writer_queue_admission_timeout_seconds <= 0
        ):
            raise ValueError("writer queue admission timeout must be finite and positive")

        if not math.isfinite(self.lease_ttl_seconds) or self.lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be finite and positive")

        if not math.isfinite(self.http_timeout_seconds) or self.http_timeout_seconds <= 0:
            raise ValueError("http_timeout_seconds must be finite and positive")

        if not self.oracle_url.startswith(("http://", "https://")):
            raise ValueError("oracle_url must be an HTTP(S) URL")


def parse_strategy_values(
    raw: str,
    *,
    allowed: set[str],
    name: str,
) -> tuple[str, ...]:
    """Parse and validate a comma-separated strategy list."""

    values = tuple(item.strip() for item in raw.split(",") if item.strip())
    if not values:
        raise ValueError(f"{name} must contain at least one strategy")
    if len(set(values)) != len(values):
        raise ValueError(f"{name} must not contain duplicates")
    invalid = set(values) - allowed
    if invalid:
        raise ValueError(f"unsupported {name}: {', '.join(sorted(invalid))}")
    return values


def _base_config(
    config: SQLiteArchitectureBenchmarkConfig,
) -> ScalabilityBenchmarkConfig:
    return ScalabilityBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=config.work_dir,
        concurrency_levels=config.concurrency_levels,
        operations_per_worker=config.operations_per_worker,
        warmup_operations_per_worker=config.warmup_operations_per_worker,
        startup_samples=config.startup_samples,
        seed=config.seed,
        sqlite_busy_timeout_ms=config.sqlite_busy_timeout_ms,
        lease_ttl_seconds=config.lease_ttl_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
    )


def _strategy_name(connection_mode: str, writer_coordination: str) -> str:
    return f"{connection_mode}+{writer_coordination}"


def _run_strategy_level(
    *,
    base: ScalabilityBenchmarkConfig,
    root: Path,
    benchmark_id: str,
    connection_mode: ConnectionMode,
    writer_coordination: WriterCoordinationMode,
    writer_queue_capacity: int,
    writer_queue_admission_timeout_seconds: float,
    concurrency: int,
    adaptive_policy: AdaptiveSQLitePolicy | None = None,
) -> dict[str, Any]:
    strategy = (
        "adaptive"
        if adaptive_policy is not None
        else _strategy_name(connection_mode, writer_coordination)
    )
    run_root = root / strategy / f"concurrency-{concurrency}"
    run_root.mkdir(parents=True, exist_ok=False)
    database = run_root / "shared-protected.sqlite3"

    if adaptive_policy is None:
        storage = SQLiteStorage(
            database,
            busy_timeout_ms=base.sqlite_busy_timeout_ms,
            settle_window_seconds=0.0,
            connection_mode=connection_mode,
            writer_coordination=writer_coordination,
            writer_queue_capacity=writer_queue_capacity,
            writer_queue_admission_timeout_seconds=(writer_queue_admission_timeout_seconds),
        )
    else:
        storage = SQLiteStorage.for_workload(
            database,
            expected_concurrency=concurrency,
            policy=adaptive_policy,
            busy_timeout_ms=base.sqlite_busy_timeout_ms,
            settle_window_seconds=0.0,
        )

    matrix_config = _matrix_config(base, run_root)
    strategy_benchmark_id = f"{benchmark_id}:{strategy}"

    try:
        initialize_started = time.perf_counter()
        storage.initialize()
        initialize_ms = (time.perf_counter() - initialize_started) * 1_000

        _configure_oracle(matrix_config, "strong")

        if base.warmup_operations_per_worker:
            warmup_results, _, _ = _run_parallel_workload(
                mode="protected_runtime",
                benchmark_id=strategy_benchmark_id,
                concurrency=concurrency,
                operations_per_worker=base.warmup_operations_per_worker,
                phase="warmup",
                config=base,
                storage=storage,
            )
            warmup_errors = [item for item in warmup_results if item.get("status") != "ok"]
            if warmup_errors:
                raise RuntimeError(
                    f"Warmup failed for {strategy} at concurrency {concurrency}: "
                    f"{warmup_errors[:3]!r}"
                )

        _configure_oracle(matrix_config, "strong")
        results, elapsed_seconds, task_ids = _run_parallel_workload(
            mode="protected_runtime",
            benchmark_id=strategy_benchmark_id,
            concurrency=concurrency,
            operations_per_worker=base.operations_per_worker,
            phase="measured",
            config=base,
            storage=storage,
        )

        truth = _oracle_truth_summary(base)
        summary = _summarize_workload(
            mode="protected_runtime",
            concurrency=concurrency,
            operations_per_worker=base.operations_per_worker,
            results=results,
            elapsed_seconds=elapsed_seconds,
            task_ids=task_ids,
            truth=truth,
        )

        pragmas = storage.pragma_snapshot()
        diagnostics = storage.diagnostics_snapshot()
        checkpoint = storage.checkpoint_passive()
        database_bytes = database.stat().st_size if database.exists() else 0

        summary.update(
            {
                "architecture": {
                    "connection_mode": storage.connection_mode,
                    "writer_coordination": storage.writer_coordination,
                    "strategy": strategy,
                    "adaptive_decision": storage.adaptive_decision,
                },
                "sqlite_initialize_ms": round(initialize_ms, 3),
                "sqlite_diagnostics": diagnostics,
                "sqlite_pragmas": pragmas,
                "wal_checkpoint": checkpoint,
                "database_bytes": database_bytes,
            }
        )

        summary["passed"] = (
            bool(summary["passed"])
            and (diagnostics["sqlite_busy_errors"] == 0)
            and checkpoint["busy"] == 0
        )
        return summary
    finally:
        storage.close()


def _compare_with_baseline(
    results: list[dict[str, Any]],
    baseline_strategy: str,
) -> list[dict[str, Any]]:
    by_key = {
        (
            result["architecture"]["strategy"],
            result["concurrency"],
        ): result
        for result in results
    }

    comparisons: list[dict[str, Any]] = []
    for result in results:
        strategy = result["architecture"]["strategy"]
        concurrency = result["concurrency"]
        baseline = by_key.get((baseline_strategy, concurrency))
        if baseline is None:
            continue

        baseline_throughput = baseline["throughput_operations_per_second"]
        baseline_p95 = baseline["latency_ms"]["p95"]
        actual_throughput = result["throughput_operations_per_second"]
        actual_p95 = result["latency_ms"]["p95"]

        comparisons.append(
            {
                "strategy": strategy,
                "concurrency": concurrency,
                "baseline_strategy": baseline_strategy,
                "throughput_ratio_vs_baseline": (
                    round(actual_throughput / baseline_throughput, 4)
                    if baseline_throughput > 0
                    else None
                ),
                "p95_latency_ratio_vs_baseline": (
                    round(actual_p95 / baseline_p95, 4)
                    if isinstance(actual_p95, (int, float))
                    and isinstance(baseline_p95, (int, float))
                    and baseline_p95 > 0
                    else None
                ),
                "connection_count_ratio_vs_baseline": (
                    round(
                        result["sqlite_diagnostics"]["connections_opened"]
                        / baseline["sqlite_diagnostics"]["connections_opened"],
                        4,
                    )
                    if baseline["sqlite_diagnostics"]["connections_opened"] > 0
                    else None
                ),
            }
        )

    return comparisons


def run_sqlite_architecture_benchmark(
    config: SQLiteArchitectureBenchmarkConfig,
) -> dict[str, Any]:
    """Compare connection reuse and process-local writer gating under load."""

    started_unix = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    benchmark_id = uuid.uuid4().hex
    root = config.work_dir / f"sqlite-architecture-benchmark-{benchmark_id}"
    root.mkdir(parents=True, exist_ok=False)

    base = _base_config(config)
    startup = _startup_benchmark(base, root)

    strategies = [
        (connection_mode, writer_mode)
        for connection_mode in config.connection_modes
        for writer_mode in config.writer_coordination_modes
    ]
    random.Random(config.seed).shuffle(strategies)

    results: list[dict[str, Any]] = []
    for connection_mode, writer_coordination in strategies:
        for concurrency in config.concurrency_levels:
            results.append(
                _run_strategy_level(
                    base=base,
                    root=root,
                    benchmark_id=benchmark_id,
                    connection_mode=connection_mode,
                    writer_coordination=writer_coordination,
                    writer_queue_capacity=config.writer_queue_capacity,
                    writer_queue_admission_timeout_seconds=(
                        config.writer_queue_admission_timeout_seconds
                    ),
                    concurrency=concurrency,
                )
            )

    baseline_strategy = "ephemeral+sqlite_native"
    comparisons = _compare_with_baseline(results, baseline_strategy)
    candidate_results = [item for item in results if item["passed"]]
    max_concurrency = max(config.concurrency_levels)
    high_concurrency = [
        item for item in candidate_results if item["concurrency"] == max_concurrency
    ]

    recommended = (
        max(
            high_concurrency,
            key=lambda item: item["throughput_operations_per_second"],
        )["architecture"]["strategy"]
        if high_concurrency
        else None
    )

    completed_unix = time.time()
    passed = bool(results) and all(item["passed"] for item in results)

    report = {
        "schema_version": 1,
        "report_type": "plugpull_sqlite_concurrency_architecture_benchmark",
        "started_at_unix": started_unix,
        "completed_at_unix": completed_unix,
        "duration_seconds": round(completed_unix - started_unix, 3),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
        },
        "configuration": asdict(config) | {"work_dir": str(config.work_dir)},
        "startup": startup,
        "architecture_strategies": [
            {
                "connection_mode": connection_mode,
                "writer_coordination": writer_mode,
                "strategy": _strategy_name(connection_mode, writer_mode),
            }
            for connection_mode, writer_mode in strategies
        ],
        "baseline_strategy": baseline_strategy,
        "results": results,
        "comparisons": comparisons,
        "fastest_observed_high_concurrency_strategy": recommended,
        "interpretation": {
            "ephemeral": (
                "Open and close a configured SQLite connection for each storage context."
            ),
            "thread_local": (
                "Reuse one SQLite connection per worker thread; connections are closed after "
                "the workload completes."
            ),
            "sqlite_native": (
                "Let SQLite WAL locking and busy_timeout coordinate writers across threads "
                "and processes."
            ),
            "process_gate": (
                "Serialize writer transactions with one process-local gate before acquiring "
                "SQLite's writer reservation. This gate does not coordinate other processes."
            ),
            "dedicated_queue": (
                "Submit bounded transaction commands to one dedicated writer thread and one "
                "writer-owned SQLite connection. Transaction ownership is FIFO from BEGIN "
                "through COMMIT/ROLLBACK. The queue is process-local; SQLite locking remains "
                "authoritative across processes. executemany batches compatible parameter sets "
                "into one queue command. Independent transactions are not co-committed, "
                "preserving each FULL-synchronous commit boundary."
            ),
            "durability": (
                "All strategies retain WAL mode, synchronous=FULL, BEGIN IMMEDIATE, and the "
                "same atomic prepare/claim/complete operations."
            ),
            "checkpoint": (
                "A PASSIVE WAL checkpoint is sampled after each measured workload. The report "
                "records busy/log/checkpointed frames and WAL size before/after."
            ),
            "limitations": (
                "This is a same-host, local-Oracle architecture comparison. Thread-local "
                "connection reuse and a process-local writer gate are not substitutes for "
                "cross-process coordination or a multi-host storage backend."
            ),
        },
        "passed": passed,
    }

    report_path = root / "sqlite-architecture-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return report
