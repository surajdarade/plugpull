"""Concurrency, contention, and steady-state scalability benchmarks.

The benchmark compares a direct provider HTTP baseline with the protected
PlugPull execution path under the same concurrency levels. Protected workers
share one SQLite database per level so transaction contention is observable.
"""

from __future__ import annotations

import json
import math
import os
import platform
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from plugpull.core.types import (
    Claim,
    ClaimDenial,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.harness.benchmark import percentile_summary
from plugpull.harness.matrix import (
    FaultMatrixConfig,
    _admin_headers,
    _configure_oracle,
    _request_json,
)
from plugpull.harness.worker import _effect_spec, _payload, _stable_keys
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@dataclass(frozen=True, slots=True)
class ScalabilityBenchmarkConfig:
    """Controls concurrency sweeps and isolated SQLite startup measurements."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (1, 10, 50, 100)
    operations_per_worker: int = 5
    warmup_operations_per_worker: int = 1
    startup_samples: int = 5
    seed: int = 20261227
    sqlite_busy_timeout_ms: int = 30_000
    lease_ttl_seconds: float = 30.0
    http_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        if not self.concurrency_levels:
            raise ValueError("concurrency_levels must contain at least one level")
        if len(set(self.concurrency_levels)) != len(self.concurrency_levels):
            raise ValueError("concurrency_levels must not contain duplicates")
        if any(
            isinstance(level, bool) or not isinstance(level, int) or level < 1 or level > 1000
            for level in self.concurrency_levels
        ):
            raise ValueError("concurrency levels must be integers between 1 and 1000")
        for field_name, value in (
            ("operations_per_worker", self.operations_per_worker),
            ("startup_samples", self.startup_samples),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{field_name} must be an integer of at least 1")
        if (
            isinstance(self.warmup_operations_per_worker, bool)
            or not isinstance(self.warmup_operations_per_worker, int)
            or self.warmup_operations_per_worker < 0
        ):
            raise ValueError("warmup_operations_per_worker must be a non-negative integer")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if (
            isinstance(self.sqlite_busy_timeout_ms, bool)
            or not isinstance(self.sqlite_busy_timeout_ms, int)
            or self.sqlite_busy_timeout_ms < 0
        ):
            raise ValueError("sqlite_busy_timeout_ms must be a non-negative integer")
        if not math.isfinite(self.lease_ttl_seconds) or self.lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be finite and positive")
        if not math.isfinite(self.http_timeout_seconds) or self.http_timeout_seconds <= 0:
            raise ValueError("http_timeout_seconds must be finite and positive")


def parse_concurrency_levels(raw: str) -> tuple[int, ...]:
    """Parse comma-separated concurrency levels for the command line."""

    try:
        levels = tuple(int(item.strip()) for item in raw.split(",") if item.strip())
    except ValueError as exc:
        raise ValueError("concurrency levels must be comma-separated integers") from exc
    if not levels:
        raise ValueError("at least one concurrency level is required")
    if len(set(levels)) != len(levels):
        raise ValueError("concurrency levels must not contain duplicates")
    if any(level < 1 or level > 1000 for level in levels):
        raise ValueError("concurrency levels must be between 1 and 1000")
    return levels


def _provider_ref(response: dict[str, Any]) -> str:
    value = response.get("effect_id")
    if not isinstance(value, str) or not value.strip():
        result = response.get("result")
        value = result.get("provider_effect_id") if isinstance(result, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError("Oracle response did not contain a provider effect identifier")
    return value


def _matrix_config(config: ScalabilityBenchmarkConfig, root: Path) -> FaultMatrixConfig:
    return FaultMatrixConfig(
        oracle_url=config.oracle_url,
        work_dir=root,
        lease_ttl_seconds=config.lease_ttl_seconds,
        process_timeout_seconds=config.http_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        eventual_lookup_lag_seconds=60.0,
        seed=config.seed,
    )


def _startup_benchmark(config: ScalabilityBenchmarkConfig, root: Path) -> dict[str, Any]:
    samples: list[float] = []
    for index in range(config.startup_samples):
        database = root / "sqlite-startup" / f"startup-{index:04d}.sqlite3"
        storage = SQLiteStorage(
            database,
            busy_timeout_ms=config.sqlite_busy_timeout_ms,
            settle_window_seconds=0.0,
        )
        started = time.perf_counter()
        storage.initialize()
        samples.append((time.perf_counter() - started) * 1_000)
    return {
        "sample_count": len(samples),
        "initialize_latency_ms": percentile_summary(samples),
        "interpretation": (
            "Cold file-backed SQLite schema initialization on this host; measured "
            "separately from steady-state operation latency."
        ),
    }


def _logical_id(
    benchmark_id: str,
    mode: str,
    concurrency: int,
    worker_index: int,
    operation_index: int,
    phase: str,
) -> str:
    return (
        f"plugpull-scale-v2:{benchmark_id}:{mode}:c{concurrency}:"
        f"w{worker_index}:op{operation_index}:{phase}"
    )


def _run_parallel_workload(
    *,
    mode: str,
    benchmark_id: str,
    concurrency: int,
    operations_per_worker: int,
    phase: str,
    config: ScalabilityBenchmarkConfig,
    storage: SQLiteStorage | None,
) -> tuple[list[dict[str, Any]], float, list[str]]:
    """Run one worker future per concurrency slot and synchronize their start."""

    barrier = threading.Barrier(concurrency)
    base = config.oracle_url.rstrip("/")
    task_ids = [
        _logical_id(benchmark_id, mode, concurrency, worker, operation, phase)
        for worker in range(concurrency)
        for operation in range(operations_per_worker)
    ]

    def worker(worker_index: int) -> list[dict[str, Any]]:
        runtime: EffectRuntime | None = None
        if mode == "protected_runtime":
            if storage is None:
                raise RuntimeError("Protected workload requires shared SQLite storage")
            runtime = EffectRuntime(
                storage,
                worker_id=f"scale-{benchmark_id}-{concurrency}-{worker_index}",
                lease_ttl=config.lease_ttl_seconds,
            )

        barrier.wait(timeout=config.http_timeout_seconds)
        worker_results: list[dict[str, Any]] = []
        for operation_index in range(operations_per_worker):
            logical_id = _logical_id(
                benchmark_id,
                mode,
                concurrency,
                worker_index,
                operation_index,
                phase,
            )
            payload = _payload(logical_id)
            operation_started = time.perf_counter()
            item: dict[str, Any] = {
                "logical_id": logical_id,
                "status": "ok",
                "total_ms": 0.0,
                "prepare_ms": None,
                "claim_ms": None,
                "provider_http_ms": None,
                "complete_ms": None,
                "error_type": None,
                "error": None,
            }
            try:
                if mode == "naive_http_only":
                    provider_started = time.perf_counter()
                    status, response = _request_json(
                        "POST",
                        f"{base}/refunds",
                        payload=payload,
                        headers=None,
                        timeout=config.http_timeout_seconds,
                    )
                    item["provider_http_ms"] = (time.perf_counter() - provider_started) * 1_000
                    if not 200 <= status < 300:
                        raise RuntimeError(f"Direct provider request returned HTTP {status}")
                    _provider_ref(response)
                elif mode == "protected_runtime":
                    if runtime is None:
                        raise RuntimeError("Protected runtime was not initialized")
                    spec = _effect_spec(logical_id)
                    prepare_started = time.perf_counter()
                    effect = runtime.prepare(
                        spec,
                        PolicyDecision(PolicyDecisionKind.ALLOW, "scalability-benchmark-v2"),
                        input_fingerprint=spec.args_fingerprint,
                    )
                    item["prepare_ms"] = (time.perf_counter() - prepare_started) * 1_000

                    claim_started = time.perf_counter()
                    claim = runtime.claim(effect.effect_id)
                    item["claim_ms"] = (time.perf_counter() - claim_started) * 1_000
                    if isinstance(claim, ClaimDenial):
                        raise RuntimeError(f"Execution claim denied: {claim.reason}")
                    if not isinstance(claim, Claim):
                        raise TypeError("Storage returned an unsupported execution claim")

                    idempotency_key, _, _ = _stable_keys(logical_id)
                    provider_started = time.perf_counter()
                    status, response = _request_json(
                        "POST",
                        f"{base}/refunds",
                        payload=payload,
                        headers={"Idempotency-Key": idempotency_key},
                        timeout=config.http_timeout_seconds,
                    )
                    item["provider_http_ms"] = (time.perf_counter() - provider_started) * 1_000
                    if not 200 <= status < 300:
                        raise RuntimeError(f"Protected provider request returned HTTP {status}")
                    provider_ref = _provider_ref(response)

                    complete_started = time.perf_counter()
                    completed = runtime.complete(
                        effect.effect_id,
                        claim.fence,
                        ExecutionOutcome(
                            OutcomeKind.COMMITTED,
                            result=response,
                            provider_ref=provider_ref,
                        ),
                    )
                    item["complete_ms"] = (time.perf_counter() - complete_started) * 1_000
                    if isinstance(completed, ClaimDenial):
                        raise RuntimeError(f"Execution completion rejected: {completed.reason}")
                else:
                    raise ValueError(f"Unsupported workload mode: {mode!r}")
            except Exception as exc:  # Record failures so the level remains diagnosable.
                item["status"] = "error"
                item["error_type"] = type(exc).__name__
                item["error"] = str(exc)
            finally:
                item["total_ms"] = (time.perf_counter() - operation_started) * 1_000
            worker_results.append(item)
        return worker_results

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, index) for index in range(concurrency)]
        results = [item for future in futures for item in future.result()]
    elapsed_seconds = time.perf_counter() - started
    return results, elapsed_seconds, task_ids


def _oracle_truth_summary(
    config: ScalabilityBenchmarkConfig,
) -> dict[str, Any]:
    status, truth = _request_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/truth",
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise RuntimeError(f"Oracle truth request failed with HTTP {status}: {truth!r}")
    logical_counts = truth.get("logical_effect_counts")
    if not isinstance(logical_counts, dict):
        raise RuntimeError("Oracle truth did not include logical_effect_counts")
    return {
        "request_count": truth.get("request_count"),
        "effect_instance_count": truth.get("effect_instance_count"),
        "logical_effect_counts": logical_counts,
    }


def _summarize_workload(
    *,
    mode: str,
    concurrency: int,
    operations_per_worker: int,
    results: list[dict[str, Any]],
    elapsed_seconds: float,
    task_ids: list[str],
    truth: dict[str, Any],
) -> dict[str, Any]:
    expected_count = concurrency * operations_per_worker
    success_count = sum(1 for result in results if result["status"] == "ok")
    errors = [result for result in results if result["status"] != "ok"]
    logical_counts = truth["logical_effect_counts"]
    actual_request_count = truth["request_count"]
    actual_effect_count = truth["effect_instance_count"]
    all_effects_unique = all(logical_counts.get(logical_id) == 1 for logical_id in task_ids)
    no_unexpected_logical_ids = set(logical_counts).issubset(set(task_ids))
    passed = (
        len(results) == expected_count
        and success_count == expected_count
        and not errors
        and actual_request_count == expected_count
        and actual_effect_count == expected_count
        and all_effects_unique
        and no_unexpected_logical_ids
    )
    total_latencies = [float(result["total_ms"]) for result in results]
    sqlite_state_latencies = [
        sum(
            float(result[stage])
            for stage in ("prepare_ms", "claim_ms", "complete_ms")
            if isinstance(result.get(stage), (int, float))
            and not isinstance(result.get(stage), bool)
        )
        for result in results
        if mode == "protected_runtime"
    ]
    stage_summaries: dict[str, Any] = {}
    for stage in ("prepare_ms", "claim_ms", "provider_http_ms", "complete_ms"):
        values = [
            float(result[stage])
            for result in results
            if isinstance(result.get(stage), (int, float))
            and not isinstance(result.get(stage), bool)
        ]
        stage_summaries[stage] = percentile_summary(values)
    return {
        "mode": mode,
        "concurrency": concurrency,
        "operations_per_worker": operations_per_worker,
        "expected_operations": expected_count,
        "completed_operations": success_count,
        "failed_operations": len(errors),
        "error_rate": round(len(errors) / expected_count, 6),
        "errors": errors[:20],
        "wall_time_seconds": round(elapsed_seconds, 6),
        "throughput_operations_per_second": round(success_count / elapsed_seconds, 3)
        if elapsed_seconds > 0
        else 0.0,
        "latency_ms": percentile_summary(total_latencies),
        "phase_latency_ms": stage_summaries,
        "sqlite_state_transition_latency_ms": percentile_summary(sqlite_state_latencies),
        "sqlite_busy_error_count": sum(
            1
            for result in errors
            if result.get("error_type") == "OperationalError"
            and "locked" in str(result.get("error", "")).lower()
        ),
        "oracle_truth": {
            "request_count": actual_request_count,
            "effect_instance_count": actual_effect_count,
            "logical_effect_count_entries": len(logical_counts),
        },
        "provider_request_amplification": round(actual_request_count / expected_count, 6)
        if expected_count
        else None,
        "duplicate_logical_effects": sum(
            1 for count in logical_counts.values() if isinstance(count, int) and count > 1
        ),
        "unexpected_logical_effect_ids": len(set(logical_counts) - set(task_ids)),
        "passed": passed,
    }


def _run_mode_level(
    *,
    config: ScalabilityBenchmarkConfig,
    root: Path,
    benchmark_id: str,
    mode: str,
    concurrency: int,
) -> dict[str, Any]:
    mode_root = root / f"c{concurrency}" / mode
    mode_root.mkdir(parents=True, exist_ok=False)
    matrix_config = _matrix_config(config, mode_root)
    storage: SQLiteStorage | None = None
    initialization_ms: float | None = None

    if mode == "protected_runtime":
        database = mode_root / "shared-protected.sqlite3"
        storage = SQLiteStorage(
            database,
            busy_timeout_ms=config.sqlite_busy_timeout_ms,
            settle_window_seconds=0.0,
        )
        init_started = time.perf_counter()
        storage.initialize()
        initialization_ms = (time.perf_counter() - init_started) * 1_000

    # Warm the HTTP/SQLite paths, then reset only the independent Oracle so the
    # measured request/effect counts contain measured operations alone.
    _configure_oracle(matrix_config, "strong")
    if config.warmup_operations_per_worker:
        _run_parallel_workload(
            mode=mode,
            benchmark_id=benchmark_id,
            concurrency=concurrency,
            operations_per_worker=config.warmup_operations_per_worker,
            phase="warmup",
            config=config,
            storage=storage,
        )

    _configure_oracle(matrix_config, "strong")
    results, elapsed_seconds, task_ids = _run_parallel_workload(
        mode=mode,
        benchmark_id=benchmark_id,
        concurrency=concurrency,
        operations_per_worker=config.operations_per_worker,
        phase="measured",
        config=config,
        storage=storage,
    )
    truth = _oracle_truth_summary(config)
    summary = _summarize_workload(
        mode=mode,
        concurrency=concurrency,
        operations_per_worker=config.operations_per_worker,
        results=results,
        elapsed_seconds=elapsed_seconds,
        task_ids=task_ids,
        truth=truth,
    )
    summary["sqlite_initialize_ms"] = (
        round(initialization_ms, 3) if initialization_ms is not None else None
    )
    return summary


def _level_comparison(runs: list[dict[str, Any]]) -> dict[str, Any]:
    by_mode = {run["mode"]: run for run in runs}
    direct = by_mode["naive_http_only"]
    protected = by_mode["protected_runtime"]
    direct_throughput = direct["throughput_operations_per_second"]
    protected_throughput = protected["throughput_operations_per_second"]
    direct_p95 = direct["latency_ms"]["p95"]
    protected_p95 = protected["latency_ms"]["p95"]
    return {
        "throughput_ratio_protected_to_direct": round(protected_throughput / direct_throughput, 4)
        if direct_throughput > 0
        else None,
        "p95_latency_ratio_protected_to_direct": round(protected_p95 / direct_p95, 4)
        if isinstance(direct_p95, (int, float))
        and direct_p95 > 0
        and isinstance(protected_p95, (int, float))
        else None,
    }


def run_scalability_benchmark(config: ScalabilityBenchmarkConfig) -> dict[str, Any]:
    """Measure SQLite startup, steady-state latency, and contention by concurrency."""

    started_unix = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    benchmark_id = uuid.uuid4().hex
    root = config.work_dir / f"scale-benchmark-{benchmark_id}"
    root.mkdir(parents=True, exist_ok=False)

    startup = _startup_benchmark(config, root)
    rng = random.Random(config.seed)
    levels: list[dict[str, Any]] = []
    all_passed = True

    for concurrency in config.concurrency_levels:
        modes = ["naive_http_only", "protected_runtime"]
        if rng.randrange(2):
            modes.reverse()
        runs: list[dict[str, Any]] = []
        for mode in modes:
            result = _run_mode_level(
                config=config,
                root=root,
                benchmark_id=benchmark_id,
                mode=mode,
                concurrency=concurrency,
            )
            runs.append(result)
            all_passed = all_passed and bool(result["passed"])
        levels.append(
            {
                "concurrency": concurrency,
                "operations_per_worker": config.operations_per_worker,
                "runs": runs,
                "comparison": _level_comparison(runs),
            }
        )

    reference_concurrency = min(config.concurrency_levels)
    reference_throughput: dict[str, float] = {}
    for run in levels:
        if run["concurrency"] == reference_concurrency:
            for mode_result in run["runs"]:
                reference_throughput[mode_result["mode"]] = mode_result[
                    "throughput_operations_per_second"
                ]
    for run in levels:
        scaling_metrics: dict[str, Any] = {}
        for mode_result in run["runs"]:
            mode = mode_result["mode"]
            baseline = reference_throughput.get(mode, 0.0)
            speedup = (
                mode_result["throughput_operations_per_second"] / baseline if baseline > 0 else None
            )
            scale_factor = run["concurrency"] / reference_concurrency
            scaling_metrics[mode] = {
                "throughput_speedup_vs_reference": round(speedup, 4)
                if speedup is not None
                else None,
                "parallel_efficiency_vs_reference": round(speedup / scale_factor, 4)
                if speedup is not None and scale_factor > 0
                else None,
            }
        run["scaling_metrics"] = scaling_metrics

    finished_unix = time.time()
    report = {
        "schema_version": 2,
        "report_type": "plugpull_scalability_benchmark",
        "started_at_unix": started_unix,
        "completed_at_unix": finished_unix,
        "duration_seconds": round(finished_unix - started_unix, 3),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
        },
        "configuration": asdict(config) | {"work_dir": str(config.work_dir)},
        "startup": startup,
        "prepare_path": {
            "strategy": "atomic_storage_prepare",
            "current_begin_immediate_transactions_per_prepare": 1,
            "previous_begin_immediate_transactions_per_prepare": 4,
            "previous_sequence": [
                "begin_run",
                "record_intent",
                "record_policy_decision",
                "record_intent_readback",
            ],
            "durability": (
                "One SQLite FULL-synchronous commit includes run admission, intent, and policy."
            ),
            "interpretation": (
                "The optimized prepare path combines three durable writes and a final "
                "writer-locked readback into one transaction. Compare against the saved "
                "v2 report using the same host and benchmark configuration."
            ),
        },
        "scaling_reference_concurrency": reference_concurrency,
        "levels": levels,
        "interpretation": {
            "direct_baseline": "Concurrent provider HTTP POST without local durable runtime state.",
            "protected_path": (
                "Shared SQLite durable intent + claim + provider HTTP POST + durable completion."
            ),
            "contention": (
                "All protected operations at one concurrency level share a single file-backed "
                "SQLite database. SQLite busy timeout is recorded in configuration."
            ),
            "limitations": (
                "Results describe this host, filesystem, Python version, SQLite build, and local "
                "Oracle. The direct baseline does not provide the protected runtime's durability "
                "semantics. HTTP localhost throughput includes Oracle and socket scheduling."
            ),
        },
        "passed": all_passed and bool(levels),
    }
    report_path = root / "scalability-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report
