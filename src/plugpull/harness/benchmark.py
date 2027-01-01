"""Reproducible reliability and normal-path benchmark runner."""

from __future__ import annotations

import json
import math
import platform
import random
import statistics
import time
import uuid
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
from plugpull.harness.matrix import (
    FaultMatrixConfig,
    FaultMatrixResult,
    _configure_oracle,
    _request_json,
    run_fault_matrix,
)
from plugpull.harness.worker import _effect_spec, _payload, _stable_keys
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@dataclass(frozen=True, slots=True)
class ReliabilityBenchmarkConfig:
    """Controls a repeatable matrix benchmark and a normal-path overhead sample."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    repetitions: int = 3
    normal_path_samples: int = 20
    warmup_samples: int = 2
    seed: int = 20261226
    lease_ttl_seconds: float = 0.2
    process_timeout_seconds: float = 20.0
    http_timeout_seconds: float = 5.0
    eventual_lookup_lag_seconds: float = 60.0

    def __post_init__(self) -> None:
        if (
            isinstance(self.repetitions, bool)
            or not isinstance(self.repetitions, int)
            or self.repetitions < 1
        ):
            raise ValueError("repetitions must be an integer of at least 1")
        if (
            isinstance(self.normal_path_samples, bool)
            or not isinstance(self.normal_path_samples, int)
            or self.normal_path_samples < 1
        ):
            raise ValueError("normal_path_samples must be an integer of at least 1")
        if (
            isinstance(self.warmup_samples, bool)
            or not isinstance(self.warmup_samples, int)
            or self.warmup_samples < 0
        ):
            raise ValueError("warmup_samples must be a non-negative integer")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        timings = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
            self.eventual_lookup_lag_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in timings):
            raise ValueError("benchmark timings must be finite and positive")


def percentile_summary(values: list[float]) -> dict[str, float | int | None]:
    """Summarize latencies with the deterministic nearest-rank percentile method."""

    if not values:
        return {
            "sample_count": 0,
            "min": None,
            "mean": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
        }
    ordered = sorted(values)

    def nearest_rank(percentile: float) -> float:
        rank = max(1, math.ceil(percentile / 100.0 * len(ordered)))
        return ordered[rank - 1]

    return {
        "sample_count": len(ordered),
        "min": round(ordered[0], 3),
        "mean": round(statistics.fmean(ordered), 3),
        "p50": round(nearest_rank(50), 3),
        "p95": round(nearest_rank(95), 3),
        "p99": round(nearest_rank(99), 3),
        "max": round(ordered[-1], 3),
    }


def _provider_ref(response: dict[str, Any]) -> str:
    value = response.get("effect_id")
    if not isinstance(value, str) or not value.strip():
        result = response.get("result")
        value = result.get("provider_effect_id") if isinstance(result, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError("Oracle response did not contain a provider effect identifier")
    return value


def _normal_path_sample(
    *,
    mode: str,
    logical_id: str,
    root: Path,
    config: ReliabilityBenchmarkConfig,
    sample_index: int,
) -> float:
    """Time bare HTTP dispatch versus the durable protected execution path.

    The baseline is intentionally a direct provider POST. The protected path
    includes SQLite initialization, durable intent, claim, provider POST, and
    durable completion. This is an end-to-end local overhead comparison, not a
    claim that the two paths provide identical safety properties.
    """

    base = config.oracle_url.rstrip("/")
    payload = _payload(logical_id)
    started = time.perf_counter()

    if mode == "naive_http_only":
        status, response = _request_json(
            "POST",
            f"{base}/refunds",
            payload=payload,
            headers=None,
            timeout=config.http_timeout_seconds,
        )
        if not 200 <= status < 300:
            raise RuntimeError(
                f"Naive baseline provider request failed: HTTP {status}: {response!r}"
            )
        _provider_ref(response)
        return (time.perf_counter() - started) * 1_000

    if mode != "protected_runtime":
        raise ValueError(f"Unsupported normal-path mode: {mode!r}")

    database = root / f"normal-path-protected-{sample_index:04d}.sqlite3"
    storage = SQLiteStorage(database, settle_window_seconds=0.25)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id=f"benchmark-protected-{sample_index}",
        lease_ttl=config.lease_ttl_seconds,
    )
    spec = _effect_spec(logical_id)
    effect = runtime.prepare(
        spec,
        PolicyDecision(PolicyDecisionKind.ALLOW, "reliability-benchmark-v1"),
        input_fingerprint=spec.args_fingerprint,
    )
    claim = runtime.claim(effect.effect_id)
    if isinstance(claim, ClaimDenial):
        raise RuntimeError(f"Protected benchmark could not claim effect: {claim.reason}")
    if not isinstance(claim, Claim):
        raise TypeError("Storage returned an unsupported execution claim")

    idempotency_key, _, _ = _stable_keys(logical_id)
    status, response = _request_json(
        "POST",
        f"{base}/refunds",
        payload=payload,
        headers={"Idempotency-Key": idempotency_key},
        timeout=config.http_timeout_seconds,
    )
    if not 200 <= status < 300:
        raise RuntimeError(
            f"Protected benchmark provider request failed: HTTP {status}: {response!r}"
        )
    provider_ref = _provider_ref(response)
    completed = runtime.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            result=response,
            provider_ref=provider_ref,
        ),
    )
    if isinstance(completed, ClaimDenial):
        raise RuntimeError(f"Protected benchmark completion was rejected: {completed.reason}")
    return (time.perf_counter() - started) * 1_000


def _run_normal_path_benchmark(*, config: ReliabilityBenchmarkConfig, root: Path) -> dict[str, Any]:
    matrix_config = FaultMatrixConfig(
        oracle_url=config.oracle_url,
        work_dir=root / "normal-path",
        lease_ttl_seconds=config.lease_ttl_seconds,
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        eventual_lookup_lag_seconds=config.eventual_lookup_lag_seconds,
    )
    _configure_oracle(matrix_config, "strong")

    for index in range(config.warmup_samples):
        _normal_path_sample(
            mode="naive_http_only",
            logical_id=f"plugpull-bench:warmup:naive:{uuid.uuid4().hex}",
            root=root / "normal-path",
            config=config,
            sample_index=index,
        )
        _normal_path_sample(
            mode="protected_runtime",
            logical_id=f"plugpull-bench:warmup:protected:{uuid.uuid4().hex}",
            root=root / "normal-path",
            config=config,
            sample_index=index,
        )

    naive_latencies: list[float] = []
    protected_latencies: list[float] = []
    rng = random.Random(config.seed ^ 0x5A17)
    for index in range(config.normal_path_samples):
        order = ["naive_http_only", "protected_runtime"]
        if rng.randrange(2):
            order.reverse()
        for mode in order:
            logical_id = f"plugpull-bench:sample:{mode}:{index}:{uuid.uuid4().hex}"
            latency = _normal_path_sample(
                mode=mode,
                logical_id=logical_id,
                root=root / "normal-path",
                config=config,
                sample_index=index + config.warmup_samples,
            )
            if mode == "naive_http_only":
                naive_latencies.append(latency)
            else:
                protected_latencies.append(latency)

    naive_stats = percentile_summary(naive_latencies)
    protected_stats = percentile_summary(protected_latencies)
    naive_median = naive_stats["p50"]
    protected_median = protected_stats["p50"]
    overhead_ms: float | None = None
    overhead_percent: float | None = None
    if isinstance(naive_median, (int, float)) and isinstance(protected_median, (int, float)):
        overhead_ms = round(protected_median - naive_median, 3)
        if naive_median > 0:
            overhead_percent = round((protected_median - naive_median) / naive_median * 100, 2)

    return {
        "comparison": {
            "baseline": "direct provider HTTP POST without local durable runtime state",
            "protected": (
                "SQLite initialize + durable intent + execution claim + provider HTTP POST "
                "+ durable completion"
            ),
            "interpretation": (
                "Environment-specific end-to-end overhead estimate; "
                "not a controlled cross-machine benchmark."
            ),
        },
        "warmup_samples_per_mode": config.warmup_samples,
        "measured_samples_per_mode": config.normal_path_samples,
        "naive_http_only_latency_ms": naive_stats,
        "protected_runtime_latency_ms": protected_stats,
        "median_overhead_ms": overhead_ms,
        "median_overhead_percent": overhead_percent,
    }


def _aggregate_matrix_results(
    matrix_runs: list[dict[str, Any]],
    results: list[FaultMatrixResult],
) -> dict[str, Any]:
    total_cases = len(results)
    passed_cases = sum(1 for result in results if result.score.passed)
    expected_requests = sum(result.case.expected_provider_requests for result in results)
    actual_requests = sum(result.score.actual_provider_requests for result in results)
    expected_effects = sum(result.case.expected_effect_instances for result in results)
    actual_effects = sum(result.score.actual_effect_instances for result in results)
    unexpected_effect_cases = sum(
        1
        for result in results
        if result.score.actual_effect_instances > result.case.expected_effect_instances
    )
    duplicate_cases = sum(1 for result in results if result.score.actual_effect_instances > 1)
    unexpected_extra_effects = sum(
        max(0, result.score.actual_effect_instances - result.case.expected_effect_instances)
        for result in results
    )
    duplicate_effects = sum(
        max(0, result.score.actual_effect_instances - 1)
        for result in results
        if result.case.expected_effect_instances > 0
    )
    needs_human_cases = sum(
        1 for result in results if result.score.actual_local_state == "NEEDS_HUMAN"
    )
    committed_cases = sum(1 for result in results if result.score.actual_local_state == "COMMITTED")
    lookup_counts: dict[str, int] = {}
    latencies: list[float] = []
    per_case: dict[str, list[FaultMatrixResult]] = {}
    for result in results:
        status = result.score.observed_lookup_status or "NOT_REQUIRED"
        lookup_counts[status] = lookup_counts.get(status, 0) + 1
        latency = result.recovery_event.get("controller_recovery_latency_ms")
        if isinstance(latency, (int, float)) and not isinstance(latency, bool):
            latencies.append(float(latency))
        per_case.setdefault(result.case.case_id, []).append(result)

    per_case_summary: list[dict[str, Any]] = []
    for case_id in sorted(per_case):
        entries = per_case[case_id]
        case_latencies = [
            float(item.recovery_event["controller_recovery_latency_ms"])
            for item in entries
            if isinstance(item.recovery_event.get("controller_recovery_latency_ms"), (int, float))
        ]
        per_case_summary.append(
            {
                "case_id": case_id,
                "sample_count": len(entries),
                "passed_count": sum(1 for item in entries if item.score.passed),
                "policy_correct_rate": round(
                    sum(1 for item in entries if item.score.passed) / len(entries), 4
                ),
                "provider_effect_instances": sum(
                    item.score.actual_effect_instances for item in entries
                ),
                "needs_human_count": sum(
                    1 for item in entries if item.score.actual_local_state == "NEEDS_HUMAN"
                ),
                "recovery_latency_ms": percentile_summary(case_latencies),
            }
        )

    return {
        "matrix_run_count": len(matrix_runs),
        "total_case_executions": total_cases,
        "passed_case_executions": passed_cases,
        "policy_correct_recovery_rate": round(passed_cases / total_cases, 4)
        if total_cases
        else 0.0,
        "expected_provider_requests": expected_requests,
        "actual_provider_requests": actual_requests,
        "provider_request_amplification": round(actual_requests / expected_requests, 4)
        if expected_requests
        else None,
        "expected_provider_effect_instances": expected_effects,
        "actual_provider_effect_instances": actual_effects,
        "unexpected_effect_case_count": unexpected_effect_cases,
        "unexpected_extra_effect_instances": unexpected_extra_effects,
        "duplicate_case_count": duplicate_cases,
        "duplicate_effect_instances": duplicate_effects,
        "duplicate_case_rate": round(duplicate_cases / total_cases, 4) if total_cases else 0.0,
        "needs_human_case_count": needs_human_cases,
        "needs_human_rate": round(needs_human_cases / total_cases, 4) if total_cases else 0.0,
        "committed_case_count": committed_cases,
        "committed_case_rate": round(committed_cases / total_cases, 4) if total_cases else 0.0,
        "lookup_status_counts": lookup_counts,
        "recovery_latency_ms": percentile_summary(latencies),
        "per_case": per_case_summary,
    }


def run_reliability_benchmark(config: ReliabilityBenchmarkConfig) -> dict[str, Any]:
    """Repeat the v3 matrix and summarize reliability, amplification, and latency."""

    started_unix = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    root = config.work_dir / f"benchmark-{uuid.uuid4().hex}"
    root.mkdir(parents=True, exist_ok=False)

    normal_path = _run_normal_path_benchmark(config=config, root=root)
    matrix_runs: list[dict[str, Any]] = []
    all_results: list[FaultMatrixResult] = []
    for repetition in range(config.repetitions):
        run_seed = config.seed + repetition
        matrix_config = FaultMatrixConfig(
            oracle_url=config.oracle_url,
            work_dir=root / "matrices",
            lease_ttl_seconds=config.lease_ttl_seconds,
            process_timeout_seconds=config.process_timeout_seconds,
            http_timeout_seconds=config.http_timeout_seconds,
            eventual_lookup_lag_seconds=config.eventual_lookup_lag_seconds,
            seed=run_seed,
        )
        matrix_started = time.perf_counter()
        report = run_fault_matrix(matrix_config)
        matrix_elapsed_ms = (time.perf_counter() - matrix_started) * 1_000
        all_results.extend(report.results)
        matrix_runs.append(
            {
                "repetition": repetition + 1,
                "seed": run_seed,
                "passed": report.passed,
                "case_count": len(report.results),
                "elapsed_ms": round(matrix_elapsed_ms, 3),
                "report_path": str(report.report_path.relative_to(root)),
            }
        )

    summary = _aggregate_matrix_results(matrix_runs, all_results)
    finished_unix = time.time()
    benchmark_report = {
        "schema_version": 1,
        "report_type": "plugpull_reliability_benchmark",
        "started_at_unix": started_unix,
        "completed_at_unix": finished_unix,
        "duration_seconds": round(finished_unix - started_unix, 3),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
        },
        "configuration": asdict(config) | {"work_dir": str(config.work_dir)},
        "normal_path_overhead": normal_path,
        "repetitions": matrix_runs,
        "summary": summary,
        "passed": (
            len(all_results) == config.repetitions * 9
            and all(run["passed"] for run in matrix_runs)
            and summary["unexpected_extra_effect_instances"] == 0
            and summary["duplicate_effect_instances"] == 0
        ),
    }
    report_path = root / "benchmark-report.json"
    benchmark_report["report_path"] = str(report_path)
    report_path.write_text(
        json.dumps(benchmark_report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return benchmark_report
