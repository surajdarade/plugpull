"""Unified orchestration for PlugPull's reliability fault matrix v1.

This runner composes the existing crash-point, concurrent-dispatch, concurrent
refund-crash, and multi-step receipt-crash experiments. It does not implement a
second worker or scoring system: each underlying experiment remains the source
of truth for its own detailed report, while this module adds one aggregate view.
"""

from __future__ import annotations

import json
import math
import platform
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from plugpull.harness.concurrent_crash_recovery import (
    ConcurrentCrashRecoveryBenchmarkConfig,
    run_concurrent_crash_recovery_benchmark,
)
from plugpull.harness.concurrency_reliability import (
    ConcurrentEffectBenchmarkConfig,
    run_concurrent_effect_benchmark,
)
from plugpull.harness.matrix import (
    FaultMatrixConfig,
    _admin_headers,
    _request_json,
    run_fault_matrix,
)


@dataclass(frozen=True, slots=True)
class UnifiedReliabilityMatrixConfig:
    """Configuration for the complete, deterministic reliability suite."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (2, 4, 8)
    seed: int = 20261233
    lease_ttl_seconds: float = 0.5
    process_timeout_seconds: float = 30.0
    http_timeout_seconds: float = 10.0
    eventual_lookup_lag_seconds: float = 60.0
    provider_delay_seconds: float = 0.2
    crash_lease_ttl_seconds: float = 1.5
    crash_provider_start_delay_seconds: float = 0.4
    agent_process_timeout_seconds: float = 120.0
    agent_http_timeout_seconds: float = 10.0
    agent_step_timeout_seconds: float = 45.0
    storage_writer_coordination: Literal["sqlite_native", "dedicated_queue"] = "sqlite_native"
    results_log_path: Path | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http://"):
            raise ValueError("oracle_url must be an http:// URL")
        if not self.concurrency_levels:
            raise ValueError("concurrency_levels must not be empty")
        if len(set(self.concurrency_levels)) != len(self.concurrency_levels):
            raise ValueError("concurrency_levels must not contain duplicates")
        if any(
            isinstance(level, bool) or not isinstance(level, int) or not 2 <= level <= 64
            for level in self.concurrency_levels
        ):
            raise ValueError("concurrency levels must be integers between 2 and 64")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if self.storage_writer_coordination not in {"sqlite_native", "dedicated_queue"}:
            raise ValueError("unsupported SQLite writer coordination")
        positive_timings = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
            self.eventual_lookup_lag_seconds,
            self.provider_delay_seconds,
            self.crash_lease_ttl_seconds,
            self.crash_provider_start_delay_seconds,
            self.agent_process_timeout_seconds,
            self.agent_http_timeout_seconds,
            self.agent_step_timeout_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in positive_timings):
            raise ValueError("all unified matrix timing values must be positive")
        if self.crash_lease_ttl_seconds <= self.crash_provider_start_delay_seconds + 0.2:
            raise ValueError("crash lease TTL must exceed provider start delay by at least 0.2s")
        if self.agent_step_timeout_seconds <= (
            self.crash_lease_ttl_seconds + self.crash_provider_start_delay_seconds + 1.0
        ):
            raise ValueError("agent step timeout is too short for the crash/recovery window")
        if self.agent_process_timeout_seconds <= 2 * self.agent_step_timeout_seconds:
            raise ValueError("agent process timeout must exceed twice the step timeout")


class UnifiedReliabilityMatrixError(RuntimeError):
    """Raised when the unified matrix cannot establish its Oracle preconditions."""


def _capture_oracle_config(config: UnifiedReliabilityMatrixConfig) -> dict[str, Any]:
    base = config.oracle_url.rstrip("/")
    status, health = _request_json(
        "GET", f"{base}/health", timeout=config.http_timeout_seconds
    )
    if status != 200 or health.get("status") != "ok":
        raise UnifiedReliabilityMatrixError(
            f"Effect Oracle health check failed: HTTP {status}, {health!r}"
        )

    status, body = _request_json(
        "GET",
        f"{base}/admin/config",
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    previous = body.get("config")
    if status != 200 or not isinstance(previous, dict):
        raise UnifiedReliabilityMatrixError(
            "Cannot capture the Oracle configuration; check admin permissions."
        )
    return previous


def _restore_oracle_config(
    config: UnifiedReliabilityMatrixConfig,
    previous: dict[str, Any],
) -> None:
    status, body = _request_json(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        payload=previous,
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or body.get("status") != "configured":
        raise UnifiedReliabilityMatrixError(
            f"Could not restore the original Oracle configuration: HTTP {status}, {body!r}"
        )


def _case_row(
    *,
    suite_id: str,
    case_id: str,
    passed: bool,
    provider_requests: int | None = None,
    provider_effect_instances: int | None = None,
    worker_count: int | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "suite_id": suite_id,
        "case_id": case_id,
        "passed": passed,
    }
    if provider_requests is not None:
        row["provider_requests"] = provider_requests
    if provider_effect_instances is not None:
        row["provider_effect_instances"] = provider_effect_instances
    if worker_count is not None:
        row["worker_count"] = worker_count
    if details:
        row["details"] = details
    return row


def _summarize_fault_matrix(report: Any) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    raw = report.to_dict()
    rows: list[dict[str, Any]] = []
    for item in raw.get("results", []):
        case = item.get("case", {})
        score = item.get("score", {})
        case_id = str(case.get("case_id", "unknown"))
        rows.append(
            _case_row(
                suite_id="crash_point_reconciliation",
                case_id=case_id,
                passed=bool(score.get("passed")),
                provider_requests=_optional_int(score.get("actual_provider_requests")),
                provider_effect_instances=_optional_int(
                    score.get("actual_effect_instances")
                ),
                details={
                    "crash_point": case.get("crash_point"),
                    "lookup_mode": case.get("lookup_mode"),
                    "local_state": score.get("actual_local_state"),
                    "reason": score.get("reason"),
                },
            )
        )
    summary = {
        "suite_id": "crash_point_reconciliation",
        "report_type": raw.get("report_type"),
        "passed": bool(raw.get("passed")),
        "case_count": len(rows),
        "passed_case_count": sum(row["passed"] for row in rows),
        "seed": raw.get("execution_seed"),
        "report_path": str(report.report_path),
    }
    return summary, rows


def _summarize_concurrency_report(
    report: dict[str, Any], *, suite_id: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    for item in report.get("results", []):
        worker_count = _optional_int(item.get("worker_count"))
        rows.append(
            _case_row(
                suite_id=suite_id,
                case_id=f"workers_{worker_count}",
                passed=bool(item.get("passed")),
                provider_requests=_optional_int(item.get("provider_request_count")),
                provider_effect_instances=_optional_int(
                    item.get("provider_effect_instance_count")
                ),
                worker_count=worker_count,
                details={
                    "duration_ms": item.get("duration_ms"),
                    "suppressed_invocations": item.get("suppressed_invocations"),
                    "ledger_states": item.get("ledger_states"),
                },
            )
        )
    summary = {
        "suite_id": suite_id,
        "report_type": report.get("report_type"),
        "passed": bool(report.get("passed")),
        "case_count": len(rows),
        "passed_case_count": sum(row["passed"] for row in rows),
        "seed": report.get("seed"),
        "report_path": report.get("report_path"),
        "oracle_config_restored": report.get("oracle_config_restored", True),
    }
    return summary, rows


def _optional_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def run_unified_reliability_matrix(
    config: UnifiedReliabilityMatrixConfig,
) -> dict[str, Any]:
    """Run all current reliability experiments and write one aggregate report.

    The detailed sub-reports remain independently reproducible. This aggregate
    records one row per matrix cell and restores the Oracle's original
    configuration after all suites, including when an individual suite raises.
    """

    execution_id = uuid.uuid4().hex
    started_at = time.time()
    started = time.perf_counter()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    root = config.work_dir / f"unified-reliability-matrix-{execution_id}"
    root.mkdir(parents=True, exist_ok=False)
    previous_oracle_config = _capture_oracle_config(config)

    suite_summaries: list[dict[str, Any]] = []
    case_rows: list[dict[str, Any]] = []
    execution_errors: list[dict[str, str]] = []

    def record_error(suite_id: str, exc: Exception) -> None:
        message = f"{type(exc).__name__}: {exc}"
        execution_errors.append({"suite_id": suite_id, "error": message})
        case_rows.append(
            _case_row(
                suite_id=suite_id,
                case_id="suite_execution_error",
                passed=False,
                details={"error": message},
            )
        )
        suite_summaries.append(
            {
                "suite_id": suite_id,
                "status": "error",
                "passed": False,
                "case_count": 1,
                "passed_case_count": 0,
                "error": message,
            }
        )

    try:
        suite_id = "crash_point_reconciliation"
        try:
            matrix_report = run_fault_matrix(
                FaultMatrixConfig(
                    oracle_url=config.oracle_url,
                    work_dir=root / "01-crash-point-reconciliation",
                    lease_ttl_seconds=config.lease_ttl_seconds,
                    process_timeout_seconds=config.process_timeout_seconds,
                    http_timeout_seconds=config.http_timeout_seconds,
                    eventual_lookup_lag_seconds=config.eventual_lookup_lag_seconds,
                    seed=config.seed,
                    storage_writer_coordination=config.storage_writer_coordination,
                )
            )
            summary, rows = _summarize_fault_matrix(matrix_report)
            suite_summaries.append(summary)
            case_rows.extend(rows)
        except Exception as exc:
            record_error(suite_id, exc)

        suite_id = "concurrent_effect_dispatch"
        try:
            dispatch_report = run_concurrent_effect_benchmark(
                ConcurrentEffectBenchmarkConfig(
                    oracle_url=config.oracle_url,
                    work_dir=root / "02-concurrent-effect-dispatch",
                    concurrency_levels=config.concurrency_levels,
                    seed=config.seed + 1,
                    provider_delay_seconds=config.provider_delay_seconds,
                    process_timeout_seconds=config.agent_process_timeout_seconds,
                    http_timeout_seconds=config.agent_http_timeout_seconds,
                    step_timeout_seconds=config.agent_step_timeout_seconds,
                    results_log_path=config.results_log_path,
                )
            )
            summary, rows = _summarize_concurrency_report(
                dispatch_report, suite_id=suite_id
            )
            suite_summaries.append(summary)
            case_rows.extend(rows)
        except Exception as exc:
            record_error(suite_id, exc)

        for crash_step, suite_id, seed_offset, directory in (
            ("refund", "concurrent_refund_crash_recovery", 2, "03-refund-crash-recovery"),
            ("receipt", "multi_step_receipt_crash_recovery", 3, "04-receipt-crash-recovery"),
        ):
            try:
                crash_report = run_concurrent_crash_recovery_benchmark(
                    ConcurrentCrashRecoveryBenchmarkConfig(
                        oracle_url=config.oracle_url,
                        work_dir=root / directory,
                        concurrency_levels=config.concurrency_levels,
                        seed=config.seed + seed_offset,
                        lease_ttl_seconds=config.crash_lease_ttl_seconds,
                        provider_start_delay_seconds=(
                            config.crash_provider_start_delay_seconds
                        ),
                        process_timeout_seconds=config.agent_process_timeout_seconds,
                        http_timeout_seconds=config.agent_http_timeout_seconds,
                        step_timeout_seconds=config.agent_step_timeout_seconds,
                        results_log_path=config.results_log_path,
                        crash_step=crash_step,  # type: ignore[arg-type]
                    )
                )
                summary, rows = _summarize_concurrency_report(
                    crash_report, suite_id=suite_id
                )
                suite_summaries.append(summary)
                case_rows.extend(rows)
            except Exception as exc:
                record_error(suite_id, exc)
    finally:
        oracle_restore_error: str | None = None
        try:
            _restore_oracle_config(config, previous_oracle_config)
        except Exception as exc:
            oracle_restore_error = f"{type(exc).__name__}: {exc}"

    completed_at = time.time()
    duration_seconds = time.perf_counter() - started
    passed_case_count = sum(row["passed"] for row in case_rows)
    provider_requests = sum(int(row.get("provider_requests", 0)) for row in case_rows)
    provider_effects = sum(
        int(row.get("provider_effect_instances", 0)) for row in case_rows
    )
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_unified_reliability_fault_matrix_v1",
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "completed_at_unix": completed_at,
        "duration_seconds": round(duration_seconds, 3),
        "oracle_url": config.oracle_url,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "seed": config.seed,
        "seed_plan": {
            "crash_point_reconciliation": config.seed,
            "concurrent_effect_dispatch": config.seed + 1,
            "concurrent_refund_crash_recovery": config.seed + 2,
            "multi_step_receipt_crash_recovery": config.seed + 3,
        },
        "concurrency_levels": list(config.concurrency_levels),
        "suite_count": len(suite_summaries),
        "case_count": len(case_rows),
        "passed_case_count": passed_case_count,
        "failed_case_count": len(case_rows) - passed_case_count,
        "total_provider_requests_across_independent_cases": provider_requests,
        "total_provider_effect_instances_across_independent_cases": provider_effects,
        "oracle_config_restored": oracle_restore_error is None,
        "oracle_config_restore_error": oracle_restore_error,
        "passed": (
            not execution_errors
            and oracle_restore_error is None
            and bool(case_rows)
            and passed_case_count == len(case_rows)
            and len(suite_summaries) == 4
        ),
        "execution_errors": execution_errors,
        "suites": suite_summaries,
        "cases": case_rows,
    }

    report_path = root / "unified-reliability-matrix-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )

    repository_root = Path(__file__).resolve().parents[3]
    log_path = config.results_log_path or (repository_root / "results" / "log.jsonl")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_entry = {
        "benchmark": "unified-reliability-fault-matrix-v1",
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "seed": config.seed,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "suite_count": report["suite_count"],
        "case_count": report["case_count"],
        "passed_case_count": report["passed_case_count"],
        "failed_case_count": report["failed_case_count"],
        "provider_request_count_across_independent_cases": provider_requests,
        "provider_effect_instance_count_across_independent_cases": provider_effects,
        "oracle_config_restored": report["oracle_config_restored"],
        "duration_seconds": report["duration_seconds"],
        "passed": report["passed"],
        "evidence": str(report_path.resolve().relative_to(repository_root))
        if report_path.resolve().is_relative_to(repository_root)
        else str(report_path.resolve()),
    }
    with log_path.open("a", encoding="utf-8") as stream:
        stream.write(
            json.dumps(log_entry, sort_keys=True, separators=(",", ":"), allow_nan=False)
            + "\n"
        )
    report["results_log_path"] = str(log_path)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    return report
