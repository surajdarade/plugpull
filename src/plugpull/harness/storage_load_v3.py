"""Cross-backend storage load, latency, and resource benchmark.

V3 complements the V2 correctness/fault matrix with controlled steady-state load.
It measures the current storage implementations as shipped; it does not tune
SQLite or add connection pooling to PostgreSQL.

Run with ``python -m plugpull.harness.storage_load_v3``.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Lock
from typing import Any
from uuid import uuid4

from plugpull.core.clock import SystemClock
from plugpull.core.state_machine import EffectState
from plugpull.core.storage import Storage
from plugpull.core.types import (
    BudgetRequest,
    Claim,
    ContractClass,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.harness.benchmark import percentile_summary
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-load-v3"
WORKLOADS = ("plain_lifecycle", "shared_budget_contention")
DEFAULT_WORKERS = (1, 2, 4, 8, 16, 32)
LATENCY_STAGES = (
    "record_intent",
    "policy_decision",
    "claim_execution",
    "complete",
    "end_to_end",
)


def parse_workers(value: str) -> tuple[int, ...]:
    """Parse a comma-separated list of distinct positive worker counts."""

    try:
        workers = tuple(int(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError("workers must be comma-separated integers") from exc
    if not workers or any(item < 1 or item > 256 for item in workers):
        raise argparse.ArgumentTypeError("workers must contain values between 1 and 256")
    if len(set(workers)) != len(workers):
        raise argparse.ArgumentTypeError("worker counts must be unique")
    return workers


def _validate_positive_int(name: str, value: int, *, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be between 1 and {maximum}")


def _current_rss_bytes() -> int | None:
    """Return current process RSS without adding a mandatory third-party dependency."""

    try:
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes

            class ProcessMemoryCounters(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            psapi = ctypes.WinDLL("psapi", use_last_error=True)
            kernel32.GetCurrentProcess.restype = ctypes.c_void_p
            psapi.GetProcessMemoryInfo.argtypes = (
                ctypes.c_void_p,
                ctypes.POINTER(ProcessMemoryCounters),
                wintypes.DWORD,
            )
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            process = kernel32.GetCurrentProcess()
            ok = psapi.GetProcessMemoryInfo(process, ctypes.byref(counters), counters.cb)
            return int(counters.WorkingSetSize) if ok else None
        if Path("/proc/self/statm").exists():
            resident_pages = int(Path("/proc/self/statm").read_text().split()[1])
            return resident_pages * os.sysconf("SC_PAGE_SIZE")
        try:
            import psutil  # type: ignore[import-not-found]

            return int(psutil.Process().memory_info().rss)
        except ImportError:
            return None
    except (OSError, AttributeError, ValueError, IndexError):
        return None


def _query_rows(
    storage: Any, statement: str, parameters: tuple[Any, ...] = ()
) -> list[dict[str, Any]]:
    with storage.connection() as connection:
        return [dict(row) for row in connection.execute(statement, parameters).fetchall()]


def _database_size_bytes(storage: Storage, backend: str, sqlite_path: Path | None) -> int:
    if backend == "sqlite":
        if sqlite_path is None:
            raise ValueError("sqlite_path is required for SQLite size measurement")
        candidates = (
            sqlite_path,
            Path(f"{sqlite_path}-wal"),
            Path(f"{sqlite_path}-shm"),
        )
        return sum(path.stat().st_size for path in candidates if path.exists())

    schema = getattr(storage, "schema", None)
    if not isinstance(schema, str):
        raise TypeError("PostgreSQL storage does not expose its schema name")
    rows = _query_rows(
        storage,
        """SELECT COALESCE(
                   SUM(
                       pg_total_relation_size(
                           quote_ident(schemaname) || '.' || quote_ident(tablename)
                       )
                   ),
                   0
               ) AS total_bytes
           FROM pg_tables WHERE schemaname = ?""",
        (schema,),
    )
    return int(rows[0]["total_bytes"]) if rows else 0


def _effect_spec(
    *, run_id: str, workload: str, worker_id: int, operation: int, seed: int
) -> EffectSpec:
    effect_key = f"{run_id}/root/storage_load/{worker_id}/{operation}"
    return EffectSpec(
        effect_key=effect_key,
        run_id=run_id,
        scope_path="root",
        tool="storage_load_effect",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=f"load-key-{seed}-{workload}-{worker_id}-{operation}",
        args_fingerprint=f"load-args-{seed}-{workload}-{worker_id}-{operation}",
        args_redacted={"worker": worker_id, "operation": operation, "seed": seed},
    )


def _execute_effect(
    storage: Storage,
    *,
    run_id: str,
    workload: str,
    worker_id: int,
    operation: int,
    seed: int,
    budget_key: str | None,
    budget_limit: float,
) -> dict[str, float]:
    spec = _effect_spec(
        run_id=run_id,
        workload=workload,
        worker_id=worker_id,
        operation=operation,
        seed=seed,
    )
    end_to_end_started = time.perf_counter_ns()
    budget_requests = (
        [BudgetRequest(budget_key, 1.0, 0.0, budget_limit)] if budget_key is not None else []
    )

    started = time.perf_counter_ns()
    record = storage.record_intent(spec, budget_requests)
    intent_ms = (time.perf_counter_ns() - started) / 1_000_000.0
    effect = record.effect

    started = time.perf_counter_ns()
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "storage-load-v3", "benchmark"),
    )
    policy_ms = (time.perf_counter_ns() - started) / 1_000_000.0

    started = time.perf_counter_ns()
    claim = storage.claim_execution(effect.effect_id, f"load-worker-{worker_id}", ttl=120.0)
    claim_ms = (time.perf_counter_ns() - started) / 1_000_000.0
    if not isinstance(claim, Claim):
        raise AssertionError(f"Load effect did not acquire an execution claim: {claim!r}")

    started = time.perf_counter_ns()
    completed = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"worker": worker_id, "operation": operation, "seed": seed},
            provider_ref=f"load-provider-{seed}-{worker_id}-{operation}",
        ),
    )
    complete_ms = (time.perf_counter_ns() - started) / 1_000_000.0
    if not isinstance(completed, EffectRecord) or completed.state is not EffectState.COMMITTED:
        raise AssertionError(f"Load effect did not commit: {completed!r}")

    end_to_end_ms = (time.perf_counter_ns() - end_to_end_started) / 1_000_000.0
    return {
        "record_intent": intent_ms,
        "policy_decision": policy_ms,
        "claim_execution": claim_ms,
        "complete": complete_ms,
        "end_to_end": end_to_end_ms,
    }


def _run_profile(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    workload: str,
    seed: int,
    workers: int,
    operations_per_worker: int,
    warmup_per_worker: int,
    initialize_ms: float,
) -> dict[str, Any]:
    total_measured = workers * operations_per_worker
    total_warmup = workers * warmup_per_worker
    run_id = f"plugpull-load-v3-{seed}-{workload}-{workers}"
    budget_key = f"load-budget-{run_id}" if workload == "shared_budget_contention" else None
    budget_limit = float(total_measured + total_warmup + 1)
    storage.begin_run(run_id, f"storage-load-v3:{seed}:{workload}:{workers}")

    # Warm-up uses the same transaction path but is excluded from measured samples.
    for worker_id in range(workers):
        for operation in range(warmup_per_worker):
            _execute_effect(
                storage,
                run_id=run_id,
                workload=workload,
                worker_id=worker_id + 10_000,
                operation=operation,
                seed=seed,
                budget_key=budget_key,
                budget_limit=budget_limit,
            )

    database_bytes_before = _database_size_bytes(storage, backend, sqlite_path)
    samples: dict[str, list[float]] = {stage: [] for stage in LATENCY_STAGES}
    sample_lock = Lock()
    start_gate = Barrier(workers + 1)

    def worker_task(worker_id: int) -> int:
        local_samples: dict[str, list[float]] = {stage: [] for stage in LATENCY_STAGES}
        start_gate.wait(timeout=120.0)
        for operation in range(operations_per_worker):
            observed = _execute_effect(
                storage,
                run_id=run_id,
                workload=workload,
                worker_id=worker_id,
                operation=operation,
                seed=seed,
                budget_key=budget_key,
                budget_limit=budget_limit,
            )
            for stage, value in observed.items():
                local_samples[stage].append(value)
        with sample_lock:
            for stage, values in local_samples.items():
                samples[stage].extend(values)
        return operations_per_worker

    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="plugpull-load-v3") as pool:
        futures = [pool.submit(worker_task, worker_id) for worker_id in range(workers)]
        cpu_before = time.process_time()
        rss_before = _current_rss_bytes()
        wall_started_ns = time.perf_counter_ns()
        start_gate.wait(timeout=120.0)
        completed_effects = sum(future.result() for future in futures)
    elapsed_ms = (time.perf_counter_ns() - wall_started_ns) / 1_000_000.0
    cpu_seconds = time.process_time() - cpu_before
    rss_after = _current_rss_bytes()
    database_bytes_after = _database_size_bytes(storage, backend, sqlite_path)

    verification_started_ns = time.perf_counter_ns()
    integrity = storage.verify_integrity()
    counts = {
        name: int(_query_rows(storage, f"SELECT COUNT(*) AS count FROM {table}")[0]["count"])
        for name, table in (
            ("effects", "pp_effects"),
            ("attempts", "pp_attempts"),
            ("events", "pp_events"),
        )
    }
    committed = int(
        _query_rows(
            storage,
            "SELECT COUNT(*) AS count FROM pp_effects WHERE state = 'COMMITTED'",
        )[0]["count"]
    )
    budget_rows = _query_rows(
        storage,
        "SELECT COALESCE(SUM(held), 0) AS held, COALESCE(SUM(consumed), 0) AS consumed, "
        "COUNT(*) AS row_count FROM pp_budgets",
    )
    hold_rows = _query_rows(
        storage,
        "SELECT COUNT(*) AS count FROM pp_budget_holds",
    )
    budget_snapshot = {
        "row_count": int(budget_rows[0]["row_count"]),
        "held": float(budget_rows[0]["held"]),
        "consumed": float(budget_rows[0]["consumed"]),
        "hold_count": int(hold_rows[0]["count"]),
    }
    verification_ms = (time.perf_counter_ns() - verification_started_ns) / 1_000_000.0
    expected_effects = total_measured + total_warmup
    if not integrity.ok:
        raise RuntimeError(f"{backend} integrity failed: {integrity.violations}")
    if counts["effects"] != expected_effects or committed != expected_effects:
        raise AssertionError(
            f"{backend} expected {expected_effects} committed effects, observed {counts}"
        )
    if counts["attempts"] != expected_effects:
        raise AssertionError(
            f"{backend} expected {expected_effects} attempts, observed {counts['attempts']}"
        )
    if budget_key is not None:
        if (
            budget_snapshot["row_count"] != 1
            or budget_snapshot["hold_count"] != expected_effects
            or budget_snapshot["held"] != 0.0
            or budget_snapshot["consumed"] != float(expected_effects)
        ):
            raise AssertionError(f"{backend} shared budget did not reconcile: {budget_snapshot}")
    elif budget_snapshot["row_count"] != 0 or budget_snapshot["hold_count"] != 0:
        raise AssertionError(f"{backend} created unexpected budget records: {budget_snapshot}")

    for stage, values in samples.items():
        if len(values) != completed_effects:
            raise AssertionError(
                f"{backend} recorded {len(values)} {stage} samples for "
                f"{completed_effects} completed effects"
            )
    latency = {stage: percentile_summary(values) for stage, values in samples.items()}
    elapsed_seconds = elapsed_ms / 1_000.0
    diagnostics: dict[str, Any] | None = None
    pragma: dict[str, Any] | None = None
    if isinstance(storage, SQLiteStorage):
        snapshot = storage.diagnostics_snapshot()
        diagnostics = {
            key: snapshot[key]
            for key in (
                "connections_opened",
                "connection_reuses",
                "transactions_committed",
                "transactions_rolled_back",
                "sqlite_busy_errors",
                "max_active_connection_contexts",
                "connection_mode",
                "writer_coordination",
            )
            if key in snapshot
        }
        pragma = storage.pragma_snapshot()

    return {
        "backend": backend,
        "workload": workload,
        "seed": seed,
        "workers": workers,
        "operations_per_worker": operations_per_worker,
        "warmup_per_worker": warmup_per_worker,
        "warmup_effects": total_warmup,
        "measured_effects": completed_effects,
        "initialize_ms": round(initialize_ms, 3),
        "elapsed_ms": round(elapsed_ms, 3),
        "throughput": {
            "effects_per_second": round(completed_effects / elapsed_seconds, 3),
            "storage_transactions_per_second": round((completed_effects * 4) / elapsed_seconds, 3),
        },
        "latency_ms": latency,
        "resources": {
            "process_cpu_seconds": round(cpu_seconds, 6),
            "process_cpu_utilization_pct": round(cpu_seconds / elapsed_seconds * 100.0, 2),
            "rss_before_bytes": rss_before,
            "rss_after_bytes": rss_after,
            "rss_delta_bytes": (
                None if rss_before is None or rss_after is None else rss_after - rss_before
            ),
            "database_bytes_before": database_bytes_before,
            "database_bytes_after": database_bytes_after,
            "database_bytes_growth": database_bytes_after - database_bytes_before,
            "verification_ms": round(verification_ms, 3),
        },
        "counts": {
            **counts,
            "committed_effects": committed,
            "integrity_ok": integrity.ok,
            "integrity_violations": list(integrity.violations),
        },
        "budget": budget_snapshot,
        "sqlite_diagnostics": diagnostics,
        "sqlite_pragmas": pragma,
    }


def _run_sqlite_profile(
    database: Path,
    *,
    workload: str,
    seed: int,
    workers: int,
    operations_per_worker: int,
    warmup_per_worker: int,
) -> dict[str, Any]:
    storage = SQLiteStorage(
        database, clock=SystemClock(), settle_window_seconds=10.0, max_attempts=3
    )
    try:
        initialize_started = time.perf_counter_ns()
        storage.initialize()
        initialize_ms = (time.perf_counter_ns() - initialize_started) / 1_000_000.0
        return _run_profile(
            storage,
            backend="sqlite",
            sqlite_path=database,
            workload=workload,
            seed=seed,
            workers=workers,
            operations_per_worker=operations_per_worker,
            warmup_per_worker=warmup_per_worker,
            initialize_ms=initialize_ms,
        )
    finally:
        storage.close()


def _run_postgres_profile(
    dsn: str,
    *,
    workload: str,
    seed: int,
    workers: int,
    operations_per_worker: int,
    warmup_per_worker: int,
) -> dict[str, Any]:
    from plugpull.storage.postgres import PostgresStorage

    schema = f"plugpull_loadv3_{uuid4().hex[:16]}"
    storage = PostgresStorage(
        dsn,
        clock=SystemClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
        schema=schema,
    )
    try:
        initialize_started = time.perf_counter_ns()
        storage.initialize()
        initialize_ms = (time.perf_counter_ns() - initialize_started) / 1_000_000.0
        return _run_profile(
            storage,
            backend="postgres",
            sqlite_path=None,
            workload=workload,
            seed=seed,
            workers=workers,
            operations_per_worker=operations_per_worker,
            warmup_per_worker=warmup_per_worker,
            initialize_ms=initialize_ms,
        )
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def _semantic_summary(profile: dict[str, Any]) -> dict[str, Any]:
    return {
        "measured_effects": profile["measured_effects"],
        "warmup_effects": profile["warmup_effects"],
        "effects": profile["counts"]["effects"],
        "committed_effects": profile["counts"]["committed_effects"],
        "attempts": profile["counts"]["attempts"],
        "events": profile["counts"]["events"],
        "integrity_ok": profile["counts"]["integrity_ok"],
        "budget": profile["budget"],
    }


def _summarize_trials(values: list[float]) -> dict[str, float | int | None]:
    return percentile_summary(values)


def _aggregate_profiles(profiles: list[dict[str, Any]], backend: str) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for profile in profiles:
        if profile["backend"] == backend:
            grouped[(profile["workload"], profile["workers"])].append(profile)

    results: list[dict[str, Any]] = []
    for (workload, workers), trials in sorted(grouped.items()):
        latency_summary: dict[str, Any] = {}
        for stage in LATENCY_STAGES:
            for percentile in ("p50", "p95", "p99"):
                observed = [
                    float(trial["latency_ms"][stage][percentile])
                    for trial in trials
                    if trial["latency_ms"][stage][percentile] is not None
                ]
                latency_summary.setdefault(stage, {})[percentile] = (
                    _summarize_trials(observed)["p50"] if observed else None
                )
        result = {
            "backend": backend,
            "workload": workload,
            "workers": workers,
            "repetitions": len(trials),
            "effects_per_second_median": _summarize_trials(
                [float(trial["throughput"]["effects_per_second"]) for trial in trials]
            )["p50"],
            "storage_transactions_per_second_median": _summarize_trials(
                [float(trial["throughput"]["storage_transactions_per_second"]) for trial in trials]
            )["p50"],
            "latency_ms_trial_percentile_medians": latency_summary,
            "process_cpu_seconds_median": _summarize_trials(
                [float(trial["resources"]["process_cpu_seconds"]) for trial in trials]
            )["p50"],
            "database_bytes_growth_median": _summarize_trials(
                [float(trial["resources"]["database_bytes_growth"]) for trial in trials]
            )["p50"],
        }
        results.append(result)
    return results


def run_storage_load_v3(
    *,
    postgres_dsn: str,
    seed: int = 20261229,
    repetitions: int = 3,
    workers: tuple[int, ...] = DEFAULT_WORKERS,
    operations_per_worker: int = 10,
    warmup_per_worker: int = 2,
    workloads: tuple[str, ...] = WORKLOADS,
) -> dict[str, Any]:
    """Run repeated SQLite/PostgreSQL load profiles and compare semantic invariants."""

    if not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for a cross-backend load result")
    _validate_positive_int("repetitions", repetitions, maximum=20)
    _validate_positive_int("operations_per_worker", operations_per_worker, maximum=100_000)
    if isinstance(warmup_per_worker, bool) or not isinstance(warmup_per_worker, int):
        raise ValueError("warmup_per_worker must be a non-negative integer")
    if not 0 <= warmup_per_worker <= 10_000:
        raise ValueError("warmup_per_worker must be between 0 and 10000")
    if not workers or len(set(workers)) != len(workers):
        raise ValueError("workers must be a non-empty sequence of unique counts")
    if any(
        isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 256
        for value in workers
    ):
        raise ValueError("worker counts must be integers between 1 and 256")
    if (
        not workloads
        or len(set(workloads)) != len(workloads)
        or any(workload not in WORKLOADS for workload in workloads)
    ):
        raise ValueError(f"workloads must be unique values from {WORKLOADS}")
    if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed <= 2_147_483_647:
        raise ValueError("seed must be an integer between 0 and 2147483647")

    profiles: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="plugpull-storage-load-v3-") as temporary:
        root = Path(temporary)
        for repetition in range(repetitions):
            current_seed = seed + repetition
            for worker_index, worker_count in enumerate(workers):
                for workload_index, workload in enumerate(workloads):
                    run_key = f"seed-{current_seed}:{workload}:workers-{worker_count}"
                    sqlite_path = root / f"sqlite-{current_seed}-{workload}-{worker_count}.db"
                    run_specs = (
                        ("sqlite", "postgres")
                        if (repetition + worker_index + workload_index) % 2 == 0
                        else ("postgres", "sqlite")
                    )
                    pair: dict[str, dict[str, Any]] = {}
                    for backend in run_specs:
                        if backend == "sqlite":
                            profile = _run_sqlite_profile(
                                sqlite_path,
                                workload=workload,
                                seed=current_seed,
                                workers=worker_count,
                                operations_per_worker=operations_per_worker,
                                warmup_per_worker=warmup_per_worker,
                            )
                        else:
                            profile = _run_postgres_profile(
                                postgres_dsn,
                                workload=workload,
                                seed=current_seed,
                                workers=worker_count,
                                operations_per_worker=operations_per_worker,
                                warmup_per_worker=warmup_per_worker,
                            )
                        profiles.append(profile)
                        pair[backend] = profile
                    sqlite_semantics = _semantic_summary(pair["sqlite"])
                    postgres_semantics = _semantic_summary(pair["postgres"])
                    differences = [
                        key
                        for key in sqlite_semantics
                        if sqlite_semantics[key] != postgres_semantics[key]
                    ]
                    comparisons.append(
                        {
                            "profile": run_key,
                            "status": "PASS" if not differences else "MISMATCH",
                            "difference_fields": differences,
                            "sqlite": sqlite_semantics,
                            "postgres": postgres_semantics,
                        }
                    )

    aggregates = {
        backend: _aggregate_profiles(profiles, backend) for backend in ("sqlite", "postgres")
    }
    ratios: list[dict[str, Any]] = []
    sqlite_aggregate = {(item["workload"], item["workers"]): item for item in aggregates["sqlite"]}
    postgres_aggregate = {
        (item["workload"], item["workers"]): item for item in aggregates["postgres"]
    }
    for key in sorted(set(sqlite_aggregate) & set(postgres_aggregate)):
        sqlite_item = sqlite_aggregate[key]
        postgres_item = postgres_aggregate[key]
        sqlite_throughput = sqlite_item["effects_per_second_median"]
        postgres_throughput = postgres_item["effects_per_second_median"]
        sqlite_p95 = sqlite_item["latency_ms_trial_percentile_medians"]["end_to_end"]["p95"]
        postgres_p95 = postgres_item["latency_ms_trial_percentile_medians"]["end_to_end"]["p95"]
        ratios.append(
            {
                "workload": key[0],
                "workers": key[1],
                "postgres_to_sqlite_effect_throughput_ratio": (
                    round(float(postgres_throughput) / float(sqlite_throughput), 4)
                    if sqlite_throughput and postgres_throughput is not None
                    else None
                ),
                "postgres_to_sqlite_end_to_end_p95_ratio": (
                    round(float(postgres_p95) / float(sqlite_p95), 4)
                    if sqlite_p95 and postgres_p95 is not None
                    else None
                ),
            }
        )

    passed = sum(item["status"] == "PASS" for item in comparisons)
    failed = len(comparisons) - passed
    return {
        "schema_version": 1,
        "suite": SUITE_NAME,
        "seed": seed,
        "repetitions": repetitions,
        "seeds": [seed + index for index in range(repetitions)],
        "workers": list(workers),
        "operations_per_worker": operations_per_worker,
        "warmup_per_worker": warmup_per_worker,
        "workloads": list(workloads),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "sqlite_version": sqlite3.sqlite_version,
        },
        "methodology": {
            "backend_order": "alternates by repetition, worker level and workload",
            "sqlite_connection_mode": "ephemeral; sqlite_native writer coordination",
            "postgres_connection_mode": "fresh connection per storage operation; no pool",
            "measured_storage_transactions_per_effect": 4,
            "percentiles": "nearest-rank; stage percentile medians are medians across repetitions",
            "performance_is_not_a_parity_gate": True,
        },
        "comparison": {
            "profile_count": len(comparisons),
            "passed": passed,
            "failed": failed,
            "all_passed": failed == 0,
            "profiles": comparisons,
        },
        "aggregates": aggregates,
        "backend_ratios": ratios,
        "trials": profiles,
        "interpretation": (
            "Throughput, latency, CPU and storage footprint are workload- and "
            "environment-specific. Use repeated trials and matching hardware/configuration "
            "before drawing general conclusions."
        ),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Measure SQLite/PostgreSQL storage throughput, latency and resource use."
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"),
        help="PostgreSQL DSN (defaults to PLUGPULL_TEST_POSTGRES_DSN)",
    )
    parser.add_argument("--seed", type=int, default=20261229)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--workers", type=parse_workers, default=DEFAULT_WORKERS)
    parser.add_argument("--operations-per-worker", type=int, default=10)
    parser.add_argument("--warmup-per-worker", type=int, default=2)
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-load-v3/report.json"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN or pass --postgres-dsn."
        )
    workloads = tuple(item.strip() for item in args.workloads.split(",") if item.strip())
    report = run_storage_load_v3(
        postgres_dsn=args.postgres_dsn,
        seed=args.seed,
        repetitions=args.repetitions,
        workers=args.workers,
        operations_per_worker=args.operations_per_worker,
        warmup_per_worker=args.warmup_per_worker,
        workloads=workloads,
    )
    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    comparison = report["comparison"]
    print(f"Suite: {report['suite']}")
    print(f"Seeds: {', '.join(str(value) for value in report['seeds'])}")
    print(f"Workers: {', '.join(str(value) for value in report['workers'])}")
    print(
        f"Profiles: {comparison['passed']}/{comparison['profile_count']} passed; "
        f"{comparison['failed']} mismatched"
    )
    for aggregate_backend in ("sqlite", "postgres"):
        for item in report["aggregates"][aggregate_backend]:
            print(
                f"{aggregate_backend} {item['workload']} workers={item['workers']}: "
                f"{item['effects_per_second_median']} effects/s; "
                "end-to-end p95="
                f"{item['latency_ms_trial_percentile_medians']['end_to_end']['p95']} ms"
            )
    print(f"Report: {output}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
