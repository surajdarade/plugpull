#!/usr/bin/env python3
"""Pre-registered SQLite EffectRuntime.prepare before/after benchmark.

The orchestrator runs one isolated worker process for every variant/repeat.
Workers import PlugPull from the selected git worktree, trace actual SQLite
BEGIN IMMEDIATE statements, and write one raw JSON file per repeat.

This benchmark intentionally has no tunable workload flags. Change the frozen
constants only by creating a new experiment version before collecting data.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import random
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

EXPERIMENT_ID = "sqlite-prepare-latency-v1-1"
EXPERIMENT_VERSION = "1.1"

BEFORE_COMMIT = "54e0aa19026ee38a7181fd565e6282754f681669"
AFTER_COMMIT = "fb47949dcdcbbcf93aa94dfcfa22fdd1a412efc2"

REPEATS = 30
SEQUENTIAL_OPERATIONS = 2_000
SEQUENTIAL_WARMUP = 200
CONCURRENT_THREADS = 8
CONCURRENT_OPERATIONS_PER_THREAD = 250
CONCURRENT_WARMUP = 200

BUSY_TIMEOUT_MS = 5_000
SETTLE_WINDOW_SECONDS = 30.0
MAX_ATTEMPTS = 5
BOOTSTRAP_ITERATIONS = 20_000
BOOTSTRAP_SEED = 20270101
WORKER_TIMEOUT_SECONDS = 900
PROGRESS_INTERVAL_SECONDS = 15

EXPECTED_TRANSACTIONS_PER_PREPARE = {"before": 4, "after": 1}
ROOT = Path(__file__).resolve().parents[1]
OUTPUT_RELATIVE = Path("artifacts/benchmark-runs/prepare-latency-v1-1")
LOG_RELATIVE = Path("results/log.jsonl")


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _git(root: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(root), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _nearest_rank(values: Sequence[float], percentile: float) -> float:
    ordered = sorted(values)
    if not ordered:
        raise ValueError("Cannot compute a percentile from an empty sample")
    index = max(0, math.ceil(percentile * len(ordered)) - 1)
    return ordered[index]


def _metrics(latencies_ns: Sequence[int], wall_ns: int) -> dict[str, float | int]:
    if not latencies_ns:
        raise ValueError("Benchmark produced no successful prepare latency samples")
    milliseconds = [value / 1_000_000 for value in latencies_ns]
    return {
        "sample_count": len(milliseconds),
        "p50_ms": statistics.median(milliseconds),
        "p95_ms": _nearest_rank(milliseconds, 0.95),
        "p99_ms": _nearest_rank(milliseconds, 0.99),
        "max_ms": max(milliseconds),
        "mean_ms": statistics.fmean(milliseconds),
        "throughput_ops_per_second": len(latencies_ns) / (wall_ns / 1_000_000_000),
        "wall_time_ms": wall_ns / 1_000_000,
    }


class _BeginImmediateCounter:
    """Thread-safe sqlite3 trace callback counter, enabled only while timing."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._enabled = False
        self._count = 0

    def trace(self, statement: str) -> None:
        if statement.strip().rstrip(";").upper() != "BEGIN IMMEDIATE":
            return
        with self._lock:
            if self._enabled:
                self._count += 1

    def enable(self, enabled: bool) -> None:
        with self._lock:
            self._enabled = enabled

    def reset(self) -> None:
        with self._lock:
            self._count = 0

    def snapshot(self) -> int:
        with self._lock:
            return self._count


def _install_sqlite_trace(counter: _BeginImmediateCounter) -> None:
    """Attach the trace callback to every SQLite connection opened by PlugPull."""

    real_connect = sqlite3.connect

    def traced_connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection = real_connect(*args, **kwargs)
        connection.set_trace_callback(counter.trace)
        return connection

    sqlite3.connect = traced_connect  # type: ignore[assignment]


def _make_effect_specs(
    *,
    scenario: str,
    run_id: str,
    start_index: int,
    count: int,
    EffectSpec: Any,
    ContractClass: Any,
) -> list[Any]:
    return [
        EffectSpec(
            effect_key=f"{EXPERIMENT_ID}:{scenario}:effect-{index:08d}",
            run_id=run_id,
            scope_path="root/prepare-latency-benchmark",
            tool="benchmark.prepare",
            tool_version="1",
            contract_class=ContractClass.IDEMPOTENT_KEYED,
            key_material_hash=f"key-material-{index:08d}",
            args_fingerprint=f"args-fingerprint-{index:08d}",
            args_redacted={"benchmark": EXPERIMENT_ID, "ordinal": index},
        )
        for index in range(start_index, start_index + count)
    ]


def _schema_fingerprint(storage: Any) -> dict[str, str | int]:
    with storage.connection() as connection:
        journal_mode = str(connection.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        synchronous = int(connection.execute("PRAGMA synchronous").fetchone()[0])
        busy_timeout_ms = int(connection.execute("PRAGMA busy_timeout").fetchone()[0])
        objects = connection.execute(
            """SELECT type, name, sql FROM sqlite_master
               WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"""
        ).fetchall()
    schema_material = "\n".join(
        "|".join("" if value is None else str(value) for value in row) for row in objects
    )
    return {
        "schema_sha256": hashlib.sha256(schema_material.encode("utf-8")).hexdigest(),
        "journal_mode": journal_mode,
        "synchronous": synchronous,
        "busy_timeout_ms": busy_timeout_ms,
        "schema_object_count": len(objects),
    }


def _run_sequential(
    *,
    storage: Any,
    runtime: Any,
    policy: Any,
    EffectSpec: Any,
    ContractClass: Any,
    counter: _BeginImmediateCounter,
    repeat_index: int,
    variant: str,
    work_dir: Path,
) -> dict[str, Any]:
    run_id = f"{EXPERIMENT_ID}:{variant}:sequential:{repeat_index:03d}"
    specs = _make_effect_specs(
        scenario=f"sequential-{repeat_index:03d}",
        run_id=run_id,
        start_index=0,
        count=SEQUENTIAL_OPERATIONS,
        EffectSpec=EffectSpec,
        ContractClass=ContractClass,
    )

    # Warm up with 200 unique effects. Warmup work is deliberately not traced or timed.
    for spec in specs[:SEQUENTIAL_WARMUP]:
        runtime.prepare(spec, policy, input_fingerprint="prepare-latency-v1-input")

    measured = specs[SEQUENTIAL_WARMUP:]
    latencies_ns: list[int] = []
    begins_per_call: list[int] = []
    errors: list[str] = []
    counter.reset()
    counter.enable(True)
    wall_start = time.perf_counter_ns()
    try:
        for spec in measured:
            before_count = counter.snapshot()
            started = time.perf_counter_ns()
            try:
                result = runtime.prepare(
                    spec,
                    policy,
                    input_fingerprint="prepare-latency-v1-input",
                )
                elapsed = time.perf_counter_ns() - started
                latencies_ns.append(elapsed)
                begins_per_call.append(counter.snapshot() - before_count)
                if getattr(result.state, "value", result.state) != "INTENDED":
                    errors.append(f"Unexpected state: {result.state!r}")
            except Exception as exc:  # preserve failure rather than silently dropping it
                errors.append(f"{type(exc).__name__}: {exc}")
                begins_per_call.append(counter.snapshot() - before_count)
    finally:
        wall_ns = time.perf_counter_ns() - wall_start
        counter.enable(False)

    begin_count = counter.snapshot()
    expected = EXPECTED_TRANSACTIONS_PER_PREPARE[variant] * len(measured)
    count_valid = begin_count == expected and all(
        value == EXPECTED_TRANSACTIONS_PER_PREPARE[variant] for value in begins_per_call
    )
    return {
        "scenario": "sequential",
        "operations_configured": SEQUENTIAL_OPERATIONS,
        "warmup_operations": SEQUENTIAL_WARMUP,
        "measured_operations": len(measured),
        "successful_operations": len(latencies_ns),
        "errors": errors,
        "metrics": _metrics(latencies_ns, wall_ns) if latencies_ns else None,
        "raw_latency_ns": latencies_ns,
        "begin_immediate_count": begin_count,
        "begin_immediate_per_prepare": begins_per_call,
        "expected_begin_immediate_count": expected,
        "transaction_count_assertion_passed": count_valid,
        "database_path_was_on_output_volume": str(work_dir),
    }


def _run_concurrent(
    *,
    storage: Any,
    runtime: Any,
    policy: Any,
    EffectSpec: Any,
    ContractClass: Any,
    counter: _BeginImmediateCounter,
    repeat_index: int,
    variant: str,
    work_dir: Path,
) -> dict[str, Any]:
    run_id = f"{EXPERIMENT_ID}:{variant}:concurrent:{repeat_index:03d}"
    total = CONCURRENT_THREADS * CONCURRENT_OPERATIONS_PER_THREAD
    warmup_specs = _make_effect_specs(
        scenario=f"concurrent-warmup-{repeat_index:03d}",
        run_id=run_id,
        start_index=0,
        count=CONCURRENT_WARMUP,
        EffectSpec=EffectSpec,
        ContractClass=ContractClass,
    )
    for spec in warmup_specs:
        runtime.prepare(spec, policy, input_fingerprint="prepare-latency-v1-input")

    thread_specs = [
        _make_effect_specs(
            scenario=f"concurrent-{repeat_index:03d}",
            run_id=run_id,
            start_index=CONCURRENT_WARMUP + thread_index * CONCURRENT_OPERATIONS_PER_THREAD,
            count=CONCURRENT_OPERATIONS_PER_THREAD,
            EffectSpec=EffectSpec,
            ContractClass=ContractClass,
        )
        for thread_index in range(CONCURRENT_THREADS)
    ]
    release = threading.Event()
    latency_lock = threading.Lock()
    all_latencies_ns: list[int] = []
    errors: list[str] = []

    def run_worker(worker_index: int) -> None:
        local_latencies: list[int] = []
        local_errors: list[str] = []
        release.wait()
        for spec in thread_specs[worker_index]:
            started = time.perf_counter_ns()
            try:
                result = runtime.prepare(
                    spec,
                    policy,
                    input_fingerprint="prepare-latency-v1-input",
                )
                local_latencies.append(time.perf_counter_ns() - started)
                if getattr(result.state, "value", result.state) != "INTENDED":
                    local_errors.append(f"Unexpected state: {result.state!r}")
            except Exception as exc:  # keep going; every failure remains visible
                local_errors.append(f"{type(exc).__name__}: {exc}")
        with latency_lock:
            all_latencies_ns.extend(local_latencies)
            errors.extend(local_errors)

    threads = [
        threading.Thread(target=run_worker, args=(index,), name=f"prepare-bench-{index}")
        for index in range(CONCURRENT_THREADS)
    ]
    for thread in threads:
        thread.start()

    counter.reset()
    counter.enable(True)
    wall_start = time.perf_counter_ns()
    release.set()
    try:
        for thread in threads:
            thread.join()
    finally:
        wall_ns = time.perf_counter_ns() - wall_start
        counter.enable(False)

    begin_count = counter.snapshot()
    expected = EXPECTED_TRANSACTIONS_PER_PREPARE[variant] * total
    count_valid = begin_count == expected and len(all_latencies_ns) == total
    return {
        "scenario": "concurrent",
        "threads": CONCURRENT_THREADS,
        "operations_per_thread": CONCURRENT_OPERATIONS_PER_THREAD,
        "warmup_operations": CONCURRENT_WARMUP,
        "measured_operations": total,
        "successful_operations": len(all_latencies_ns),
        "errors": errors,
        "metrics": _metrics(all_latencies_ns, wall_ns) if all_latencies_ns else None,
        "raw_latency_ns": all_latencies_ns,
        "begin_immediate_count": begin_count,
        "expected_begin_immediate_count": expected,
        "transaction_count_assertion_passed": count_valid,
        "database_path_was_on_output_volume": str(work_dir),
    }


def _worker(args: argparse.Namespace) -> int:
    output_path = args.worker_output.resolve()
    source_root = args.source_root.resolve()
    started_at = _utc_now()
    result: dict[str, Any] = {
        "experiment_id": EXPERIMENT_ID,
        "experiment_version": EXPERIMENT_VERSION,
        "variant": args.variant,
        "repeat_index": args.repeat_index,
        "source_root": str(source_root),
        "expected_commit": args.expected_commit,
        "started_at": started_at,
        "status": "failed",
    }
    try:
        actual_commit = _git(source_root, "rev-parse", "HEAD")
        if actual_commit != args.expected_commit:
            raise RuntimeError(
                f"Wrong source commit: expected {args.expected_commit}, found {actual_commit}"
            )
        if _git(source_root, "status", "--porcelain"):
            raise RuntimeError(f"Worktree is not clean: {source_root}")

        sys.path.insert(0, str(source_root / "src"))
        import plugpull  # noqa: F401
        from plugpull.core.types import (
            ContractClass,
            EffectSpec,
            PolicyDecision,
            PolicyDecisionKind,
        )
        from plugpull.runtime import EffectRuntime
        from plugpull.storage.sqlite import SQLiteStorage

        counter = _BeginImmediateCounter()
        _install_sqlite_trace(counter)
        policy = PolicyDecision(PolicyDecisionKind.ALLOW, "prepare-latency-v1-policy")
        results: dict[str, Any] = {}
        schema_fingerprints: list[dict[str, str | int]] = []

        with tempfile.TemporaryDirectory(
            prefix=f"pp-{args.variant}-{args.repeat_index:03d}-",
            dir=str(args.output_dir.resolve()),
        ) as temporary_directory:
            work_dir = Path(temporary_directory)

            sequential_db = work_dir / "sequential.sqlite3"
            sequential_storage = SQLiteStorage(
                sequential_db,
                busy_timeout_ms=BUSY_TIMEOUT_MS,
                settle_window_seconds=SETTLE_WINDOW_SECONDS,
                max_attempts=MAX_ATTEMPTS,
            )
            sequential_storage.initialize()
            seq_schema = _schema_fingerprint(sequential_storage)
            schema_fingerprints.append(seq_schema)
            if (
                seq_schema["journal_mode"] != "wal"
                or seq_schema["synchronous"] != 2
                or seq_schema["busy_timeout_ms"] != BUSY_TIMEOUT_MS
            ):
                raise RuntimeError(f"SQLite durability configuration mismatch: {seq_schema}")
            sequential_runtime = EffectRuntime(
                sequential_storage,
                worker_id=f"{args.variant}-sequential-worker",
                lease_ttl=30.0,
            )
            results["sequential"] = _run_sequential(
                storage=sequential_storage,
                runtime=sequential_runtime,
                policy=policy,
                EffectSpec=EffectSpec,
                ContractClass=ContractClass,
                counter=counter,
                repeat_index=args.repeat_index,
                variant=args.variant,
                work_dir=work_dir,
            )

            concurrent_db = work_dir / "concurrent.sqlite3"
            concurrent_storage = SQLiteStorage(
                concurrent_db,
                busy_timeout_ms=BUSY_TIMEOUT_MS,
                settle_window_seconds=SETTLE_WINDOW_SECONDS,
                max_attempts=MAX_ATTEMPTS,
            )
            concurrent_storage.initialize()
            conc_schema = _schema_fingerprint(concurrent_storage)
            schema_fingerprints.append(conc_schema)
            if (
                conc_schema["journal_mode"] != "wal"
                or conc_schema["synchronous"] != 2
                or conc_schema["busy_timeout_ms"] != BUSY_TIMEOUT_MS
            ):
                raise RuntimeError(f"SQLite durability configuration mismatch: {conc_schema}")
            concurrent_runtime = EffectRuntime(
                concurrent_storage,
                worker_id=f"{args.variant}-concurrent-worker",
                lease_ttl=30.0,
            )
            results["concurrent"] = _run_concurrent(
                storage=concurrent_storage,
                runtime=concurrent_runtime,
                policy=policy,
                EffectSpec=EffectSpec,
                ContractClass=ContractClass,
                counter=counter,
                repeat_index=args.repeat_index,
                variant=args.variant,
                work_dir=work_dir,
            )

        all_assertions = all(
            item["transaction_count_assertion_passed"] and not item["errors"]
            for item in results.values()
        )
        result.update(
            {
                "status": "completed" if all_assertions else "completed_with_failures",
                "actual_commit": actual_commit,
                "python_version": platform.python_version(),
                "python_implementation": platform.python_implementation(),
                "sqlite_version": sqlite3.sqlite_version,
                "platform": platform.platform(),
                "schema_fingerprints": schema_fingerprints,
                "results": results,
                "transaction_count_assertions_passed": all_assertions,
            }
        )
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
    result["completed_at"] = _utc_now()
    _write_json(output_path, result)
    print(json.dumps({"status": result["status"], "output": str(output_path)}))
    return 0 if result["status"] == "completed" else 1


def _powershell_value(command: str) -> str | None:
    try:
        completed = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    value = completed.stdout.strip()
    return value if completed.returncode == 0 and value else None


def _collect_host_environment(output_dir: Path, notes: dict[str, str]) -> dict[str, Any]:
    drive = output_dir.resolve().drive.rstrip(":\\/")
    cpu_json = _powershell_value(
        "Get-CimInstance Win32_Processor | Select-Object -First 1 "
        "Name,NumberOfCores,NumberOfLogicalProcessors | ConvertTo-Json -Compress"
    )
    try:
        cpu_info = json.loads(cpu_json) if cpu_json else None
    except json.JSONDecodeError:
        cpu_info = {"raw": cpu_json}
    disk_json = _powershell_value(
        "Get-Partition -DriveLetter '" + drive + "' | Get-Disk | "
        "Select-Object -First 1 FriendlyName,MediaType,BusType | ConvertTo-Json -Compress"
    )
    try:
        disk_info = json.loads(disk_json) if disk_json else None
    except json.JSONDecodeError:
        disk_info = {"raw": disk_json}
    power_plan = _powershell_value("powercfg /getactivescheme")
    return {
        "os": platform.platform(),
        "os_release": platform.release(),
        "os_version_build": platform.version(),
        "cpu": cpu_info or {
            "name": platform.processor() or "unknown",
            "logical_processor_count": os.cpu_count(),
        },
        "os_visible_logical_processor_count": os.cpu_count(),
        "benchmark_output_drive": drive or "unknown",
        "disk": disk_info,
        "power_plan": power_plan or notes.get("power_plan_note", "not captured"),
        "antivirus_note": notes["antivirus_note"],
        "background_load_note": notes["background_load_note"],
        "captured_at": _utc_now(),
    }


def _probe_python(python_executable: Path) -> dict[str, str]:
    code = (
        "import json,platform,sqlite3,sys; "
        "print(json.dumps({'python_version':platform.python_version(),"
        "'python_implementation':platform.python_implementation(),"
        "'sqlite_version':sqlite3.sqlite_version,'executable':sys.executable}))"
    )
    completed = subprocess.run(
        [str(python_executable), "-c", code],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return json.loads(completed.stdout)


def _validate_preregistration(root: Path) -> tuple[str, str]:
    if _git(root, "branch", "--show-current") != "main":
        raise RuntimeError("Run the experiment from main after committing the preregistration.")
    if _git(root, "status", "--porcelain"):
        raise RuntimeError("The repository must be clean; commit the preregistration first.")
    for path in ("benchmarks/prepare_latency_v1.py", "docs/PREPARE_LATENCY_V1.md"):
        _git(root, "ls-files", "--error-unmatch", path)
    head = _git(root, "rev-parse", "HEAD")
    return head, _git(root, "rev-parse", "--show-toplevel")


def _summarize_variant(
    reports: list[dict[str, Any]], scenario: str
) -> dict[str, Any]:
    valid = [
        report
        for report in reports
        if report.get("status") == "completed"
        and scenario in report.get("results", {})
        and report["results"][scenario].get("metrics") is not None
    ]
    metric_names = (
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "max_ms",
        "mean_ms",
        "throughput_ops_per_second",
    )
    aggregate: dict[str, Any] = {
        "valid_repeats": len(valid),
        "configured_repeats": REPEATS,
        "metrics_median_min_max": {},
    }
    for metric in metric_names:
        values = [float(item["results"][scenario]["metrics"][metric]) for item in valid]
        aggregate["metrics_median_min_max"][metric] = (
            {
                "median_of_repeats": statistics.median(values),
                "minimum_across_repeats": min(values),
                "maximum_across_repeats": max(values),
            }
            if values
            else None
        )
    return aggregate


def _bootstrap_p50_ratio(
    before: list[dict[str, Any]],
    after: list[dict[str, Any]],
    scenario: str,
) -> dict[str, Any]:
    paired: list[tuple[float, float]] = []
    before_by_repeat = {item.get("repeat_index"): item for item in before}
    after_by_repeat = {item.get("repeat_index"): item for item in after}
    for repeat_index in sorted(set(before_by_repeat) & set(after_by_repeat)):
        before_report = before_by_repeat[repeat_index]
        after_report = after_by_repeat[repeat_index]
        if before_report.get("status") != "completed" or after_report.get("status") != "completed":
            continue
        before_metrics = before_report.get("results", {}).get(scenario, {}).get("metrics")
        after_metrics = after_report.get("results", {}).get(scenario, {}).get("metrics")
        if before_metrics is None or after_metrics is None:
            continue
        paired.append((float(before_metrics["p50_ms"]), float(after_metrics["p50_ms"])))

    if len(paired) < 2:
        return {
            "valid_paired_repeats": len(paired),
            "bootstrap_iterations": BOOTSTRAP_ITERATIONS,
            "p50_ratio_before_over_after": None,
            "ci_95_percentile": None,
            "interpretation": "insufficient paired results",
        }

    before_values = [pair[0] for pair in paired]
    after_values = [pair[1] for pair in paired]
    point = statistics.median(before_values) / statistics.median(after_values)
    rng = random.Random(BOOTSTRAP_SEED)
    ratios: list[float] = []
    count = len(paired)
    for _ in range(BOOTSTRAP_ITERATIONS):
        indices = [rng.randrange(count) for _ in range(count)]
        sample_before = [before_values[index] for index in indices]
        sample_after = [after_values[index] for index in indices]
        denominator = statistics.median(sample_after)
        if denominator > 0:
            ratios.append(statistics.median(sample_before) / denominator)

    lower = _nearest_rank(ratios, 0.025)
    upper = _nearest_rank(ratios, 0.975)
    if lower > 1.0:
        interpretation = "after faster; paired bootstrap 95% CI excludes 1.0"
    elif upper < 1.0:
        interpretation = "after slower; paired bootstrap 95% CI excludes 1.0"
    else:
        interpretation = "no clear difference; paired bootstrap 95% CI includes 1.0"
    return {
        "valid_paired_repeats": count,
        "bootstrap_iterations": BOOTSTRAP_ITERATIONS,
        "bootstrap_seed": BOOTSTRAP_SEED,
        "p50_ratio_before_over_after": point,
        "ci_95_percentile": {"lower": lower, "upper": upper},
        "interpretation": interpretation,
    }


def _append_log(path: Path, row: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def _terminate_worker(process: subprocess.Popen[str]) -> tuple[str, str]:
    """Stop an isolated worker and collect its captured output."""
    if process.poll() is None:
        try:
            process.terminate()
        except OSError:
            if process.poll() is None:
                raise
    try:
        return process.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        return process.communicate()


def _communicate_worker(
    process: subprocess.Popen[str],
    *,
    variant: str,
    repeat_index: int,
    started: float,
) -> tuple[str, str, bool]:
    """Poll a worker with visible heartbeats; return stdout, stderr, timed_out."""
    deadline = time.monotonic() + WORKER_TIMEOUT_SECONDS
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            stdout, stderr = _terminate_worker(process)
            return stdout, stderr, True
        try:
            stdout, stderr = process.communicate(
                timeout=min(PROGRESS_INTERVAL_SECONDS, remaining)
            )
            return stdout, stderr, False
        except subprocess.TimeoutExpired:
            elapsed = time.perf_counter() - started
            print(
                f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} "
                f"RUNNING for {elapsed:.0f}s (worker timeout {WORKER_TIMEOUT_SECONDS}s)",
                flush=True,
            )


def _worker_progress(report: dict[str, Any]) -> str:
    """Compact progress summary emitted by the parent, outside measured workers."""
    results = report.get("results", {})
    parts: list[str] = []
    for scenario in ("sequential", "concurrent"):
        item = results.get(scenario)
        if not isinstance(item, dict):
            continue
        parts.append(
            f"{scenario}={item.get('successful_operations', 0)}/"
            f"{item.get('measured_operations', 0)}"
        )
        parts.append(
            f"BEGIN IMMEDIATE={item.get('begin_immediate_count', 'n/a')}/"
            f"{item.get('expected_begin_immediate_count', 'n/a')}"
        )
    return "; ".join(parts) if parts else "no completed workload result"


def _orchestrate(args: argparse.Namespace) -> int:
    root = ROOT.resolve()
    preregistration_commit, git_root = _validate_preregistration(root)
    if Path(git_root).resolve() != root:
        raise RuntimeError(f"Script root {root} does not match Git root {git_root}")
    if os.name != "nt":
        raise RuntimeError("This pre-registered run is intended for the Windows host.")

    before_root = args.before_root.resolve()
    after_root = args.after_root.resolve()
    before_python = args.before_python.resolve()
    after_python = args.after_python.resolve()
    for path in (before_root, after_root, before_python, after_python):
        if not path.exists():
            raise FileNotFoundError(path)

    if _git(before_root, "rev-parse", "HEAD") != BEFORE_COMMIT:
        raise RuntimeError(f"Before worktree must be exactly {BEFORE_COMMIT}")
    if _git(after_root, "rev-parse", "HEAD") != AFTER_COMMIT:
        raise RuntimeError(f"After worktree must be exactly {AFTER_COMMIT}")
    if _git(before_root, "status", "--porcelain") or _git(after_root, "status", "--porcelain"):
        raise RuntimeError("Both benchmark worktrees must be clean.")

    before_python_info = _probe_python(before_python)
    after_python_info = _probe_python(after_python)
    if before_python_info["python_version"] != after_python_info["python_version"]:
        raise RuntimeError(
            "Python versions differ: "
            f"before={before_python_info['python_version']} "
            f"after={after_python_info['python_version']}"
        )
    if before_python_info["sqlite_version"] != after_python_info["sqlite_version"]:
        raise RuntimeError(
            "SQLite library versions differ: "
            f"before={before_python_info['sqlite_version']} "
            f"after={after_python_info['sqlite_version']}"
        )

    output_dir = args.output_dir.resolve()
    expected_output_dir = (root / OUTPUT_RELATIVE).resolve()
    if output_dir != expected_output_dir:
        raise RuntimeError(f"Output must be the pre-registered path: {expected_output_dir}")
    if output_dir.exists() and any(output_dir.iterdir()):
        raise RuntimeError(
            f"Output directory is not empty; refusing to overwrite any evidence: {output_dir}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    log_path = root / LOG_RELATIVE
    if log_path.exists():
        for line in log_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            if entry.get("benchmark") == EXPERIMENT_ID:
                raise RuntimeError(f"An {EXPERIMENT_ID} row already exists in {log_path}")

    notes = {
        "antivirus_note": args.antivirus_note,
        "background_load_note": args.background_load_note,
        "power_plan_note": args.power_plan_note or "not captured",
    }
    host_environment = _collect_host_environment(output_dir, notes)
    environment_path = output_dir / "environment.json"
    _write_json(environment_path, host_environment)

    worker_script = Path(__file__).resolve()
    run_command = " ".join(subprocess.list2cmdline([part]) for part in sys.argv)
    manifest = {
        "experiment_id": EXPERIMENT_ID,
        "experiment_version": EXPERIMENT_VERSION,
        "preregistration_commit": preregistration_commit,
        "before_commit": BEFORE_COMMIT,
        "after_commit": AFTER_COMMIT,
        "before_python": before_python_info,
        "after_python": after_python_info,
        "host_environment": host_environment,
        "run_command": run_command,
        "protocol": {
            "repeats_per_variant": REPEATS,
            "interleaving_order": "before, after for each repeat index, repeated 30 times",
            "sequential_operations": SEQUENTIAL_OPERATIONS,
            "sequential_warmup_discarded": SEQUENTIAL_WARMUP,
            "sequential_measured": SEQUENTIAL_OPERATIONS - SEQUENTIAL_WARMUP,
            "concurrent_threads": CONCURRENT_THREADS,
            "concurrent_operations_per_thread": CONCURRENT_OPERATIONS_PER_THREAD,
            "concurrent_measured": CONCURRENT_THREADS * CONCURRENT_OPERATIONS_PER_THREAD,
            "concurrent_warmup": CONCURRENT_WARMUP,
            "sqlite_journal_mode": "WAL",
            "sqlite_synchronous": "FULL",
            "sqlite_busy_timeout_ms": BUSY_TIMEOUT_MS,
            "sqlite_settle_window_seconds": SETTLE_WINDOW_SECONDS,
            "sqlite_max_attempts": MAX_ATTEMPTS,
            "bootstrap_iterations": BOOTSTRAP_ITERATIONS,
            "bootstrap_seed": BOOTSTRAP_SEED,
            "progress_reporting": "parent prints each worker start/completion; worker output remains captured",
            "worker_isolation": "Windows CREATE_NEW_PROCESS_GROUP; parent terminates child on Ctrl+C",
            "worker_timeout_seconds": WORKER_TIMEOUT_SECONDS,
            "progress_interval_seconds": PROGRESS_INTERVAL_SECONDS,
        },
        "started_at": _utc_now(),
    }
    _write_json(output_dir / "manifest.json", manifest)

    reports: dict[str, list[dict[str, Any]]] = {"before": [], "after": []}
    run_errors: list[str] = []
    operator_interrupted = False
    for repeat_index in range(1, REPEATS + 1):
        for variant, source_root, python_executable, commit in (
            ("before", before_root, before_python, BEFORE_COMMIT),
            ("after", after_root, after_python, AFTER_COMMIT),
        ):
            output_file = output_dir / f"{variant}-repeat-{repeat_index:03d}.json"
            command = [
                str(python_executable),
                str(worker_script),
                "--worker",
                "--source-root",
                str(source_root),
                "--expected-commit",
                commit,
                "--variant",
                variant,
                "--repeat-index",
                str(repeat_index),
                "--output-dir",
                str(output_dir),
                "--worker-output",
                str(output_file),
            ]
            started = time.perf_counter()
            print(
                f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} STARTED "
                f"({source_root.name})",
                flush=True,
            )
            process: subprocess.Popen[str] | None = None
            try:
                # CREATE_NEW_PROCESS_GROUP prevents the console Ctrl+C event from
                # interrupting SQLite worker threads. The parent owns cancellation.
                process = subprocess.Popen(
                    command,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
                )
                stdout, stderr, worker_timed_out = _communicate_worker(
                    process,
                    variant=variant,
                    repeat_index=repeat_index,
                    started=started,
                )
                if worker_timed_out:
                    failure = {
                        "experiment_id": EXPERIMENT_ID,
                        "experiment_version": EXPERIMENT_VERSION,
                        "variant": variant,
                        "repeat_index": repeat_index,
                        "status": "timeout",
                        "error": f"Worker exceeded {WORKER_TIMEOUT_SECONDS}s; terminated and not rerun.",
                        "stdout": stdout,
                        "stderr": stderr,
                        "completed_at": _utc_now(),
                        "scratch_directories_preserved": [
                            path.name for path in sorted(output_dir.glob(
                                f"pp-{variant}-{repeat_index:03d}-*"
                            ))
                        ],
                    }
                    _write_json(output_file, failure)
                    reports[variant].append(failure)
                    run_errors.append(f"{variant} repeat {repeat_index}: worker timeout")
                    print(
                        f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} TIMEOUT "
                        f"after {time.perf_counter() - started:.1f}s",
                        flush=True,
                    )
                    continue
                if not output_file.exists():
                    raise RuntimeError(
                        f"Worker wrote no report (exit={process.returncode}); "
                        f"stdout={stdout!r}; stderr={stderr!r}"
                    )
                report = _read_json(output_file)
                report["worker_exit_code"] = process.returncode
                report["worker_stdout"] = stdout
                report["worker_stderr"] = stderr
                report["worker_elapsed_seconds"] = round(time.perf_counter() - started, 3)
                _write_json(output_file, report)
                reports[variant].append(report)
                if process.returncode != 0 or report.get("status") != "completed":
                    run_errors.append(
                        f"{variant} repeat {repeat_index}: "
                        f"exit={process.returncode}, status={report.get('status')}"
                    )
                print(
                    f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} "
                    f"{report.get('status', 'unknown').upper()} "
                    f"in {time.perf_counter() - started:.1f}s | {_worker_progress(report)}",
                    flush=True,
                )
            except KeyboardInterrupt:
                # If the worker finished just as Ctrl+C arrived, preserve its
                # completed report instead of overwriting valid measurements.
                if process is not None and process.poll() is not None and output_file.exists():
                    stdout, stderr = process.communicate()
                    report = _read_json(output_file)
                    report["worker_exit_code"] = process.returncode
                    report["worker_stdout"] = stdout
                    report["worker_stderr"] = stderr
                    report["worker_elapsed_seconds"] = round(time.perf_counter() - started, 3)
                    _write_json(output_file, report)
                    reports[variant].append(report)
                    print(
                        f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} "
                        f"{report.get('status', 'unknown').upper()} (finished as Ctrl+C arrived)",
                        flush=True,
                    )
                else:
                    stdout, stderr = ("", "")
                    if process is not None:
                        stdout, stderr = _terminate_worker(process)
                    scratch_directories = [
                        path.name for path in sorted(output_dir.glob(
                            f"pp-{variant}-{repeat_index:03d}-*"
                        ))
                    ]
                    failure = {
                        "experiment_id": EXPERIMENT_ID,
                        "experiment_version": EXPERIMENT_VERSION,
                        "variant": variant,
                        "repeat_index": repeat_index,
                        "status": "interrupted",
                        "error": "Operator pressed Ctrl+C; orchestrator terminated the isolated worker. No automatic rerun.",
                        "stdout": stdout,
                        "stderr": stderr,
                        "completed_at": _utc_now(),
                        "scratch_directories_preserved": scratch_directories,
                    }
                    _write_json(output_file, failure)
                    reports[variant].append(failure)
                    run_errors.append(f"{variant} repeat {repeat_index}: operator interrupted")
                    print(
                        f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} "
                        "INTERRUPTED; worker stopped and partial files preserved.",
                        flush=True,
                    )
                operator_interrupted = True
                break
            except Exception as exc:
                failure = {
                    "experiment_id": EXPERIMENT_ID,
                    "experiment_version": EXPERIMENT_VERSION,
                    "variant": variant,
                    "repeat_index": repeat_index,
                    "status": "failed",
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc(),
                    "completed_at": _utc_now(),
                }
                _write_json(output_file, failure)
                reports[variant].append(failure)
                run_errors.append(f"{variant} repeat {repeat_index}: {failure['error']}")
                print(
                    f"[{repeat_index:02d}/{REPEATS:02d}] {variant.upper():6s} FAILED "
                    f"in {time.perf_counter() - started:.1f}s: {failure['error']}",
                    flush=True,
                )
        if operator_interrupted:
            break

    before_reports = reports["before"]
    after_reports = reports["after"]
    python_versions = {
        item.get("python_version") for group in reports.values() for item in group
        if item.get("python_version") is not None
    }
    sqlite_versions = {
        item.get("sqlite_version") for group in reports.values() for item in group
        if item.get("sqlite_version") is not None
    }
    schema_hashes = {
        fingerprint.get("schema_sha256")
        for group in reports.values()
        for item in group
        for fingerprint in item.get("schema_fingerprints", [])
    }
    environment_parity = (
        len(python_versions) == 1
        and len(sqlite_versions) == 1
        and len(schema_hashes) == 1
    )

    summary = {
        "experiment_id": EXPERIMENT_ID,
        "experiment_version": EXPERIMENT_VERSION,
        "preregistration_commit": preregistration_commit,
        "before_commit": BEFORE_COMMIT,
        "after_commit": AFTER_COMMIT,
        "started_at": manifest["started_at"],
        "completed_at": _utc_now(),
        "run_command": run_command,
        "protocol": manifest["protocol"],
        "host_environment": host_environment,
        "before_python_probe": before_python_info,
        "after_python_probe": after_python_info,
        "python_versions_observed": sorted(python_versions),
        "sqlite_versions_observed": sorted(sqlite_versions),
        "schema_hashes_observed": sorted(schema_hashes),
        "environment_parity_passed": environment_parity,
        "worker_reports": {
            "before": [report.get("status") for report in before_reports],
            "after": [report.get("status") for report in after_reports],
        },
        "variants": {
            variant: {
                "sequential": _summarize_variant(reports[variant], "sequential"),
                "concurrent": _summarize_variant(reports[variant], "concurrent"),
            }
            for variant in ("before", "after")
        },
        "p50_ratios_before_over_after": {
            scenario: _bootstrap_p50_ratio(before_reports, after_reports, scenario)
            for scenario in ("sequential", "concurrent")
        },
        "errors": run_errors,
        "benchmark_completed": len(before_reports) == REPEATS and len(after_reports) == REPEATS,
        "operator_interrupted": operator_interrupted,
        "attempted_reports": {
            "before": len(before_reports),
            "after": len(after_reports),
        },
        "protocol_valid": (
            not run_errors
            and environment_parity
            and len(before_reports) == REPEATS
            and len(after_reports) == REPEATS
        ),
        "interpretation_rule": (
            "A before/after p50 ratio greater than 1 means the after commit is faster. "
            "Treat the difference as inconclusive when the paired bootstrap 95% CI includes 1.0."
        ),
    }
    summary_path = output_dir / "summary.json"
    _write_json(summary_path, summary)

    log_row = {
        "benchmark": EXPERIMENT_ID,
        "experiment_version": EXPERIMENT_VERSION,
        "repository_commit": preregistration_commit,
        "before_commit": BEFORE_COMMIT,
        "after_commit": AFTER_COMMIT,
        "started_at": manifest["started_at"],
        "completed_at": summary["completed_at"],
        "platform": host_environment["os"],
        "python_version": before_python_info["python_version"],
        "sqlite_version": before_python_info["sqlite_version"],
        "repeat_count_per_variant": REPEATS,
        "protocol_valid": summary["protocol_valid"],
        "p50_ratio_before_over_after": summary["p50_ratios_before_over_after"],
        "summary": str(summary_path.relative_to(root)).replace("\\", "/"),
        "raw_data_directory": str(output_dir.relative_to(root)).replace("\\", "/"),
        "errors": run_errors,
        "status": (
            "interrupted" if operator_interrupted
            else "completed" if summary["benchmark_completed"] and not run_errors
            else "completed_with_failures" if summary["benchmark_completed"]
            else "incomplete"
        ),
        "attempted_reports": summary["attempted_reports"],
    }
    _append_log(log_path, log_row)

    print(f"Summary: {summary_path}")
    for scenario in ("sequential", "concurrent"):
        print(f"\n{scenario.upper()}")
        for variant in ("before", "after"):
            metrics = summary["variants"][variant][scenario]["metrics_median_min_max"]
            print(f"  {variant}: {json.dumps(metrics, sort_keys=True)}")
        print(
            "  p50 ratio before/after: "
            + json.dumps(summary["p50_ratios_before_over_after"][scenario], sort_keys=True)
        )
    print(f"Protocol valid: {summary['protocol_valid']}")
    if run_errors:
        print("Failures (no automatic reruns):")
        for error in run_errors:
            print(f"  - {error}")
    return 0 if summary["protocol_valid"] else 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--source-root", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--expected-commit", help=argparse.SUPPRESS)
    parser.add_argument("--variant", choices=("before", "after"), help=argparse.SUPPRESS)
    parser.add_argument("--repeat-index", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--worker-output", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--before-root", type=Path)
    parser.add_argument("--after-root", type=Path)
    parser.add_argument("--before-python", type=Path)
    parser.add_argument("--after-python", type=Path)
    parser.add_argument("--antivirus-note")
    parser.add_argument("--background-load-note")
    parser.add_argument("--power-plan-note")
    return parser


def main() -> int:
    parser = _build_parser()
    args = parser.parse_args()
    if args.worker:
        required = (
            args.source_root,
            args.expected_commit,
            args.variant,
            args.repeat_index,
            args.worker_output,
        )
        if any(value is None for value in required):
            parser.error("Worker arguments are incomplete")
        return _worker(args)

    required = (
        args.before_root,
        args.after_root,
        args.before_python,
        args.after_python,
        args.antivirus_note,
        args.background_load_note,
    )
    if any(value is None for value in required):
        parser.error(
            "Orchestrator requires before/after worktrees, before/after Python executables, "
            "--antivirus-note and --background-load-note"
        )
    return _orchestrate(args)


if __name__ == "__main__":
    raise SystemExit(main())
