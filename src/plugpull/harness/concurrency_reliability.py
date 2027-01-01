"""Same-effect concurrency and multi-step workflow reliability benchmark.

The benchmark starts several independent OS processes against one SQLite ledger.
Every process attempts the same refund and then the same receipt effect. The
independent Oracle deliberately ignores idempotency keys, so duplicate provider
requests cannot be hidden by provider-side deduplication.
"""

from __future__ import annotations

import json
import math
import os
import platform
import sqlite3
import subprocess
import sys
import time
import uuid
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


@dataclass(frozen=True, slots=True)
class ConcurrentEffectBenchmarkConfig:
    """Controls the same-effect multi-worker benchmark."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (2, 4, 8)
    seed: int = 20261230
    amount: float = 42.0
    provider_delay_seconds: float = 0.2
    process_timeout_seconds: float = 60.0
    http_timeout_seconds: float = 30.0
    step_timeout_seconds: float = 45.0
    results_log_path: Path | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http"):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        if not self.concurrency_levels:
            raise ValueError("concurrency_levels must not be empty")
        if len(set(self.concurrency_levels)) != len(self.concurrency_levels):
            raise ValueError("concurrency_levels must not contain duplicates")
        if any(
            isinstance(level, bool) or not isinstance(level, int) or level < 2 or level > 64
            for level in self.concurrency_levels
        ):
            raise ValueError("concurrency levels must be integers between 2 and 64")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if not math.isfinite(self.amount) or self.amount <= 0:
            raise ValueError("amount must be finite and positive")
        for field_name in (
            "provider_delay_seconds",
            "process_timeout_seconds",
            "http_timeout_seconds",
            "step_timeout_seconds",
        ):
            value = getattr(self, field_name)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{field_name} must be finite and non-negative")
        if self.provider_delay_seconds <= 0:
            raise ValueError("provider_delay_seconds must be positive to expose contention")
        if self.process_timeout_seconds <= 0 or self.http_timeout_seconds <= 0:
            raise ValueError("process and HTTP timeouts must be positive")
        if self.step_timeout_seconds <= self.http_timeout_seconds:
            raise ValueError("step_timeout_seconds must exceed http_timeout_seconds")
        if self.process_timeout_seconds <= 2 * self.step_timeout_seconds:
            raise ValueError(
                "process_timeout_seconds must exceed twice step_timeout_seconds "
                "for the two-step workflow"
            )


class ConcurrentEffectBenchmarkError(RuntimeError):
    """Raised when the Oracle or process harness cannot run the benchmark safely."""


def parse_worker_counts(raw: str) -> tuple[int, ...]:
    """Parse the benchmark's comma-separated worker counts."""

    try:
        values = tuple(int(item.strip()) for item in raw.split(",") if item.strip())
    except ValueError as exc:
        raise ValueError("worker counts must be comma-separated integers") from exc
    if not values:
        raise ValueError("at least one worker count is required")
    if len(set(values)) != len(values):
        raise ValueError("worker counts must not contain duplicates")
    if any(value < 2 or value > 64 for value in values):
        raise ValueError("worker counts must be between 2 and 64")
    return values


def _admin_headers() -> dict[str, str]:
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    return {} if not token else {"X-PP-Admin-Token": token}


def _request_json(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request_headers = dict(headers or {})
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=request_headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except URLError as exc:
        raise ConcurrentEffectBenchmarkError(
            f"Cannot reach Effect Oracle at {url}: {exc.reason}"
        ) from exc
    except OSError as exc:
        raise ConcurrentEffectBenchmarkError(
            f"Effect Oracle request failed: {type(exc).__name__}"
        ) from exc
    with response:
        raw = response.read()
        try:
            decoded = json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            raise ConcurrentEffectBenchmarkError("Effect Oracle returned invalid JSON") from exc
        if not isinstance(decoded, dict):
            raise ConcurrentEffectBenchmarkError("Effect Oracle returned a non-object response")
        return int(response.status), decoded


def _configure_oracle(config: ConcurrentEffectBenchmarkConfig) -> dict[str, Any]:
    base = config.oracle_url.rstrip("/")
    headers = _admin_headers()
    status, health = _request_json(
        "GET", f"{base}/health", headers=None, timeout=config.http_timeout_seconds
    )
    if status != 200 or health.get("status") != "ok":
        raise ConcurrentEffectBenchmarkError(f"Effect Oracle health check failed: {health!r}")

    status, current = _request_json(
        "GET", f"{base}/admin/config", headers=headers, timeout=config.http_timeout_seconds
    )
    previous = current.get("config")
    if status != 200 or not isinstance(previous, dict):
        raise ConcurrentEffectBenchmarkError(
            "Cannot read Oracle configuration; check PLUGPULL_ORACLE_ADMIN_TOKEN "
            "and admin permissions."
        )

    updates = {
        "idempotency_mode": "ignore",
        "lookup_mode": "strong",
        "lookup_lag_seconds": 0.0,
        "default_fault": "slow",
        "default_delay_seconds": config.provider_delay_seconds,
    }
    status, configured = _request_json(
        "POST",
        f"{base}/admin/config",
        payload=updates,
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or configured.get("status") != "configured":
        raise ConcurrentEffectBenchmarkError(
            f"Could not configure Oracle for concurrency test: HTTP {status}"
        )
    return previous


def _restore_oracle_config(
    config: ConcurrentEffectBenchmarkConfig,
    previous: dict[str, Any],
) -> None:
    status, restored = _request_json(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        payload=previous,
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or restored.get("status") != "configured":
        raise ConcurrentEffectBenchmarkError(
            f"Could not restore Oracle configuration: HTTP {status}"
        )


def _logical_id(run_id: str, scope_path: str, tool_name: str, effect_key: str) -> str:
    identity = json.dumps(
        [run_id, scope_path, tool_name, effect_key],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return f"plugpull-tool-v1:{identity}"


def _start_workers(
    config: ConcurrentEffectBenchmarkConfig,
    *,
    worker_count: int,
    run_id: str,
    order_id: str,
    runtime_db: Path,
    run_dir: Path,
) -> list[dict[str, Any]]:
    root = Path(__file__).resolve().parents[3]
    source_dir = root / "src"
    old_path = os.environ.get("PYTHONPATH")
    python_path = str(source_dir) if not old_path else str(source_dir) + os.pathsep + old_path
    release_file = run_dir / "release-workers"
    processes: list[tuple[int, subprocess.Popen[str]]] = []

    for worker_index in range(worker_count):
        worker_id = f"concurrency-{run_id}-{worker_index:03d}"
        ready_file = run_dir / "ready" / f"worker-{worker_index:03d}.ready"
        command = [
            sys.executable,
            "-m",
            "plugpull.harness.concurrent_effect_worker",
            "--runtime-db-path",
            str(runtime_db.resolve()),
            "--oracle-url",
            config.oracle_url,
            "--run-id",
            run_id,
            "--order-id",
            order_id,
            "--amount",
            str(config.amount),
            "--worker-id",
            worker_id,
            "--seed",
            str(config.seed),
            "--ready-file",
            str(ready_file.resolve()),
            "--release-file",
            str(release_file.resolve()),
            "--http-timeout",
            str(config.http_timeout_seconds),
            "--step-timeout",
            str(config.step_timeout_seconds),
        ]
        environment = os.environ.copy()
        environment.pop("PLUGPULL_FAILPOINTS", None)
        environment["PYTHONPATH"] = python_path
        processes.append(
            (
                worker_index,
                subprocess.Popen(
                    command,
                    cwd=root,
                    env=environment,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                ),
            )
        )

    try:
        ready_dir = run_dir / "ready"
        ready_dir.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + config.process_timeout_seconds
        while time.monotonic() < deadline:
            ready_count = len(list(ready_dir.glob("*.ready")))
            if ready_count == worker_count:
                break
            exited = [
                (index, process.returncode)
                for index, process in processes
                if process.poll() is not None
            ]
            if exited:
                raise ConcurrentEffectBenchmarkError(
                    f"Workers exited before the release gate was opened: {exited}"
                )
            time.sleep(0.01)
        else:
            raise ConcurrentEffectBenchmarkError(
                "Only "
                f"{len(list(ready_dir.glob('*.ready')))} of {worker_count} workers became ready"
            )
        release_file.write_text("go\n", encoding="utf-8")

        results: list[dict[str, Any]] = []
        for worker_index, process in processes:
            try:
                stdout, stderr = process.communicate(timeout=config.process_timeout_seconds)
            except subprocess.TimeoutExpired as exc:
                process.kill()
                stdout, stderr = process.communicate()
                raise ConcurrentEffectBenchmarkError(
                    f"Worker {worker_index} exceeded the process timeout: {stderr[-1000:]}"
                ) from exc
            output: dict[str, Any] | None = None
            for line in reversed(stdout.splitlines()):
                try:
                    candidate = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(candidate, dict):
                    output = candidate
                    break
            results.append(
                {
                    "worker_index": worker_index,
                    "return_code": process.returncode,
                    "output": output,
                    "stdout": stdout[-2_000:],
                    "stderr": stderr[-2_000:],
                }
            )
        return results
    except BaseException:
        for _, process in processes:
            if process.poll() is None:
                process.kill()
        for _, process in processes:
            with suppress(subprocess.TimeoutExpired):
                process.communicate(timeout=5)
        raise


def _oracle_truth(
    config: ConcurrentEffectBenchmarkConfig,
    logical_id: str,
) -> dict[str, Any]:
    query = urlencode({"logical_id": logical_id})
    status, truth = _request_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/truth?{query}",
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise ConcurrentEffectBenchmarkError(f"Oracle truth request failed: HTTP {status}")
    return truth


def _run_level(
    config: ConcurrentEffectBenchmarkConfig,
    *,
    worker_count: int,
    execution_id: str,
) -> dict[str, Any]:
    from plugpull.storage.sqlite import SQLiteStorage

    level_dir = config.work_dir / f"workers-{worker_count:02d}-{execution_id[:8]}"
    level_dir.mkdir(parents=True, exist_ok=True)
    runtime_db = level_dir / "runtime.sqlite3"
    storage = SQLiteStorage(runtime_db, settle_window_seconds=0.0)
    storage.initialize()

    run_id = f"plugpull-concurrent-workflow-v1:{execution_id}:workers-{worker_count}"
    order_id = f"order-{execution_id[:12]}-{worker_count}"
    started = time.perf_counter()
    worker_results = _start_workers(
        config,
        worker_count=worker_count,
        run_id=run_id,
        order_id=order_id,
        runtime_db=runtime_db,
        run_dir=level_dir,
    )
    elapsed_ms = (time.perf_counter() - started) * 1_000

    expected_effects = [
        {
            "step": "refund",
            "scope_path": "workflow/payments",
            "tool_name": "payments.refund",
            "effect_key": f"order:{order_id}:refund",
        },
        {
            "step": "receipt",
            "scope_path": "workflow/notifications",
            "tool_name": "notifications.send_receipt",
            "effect_key": f"order:{order_id}:receipt",
        },
    ]
    effect_results: list[dict[str, Any]] = []
    for expected in expected_effects:
        logical_id = _logical_id(
            run_id,
            str(expected["scope_path"]),
            str(expected["tool_name"]),
            str(expected["effect_key"]),
        )
        truth = _oracle_truth(config, logical_id)
        effects = truth.get("effects", [])
        requests = truth.get("requests", [])
        effect_results.append(
            {
                **expected,
                "logical_id": logical_id,
                "provider_requests": truth.get("request_count", 0),
                "provider_effect_instances": truth.get("effect_instance_count", 0),
                "provider_effect_ids": [
                    item.get("effect_id") for item in effects if isinstance(item, dict)
                ],
                "provider_request_ids": [
                    item.get("request_id") for item in requests if isinstance(item, dict)
                ],
                "request_worker_ids": [
                    item.get("headers", {}).get("x-pp-worker-id")
                    for item in requests
                    if isinstance(item, dict) and isinstance(item.get("headers"), dict)
                ],
                "effect_statuses": [
                    item.get("status") for item in effects if isinstance(item, dict)
                ],
                "request_outcomes": [
                    item.get("outcome") for item in requests if isinstance(item, dict)
                ],
                "passed": (
                    truth.get("request_count") == 1
                    and truth.get("effect_instance_count") == 1
                    and len(effects) == 1
                    and isinstance(effects[0], dict)
                    and effects[0].get("status") == "COMMITTED"
                ),
            }
        )

    with sqlite3.connect(runtime_db) as connection:
        connection.row_factory = sqlite3.Row
        ledger_rows = connection.execute(
            "SELECT state, COUNT(*) AS count FROM pp_effects WHERE run_id = ? GROUP BY state",
            (run_id,),
        ).fetchall()
        ledger_states = {str(row["state"]): int(row["count"]) for row in ledger_rows}
        ledger_effect_count = int(
            connection.execute(
                "SELECT COUNT(*) FROM pp_effects WHERE run_id = ?", (run_id,)
            ).fetchone()[0]
        )

    completed_workers = sum(
        item["return_code"] == 0
        and isinstance(item.get("output"), dict)
        and item["output"].get("status") == "completed"
        and len(item["output"].get("steps", [])) == 2
        for item in worker_results
    )
    executed_steps = 0
    suppressed_invocations = 0
    for item in worker_results:
        output = item.get("output")
        if not isinstance(output, dict):
            continue
        for step in output.get("steps", []):
            if not isinstance(step, dict):
                continue
            executed_steps += int(step.get("executed_by_this_worker") is True)
            suppressed_invocations += int(step.get("suppressed_attempts", 0))

    passed = (
        completed_workers == worker_count
        and all(item["passed"] for item in effect_results)
        and ledger_effect_count == 2
        and ledger_states == {"COMMITTED": 2}
        and executed_steps == 2
    )
    return {
        "worker_count": worker_count,
        "duration_ms": round(elapsed_ms, 3),
        "completed_workers": completed_workers,
        "worker_results": worker_results,
        "logical_effects": effect_results,
        "provider_request_count": sum(int(item["provider_requests"]) for item in effect_results),
        "provider_effect_instance_count": sum(
            int(item["provider_effect_instances"]) for item in effect_results
        ),
        "ledger_effect_count": ledger_effect_count,
        "ledger_states": ledger_states,
        "winning_dispatches": executed_steps,
        "suppressed_invocations": suppressed_invocations,
        "passed": passed,
    }


def run_concurrent_effect_benchmark(
    config: ConcurrentEffectBenchmarkConfig,
) -> dict[str, Any]:
    """Run a multi-step same-effect race over several OS-process counts."""

    execution_id = uuid.uuid4().hex
    started_at = time.time()
    started = time.perf_counter()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    previous_oracle_config = _configure_oracle(config)
    results: list[dict[str, Any]] = []
    try:
        for worker_count in config.concurrency_levels:
            results.append(_run_level(config, worker_count=worker_count, execution_id=execution_id))
    finally:
        _restore_oracle_config(config, previous_oracle_config)

    completed_at = time.time()
    duration_seconds = time.perf_counter() - started
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_concurrent_effect_dispatch_benchmark",
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "completed_at_unix": completed_at,
        "duration_seconds": round(duration_seconds, 3),
        "oracle_url": config.oracle_url,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "seed": config.seed,
        "concurrency_levels": list(config.concurrency_levels),
        "workflow_steps": ["refund", "receipt"],
        "oracle_contract": {
            "idempotency_mode": "ignore",
            "lookup_mode": "strong",
            "fault": "slow",
            "provider_delay_seconds": config.provider_delay_seconds,
        },
        "interpretation": (
            "Each worker process executes the same two-step workflow under stable business "
            "effect keys. The Oracle ignores idempotency keys and delays commits, so a single "
            "provider request per logical effect must be enforced by PlugPull's shared ledger."
        ),
        "passed": all(item["passed"] for item in results),
        "worker_level_count": len(results),
        "total_workers": sum(item["worker_count"] for item in results),
        "total_provider_requests": sum(item["provider_request_count"] for item in results),
        "total_provider_effect_instances": sum(
            item["provider_effect_instance_count"] for item in results
        ),
        "results": results,
    }

    report_path = config.work_dir / "concurrent-effect-dispatch-report.json"
    repository_root = Path(__file__).resolve().parents[3]
    log_path = config.results_log_path or (repository_root / "results" / "log.jsonl")
    try:
        evidence_ref = str(report_path.resolve().relative_to(repository_root))
    except ValueError:
        evidence_ref = str(report_path.resolve())
    report["oracle_config_restored"] = True
    report["report_path"] = str(report_path)
    report["results_log_path"] = str(log_path)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_entry = {
        "benchmark": "concurrent-effect-dispatch-v1",
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "seed": config.seed,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "worker_counts": list(config.concurrency_levels),
        "workflow_steps": ["refund", "receipt"],
        "provider_idempotency_mode": "ignore",
        "provider_request_count": report["total_provider_requests"],
        "provider_effect_instance_count": report["total_provider_effect_instances"],
        "duration_seconds": report["duration_seconds"],
        "passed": report["passed"],
        "evidence": evidence_ref,
    }
    with log_path.open("a", encoding="utf-8") as stream:
        stream.write(
            json.dumps(log_entry, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        )
    return report
