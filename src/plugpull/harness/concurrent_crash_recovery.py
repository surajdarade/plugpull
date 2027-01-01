"""Concurrent worker-crash and provider-reconciliation reliability benchmark.

A designated worker owns the refund lease, asks the independent Oracle to commit
that effect, and terminates before it can persist completion. Competing workers
remain active against the same SQLite ledger. The controller expires the stale
lease, reconciles from Oracle truth, and verifies that a survivor completes the
receipt without replaying the refund.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import platform
import sqlite3
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import ClaimDenial
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


@dataclass(frozen=True, slots=True)
class ConcurrentCrashRecoveryBenchmarkConfig:
    """Controls the competing-worker crash/recovery experiment."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    concurrency_levels: tuple[int, ...] = (2, 4, 8)
    seed: int = 20261231
    amount: float = 42.0
    lease_ttl_seconds: float = 1.5
    provider_start_delay_seconds: float = 0.4
    process_timeout_seconds: float = 120.0
    http_timeout_seconds: float = 10.0
    step_timeout_seconds: float = 45.0
    results_log_path: Path | None = None
    crash_step: Literal["refund", "receipt"] = "refund"

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http"):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        if self.crash_step not in {"refund", "receipt"}:
            raise ValueError("crash_step must be either refund or receipt")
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
            "lease_ttl_seconds",
            "provider_start_delay_seconds",
            "process_timeout_seconds",
            "http_timeout_seconds",
            "step_timeout_seconds",
        ):
            value = getattr(self, field_name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{field_name} must be finite and positive")
        if self.lease_ttl_seconds <= self.provider_start_delay_seconds + 0.2:
            raise ValueError(
                "lease_ttl_seconds must exceed provider_start_delay_seconds by at least 0.2s"
            )
        if self.step_timeout_seconds <= (
            self.lease_ttl_seconds + self.provider_start_delay_seconds + 1.0
        ):
            raise ValueError(
                "step_timeout_seconds must exceed the lease and provider-start delay window"
            )
        if self.process_timeout_seconds <= 2 * self.step_timeout_seconds:
            raise ValueError(
                "process_timeout_seconds must exceed twice step_timeout_seconds "
                "for the two-step workflow"
            )


class ConcurrentCrashRecoveryBenchmarkError(RuntimeError):
    """Raised when the Oracle or process harness cannot complete safely."""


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
        raise ConcurrentCrashRecoveryBenchmarkError(
            f"Cannot reach Effect Oracle at {url}: {exc.reason}"
        ) from exc
    except OSError as exc:
        raise ConcurrentCrashRecoveryBenchmarkError(
            f"Effect Oracle request failed: {type(exc).__name__}"
        ) from exc
    with response:
        raw = response.read()
        try:
            decoded = json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            raise ConcurrentCrashRecoveryBenchmarkError(
                "Effect Oracle returned invalid JSON"
            ) from exc
        if not isinstance(decoded, dict):
            raise ConcurrentCrashRecoveryBenchmarkError(
                "Effect Oracle returned a non-object response"
            )
        return int(response.status), decoded


def _configure_oracle(config: ConcurrentCrashRecoveryBenchmarkConfig) -> dict[str, Any]:
    base = config.oracle_url.rstrip("/")
    headers = _admin_headers()
    status, health = _request_json("GET", f"{base}/health", timeout=config.http_timeout_seconds)
    if status != 200 or health.get("status") != "ok":
        raise ConcurrentCrashRecoveryBenchmarkError(
            f"Effect Oracle health check failed: {health!r}"
        )

    status, current = _request_json(
        "GET", f"{base}/admin/config", headers=headers, timeout=config.http_timeout_seconds
    )
    previous = current.get("config")
    if status != 200 or not isinstance(previous, dict):
        raise ConcurrentCrashRecoveryBenchmarkError(
            "Cannot read Oracle configuration; check PLUGPULL_ORACLE_ADMIN_TOKEN "
            "and admin permissions."
        )

    updates = {
        "idempotency_mode": "ignore",
        "lookup_mode": "strong",
        "lookup_lag_seconds": 0.0,
        "default_fault": "none",
        "default_delay_seconds": 0.0,
    }
    status, configured = _request_json(
        "POST",
        f"{base}/admin/config",
        payload=updates,
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or configured.get("status") != "configured":
        raise ConcurrentCrashRecoveryBenchmarkError(
            f"Could not configure Oracle for concurrent crash recovery: HTTP {status}"
        )
    return previous


def _restore_oracle_config(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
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
        raise ConcurrentCrashRecoveryBenchmarkError(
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


def _wait_for_file(
    path: Path,
    *,
    deadline: float,
    description: str,
    processes: list[tuple[int, subprocess.Popen[str]]],
) -> None:
    while time.monotonic() < deadline:
        if path.exists():
            return
        exited = [
            (index, process.returncode)
            for index, process in processes
            if process.poll() is not None
        ]
        if exited:
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Workers exited before {description}: {exited}"
            )
        time.sleep(0.01)
    raise ConcurrentCrashRecoveryBenchmarkError(f"Timed out waiting for {description}: {path}")


def _stop_processes(processes: list[tuple[int, subprocess.Popen[str]]]) -> None:
    for _, process in processes:
        if process.poll() is None:
            process.kill()
    for _, process in processes:
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.communicate(timeout=5)


def _parse_worker_output(stdout: str) -> dict[str, Any] | None:
    for line in reversed(stdout.splitlines()):
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _start_and_recover_workers(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
    *,
    worker_count: int,
    run_id: str,
    order_id: str,
    runtime_db: Path,
    run_dir: Path,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    repository_root = Path(__file__).resolve().parents[3]
    source_dir = repository_root / "src"
    old_path = os.environ.get("PYTHONPATH")
    python_path = str(source_dir) if not old_path else str(source_dir) + os.pathsep + old_path
    winner_release = run_dir / "release-winner"
    competitors_release = run_dir / "release-competitors"
    provider_started = run_dir / "winner-provider-started.json"
    crash_observed = run_dir / "winner-crash-observed.json"
    ready_dir = run_dir / "ready"
    ready_dir.mkdir(parents=True, exist_ok=True)
    processes: list[tuple[int, subprocess.Popen[str]]] = []

    for worker_index in range(worker_count):
        role = "winner" if worker_index == 0 else "competitor"
        worker_id = f"concurrent-crash-{run_id}-{worker_index:03d}"
        command = [
            sys.executable,
            "-m",
            "plugpull.harness.concurrent_crash_worker",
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
            "--role",
            role,
            "--crash-step",
            config.crash_step,
            "--ready-file",
            str((ready_dir / f"worker-{worker_index:03d}.ready").resolve()),
            "--winner-release-file",
            str(winner_release.resolve()),
            "--competitors-release-file",
            str(competitors_release.resolve()),
            "--provider-started-file",
            str(provider_started.resolve()),
            "--crash-observed-file",
            str(crash_observed.resolve()),
            "--provider-start-delay",
            str(config.provider_start_delay_seconds),
            "--lease-ttl",
            str(config.lease_ttl_seconds),
            "--http-timeout",
            str(config.http_timeout_seconds),
            "--step-timeout",
            str(config.step_timeout_seconds),
        ]
        environment = os.environ.copy()
        environment.pop("PLUGPULL_FAILPOINTS", None)
        environment["PYTHONPATH"] = python_path
        process = subprocess.Popen(
            command,
            cwd=repository_root,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        processes.append((worker_index, process))

    try:
        ready_deadline = time.monotonic() + config.process_timeout_seconds
        while time.monotonic() < ready_deadline:
            if len(list(ready_dir.glob("*.ready"))) == worker_count:
                break
            exited = [
                (index, process.returncode)
                for index, process in processes
                if process.poll() is not None
            ]
            if exited:
                raise ConcurrentCrashRecoveryBenchmarkError(
                    f"Workers exited before becoming ready: {exited}"
                )
            time.sleep(0.01)
        else:
            raise ConcurrentCrashRecoveryBenchmarkError(
                "Only "
                f"{len(list(ready_dir.glob('*.ready')))} of {worker_count} workers became ready"
            )

        # The winner alone is released first. It writes provider_started while
        # holding the target step lease, pauses briefly, then issues the faulted call.
        winner_release.write_text("go\n", encoding="utf-8")
        _wait_for_file(
            provider_started,
            deadline=time.monotonic() + config.process_timeout_seconds,
            description=f"winner to acquire the {config.crash_step} lease",
            processes=processes,
        )
        competitors_release.write_text("go\n", encoding="utf-8")
        _wait_for_file(
            crash_observed,
            deadline=time.monotonic() + config.process_timeout_seconds,
            description="Oracle-confirmed provider commit and winner termination marker",
            processes=processes,
        )

        winner_index, winner_process = processes[0]
        try:
            winner_stdout, winner_stderr = winner_process.communicate(
                timeout=config.process_timeout_seconds
            )
        except subprocess.TimeoutExpired as exc:
            winner_process.kill()
            winner_stdout, winner_stderr = winner_process.communicate()
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Winning worker did not terminate after provider commit: {winner_stderr[-1000:]}"
            ) from exc
        winner_result = {
            "worker_index": winner_index,
            "return_code": winner_process.returncode,
            "output": _parse_worker_output(winner_stdout),
            "stdout": winner_stdout[-2_000:],
            "stderr": winner_stderr[-2_000:],
        }
        crash_metadata = json.loads(crash_observed.read_text(encoding="utf-8"))
        if winner_process.returncode != 86:
            raise ConcurrentCrashRecoveryBenchmarkError(
                "Expected winning worker exit code 86 after the Oracle commit; "
                f"received {winner_process.returncode}."
            )

        # This truth read occurs after the worker's hard exit and before lease
        # expiry/reconciliation, proving the provider committed independently.
        refund_logical_id = _logical_id(
            run_id,
            "workflow/payments",
            "payments.refund",
            f"order:{order_id}:refund",
        )
        receipt_logical_id = _logical_id(
            run_id,
            "workflow/notifications",
            "notifications.send_receipt",
            f"order:{order_id}:receipt",
        )
        crash_logical_id = (
            refund_logical_id if config.crash_step == "refund" else receipt_logical_id
        )
        prior_effect_counts: dict[str, int] | None = None
        if config.crash_step == "receipt":
            # The refund is the completed predecessor. It must already be visible
            # in independent provider truth before the receipt crash is reconciled.
            prior_effect_counts = _truth_counts(_oracle_truth(config, refund_logical_id))
            if prior_effect_counts != {"provider_requests": 1, "effect_instances": 1}:
                raise ConcurrentCrashRecoveryBenchmarkError(
                    "Expected the predecessor refund to be committed exactly once "
                    f"before the receipt crash; got {prior_effect_counts}"
                )

        pre_truth = _oracle_truth(config, crash_logical_id)
        pre_counts = _truth_counts(pre_truth)
        if pre_counts != {"provider_requests": 1, "effect_instances": 1}:
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Expected one committed {config.crash_step} before reconciliation; "
                f"got {pre_counts}"
            )

        reconciliation = _reconcile_crashed_effect(
            config,
            runtime_db=runtime_db,
            run_id=run_id,
            logical_id=crash_logical_id,
        )

        competitor_results: list[dict[str, Any]] = []
        for worker_index, process in processes[1:]:
            try:
                stdout, stderr = process.communicate(timeout=config.process_timeout_seconds)
            except subprocess.TimeoutExpired as exc:
                _stop_processes(processes)
                raise ConcurrentCrashRecoveryBenchmarkError(
                    f"Competitor {worker_index} exceeded process timeout: {stderr[-1000:]}"
                ) from exc
            competitor_results.append(
                {
                    "worker_index": worker_index,
                    "return_code": process.returncode,
                    "output": _parse_worker_output(stdout),
                    "stdout": stdout[-2_000:],
                    "stderr": stderr[-2_000:],
                }
            )

        orchestration = {
            "winner": winner_result,
            "winner_crash": crash_metadata,
            "pre_reconciliation_oracle": pre_counts,
            "pre_crash_prior_effect_oracle": prior_effect_counts,
            "reconciliation": reconciliation,
            "competitors": competitor_results,
        }
        return orchestration, competitor_results
    except BaseException:
        _stop_processes(processes)
        raise


def _oracle_truth(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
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
        raise ConcurrentCrashRecoveryBenchmarkError(f"Oracle truth request failed: HTTP {status}")
    return truth


def _truth_counts(truth: dict[str, Any]) -> dict[str, int]:
    requests = truth.get("request_count")
    effects = truth.get("effect_instance_count")
    if not isinstance(requests, int) or not isinstance(effects, int):
        raise ConcurrentCrashRecoveryBenchmarkError("Oracle truth omitted request/effect counts")
    return {"provider_requests": requests, "effect_instances": effects}


def _reconcile_crashed_effect(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
    *,
    runtime_db: Path,
    run_id: str,
    logical_id: str,
) -> dict[str, Any]:
    recovery_started = time.perf_counter()
    lease_wait_seconds = config.lease_ttl_seconds + 0.2
    time.sleep(lease_wait_seconds)
    reconciliation_started = time.perf_counter()
    storage = SQLiteStorage(runtime_db, settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id="concurrent-crash-recovery-reconciler",
        lease_ttl=max(5.0, config.lease_ttl_seconds),
    )
    try:
        expired = runtime.expire_stale_executions(limit=100)
        due = [item for item in storage.due_work(limit=100) if item.run_id == run_id]
        unknown = [item for item in due if item.state is EffectState.UNKNOWN]
        if len(unknown) != 1:
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Expected exactly one UNKNOWN effect after {config.crash_step} crash; "
                f"found {len(unknown)} "
                f"(expired_leases={expired})"
            )
        effect = unknown[0]
        if effect.effect_key != logical_id:
            raise ConcurrentCrashRecoveryBenchmarkError(
                "Recovered effect identity did not match the Oracle logical identity"
            )
        query = urlencode({"logical_id": logical_id})
        status, observation = _request_json(
            "GET",
            f"{config.oracle_url.rstrip('/')}/lookup?{query}",
            timeout=config.http_timeout_seconds,
        )
        if status != 200:
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Oracle lookup failed during reconciliation: HTTP {status}"
            )
        reconciled = runtime.reconcile_lookup(
            effect.effect_id,
            observation,
            expected_logical_id=logical_id,
            reconcile_ttl=5.0,
        )
        if isinstance(reconciled, ClaimDenial):
            raise ConcurrentCrashRecoveryBenchmarkError(
                f"Reconciliation claim was rejected: {reconciled.reason}"
            )
        return {
            "expired_leases": expired,
            "effect_id": reconciled.effect_id,
            "effect_key": reconciled.effect_key,
            "state": reconciled.state.value,
            "oracle_lookup_status": observation.get("status"),
            "oracle_effect_count": len(observation.get("effects", []))
            if isinstance(observation.get("effects"), list)
            else None,
            "lease_expiry_wait_ms": round(lease_wait_seconds * 1_000, 3),
            "reconciliation_ms": round((time.perf_counter() - reconciliation_started) * 1_000, 3),
            "recovery_total_ms": round((time.perf_counter() - recovery_started) * 1_000, 3),
        }
    finally:
        storage.close()


def _effect_observation(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
    *,
    run_id: str,
    scope_path: str,
    tool_name: str,
    effect_key: str,
    step: str,
) -> dict[str, Any]:
    logical_id = _logical_id(run_id, scope_path, tool_name, effect_key)
    truth = _oracle_truth(config, logical_id)
    effects = truth.get("effects", [])
    requests = truth.get("requests", [])
    return {
        "step": step,
        "scope_path": scope_path,
        "tool_name": tool_name,
        "effect_key": effect_key,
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
        "effect_statuses": [item.get("status") for item in effects if isinstance(item, dict)],
        "request_outcomes": [item.get("outcome") for item in requests if isinstance(item, dict)],
        "passed": (
            truth.get("request_count") == 1
            and truth.get("effect_instance_count") == 1
            and len(effects) == 1
            and isinstance(effects[0], dict)
            and effects[0].get("status") == "COMMITTED"
        ),
    }


def _run_level(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
    *,
    worker_count: int,
    execution_id: str,
) -> dict[str, Any]:
    level_dir = config.work_dir / f"workers-{worker_count:02d}-{execution_id[:8]}"
    level_dir.mkdir(parents=True, exist_ok=True)
    runtime_db = level_dir / "runtime.sqlite3"
    storage = SQLiteStorage(runtime_db, settle_window_seconds=0.0)
    storage.initialize()
    storage.close()

    benchmark_version = "v1" if config.crash_step == "refund" else "v2"
    run_id = (
        f"plugpull-concurrent-crash-recovery-{benchmark_version}:"
        f"{execution_id}:workers-{worker_count}"
    )
    order_id = f"order-{execution_id[:12]}-{worker_count}"
    started = time.perf_counter()
    orchestration, competitor_results = _start_and_recover_workers(
        config,
        worker_count=worker_count,
        run_id=run_id,
        order_id=order_id,
        runtime_db=runtime_db,
        run_dir=level_dir,
    )
    elapsed_ms = (time.perf_counter() - started) * 1_000

    refund = _effect_observation(
        config,
        run_id=run_id,
        scope_path="workflow/payments",
        tool_name="payments.refund",
        effect_key=f"order:{order_id}:refund",
        step="refund",
    )
    receipt = _effect_observation(
        config,
        run_id=run_id,
        scope_path="workflow/notifications",
        tool_name="notifications.send_receipt",
        effect_key=f"order:{order_id}:receipt",
        step="receipt",
    )

    with sqlite3.connect(runtime_db) as connection:
        connection.row_factory = sqlite3.Row
        state_rows = connection.execute(
            "SELECT state, COUNT(*) AS count FROM pp_effects WHERE run_id = ? GROUP BY state",
            (run_id,),
        ).fetchall()
        ledger_states = {str(row["state"]): int(row["count"]) for row in state_rows}
        ledger_effect_count = int(
            connection.execute(
                "SELECT COUNT(*) FROM pp_effects WHERE run_id = ?", (run_id,)
            ).fetchone()[0]
        )
        attempt_count = int(
            connection.execute(
                "SELECT COUNT(*) FROM pp_attempts a JOIN pp_effects e ON e.effect_id = a.effect_id "
                "WHERE e.run_id = ?",
                (run_id,),
            ).fetchone()[0]
        )

    winner = orchestration["winner"]
    worker_completion_count = sum(
        item["return_code"] == 0
        and isinstance(item.get("output"), dict)
        and item["output"].get("status") == "completed"
        and len(item["output"].get("steps", [])) == 2
        for item in competitor_results
    )
    refund_dispatchers = sum(
        step.get("executed_by_this_worker") is True
        for worker in competitor_results
        if isinstance(worker.get("output"), dict)
        for step in worker["output"].get("steps", [])
        if isinstance(step, dict) and step.get("step") == "refund"
    )
    receipt_dispatchers = sum(
        step.get("executed_by_this_worker") is True
        for worker in competitor_results
        if isinstance(worker.get("output"), dict)
        for step in worker["output"].get("steps", [])
        if isinstance(step, dict) and step.get("step") == "receipt"
    )
    suppressed_invocations = sum(
        int(step.get("suppressed_attempts", 0))
        for worker in competitor_results
        if isinstance(worker.get("output"), dict)
        for step in worker["output"].get("steps", [])
        if isinstance(step, dict)
    )
    reconciliation = orchestration["reconciliation"]
    expected_receipt_dispatchers = 1 if config.crash_step == "refund" else 0
    expected_refund_dispatchers = 0
    crash_effect = refund if config.crash_step == "refund" else receipt
    crash_worker_id = orchestration["winner_crash"].get("worker_id")
    crash_worker_matches_provider_request = crash_effect["request_worker_ids"] == [crash_worker_id]
    predecessor_effect_completed_by_crash_worker = (
        None
        if config.crash_step == "refund"
        else (
            orchestration["pre_crash_prior_effect_oracle"]
            == {"provider_requests": 1, "effect_instances": 1}
            and refund["request_worker_ids"] == [crash_worker_id]
        )
    )
    prior_effect_ok = predecessor_effect_completed_by_crash_worker is not False
    crash_marker_matches_logical_effect = (
        orchestration["winner_crash"].get("logical_id") == crash_effect["logical_id"]
    )
    passed = (
        winner["return_code"] == 86
        and orchestration["winner_crash"].get("effect_committed") is True
        and orchestration["pre_reconciliation_oracle"]
        == {"provider_requests": 1, "effect_instances": 1}
        and reconciliation.get("expired_leases") == 1
        and reconciliation.get("oracle_lookup_status") == "FOUND"
        and reconciliation.get("oracle_effect_count") == 1
        and reconciliation.get("state") == EffectState.COMMITTED.value
        and worker_completion_count == worker_count - 1
        and receipt_dispatchers == expected_receipt_dispatchers
        and refund_dispatchers == expected_refund_dispatchers
        and crash_worker_matches_provider_request
        and crash_marker_matches_logical_effect
        and prior_effect_ok
        and refund["passed"]
        and receipt["passed"]
        and ledger_effect_count == 2
        and ledger_states == {"COMMITTED": 2}
        and attempt_count == 2
    )
    return {
        "worker_count": worker_count,
        "duration_ms": round(elapsed_ms, 3),
        "crashed_winner": winner,
        "pre_reconciliation_oracle": orchestration["pre_reconciliation_oracle"],
        "reconciliation": reconciliation,
        "completed_competitors": worker_completion_count,
        "expected_competitors": worker_count - 1,
        "competitor_results": competitor_results,
        "logical_effects": [refund, receipt],
        "provider_request_count": refund["provider_requests"] + receipt["provider_requests"],
        "provider_effect_instance_count": (
            refund["provider_effect_instances"] + receipt["provider_effect_instances"]
        ),
        "ledger_effect_count": ledger_effect_count,
        "ledger_states": ledger_states,
        "ledger_attempt_count": attempt_count,
        "crash_step": config.crash_step,
        "refund_dispatchers_after_crash": refund_dispatchers,
        "receipt_dispatchers_after_crash": receipt_dispatchers,
        "receipt_dispatchers": receipt_dispatchers,
        "crash_worker_matched_provider_request": crash_worker_matches_provider_request,
        "crash_marker_matched_logical_effect": crash_marker_matches_logical_effect,
        "predecessor_effect_completed_by_crash_worker": (
            predecessor_effect_completed_by_crash_worker
        ),
        "pre_crash_prior_effect_oracle": orchestration["pre_crash_prior_effect_oracle"],
        "suppressed_invocations": suppressed_invocations,
        "passed": passed,
    }


def run_concurrent_crash_recovery_benchmark(
    config: ConcurrentCrashRecoveryBenchmarkConfig,
) -> dict[str, Any]:
    """Crash one lease owner after provider commit while competitors remain live."""

    execution_id = uuid.uuid4().hex
    started_at = time.time()
    started = time.perf_counter()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    previous_oracle_config = _configure_oracle(config)
    results: list[dict[str, Any]] = []
    restore_error: str | None = None
    try:
        for worker_count in config.concurrency_levels:
            results.append(_run_level(config, worker_count=worker_count, execution_id=execution_id))
    finally:
        try:
            _restore_oracle_config(config, previous_oracle_config)
        except ConcurrentCrashRecoveryBenchmarkError as exc:
            restore_error = str(exc)

    completed_at = time.time()
    duration_seconds = time.perf_counter() - started
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": (
            "plugpull_concurrent_crash_recovery_benchmark"
            if config.crash_step == "refund"
            else "plugpull_multi_step_crash_recovery_benchmark"
        ),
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
        "crash_step": config.crash_step,
        "fault_boundary": (
            f"Oracle {config.crash_step} commit followed by worker os._exit "
            "before PlugPull ledger completion"
        ),
        "oracle_contract": {
            "idempotency_mode": "ignore",
            "lookup_mode": "strong",
            "default_fault": "none",
            "winner_fault": "kill_client_after_commit",
        },
        "interpretation": (
            (
                "One designated worker claims the refund effect and is terminated after the "
                "independent Oracle commits it but before PlugPull records completion. Other "
                "workers remain active, wait on the same durable effect, and continue the receipt "
                "step only after controller-driven lease expiry and provider-truth reconciliation."
            )
            if config.crash_step == "refund"
            else (
                "One designated worker first commits the refund, then claims the receipt effect "
                "and is terminated after the independent Oracle commits the receipt but before "
                "PlugPull records completion. Other workers remain active, preserve the already "
                "committed refund, and finish only after controller-driven receipt lease expiry "
                "and provider-truth reconciliation."
            )
        ),
        "passed": (restore_error is None and all(item["passed"] for item in results)),
        "worker_level_count": len(results),
        "total_workers": sum(item["worker_count"] for item in results),
        "total_crashed_winners": sum(
            item["crashed_winner"]["return_code"] == 86 for item in results
        ),
        "total_provider_requests": sum(item["provider_request_count"] for item in results),
        "total_provider_effect_instances": sum(
            item["provider_effect_instance_count"] for item in results
        ),
        "total_completed_competitors": sum(item["completed_competitors"] for item in results),
        "total_suppressed_invocations": sum(item["suppressed_invocations"] for item in results),
        "oracle_config_restored": restore_error is None,
        "oracle_config_restore_error": restore_error,
        "results": results,
    }
    report_filename = (
        "concurrent-crash-recovery-report.json"
        if config.crash_step == "refund"
        else "multi-step-crash-recovery-report.json"
    )
    report_path = config.work_dir / report_filename
    repository_root = Path(__file__).resolve().parents[3]
    log_path = config.results_log_path or (repository_root / "results" / "log.jsonl")
    try:
        evidence_ref = str(report_path.resolve().relative_to(repository_root))
    except ValueError:
        evidence_ref = str(report_path.resolve())
    report["report_path"] = str(report_path)
    report["results_log_path"] = str(log_path)
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_entry = {
        "benchmark": (
            "concurrent-crash-recovery-v1"
            if config.crash_step == "refund"
            else "multi-step-crash-recovery-v2"
        ),
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "seed": config.seed,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "worker_counts": list(config.concurrency_levels),
        "workflow_steps": ["refund", "receipt"],
        "provider_idempotency_mode": "ignore",
        "fault_boundary": (
            f"{config.crash_step}_provider_commit_then_worker_exit_before_ledger_completion"
        ),
        "provider_request_count": report["total_provider_requests"],
        "provider_effect_instance_count": report["total_provider_effect_instances"],
        "crashed_winners": report["total_crashed_winners"],
        "completed_competitors": report["total_completed_competitors"],
        "duration_seconds": report["duration_seconds"],
        "passed": report["passed"],
        "evidence": evidence_ref,
    }
    with log_path.open("a", encoding="utf-8") as stream:
        stream.write(
            json.dumps(log_entry, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        )
    return report
