"""Multi-instance PostgreSQL runtime coordination benchmark V9.

V9 launches independent OS processes. Each process creates its own
PostgresStorage and EffectRuntime instance, while all instances coordinate
through one isolated shared PostgreSQL schema. The harness measures the
single-winner execution race, hard worker death after an Oracle commit,
reconciliation contention, and stale-fence rejection.

This is a same-host multi-process experiment. It does not simulate multiple
hosts, network partitions, PostgreSQL server failure, or machine power loss.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import math
import os
import platform
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.types import (
    BudgetRequest,
    ContractClass,
    EffectSpec,
    JSONValue,
    PolicyDecision,
    PolicyDecisionKind,
)
from plugpull.storage.postgres import PostgresStorage

REPORT_TYPE = "plugpull_postgres_multi_instance_runtime_v9"
CRASH_EXIT_CODE = 86


class MultiInstanceV9Error(RuntimeError):
    """Raised when a V9 runtime-instance experiment cannot be completed."""


def parse_instances(value: str) -> tuple[int, ...]:
    """Parse a distinct comma-separated list of instance counts (2 through 32)."""

    parts = value.split(",")
    if any(not item.strip() for item in parts):
        raise ValueError("instances must not contain empty entries")
    try:
        values = tuple(int(item.strip()) for item in parts)
    except ValueError as exc:
        raise ValueError("instances must be comma-separated positive integers") from exc
    if not values:
        raise ValueError("at least one instance count is required")
    if len(set(values)) != len(values):
        raise ValueError("instance counts must not contain duplicates")
    if any(item < 2 or item > 32 for item in values):
        raise ValueError("each instance count must be between 2 and 32")
    return values


@dataclass(frozen=True, slots=True)
class PostgresMultiInstanceV9Config:
    postgres_dsn: str
    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("artifacts/postgres-multi-instance-v9")
    instances: tuple[int, ...] = (2, 4, 8)
    repetitions: int = 1
    seed: int = 20261230
    amount: float = 42.0
    lease_ttl_seconds: float = 1.5
    reconcile_ttl_seconds: float = 5.0
    process_timeout_seconds: float = 45.0
    oracle_timeout_seconds: float = 10.0
    barrier_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        if not self.postgres_dsn.strip():
            raise ValueError("postgres_dsn must be non-empty")
        if not self.oracle_url.startswith(("http://", "https://")):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        if not self.instances or len(set(self.instances)) != len(self.instances):
            raise ValueError("instances must be non-empty and distinct")
        if any(
            isinstance(item, bool) or not isinstance(item, int) or not 2 <= item <= 32
            for item in self.instances
        ):
            raise ValueError("each instance count must be an integer from 2 through 32")
        if (
            isinstance(self.repetitions, bool)
            or not isinstance(self.repetitions, int)
            or not 1 <= self.repetitions <= 10
        ):
            raise ValueError("repetitions must be an integer from 1 through 10")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if isinstance(self.amount, bool) or not math.isfinite(self.amount) or self.amount <= 0:
            raise ValueError("amount must be finite and positive")
        timings = (
            self.lease_ttl_seconds,
            self.reconcile_ttl_seconds,
            self.process_timeout_seconds,
            self.oracle_timeout_seconds,
            self.barrier_timeout_seconds,
        )
        if any(not math.isfinite(item) or item <= 0 for item in timings):
            raise ValueError("timeouts and lease values must be finite and positive")
        if self.lease_ttl_seconds >= self.reconcile_ttl_seconds:
            raise ValueError("reconcile_ttl_seconds must exceed lease_ttl_seconds")


@dataclass(frozen=True, slots=True)
class WorkerSpec:
    action: str
    worker_id: str
    schema: str
    effect_id: str
    run_id: str
    effect_key: str
    logical_id: str
    idempotency_key: str
    order_id: str
    oracle_url: str
    work_dir: Path
    amount: float
    lease_ttl_seconds: float
    reconcile_ttl_seconds: float
    barrier_timeout_seconds: float
    oracle_timeout_seconds: float
    seed: int
    stale_fence: int = 1


def _http_json(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    body = None
    request_headers = dict(headers or {})
    if payload is not None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    request = Request(url, data=body, headers=request_headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except (URLError, OSError) as exc:
        raise MultiInstanceV9Error(f"Oracle {method} failed: {type(exc).__name__}") from exc
    with response:
        raw = response.read()
        status = int(response.status)
    try:
        decoded = json.loads(raw) if raw else {}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise MultiInstanceV9Error("Oracle returned invalid JSON") from exc
    if not isinstance(decoded, dict):
        raise MultiInstanceV9Error("Oracle returned a non-object response")
    return status, decoded


def _admin_headers() -> dict[str, str]:
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    return {} if not token else {"X-PP-Admin-Token": token}


def _configure_oracle(config: PostgresMultiInstanceV9Config) -> dict[str, Any]:
    status, health = _http_json(
        "GET", f"{config.oracle_url.rstrip('/')}/health", timeout=config.oracle_timeout_seconds
    )
    if status != 200 or health.get("status") != "ok":
        raise MultiInstanceV9Error("Oracle health check failed")
    status, current = _http_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        headers=_admin_headers(),
        timeout=config.oracle_timeout_seconds,
    )
    previous = current.get("config")
    if status != 200 or not isinstance(previous, dict):
        raise MultiInstanceV9Error("Cannot read Oracle admin configuration")
    status, response = _http_json(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        payload={
            "idempotency_mode": "honor",
            "lookup_mode": "strong",
            "lookup_lag_seconds": 0.0,
            "default_fault": "none",
            "default_delay_seconds": 0.0,
        },
        headers=_admin_headers(),
        timeout=config.oracle_timeout_seconds,
    )
    if status != 200 or response.get("status") != "configured":
        raise MultiInstanceV9Error("Could not configure deterministic Oracle behavior")
    return previous


def _restore_oracle(config: PostgresMultiInstanceV9Config, previous: dict[str, Any]) -> None:
    status, response = _http_json(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        payload=previous,
        headers=_admin_headers(),
        timeout=config.oracle_timeout_seconds,
    )
    if status != 200 or response.get("status") != "configured":
        raise MultiInstanceV9Error("Oracle configuration restoration failed")


def _oracle_truth(config: PostgresMultiInstanceV9Config, logical_id: str) -> dict[str, int]:
    query = urlencode({"logical_id": logical_id})
    status, truth = _http_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/truth?{query}",
        headers=_admin_headers(),
        timeout=config.oracle_timeout_seconds,
    )
    if status != 200:
        raise MultiInstanceV9Error("Oracle truth query failed")
    request_count = truth.get("request_count")
    effect_count = truth.get("effect_instance_count")
    if not isinstance(request_count, int) or not isinstance(effect_count, int):
        raise MultiInstanceV9Error("Oracle truth omitted provider request/effect counts")
    return {"provider_requests": request_count, "provider_effects": effect_count}


def _make_effect(
    *,
    run_id: str,
    effect_key: str,
    order_id: str,
    amount: float,
) -> EffectSpec:
    arguments: dict[str, JSONValue] = {
        "order_id": order_id,
        "amount": amount,
        "currency": "USD",
    }
    fingerprint = hashlib.sha256(
        json.dumps(arguments, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return EffectSpec(
        effect_key=effect_key,
        run_id=run_id,
        scope_path="distributed-runtime-v9/payments",
        tool="payments.refund",
        tool_version="1",
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        key_material_hash=hashlib.sha256(effect_key.encode("utf-8")).hexdigest(),
        args_fingerprint=fingerprint,
        args_redacted=arguments,
    )


def _prepare_case(
    config: PostgresMultiInstanceV9Config,
    *,
    schema: str,
    run_id: str,
    effect_key: str,
    order_id: str,
    budget_key: str,
) -> tuple[PostgresStorage, str, float]:
    storage = PostgresStorage(
        config.postgres_dsn,
        schema=schema,
        settle_window_seconds=0.0,
        connect_timeout_seconds=5,
    )
    try:
        storage.initialize()
        storage.begin_run(run_id, input_fingerprint="postgres-multi-instance-runtime-v9")
        effect = _make_effect(
            run_id=run_id,
            effect_key=effect_key,
            order_id=order_id,
            amount=config.amount,
        )
        window_start = math.floor(time.time() / 3_600) * 3_600.0
        created = storage.record_intent(
            effect,
            [
                BudgetRequest(
                    budget_key=budget_key,
                    amount=config.amount,
                    window_start=window_start,
                    limit_amount=config.amount * 2,
                )
            ],
        )
        storage.record_policy_decision(
            created.effect.effect_id,
            PolicyDecision(PolicyDecisionKind.ALLOW, "postgres-multi-instance-v9"),
        )
        return storage, created.effect.effect_id, window_start
    except BaseException:
        with contextlib.suppress(Exception):
            storage.drop_schema()
        storage.close()
        raise


def _integrity_snapshot(storage: PostgresStorage) -> dict[str, Any]:
    integrity = storage.verify_integrity()
    return {"ok": integrity.ok, "violations": list(integrity.violations)}


def _snapshot(
    storage: PostgresStorage,
    *,
    effect_id: str,
    budget_key: str,
    window_start: float,
) -> dict[str, Any]:
    with storage.connection() as connection:
        effect_row = connection.execute(
            "SELECT state, version, fence, attempt_count FROM pp_effects WHERE effect_id = ?",
            (effect_id,),
        ).fetchone()
        budget_row = connection.execute(
            """SELECT held, consumed, limit_amount FROM pp_budgets
               WHERE budget_key = ? AND window_start = ?""",
            (budget_key, window_start),
        ).fetchone()
        hold_rows = connection.execute(
            """SELECT status, amount FROM pp_budget_holds
               WHERE effect_id = ? AND budget_key = ?""",
            (effect_id, budget_key),
        ).fetchall()
    if effect_row is None or budget_row is None:
        raise MultiInstanceV9Error("Expected effect or budget row is missing")
    return {
        "state": str(effect_row["state"]),
        "version": int(effect_row["version"]),
        "fence": int(effect_row["fence"]),
        "attempt_count": int(effect_row["attempt_count"]),
        "budget": {
            "held": float(budget_row["held"]),
            "consumed": float(budget_row["consumed"]),
            "limit": float(budget_row["limit_amount"]),
        },
        "budget_holds": [
            {"status": str(row["status"]), "amount": float(row["amount"])} for row in hold_rows
        ],
        "events": storage.events_for_effect(effect_id),
        "integrity": _integrity_snapshot(storage),
    }


def _worker_command(spec: WorkerSpec) -> list[str]:
    return [
        sys.executable,
        "-m",
        "plugpull.harness.postgres_multi_instance_v9_worker",
        "--action",
        spec.action,
        "--schema",
        spec.schema,
        "--effect-id",
        spec.effect_id,
        "--worker-id",
        spec.worker_id,
        "--run-id",
        spec.run_id,
        "--effect-key",
        spec.effect_key,
        "--logical-id",
        spec.logical_id,
        "--idempotency-key",
        spec.idempotency_key,
        "--order-id",
        spec.order_id,
        "--oracle-url",
        spec.oracle_url,
        "--ready-file",
        str((spec.work_dir / "ready.txt").resolve()),
        "--gate-file",
        str((spec.work_dir.parent / "release.gate").resolve()),
        "--result-file",
        str((spec.work_dir / "result.json").resolve()),
        "--amount",
        str(spec.amount),
        "--lease-ttl",
        str(spec.lease_ttl_seconds),
        "--reconcile-ttl",
        str(spec.reconcile_ttl_seconds),
        "--barrier-timeout",
        str(spec.barrier_timeout_seconds),
        "--http-timeout",
        str(spec.oracle_timeout_seconds),
        "--seed",
        str(spec.seed),
        "--stale-fence",
        str(spec.stale_fence),
    ]


def _run_wave(
    config: PostgresMultiInstanceV9Config,
    *,
    case_dir: Path,
    action: str,
    specs: list[WorkerSpec],
    expected_crash_count: int = 0,
) -> list[dict[str, Any]]:
    case_dir.mkdir(parents=True, exist_ok=True)
    gate_file = case_dir / "release.gate"
    gate_file.unlink(missing_ok=True)
    processes: list[tuple[WorkerSpec, subprocess.Popen[str]]] = []
    for spec in specs:
        spec.work_dir.mkdir(parents=True, exist_ok=True)
        for marker in (spec.work_dir / "ready.txt", spec.work_dir / "result.json"):
            marker.unlink(missing_ok=True)
        process = subprocess.Popen(
            _worker_command(spec),
            cwd=str(Path.cwd()),
            env={
                **os.environ,
                "PYTHONUNBUFFERED": "1",
                "PLUGPULL_TEST_POSTGRES_DSN": config.postgres_dsn,
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        processes.append((spec, process))

    deadline = time.monotonic() + config.barrier_timeout_seconds
    while time.monotonic() < deadline:
        ready = sum((spec.work_dir / "ready.txt").is_file() for spec, _ in processes)
        exited = [process for _, process in processes if process.poll() is not None]
        if ready == len(processes) or exited:
            break
        time.sleep(0.02)
    ready_count = sum((spec.work_dir / "ready.txt").is_file() for spec, _ in processes)
    gate_file.write_text("release\n", encoding="utf-8")

    records: list[dict[str, Any]] = []
    for spec, process in processes:
        try:
            stdout, stderr = process.communicate(timeout=config.process_timeout_seconds)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            records.append(
                {
                    "worker_id": spec.worker_id,
                    "pid": process.pid,
                    "exit_code": process.returncode,
                    "stdout": stdout,
                    "stderr": stderr,
                    "status": "timeout",
                }
            )
            continue

        result_path = spec.work_dir / "result.json"
        result: dict[str, Any] = {}
        if result_path.is_file():
            try:
                decoded = json.loads(result_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                decoded = {}
            if isinstance(decoded, dict):
                result = decoded
        expected_exit = CRASH_EXIT_CODE if action == "crash_after_provider" else 0
        exit_ok = process.returncode == expected_exit
        if action == "crash_after_provider" and exit_ok:
            result.setdefault("status", "hard_crash_observed")
        elif not exit_ok:
            result.setdefault("status", "process_failed")
        records.append(
            {
                **result,
                "worker_id": spec.worker_id,
                "pid": process.pid,
                "exit_code": process.returncode,
                "exit_code_expected": expected_exit,
                "exit_ok": exit_ok,
                "stdout": stdout,
                "stderr": stderr,
            }
        )

    if ready_count != len(processes):
        raise MultiInstanceV9Error(
            f"Only {ready_count}/{len(processes)} runtime instances reached the {action} barrier"
        )
    observed_crashes = sum(record.get("exit_code") == CRASH_EXIT_CODE for record in records)
    if expected_crash_count and observed_crashes != expected_crash_count:
        raise MultiInstanceV9Error("Observed hard-crash count did not match expectation")
    return records


def _make_specs(
    config: PostgresMultiInstanceV9Config,
    *,
    schema: str,
    effect_id: str,
    run_id: str,
    effect_key: str,
    logical_id: str,
    order_id: str,
    case_dir: Path,
    action: str,
    count: int,
    seed: int,
) -> list[WorkerSpec]:
    return [
        WorkerSpec(
            action=action,
            worker_id=f"runtime-{index:02d}-{uuid.uuid4().hex[:6]}",
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            idempotency_key=f"pp-v9-idem:{logical_id}",
            order_id=order_id,
            oracle_url=config.oracle_url,
            work_dir=case_dir / f"instance-{index:02d}",
            amount=config.amount,
            lease_ttl_seconds=config.lease_ttl_seconds,
            reconcile_ttl_seconds=config.reconcile_ttl_seconds,
            barrier_timeout_seconds=config.barrier_timeout_seconds,
            oracle_timeout_seconds=config.oracle_timeout_seconds,
            seed=seed,
        )
        for index in range(count)
    ]


def _case_identity(
    execution_id: str,
    seed: int,
    repetition: int,
    instance_count: int,
    label: str,
) -> tuple[str, str, str, str, str]:
    """Build identities unique to one report case and its isolated schema.

    Oracle truth is cumulative per logical ID. Include repetition and instance
    count so separate schema-isolated cases never share provider evidence.
    """

    case_id = f"{execution_id}:{seed}:r{repetition}:n{instance_count}:{label}"
    run_id = f"plugpull-postgres-multi-instance-v9:{case_id}"
    effect_key = f"refund-order:{case_id}"
    logical_id = f"plugpull-provider-v9:{case_id}"
    order_id = f"v9-{case_id}"
    budget_key = f"refund-budget:{case_id}"
    return run_id, effect_key, logical_id, order_id, budget_key


def _new_schema(execution_id: str, repetition: int, label: str, count: int) -> str:
    safe_label = "race" if label == "claim_race" else "recover"
    return f"ppv9_{execution_id[:10]}_r{repetition}_{safe_label}_{count}"


def _evaluate_claim_race(
    workers: list[dict[str, Any]],
    snapshot: dict[str, Any],
    oracle: dict[str, int],
    *,
    amount: float,
) -> tuple[bool, list[str]]:
    errors: list[str] = []
    winners = [item for item in workers if item.get("status") == "committed"]
    denials = [item for item in workers if item.get("status") == "denied"]
    pids = [item.get("pid") for item in workers]
    if len(winners) != 1:
        errors.append(f"expected_one_claim_winner:{len(winners)}")
    if len(winners) + len(denials) != len(workers):
        errors.append("unexpected_worker_outcome")
    if not all(item.get("exit_ok") for item in workers):
        errors.append("runtime_instance_process_exit_failed")
    if len(set(pids)) != len(workers) or any(not isinstance(pid, int) for pid in pids):
        errors.append("runtime_instances_did_not_use_distinct_processes")
    if snapshot.get("state") != "COMMITTED":
        errors.append("effect_not_committed")
    if snapshot.get("attempt_count") != 1 or snapshot.get("fence") != 1:
        errors.append("claim_attempt_or_fence_mismatch")
    event_types = [item.get("type") for item in snapshot.get("events", [])]
    if event_types.count("EXECUTION_CLAIMED") != 1 or event_types.count("EXECUTION_COMMITTED") != 1:
        errors.append("execution_journal_not_single_winner")
    if oracle != {"provider_requests": 1, "provider_effects": 1}:
        errors.append("oracle_provider_count_mismatch")
    budget = snapshot.get("budget", {})
    if not math.isclose(float(budget.get("held", -1)), 0.0, abs_tol=1e-9):
        errors.append("budget_hold_not_released")
    if not math.isclose(float(budget.get("consumed", -1)), amount, abs_tol=1e-9):
        errors.append("budget_consumption_mismatch")
    if not snapshot.get("integrity", {}).get("ok", False):
        errors.append("storage_integrity_failed")
    return not errors, errors


def _evaluate_recovery(
    crash: dict[str, Any],
    pre_recovery_snapshot: dict[str, Any],
    recovery_workers: list[dict[str, Any]],
    stale_worker: dict[str, Any],
    snapshot: dict[str, Any],
    oracle: dict[str, int],
    pre_recovery_oracle: dict[str, int],
    *,
    amount: float,
) -> tuple[bool, list[str]]:
    errors: list[str] = []
    winners = [item for item in recovery_workers if item.get("status") == "reconciled"]
    denials = [item for item in recovery_workers if item.get("status") == "denied"]
    recovery_pids = [item.get("pid") for item in recovery_workers]
    if crash.get("exit_code") != CRASH_EXIT_CODE:
        errors.append("provider_owner_not_hard_killed")
    if (
        pre_recovery_snapshot.get("state") != "EXECUTING"
        or pre_recovery_snapshot.get("attempt_count") != 1
        or pre_recovery_snapshot.get("fence") != 1
    ):
        errors.append("crash_did_not_leave_expected_executing_lease")
    pre_event_types = [item.get("type") for item in pre_recovery_snapshot.get("events", [])]
    if pre_event_types.count("EXECUTION_CLAIMED") != 1 or "EXECUTION_COMMITTED" in pre_event_types:
        errors.append("crash_boundary_journal_state_mismatch")
    if pre_recovery_oracle != {"provider_requests": 1, "provider_effects": 1}:
        errors.append("pre_recovery_oracle_count_mismatch")
    if "provider committed" not in crash.get("stderr", ""):
        errors.append("provider_commit_crash_marker_missing")
    if len(winners) != 1:
        errors.append(f"expected_one_reconcile_winner:{len(winners)}")
    if len(winners) + len(denials) != len(recovery_workers):
        errors.append("unexpected_recovery_worker_outcome")
    if not all(item.get("exit_ok") for item in recovery_workers):
        errors.append("recovery_instance_process_exit_failed")
    if len(set(recovery_pids)) != len(recovery_workers) or any(
        not isinstance(pid, int) for pid in recovery_pids
    ):
        errors.append("recovery_instances_did_not_use_distinct_processes")
    if not isinstance(crash.get("pid"), int) or not isinstance(stale_worker.get("pid"), int):
        errors.append("crash_or_stale_probe_process_identity_missing")
    stale_rejected = (
        stale_worker.get("status") == "rejected"
        and stale_worker.get("reason") == "stale_fence_or_state"
    )
    if not stale_rejected:
        errors.append("stale_fence_was_not_rejected")
    if snapshot.get("state") != "COMMITTED":
        errors.append("recovered_effect_not_committed")
    if snapshot.get("attempt_count") != 1 or snapshot.get("fence") != 3:
        errors.append("recovery_attempt_or_fence_mismatch")
    event_types = [item.get("type") for item in snapshot.get("events", [])]
    if event_types.count("EXECUTION_CLAIMED") != 1:
        errors.append("execution_claim_event_missing_or_duplicated")
    if event_types.count("LEASE_EXPIRED") != 1:
        errors.append("lease_expiry_event_missing_or_duplicated")
    if event_types.count("RECONCILE_CLAIMED") != 1:
        errors.append("reconcile_claim_event_missing_or_duplicated")
    if event_types.count("RECONCILE_COMMITTED") != 1:
        errors.append("reconcile_terminal_event_missing_or_duplicated")
    if event_types.count("STALE_COMPLETION_REJECTED") != 1:
        errors.append("stale_completion_rejection_missing_or_duplicated")
    if oracle != {"provider_requests": 1, "provider_effects": 1}:
        errors.append("oracle_provider_count_mismatch")
    budget = snapshot.get("budget", {})
    if not math.isclose(float(budget.get("held", -1)), 0.0, abs_tol=1e-9):
        errors.append("budget_hold_not_released")
    if not math.isclose(float(budget.get("consumed", -1)), amount, abs_tol=1e-9):
        errors.append("budget_consumption_mismatch")
    if not snapshot.get("integrity", {}).get("ok", False):
        errors.append("storage_integrity_failed")
    return not errors, errors


def _run_claim_race(
    config: PostgresMultiInstanceV9Config,
    *,
    execution_id: str,
    repetition: int,
    instance_count: int,
    seed: int,
) -> dict[str, Any]:
    label = "claim_race"
    schema = _new_schema(execution_id, repetition, label, instance_count)
    run_id, effect_key, logical_id, order_id, budget_key = _case_identity(
        execution_id, seed, repetition, instance_count, label
    )
    case_dir = config.work_dir / "cases" / f"r{repetition}-{label}-{instance_count}"
    storage, effect_id, window_start = _prepare_case(
        config,
        schema=schema,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
        budget_key=budget_key,
    )
    started = time.perf_counter()
    try:
        specs = _make_specs(
            config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir,
            action="claim",
            count=instance_count,
            seed=seed,
        )
        workers = _run_wave(config, case_dir=case_dir, action="claim", specs=specs)
        snapshot = _snapshot(
            storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        oracle = _oracle_truth(config, logical_id)
        passed, errors = _evaluate_claim_race(workers, snapshot, oracle, amount=config.amount)
        return {
            "scenario": label,
            "repetition": repetition,
            "seed": seed,
            "runtime_instance_count": instance_count,
            "runtime_process_pids": [item.get("pid") for item in workers],
            "worker_outcomes": workers,
            "provider_truth": oracle,
            "final_snapshot": snapshot,
            "passed": passed,
            "errors": errors,
            "duration_ms": round((time.perf_counter() - started) * 1_000, 3),
        }
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def _run_crash_recovery(
    config: PostgresMultiInstanceV9Config,
    *,
    execution_id: str,
    repetition: int,
    instance_count: int,
    seed: int,
) -> dict[str, Any]:
    label = "crash_recovery"
    schema = _new_schema(execution_id, repetition, label, instance_count)
    run_id, effect_key, logical_id, order_id, budget_key = _case_identity(
        execution_id, seed, repetition, instance_count, label
    )
    case_dir = config.work_dir / "cases" / f"r{repetition}-{label}-{instance_count}"
    storage, effect_id, window_start = _prepare_case(
        config,
        schema=schema,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
        budget_key=budget_key,
    )
    started = time.perf_counter()
    try:
        crash_spec = _make_specs(
            config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "crash-wave",
            action="crash_after_provider",
            count=1,
            seed=seed,
        )[0]
        crash_records = _run_wave(
            config,
            case_dir=case_dir / "crash-wave",
            action="crash_after_provider",
            specs=[crash_spec],
            expected_crash_count=1,
        )
        crash = crash_records[0]
        pre_recovery = _snapshot(
            storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        oracle_before = _oracle_truth(config, logical_id)

        # Wait longer than the lease TTL, using server-persisted lease expiry as
        # the gate condition rather than relying only on local wall-clock sleep.
        deadline = time.monotonic() + config.lease_ttl_seconds + 5.0
        while time.monotonic() < deadline:
            with storage.connection() as connection:
                row = connection.execute(
                    "SELECT lease_expires_at FROM pp_effects WHERE effect_id = ?",
                    (effect_id,),
                ).fetchone()
            if (
                row is not None
                and row["lease_expires_at"] is not None
                and float(row["lease_expires_at"]) <= storage.clock.now()
            ):
                break
            time.sleep(0.025)
        else:
            raise MultiInstanceV9Error("execution lease did not expire before recovery wave")

        recovery_specs = _make_specs(
            config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "recovery-wave",
            action="recover",
            count=instance_count,
            seed=seed,
        )
        recovery_workers = _run_wave(
            config,
            case_dir=case_dir / "recovery-wave",
            action="recover",
            specs=recovery_specs,
        )

        stale_spec = _make_specs(
            config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "stale-wave",
            action="stale_complete",
            count=1,
            seed=seed,
        )[0]
        stale_worker = _run_wave(
            config,
            case_dir=case_dir / "stale-wave",
            action="stale_complete",
            specs=[stale_spec],
        )[0]
        snapshot = _snapshot(
            storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        oracle_after = _oracle_truth(config, logical_id)
        passed, errors = _evaluate_recovery(
            crash,
            pre_recovery,
            recovery_workers,
            stale_worker,
            snapshot,
            oracle_after,
            oracle_before,
            amount=config.amount,
        )
        return {
            "scenario": label,
            "repetition": repetition,
            "seed": seed,
            "runtime_instance_count": instance_count,
            "crash_owner": crash,
            "pre_recovery_snapshot": pre_recovery,
            "pre_recovery_provider_truth": oracle_before,
            "recovery_workers": recovery_workers,
            "stale_owner_probe": stale_worker,
            "provider_truth": oracle_after,
            "final_snapshot": snapshot,
            "passed": passed,
            "errors": errors,
            "duration_ms": round((time.perf_counter() - started) * 1_000, 3),
        }
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_benchmark(config: PostgresMultiInstanceV9Config) -> dict[str, Any]:
    """Execute V9 paired multi-instance experiments and return the report."""

    execution_id = uuid.uuid4().hex
    previous_oracle_config = _configure_oracle(config)
    cases: list[dict[str, Any]] = []
    started = time.perf_counter()
    try:
        for repetition in range(1, config.repetitions + 1):
            seed = config.seed + repetition - 1
            for instance_count in config.instances:
                for scenario_name, runner in (
                    ("claim_race", _run_claim_race),
                    ("crash_recovery", _run_crash_recovery),
                ):
                    try:
                        case = runner(
                            config,
                            execution_id=execution_id,
                            repetition=repetition,
                            instance_count=instance_count,
                            seed=seed,
                        )
                    except Exception as exc:
                        case = {
                            "scenario": scenario_name,
                            "repetition": repetition,
                            "seed": seed,
                            "runtime_instance_count": instance_count,
                            "passed": False,
                            "errors": [f"{type(exc).__name__}: {exc}"],
                        }
                    cases.append(case)
    finally:
        _restore_oracle(config, previous_oracle_config)

    passed_count = sum(bool(item["passed"]) for item in cases)
    failed_count = len(cases) - passed_count
    report = {
        "schema_version": 1,
        "report_type": REPORT_TYPE,
        "suite": "postgres-multi-instance-runtime-v9",
        "execution_id": execution_id,
        "seed": config.seed,
        "repetitions": config.repetitions,
        "instance_counts": list(config.instances),
        "scenario_count": len(cases),
        "passed_scenarios": passed_count,
        "failed_scenarios": failed_count,
        "passed": (
            failed_count == 0 and len(cases) == config.repetitions * len(config.instances) * 2
        ),
        "oracle_config_restored": True,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "duration_seconds": round(time.perf_counter() - started, 3),
        "scope": {
            "runtime_instances": (
                "independent OS processes with independent PostgresStorage "
                "and EffectRuntime objects"
            ),
            "coordination": "one shared PostgreSQL schema per scenario",
            "deployment": (
                "same-host multi-process; no multi-host network or physical-failure simulation"
            ),
            "provider": "independent local Effect Oracle; no live payment provider",
        },
        "cases": cases,
    }
    config.work_dir.mkdir(parents=True, exist_ok=True)
    report_path = config.work_dir / "postgres-multi-instance-v9-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path("artifacts/postgres-multi-instance-v9"),
    )
    parser.add_argument("--instances", type=parse_instances, default=(2, 4, 8))
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, default=1.5)
    parser.add_argument("--reconcile-ttl", type=float, default=5.0)
    parser.add_argument("--process-timeout", type=float, default=45.0)
    parser.add_argument("--oracle-timeout", type=float, default=10.0)
    parser.add_argument("--barrier-timeout", type=float, default=30.0)
    return parser


def main() -> int:
    args = _parser().parse_args()
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    if not dsn:
        raise SystemExit("Set PLUGPULL_TEST_POSTGRES_DSN before running V9")
    config = PostgresMultiInstanceV9Config(
        postgres_dsn=dsn,
        oracle_url=args.oracle_url,
        work_dir=args.work_dir,
        instances=args.instances,
        repetitions=args.repetitions,
        seed=args.seed,
        amount=args.amount,
        lease_ttl_seconds=args.lease_ttl,
        reconcile_ttl_seconds=args.reconcile_ttl,
        process_timeout_seconds=args.process_timeout,
        oracle_timeout_seconds=args.oracle_timeout,
        barrier_timeout_seconds=args.barrier_timeout,
    )
    try:
        report = run_benchmark(config)
    except Exception as exc:
        print(f"PostgreSQL multi-instance V9 failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(f"Suite: {report['suite']}")
    print(
        f"Scenarios: {report['passed_scenarios']}/{report['scenario_count']} passed; "
        f"{report['failed_scenarios']} failed"
    )
    for item in report["cases"]:
        print(
            f"{'PASS' if item['passed'] else 'FAIL'}: {item['scenario']} "
            f"instances={item['runtime_instance_count']} repetition={item['repetition']}"
        )
        for error in item["errors"]:
            print(f"  - {error}")
    print(f"Report: {report['report_path']}")
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
