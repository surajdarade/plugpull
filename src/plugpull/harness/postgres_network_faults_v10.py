"""PostgreSQL network interruption and recovery benchmark V10.

V10 routes independent V9 runtime worker processes through a protocol-agnostic
TCP proxy. It injects active-connection resets and a bounded connection outage,
then verifies fresh-process replay/reconciliation against PostgreSQL and the
independent Effect Oracle.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from statistics import median
from typing import Any
from urllib.parse import SplitResult, parse_qsl, urlencode, urlsplit, urlunsplit

from plugpull.harness.postgres_multi_instance_v9 import (
    MultiInstanceV9Error,
    PostgresMultiInstanceV9Config,
    WorkerSpec,
    _configure_oracle,
    _evaluate_claim_race,
    _evaluate_recovery,
    _make_specs,
    _oracle_truth,
    _prepare_case,
    _restore_oracle,
    _run_wave,
    _snapshot,
    _worker_command,
)
from plugpull.harness.postgres_tcp_fault_proxy import PostgresTcpFaultProxy
from plugpull.storage.postgres import PostgresStorage

REPORT_TYPE = "plugpull_postgres_network_faults_v10"


@dataclass(frozen=True, slots=True)
class PostgresNetworkFaultsV10Config:
    postgres_dsn: str
    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("artifacts/postgres-network-faults-v10")
    instances: tuple[int, ...] = (2, 4, 8)
    repetitions: int = 1
    seed: int = 20261230
    amount: float = 42.0
    lease_ttl_seconds: float = 1.5
    reconcile_ttl_seconds: float = 5.0
    process_timeout_seconds: float = 45.0
    oracle_timeout_seconds: float = 10.0
    barrier_timeout_seconds: float = 30.0
    proxy_latency_ms: float = 3.0
    probe_query_seconds: float = 20.0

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
            raise ValueError("instances must contain integers from 2 through 32")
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
            self.probe_query_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in timings):
            raise ValueError("timeouts, lease values, and probe duration must be positive")
        if self.probe_query_seconds < 1.0:
            raise ValueError("probe_query_seconds must be at least one second")
        if self.process_timeout_seconds <= self.probe_query_seconds + 1.0:
            raise ValueError(
                "process_timeout_seconds must exceed probe_query_seconds by one second"
            )
        if self.lease_ttl_seconds >= self.reconcile_ttl_seconds:
            raise ValueError("reconcile_ttl_seconds must exceed lease_ttl_seconds")
        if (
            isinstance(self.proxy_latency_ms, bool)
            or not math.isfinite(self.proxy_latency_ms)
            or not 0 <= self.proxy_latency_ms <= 100
        ):
            raise ValueError("proxy_latency_ms must be between 0 and 100")


def _postgres_endpoint(dsn: str) -> tuple[str, int]:
    parsed = urlsplit(dsn)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname:
        raise ValueError("V10 requires a PostgreSQL URI DSN with an explicit hostname")
    query_keys = {key for key, _ in parse_qsl(parsed.query, keep_blank_values=True)}
    if query_keys.intersection({"host", "hostaddr", "port", "service", "servicefile"}):
        raise ValueError("V10 DSN must not override the URI endpoint in query parameters")
    try:
        port = parsed.port or 5432
    except ValueError as exc:
        raise ValueError("PostgreSQL DSN contains an invalid port") from exc
    if not 1 <= port <= 65535:
        raise ValueError("PostgreSQL DSN port must be between 1 and 65535")
    return parsed.hostname, port


def _dsn_through_proxy(dsn: str, proxy: PostgresTcpFaultProxy) -> str:
    parsed = urlsplit(dsn)
    _postgres_endpoint(dsn)
    username_and_password = ""
    if "@" in parsed.netloc:
        username_and_password = parsed.netloc.rsplit("@", 1)[0] + "@"
    original_host = parsed.hostname or ""
    if ":" in original_host:
        original_host = f"[{original_host}]"
    proxy_host, proxy_port = proxy.address
    # Preserve the original hostname for TLS certificate verification while
    # directing libpq's TCP connect to the local proxy through hostaddr.
    netloc = f"{username_and_password}{original_host}:{proxy_port}"
    query = parse_qsl(parsed.query, keep_blank_values=True)
    query.append(("hostaddr", proxy_host))
    proxied = SplitResult(parsed.scheme, netloc, parsed.path, urlencode(query), parsed.fragment)
    return urlunsplit(proxied)


def _schema_name(execution_id: str, repetition: int, label: str, instances: int) -> str:
    short_label = "claim" if label == "claim_outage_retry" else "recover"
    name = f"ppv10_{execution_id[:10]}_r{repetition}_{short_label}_{instances}"
    if len(name) > 63:
        raise ValueError("generated PostgreSQL schema name exceeds 63 characters")
    return name


def _case_identity(
    execution_id: str,
    seed: int,
    repetition: int,
    instances: int,
    label: str,
) -> tuple[str, str, str, str, str]:
    case_id = f"{execution_id}:{seed}:r{repetition}:n{instances}:{label}"
    return (
        f"plugpull-postgres-network-v10:{case_id}",
        f"refund-order:v10:{case_id}",
        f"plugpull-provider-v10:{case_id}",
        f"v10-{case_id}",
        f"refund-budget:v10:{case_id}",
    )


def _collect_wave(
    config: PostgresMultiInstanceV9Config,
    *,
    case_dir: Path,
    specs: list[WorkerSpec],
    before_release: Callable[[], None],
) -> list[dict[str, Any]]:
    """Start workers, inject a fault after their preflight connections, then release."""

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
    if ready_count != len(processes):
        # Never release a partially ready wave: doing so could let a subset run
        # without the planned fault and mutate the ledger before the controller
        # notices the incomplete barrier.
        for _, process in processes:
            if process.poll() is None:
                process.kill()
        for _, process in processes:
            try:
                process.communicate(timeout=5.0)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()
        raise MultiInstanceV9Error(
            f"Only {ready_count}/{len(processes)} workers reached the network-fault barrier"
        )

    before_release()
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
        records.append(
            {
                **result,
                "worker_id": spec.worker_id,
                "pid": process.pid,
                "exit_code": process.returncode,
                "exit_ok": process.returncode == 0,
                "stdout": stdout,
                "stderr": stderr,
            }
        )

    return records


def _outage_wave_valid(
    records: list[dict[str, Any]], expected_count: int
) -> tuple[bool, list[str]]:
    errors: list[str] = []
    if len(records) != expected_count:
        errors.append(f"outage_worker_count_mismatch:{len(records)}")
    if any(item.get("status") != "error" for item in records):
        errors.append("network_outage_did_not_fail_every_worker_operation")
    if any(item.get("exit_code") == 0 for item in records):
        errors.append("worker_unexpectedly_succeeded_during_connection_outage")
    if any(not item.get("error") for item in records):
        errors.append("network_outage_error_evidence_missing")
    return not errors, errors


def _claim_outage_ledger_differences(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """Return durable ledger fields changed by a failed claim-outage wave.

    A newly prepared effect is INTENDED (not PENDING) in the canonical runtime
    state machine. Compare the complete observable ledger snapshot so the check
    detects real writes without rejecting the correct initial state name.
    """

    fields = (
        "state",
        "version",
        "fence",
        "attempt_count",
        "budget",
        "budget_holds",
        "events",
        "integrity",
    )
    differences = [field for field in fields if before.get(field) != after.get(field)]
    if before.get("state") != "INTENDED":
        differences.append("baseline_state_not_intended")
    if before.get("attempt_count") != 0:
        differences.append("baseline_attempt_count_not_zero")
    return differences


def _probe_backend_pid(ready_file: Path) -> int:
    """Read and validate the PostgreSQL backend PID published by the probe worker."""

    try:
        payload = json.loads(ready_file.read_text(encoding="utf-8"))
        backend_pid = payload.get("backend_pid") if isinstance(payload, dict) else None
    except (OSError, json.JSONDecodeError) as exc:
        raise MultiInstanceV9Error("transaction probe wrote an invalid ready marker") from exc
    if isinstance(backend_pid, bool) or not isinstance(backend_pid, int) or backend_pid <= 0:
        raise MultiInstanceV9Error("transaction probe ready marker omitted a valid backend PID")
    return backend_pid


def _wait_for_postgres_query_active(
    postgres_dsn: str, backend_pid: int, timeout_seconds: float
) -> bool:
    """Confirm pg_sleep is active on the exact worker backend via direct DB access."""

    storage = PostgresStorage(postgres_dsn, connect_timeout_seconds=5)
    deadline = time.monotonic() + timeout_seconds
    try:
        with storage.connection() as connection:
            while time.monotonic() < deadline:
                row = connection.execute(
                    "SELECT state, query FROM pg_stat_activity WHERE pid = ?",
                    (backend_pid,),
                ).fetchone()
                if (
                    row is not None
                    and row["state"] == "active"
                    and "pg_sleep" in str(row["query"]).lower()
                ):
                    return True
                time.sleep(0.01)
    finally:
        storage.close()
    return False


def _begin_network_outage(proxy: PostgresTcpFaultProxy) -> None:
    """Reject new sockets and abort any connection already accepted by the proxy."""

    proxy.block_new_connections()
    # Blocking only new sockets leaves already accepted TCP streams alive. Reset
    # those too so the outage covers both sides of the connection boundary.
    proxy.reset_active_connections()


def _wait_for_lease_expiry(
    storage: PostgresStorage,
    *,
    effect_id: str,
    lease_ttl_seconds: float,
) -> None:
    deadline = time.monotonic() + lease_ttl_seconds + 5.0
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
            return
        time.sleep(0.025)
    raise MultiInstanceV9Error("execution lease did not expire before network recovery retry")


def _run_active_transaction_reset(
    config: PostgresNetworkFaultsV10Config,
    proxy: PostgresTcpFaultProxy,
    proxy_dsn: str,
) -> dict[str, Any]:
    probe_dir = config.work_dir / "network-probes" / "active-transaction-reset"
    probe_dir.mkdir(parents=True, exist_ok=True)
    ready_file = probe_dir / "ready.txt"
    query_gate_file = probe_dir / "query.gate"
    result_file = probe_dir / "result.json"
    ready_file.unlink(missing_ok=True)
    query_gate_file.unlink(missing_ok=True)
    result_file.unlink(missing_ok=True)
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "plugpull.harness.postgres_network_faults_v10_worker",
            "--action",
            "transaction_probe",
            "--ready-file",
            str(ready_file.resolve()),
            "--result-file",
            str(result_file.resolve()),
            "--query-gate-file",
            str(query_gate_file.resolve()),
            "--query-seconds",
            str(config.probe_query_seconds),
            "--query-gate-timeout",
            str(config.barrier_timeout_seconds),
        ],
        cwd=str(Path.cwd()),
        env={
            **os.environ,
            "PYTHONUNBUFFERED": "1",
            "PLUGPULL_TEST_POSTGRES_DSN": proxy_dsn,
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        deadline = time.monotonic() + config.barrier_timeout_seconds
        while time.monotonic() < deadline and not ready_file.is_file():
            if process.poll() is not None:
                break
            time.sleep(0.02)
        if not ready_file.is_file():
            stdout, stderr = process.communicate(timeout=5.0)
            raise MultiInstanceV9Error(
                f"transaction probe did not establish a connection: {stderr or stdout}"
            )

        backend_pid = _probe_backend_pid(ready_file)

        # The worker holds its transaction connection at a second gate. Sample
        # proxy counters before releasing the query, eliminating the race caused
        # by a fixed sleep expiring before the controller is scheduled.
        connected_deadline = time.monotonic() + config.barrier_timeout_seconds
        while time.monotonic() < connected_deadline and proxy.active_connections < 1:
            if process.poll() is not None:
                break
            time.sleep(0.01)
        active_before_query = proxy.active_connections
        bytes_before_query = int(proxy.snapshot()["bytes_client_to_server"])
        query_gate_file.write_text("execute\n", encoding="utf-8")

        query_deadline = time.monotonic() + config.barrier_timeout_seconds
        query_observed = False
        while time.monotonic() < query_deadline:
            query_bytes = int(proxy.snapshot()["bytes_client_to_server"])
            if query_bytes > bytes_before_query and proxy.active_connections >= 1:
                query_observed = True
                break
            if process.poll() is not None:
                break
            time.sleep(0.01)

        postgres_query_active = False
        query_observer_error: str | None = None
        if query_observed:
            try:
                postgres_query_active = _wait_for_postgres_query_active(
                    config.postgres_dsn, backend_pid, config.barrier_timeout_seconds
                )
            except Exception as exc:
                query_observer_error = f"{type(exc).__name__}: {exc}"

        active_before_reset = proxy.active_connections
        reset_count = proxy.reset_active_connections()
        try:
            stdout, stderr = process.communicate(timeout=config.process_timeout_seconds)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            raise MultiInstanceV9Error("active transaction did not exit after TCP reset") from None

        result: dict[str, Any] = {}
        if result_file.is_file():
            try:
                decoded = json.loads(result_file.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                decoded = {}
            if isinstance(decoded, dict):
                result = decoded

        proxy.allow_new_connections()
        storage = PostgresStorage(proxy_dsn, connect_timeout_seconds=5)
        try:
            with storage.connection() as connection:
                connection.execute("SELECT 1").fetchone()
            reconnect_succeeded = True
        finally:
            storage.close()

        errors: list[str] = []
        if process.returncode != 0:
            errors.append(f"transaction_probe_exit:{process.returncode}")
        if result.get("status") != "connection_interrupted":
            errors.append("active_database_transaction_was_not_interrupted")
        if not query_observed:
            errors.append("proxy_did_not_observe_in_flight_query_bytes")
        if not postgres_query_active:
            errors.append("postgres_did_not_confirm_pg_sleep_as_active")
        if query_observer_error:
            errors.append(f"postgres_query_observer_error:{query_observer_error}")
        if active_before_query < 1:
            errors.append("transaction_connection_not_active_before_query_release")
        if active_before_reset < 1 or reset_count < 1:
            errors.append("proxy_did_not_reset_an_active_tcp_connection")
        if not reconnect_succeeded:
            errors.append("postgres_connection_did_not_recover_after_reset")
        return {
            "scenario": "active_transaction_tcp_reset",
            "passed": not errors,
            "worker": result,
            "worker_exit_code": process.returncode,
            "worker_stdout": stdout,
            "worker_stderr": stderr,
            "backend_pid": backend_pid,
            "active_connections_before_query_release": active_before_query,
            "active_connections_before_reset": active_before_reset,
            "in_flight_query_observed": query_observed,
            "postgres_query_confirmed_active": postgres_query_active,
            "reset_connections": reset_count,
            "reconnected_after_reset": reconnect_succeeded,
            "errors": errors,
        }
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()


def _run_latency_probe(
    config: PostgresNetworkFaultsV10Config,
    proxy: PostgresTcpFaultProxy,
    proxy_dsn: str,
) -> dict[str, Any]:
    proxy.allow_new_connections()
    proxy.set_latency_ms(config.proxy_latency_ms)
    storage = PostgresStorage(proxy_dsn, connect_timeout_seconds=5)
    samples: list[float] = []
    errors: list[str] = []
    try:
        for _ in range(5):
            started = time.perf_counter()
            with storage.connection() as connection:
                row = connection.execute("SELECT 1 AS probe").fetchone()
            samples.append(round((time.perf_counter() - started) * 1_000.0, 3))
            if row is None or int(row["probe"]) != 1:
                errors.append("latency_probe_query_result_mismatch")
    except Exception as exc:
        errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        storage.close()
        proxy.set_latency_ms(0.0)

    ordered = sorted(samples)
    p95 = ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)] if ordered else None
    return {
        "scenario": "added_network_latency",
        "passed": len(samples) == 5 and not errors,
        "configured_latency_ms_per_forwarded_chunk": config.proxy_latency_ms,
        "successful_queries": len(samples),
        "samples_ms": samples,
        "median_ms": round(median(samples), 3) if samples else None,
        "p95_ms": p95,
        "errors": errors,
    }


def _run_claim_outage_retry(
    config: PostgresNetworkFaultsV10Config,
    proxy_config: PostgresMultiInstanceV9Config,
    proxy: PostgresTcpFaultProxy,
    *,
    execution_id: str,
    repetition: int,
    instance_count: int,
    seed: int,
) -> dict[str, Any]:
    label = "claim_outage_retry"
    schema = _schema_name(execution_id, repetition, label, instance_count)
    run_id, effect_key, logical_id, order_id, budget_key = _case_identity(
        execution_id, seed, repetition, instance_count, label
    )
    case_dir = config.work_dir / "cases" / f"r{repetition}-{label}-{instance_count}"
    direct_storage, effect_id, window_start = _prepare_case(
        replace(proxy_config, postgres_dsn=config.postgres_dsn),
        schema=schema,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
        budget_key=budget_key,
    )
    started = time.perf_counter()
    try:
        before_outage_snapshot = _snapshot(
            direct_storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        outage_specs = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "outage-wave",
            action="claim",
            count=instance_count,
            seed=seed,
        )
        before_fault = proxy.snapshot()
        try:
            outage_workers = _collect_wave(
                proxy_config,
                case_dir=case_dir / "outage-wave",
                specs=outage_specs,
                before_release=lambda: _begin_network_outage(proxy),
            )
        finally:
            proxy.allow_new_connections()
        after_fault = proxy.snapshot()
        outage_passed, outage_errors = _outage_wave_valid(outage_workers, instance_count)
        rejected_delta = int(after_fault["blocked_connections"]) - int(
            before_fault["blocked_connections"]
        )
        if rejected_delta < instance_count:
            outage_errors.append(f"blocked_connection_count_too_low:{rejected_delta}")
            outage_passed = False

        pre_retry_snapshot = _snapshot(
            direct_storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        ledger_differences = _claim_outage_ledger_differences(
            before_outage_snapshot, pre_retry_snapshot
        )
        if ledger_differences:
            outage_errors.append(
                "failed_outage_claim_mutated_effect_ledger:" + ",".join(ledger_differences)
            )
            outage_passed = False

        retry_specs = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "retry-wave",
            action="claim",
            count=instance_count,
            seed=seed,
        )
        retry_workers = _run_wave(
            proxy_config,
            case_dir=case_dir / "retry-wave",
            action="claim",
            specs=retry_specs,
        )
        snapshot = _snapshot(
            direct_storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        oracle = _oracle_truth(proxy_config, logical_id)
        retry_passed, retry_errors = _evaluate_claim_race(
            retry_workers,
            snapshot,
            oracle,
            amount=config.amount,
        )
        errors = outage_errors + retry_errors
        return {
            "scenario": label,
            "repetition": repetition,
            "seed": seed,
            "runtime_instance_count": instance_count,
            "network_outage_workers": outage_workers,
            "blocked_connections_observed": rejected_delta,
            "before_outage_snapshot": before_outage_snapshot,
            "pre_retry_snapshot": pre_retry_snapshot,
            "claim_outage_ledger_differences": ledger_differences,
            "reset_connections_during_outage": int(after_fault["reset_connections"])
            - int(before_fault["reset_connections"]),
            "retry_workers": retry_workers,
            "provider_truth": oracle,
            "final_snapshot": snapshot,
            "passed": outage_passed and retry_passed,
            "errors": errors,
            "duration_ms": round((time.perf_counter() - started) * 1_000.0, 3),
        }
    finally:
        try:
            direct_storage.drop_schema()
        finally:
            direct_storage.close()


def _run_recovery_outage(
    config: PostgresNetworkFaultsV10Config,
    proxy_config: PostgresMultiInstanceV9Config,
    proxy: PostgresTcpFaultProxy,
    *,
    execution_id: str,
    repetition: int,
    instance_count: int,
    seed: int,
) -> dict[str, Any]:
    label = "recovery_outage_retry"
    schema = _schema_name(execution_id, repetition, label, instance_count)
    run_id, effect_key, logical_id, order_id, budget_key = _case_identity(
        execution_id, seed, repetition, instance_count, label
    )
    case_dir = config.work_dir / "cases" / f"r{repetition}-{label}-{instance_count}"
    direct_storage, effect_id, window_start = _prepare_case(
        replace(proxy_config, postgres_dsn=config.postgres_dsn),
        schema=schema,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
        budget_key=budget_key,
    )
    started = time.perf_counter()
    try:
        crash_spec = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "provider-owner",
            action="crash_after_provider",
            count=1,
            seed=seed,
        )[0]
        crash = _run_wave(
            proxy_config,
            case_dir=case_dir / "provider-owner",
            action="crash_after_provider",
            specs=[crash_spec],
            expected_crash_count=1,
        )[0]
        pre_recovery_snapshot = _snapshot(
            direct_storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        pre_recovery_oracle = _oracle_truth(proxy_config, logical_id)
        _wait_for_lease_expiry(
            direct_storage,
            effect_id=effect_id,
            lease_ttl_seconds=config.lease_ttl_seconds,
        )

        outage_specs = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "recovery-outage-wave",
            action="recover",
            count=instance_count,
            seed=seed,
        )
        before_fault = proxy.snapshot()
        try:
            outage_workers = _collect_wave(
                proxy_config,
                case_dir=case_dir / "recovery-outage-wave",
                specs=outage_specs,
                before_release=lambda: _begin_network_outage(proxy),
            )
        finally:
            proxy.allow_new_connections()
        after_fault = proxy.snapshot()
        outage_passed, outage_errors = _outage_wave_valid(outage_workers, instance_count)
        rejected_delta = int(after_fault["blocked_connections"]) - int(
            before_fault["blocked_connections"]
        )
        if rejected_delta < instance_count:
            outage_errors.append(f"blocked_connection_count_too_low:{rejected_delta}")
            outage_passed = False

        retry_specs = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "recovery-retry-wave",
            action="recover",
            count=instance_count,
            seed=seed,
        )
        recovery_workers = _run_wave(
            proxy_config,
            case_dir=case_dir / "recovery-retry-wave",
            action="recover",
            specs=retry_specs,
        )
        stale_spec = _make_specs(
            proxy_config,
            schema=schema,
            effect_id=effect_id,
            run_id=run_id,
            effect_key=effect_key,
            logical_id=logical_id,
            order_id=order_id,
            case_dir=case_dir / "stale-fence-probe",
            action="stale_complete",
            count=1,
            seed=seed,
        )[0]
        stale_worker = _run_wave(
            proxy_config,
            case_dir=case_dir / "stale-fence-probe",
            action="stale_complete",
            specs=[stale_spec],
        )[0]
        snapshot = _snapshot(
            direct_storage,
            effect_id=effect_id,
            budget_key=budget_key,
            window_start=window_start,
        )
        oracle = _oracle_truth(proxy_config, logical_id)
        recovery_passed, recovery_errors = _evaluate_recovery(
            crash,
            pre_recovery_snapshot,
            recovery_workers,
            stale_worker,
            snapshot,
            oracle,
            pre_recovery_oracle,
            amount=config.amount,
        )
        errors = outage_errors + recovery_errors
        return {
            "scenario": label,
            "repetition": repetition,
            "seed": seed,
            "runtime_instance_count": instance_count,
            "provider_owner": crash,
            "pre_recovery_snapshot": pre_recovery_snapshot,
            "pre_recovery_provider_truth": pre_recovery_oracle,
            "network_outage_workers": outage_workers,
            "blocked_connections_observed": rejected_delta,
            "reset_connections_during_outage": int(after_fault["reset_connections"])
            - int(before_fault["reset_connections"]),
            "recovery_workers": recovery_workers,
            "stale_owner_probe": stale_worker,
            "provider_truth": oracle,
            "final_snapshot": snapshot,
            "passed": outage_passed and recovery_passed,
            "errors": errors,
            "duration_ms": round((time.perf_counter() - started) * 1_000.0, 3),
        }
    finally:
        try:
            direct_storage.drop_schema()
        finally:
            direct_storage.close()


def run_benchmark(config: PostgresNetworkFaultsV10Config) -> dict[str, Any]:
    """Run active-reset, added-latency, claim-outage, and recovery-outage probes."""

    execution_id = uuid.uuid4().hex
    base_config = PostgresMultiInstanceV9Config(
        postgres_dsn=config.postgres_dsn,
        oracle_url=config.oracle_url,
        work_dir=config.work_dir,
        instances=config.instances,
        repetitions=config.repetitions,
        seed=config.seed,
        amount=config.amount,
        lease_ttl_seconds=config.lease_ttl_seconds,
        reconcile_ttl_seconds=config.reconcile_ttl_seconds,
        process_timeout_seconds=config.process_timeout_seconds,
        oracle_timeout_seconds=config.oracle_timeout_seconds,
        barrier_timeout_seconds=config.barrier_timeout_seconds,
    )
    previous_oracle_config = _configure_oracle(base_config)
    proxy = PostgresTcpFaultProxy(*_postgres_endpoint(config.postgres_dsn))
    cases: list[dict[str, Any]] = []
    started = time.perf_counter()
    proxy_started = False
    try:
        proxy.start()
        proxy_started = True
        proxy_dsn = _dsn_through_proxy(config.postgres_dsn, proxy)
        proxy_config = replace(base_config, postgres_dsn=proxy_dsn)

        try:
            reset_case = _run_active_transaction_reset(config, proxy, proxy_dsn)
        except Exception as exc:
            reset_case = {
                "scenario": "active_transaction_tcp_reset",
                "passed": False,
                "errors": [f"{type(exc).__name__}: {exc}"],
            }
        cases.append(reset_case)

        try:
            latency_case = _run_latency_probe(config, proxy, proxy_dsn)
        except Exception as exc:
            latency_case = {
                "scenario": "added_network_latency",
                "passed": False,
                "errors": [f"{type(exc).__name__}: {exc}"],
            }
        cases.append(latency_case)

        for repetition in range(1, config.repetitions + 1):
            seed = config.seed + repetition - 1
            for instance_count in config.instances:
                for runner in (_run_claim_outage_retry, _run_recovery_outage):
                    try:
                        case = runner(
                            config,
                            proxy_config,
                            proxy,
                            execution_id=execution_id,
                            repetition=repetition,
                            instance_count=instance_count,
                            seed=seed,
                        )
                    except Exception as exc:
                        scenario_name = (
                            "claim_outage_retry"
                            if runner is _run_claim_outage_retry
                            else "recovery_outage_retry"
                        )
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
        proxy.allow_new_connections()
        if proxy_started:
            proxy.close()
        _restore_oracle(base_config, previous_oracle_config)

    passed_count = sum(bool(item.get("passed")) for item in cases)
    failed_count = len(cases) - passed_count
    report = {
        "schema_version": 1,
        "report_type": REPORT_TYPE,
        "suite": "postgres-network-faults-v10",
        "execution_id": execution_id,
        "seed": config.seed,
        "repetitions": config.repetitions,
        "instance_counts": list(config.instances),
        "scenario_count": len(cases),
        "passed_scenarios": passed_count,
        "failed_scenarios": failed_count,
        "passed": failed_count == 0,
        "oracle_config_restored": True,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "duration_seconds": round(time.perf_counter() - started, 3),
        "proxy_final_snapshot": proxy.snapshot(),
        "scope": {
            "network_faults": [
                "abortive TCP reset of an in-flight read-only PostgreSQL transaction",
                "reject new PostgreSQL TCP connections "
                "and reset accepted proxy streams during a bounded outage",
                "added per-forwarded-chunk latency",
            ],
            "recovery": (
                "fresh independent runtime processes retry after connectivity returns; "
                "provider-committed effects are reconciled using the independent Oracle"
            ),
            "deployment": (
                "same-host TCP proxy and independent worker processes; not a multi-host WAN, "
                "router/firewall, PostgreSQL server crash, or machine power-loss test"
            ),
            "transaction_semantics": (
                "the active-connection reset probe is read-only; this suite does not claim "
                "to simulate a lost PostgreSQL COMMIT acknowledgement after server commit"
            ),
            "provider": "independent local Effect Oracle; no live payment provider",
        },
        "cases": cases,
    }
    config.work_dir.mkdir(parents=True, exist_ok=True)
    report_path = config.work_dir / "postgres-network-faults-v10-report.json"
    report["report_path"] = str(report_path)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def _parse_instances(value: str) -> tuple[int, ...]:
    parts = value.split(",")
    if any(not item.strip() for item in parts):
        raise argparse.ArgumentTypeError("instances must not contain empty entries")
    try:
        counts = tuple(int(item.strip()) for item in parts)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("instances must be comma-separated integers") from exc
    if not counts or len(set(counts)) != len(counts) or any(not 2 <= item <= 32 for item in counts):
        raise argparse.ArgumentTypeError("instances must be distinct integers from 2 through 32")
    return counts


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument(
        "--work-dir", type=Path, default=Path("artifacts/postgres-network-faults-v10")
    )
    parser.add_argument("--instances", type=_parse_instances, default=(2, 4, 8))
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, default=1.5)
    parser.add_argument("--reconcile-ttl", type=float, default=5.0)
    parser.add_argument("--process-timeout", type=float, default=45.0)
    parser.add_argument("--oracle-timeout", type=float, default=10.0)
    parser.add_argument("--barrier-timeout", type=float, default=30.0)
    parser.add_argument("--proxy-latency-ms", type=float, default=3.0)
    parser.add_argument("--probe-query-seconds", type=float, default=20.0)
    return parser


def main() -> int:
    args = _parser().parse_args()
    dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN", "").strip()
    if not dsn:
        raise SystemExit("Set PLUGPULL_TEST_POSTGRES_DSN before running V10")
    config = PostgresNetworkFaultsV10Config(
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
        proxy_latency_ms=args.proxy_latency_ms,
        probe_query_seconds=args.probe_query_seconds,
    )
    try:
        report = run_benchmark(config)
    except Exception as exc:
        print(f"PostgreSQL network-fault V10 failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(f"Suite: {report['suite']}")
    print(
        f"Scenarios: {report['passed_scenarios']}/{report['scenario_count']} passed; "
        f"{report['failed_scenarios']} failed"
    )
    for item in report["cases"]:
        suffix = (
            f" instances={item['runtime_instance_count']}"
            if "runtime_instance_count" in item
            else ""
        )
        print(f"{'PASS' if item['passed'] else 'FAIL'}: {item['scenario']}{suffix}")
        for error in item.get("errors", []):
            print(f"  - {error}")
    print(f"Report: {report['report_path']}")
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
