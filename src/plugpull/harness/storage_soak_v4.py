"""Cross-backend long-running soak and recovery benchmark.

V4 complements the V2 correctness matrix and V3 bounded load benchmark. It
repeatedly churns worker pools, commits effect lifecycles, injects transaction
rollback / lost-acknowledgement faults between worker epochs, and periodically
checks storage integrity and resource growth.

Run with ``python -m plugpull.harness.storage_soak_v4``.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import statistics
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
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
from plugpull.failpoints import FailpointTriggered, configure_failpoints
from plugpull.harness.benchmark import percentile_summary
from plugpull.harness.storage_load_v3 import (
    _current_rss_bytes,
    _database_size_bytes,
    _query_rows,
)
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-soak-v4"
FAULT_PROBES = (
    "intent_mid_transaction_rollback",
    "intent_after_commit_ack_loss",
    "claim_mid_transaction_rollback",
    "claim_after_commit_ack_loss",
    "complete_mid_transaction_rollback",
    "complete_after_commit_ack_loss",
)
LATENCY_STAGES = ("record_intent", "policy_decision", "claim_execution", "complete", "end_to_end")
BUDGET_WINDOW_START = 0.0
BUDGET_LIMIT = 1_000_000_000.0


def _positive_int(name: str, value: int, *, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be an integer between 1 and {maximum}")


def _validate_parameters(
    *,
    seed: int,
    repetitions: int,
    workers: int,
    duration_seconds: float,
    operations_per_epoch: int,
    warmup_operations_per_worker: int,
    fault_every_epochs: int,
    max_fault_batches: int,
) -> None:
    if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed <= 2_147_483_647:
        raise ValueError("seed must be an integer between 0 and 2147483647")
    _positive_int("repetitions", repetitions, maximum=20)
    _positive_int("workers", workers, maximum=256)
    _positive_int("operations_per_epoch", operations_per_epoch, maximum=10_000)
    _positive_int("fault_every_epochs", fault_every_epochs, maximum=10_000)
    _positive_int("max_fault_batches", max_fault_batches, maximum=100)
    if (
        isinstance(warmup_operations_per_worker, bool)
        or not isinstance(warmup_operations_per_worker, int)
        or not 0 <= warmup_operations_per_worker <= 10_000
    ):
        raise ValueError("warmup_operations_per_worker must be between 0 and 10000")
    if (
        isinstance(duration_seconds, bool)
        or not isinstance(duration_seconds, (int, float))
        or not 0.01 <= float(duration_seconds) <= 3600.0
    ):
        raise ValueError("duration_seconds must be between 0.01 and 3600 seconds")


def _make_spec(
    *, run_id: str, seed: int, worker_id: int, epoch: int, operation: int, lane: str
) -> EffectSpec:
    suffix = f"{lane}/{worker_id}/{epoch}/{operation}"
    return EffectSpec(
        effect_key=f"{run_id}/root/storage_soak/{suffix}",
        run_id=run_id,
        scope_path="root",
        tool="storage_soak_effect",
        tool_version="1",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        key_material_hash=f"soak-key-{seed}-{suffix}",
        args_fingerprint=f"soak-args-{seed}-{suffix}",
        args_redacted={
            "seed": seed,
            "worker": worker_id,
            "epoch": epoch,
            "operation": operation,
            "lane": lane,
        },
    )


def _budget_request(key: str) -> BudgetRequest:
    return BudgetRequest(key, 1.0, BUDGET_WINDOW_START, BUDGET_LIMIT)


def _arm_and_expect(point: str, operation: Callable[[], Any]) -> None:
    configure_failpoints(
        {"failpoints": [{"point": point, "hit": 1, "action": "RAISE", "arg": point}]}
    )
    try:
        try:
            operation()
        except FailpointTriggered as exc:
            if point not in str(exc):
                raise AssertionError(f"Expected failpoint {point!r}, received {exc!r}") from exc
            return
        raise AssertionError(f"Expected failpoint {point!r} to interrupt the operation")
    finally:
        configure_failpoints(None)


def _effect_state(storage: Storage, effect_id: str) -> dict[str, Any]:
    rows = _query_rows(
        storage,
        "SELECT state, fence, attempt_count, version FROM pp_effects WHERE effect_id = ?",
        (effect_id,),
    )
    if len(rows) != 1:
        raise AssertionError(f"Expected one effect row for {effect_id}, found {len(rows)}")
    return {
        "state": str(rows[0]["state"]),
        "fence": int(rows[0]["fence"]),
        "attempt_count": int(rows[0]["attempt_count"]),
        "version": int(rows[0]["version"]),
    }


def _allow(storage: Storage, effect: EffectRecord) -> None:
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "storage-soak-v4", "soak-recovery-probe"),
    )


def _claim(storage: Storage, effect: EffectRecord, worker: str) -> Claim:
    result = storage.claim_execution(effect.effect_id, worker, ttl=300.0)
    if not isinstance(result, Claim):
        raise AssertionError(f"Expected a claim for effect {effect.effect_id}, received {result!r}")
    return result


def _complete(storage: Storage, effect: EffectRecord, fence: int, reference: str) -> EffectRecord:
    result = storage.complete(
        effect.effect_id,
        fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"soak_recovered": True, "reference": reference},
            provider_ref=reference,
        ),
    )
    if not isinstance(result, EffectRecord) or result.state is not EffectState.COMMITTED:
        raise AssertionError(f"Expected committed effect, received {result!r}")
    return result


def _run_fault_probe(
    storage: Storage,
    *,
    run_id: str,
    budget_key: str,
    seed: int,
    probe: str,
    batch: int,
) -> dict[str, Any]:
    spec = _make_spec(
        run_id=run_id,
        seed=seed,
        worker_id=-(batch + 1),
        epoch=batch,
        operation=FAULT_PROBES.index(probe),
        lane=f"fault-{probe}",
    )
    request = [_budget_request(budget_key)]

    if probe.startswith("intent_"):
        point = "intent.mid_txn" if "mid_transaction" in probe else "intent.after_commit"
        _arm_and_expect(point, lambda: storage.record_intent(spec, request))
        retried = storage.record_intent(spec, request)
        if "mid_transaction" in probe and not retried.created:
            raise AssertionError("Rolled-back intent unexpectedly existed before retry")
        if "after_commit" in probe and retried.created:
            raise AssertionError("Intent acknowledgement-loss retry created a duplicate")
        effect = retried.effect
        _allow(storage, effect)
        claim = _claim(storage, effect, f"soak-fault-{batch}-intent")
        _complete(storage, effect, claim.fence, f"soak-{seed}-{batch}-intent")
        return {"name": probe, "verified": True, "recovered_state": "COMMITTED"}

    intent = storage.record_intent(spec, request)
    _allow(storage, intent.effect)

    if probe.startswith("claim_"):
        point = "claim.mid_txn" if "mid_transaction" in probe else "claim.after_commit"
        _arm_and_expect(
            point,
            lambda: storage.claim_execution(
                intent.effect.effect_id, f"soak-fault-{batch}-claim", ttl=300.0
            ),
        )
        persisted = _effect_state(storage, intent.effect.effect_id)
        if "mid_transaction" in probe:
            if persisted["state"] != "INTENDED" or persisted["attempt_count"] != 0:
                raise AssertionError("Claim rollback left partial execution state")
            claim = _claim(storage, intent.effect, f"soak-fault-{batch}-claim-retry")
            fence = claim.fence
        else:
            if persisted["state"] != "EXECUTING" or persisted["attempt_count"] != 1:
                raise AssertionError("Claim acknowledgement loss did not persist the claim")
            fence = persisted["fence"]
        _complete(storage, intent.effect, fence, f"soak-{seed}-{batch}-claim")
        return {"name": probe, "verified": True, "recovered_state": "COMMITTED"}

    claim = _claim(storage, intent.effect, f"soak-fault-{batch}-complete")
    outcome = ExecutionOutcome(
        OutcomeKind.COMMITTED,
        {"soak_recovered": True, "probe": probe},
        provider_ref=f"soak-{seed}-{batch}-complete",
    )
    point = "complete.mid_txn" if "mid_transaction" in probe else "complete.after_commit"
    _arm_and_expect(point, lambda: storage.complete(intent.effect.effect_id, claim.fence, outcome))
    persisted = _effect_state(storage, intent.effect.effect_id)
    if "mid_transaction" in probe:
        if persisted["state"] != "EXECUTING" or persisted["attempt_count"] != 1:
            raise AssertionError("Completion rollback left partial terminal state")
        _complete(storage, intent.effect, claim.fence, f"soak-{seed}-{batch}-complete-retry")
    elif persisted["state"] != "COMMITTED":
        raise AssertionError("Completion acknowledgement loss did not persist COMMITTED")
    return {"name": probe, "verified": True, "recovered_state": "COMMITTED"}


def _execute_operation(
    storage: Storage,
    *,
    run_id: str,
    budget_key: str,
    seed: int,
    worker_id: int,
    epoch: int,
    operation: int,
    lane: str,
) -> tuple[dict[str, float], bool]:
    spec = _make_spec(
        run_id=run_id,
        seed=seed,
        worker_id=worker_id,
        epoch=epoch,
        operation=operation,
        lane=lane,
    )
    # Alternate budgeted and unbudgeted effects while all budgeted operations
    # share one key, creating sustained reservation/finalization contention.
    budgeted = (worker_id + epoch + operation) % 2 == 0
    requests = [_budget_request(budget_key)] if budgeted else []
    end_started = time.perf_counter_ns()

    stage_started = time.perf_counter_ns()
    intent = storage.record_intent(spec, requests).effect
    intent_ms = (time.perf_counter_ns() - stage_started) / 1_000_000.0

    stage_started = time.perf_counter_ns()
    storage.record_policy_decision(
        intent.effect_id,
        PolicyDecision(PolicyDecisionKind.ALLOW, "storage-soak-v4", "sustained-load"),
    )
    policy_ms = (time.perf_counter_ns() - stage_started) / 1_000_000.0

    stage_started = time.perf_counter_ns()
    claim = storage.claim_execution(intent.effect_id, f"soak-worker-{worker_id}", ttl=300.0)
    claim_ms = (time.perf_counter_ns() - stage_started) / 1_000_000.0
    if not isinstance(claim, Claim):
        raise AssertionError(f"Soak worker failed to claim effect: {claim!r}")

    stage_started = time.perf_counter_ns()
    completed = storage.complete(
        intent.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"worker": worker_id, "epoch": epoch, "operation": operation, "seed": seed},
            provider_ref=f"soak-provider-{seed}-{worker_id}-{epoch}-{operation}",
        ),
    )
    complete_ms = (time.perf_counter_ns() - stage_started) / 1_000_000.0
    if not isinstance(completed, EffectRecord) or completed.state is not EffectState.COMMITTED:
        raise AssertionError(f"Soak effect failed to commit: {completed!r}")

    return (
        {
            "record_intent": intent_ms,
            "policy_decision": policy_ms,
            "claim_execution": claim_ms,
            "complete": complete_ms,
            "end_to_end": (time.perf_counter_ns() - end_started) / 1_000_000.0,
        },
        budgeted,
    )


def _run_soak_profile(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    seed: int,
    repetition: int,
    workers: int,
    duration_seconds: float,
    operations_per_epoch: int,
    warmup_operations_per_worker: int,
    fault_every_epochs: int,
    max_fault_batches: int,
) -> dict[str, Any]:
    run_id = f"plugpull-soak-v4-{seed}-{repetition}-{backend}"
    budget_key = f"soak-budget-{seed}-{repetition}-{backend}"
    storage.begin_run(run_id, f"storage-soak-v4:{seed}:{repetition}:{backend}")

    warmup_effects = 0
    warmup_budgeted = 0
    for worker_id in range(workers):
        for operation in range(warmup_operations_per_worker):
            _, budgeted = _execute_operation(
                storage,
                run_id=run_id,
                budget_key=budget_key,
                seed=seed,
                worker_id=worker_id,
                epoch=-1,
                operation=operation,
                lane="warmup",
            )
            warmup_effects += 1
            warmup_budgeted += int(budgeted)

    samples: dict[str, list[float]] = {stage: [] for stage in LATENCY_STAGES}
    measured_effects = 0
    measured_budgeted = 0
    worker_epochs = 0
    fault_batches = 0
    fault_results: list[dict[str, Any]] = []
    checkpoints: list[dict[str, Any]] = []
    measured_started = time.perf_counter()
    deadline = measured_started + duration_seconds
    rss_before = _current_rss_bytes()
    cpu_before = time.process_time()
    database_bytes_before = _database_size_bytes(storage, backend, sqlite_path)
    epoch = 0

    while time.perf_counter() < deadline:
        start_gate = Barrier(workers + 1)

        def worker_task(
            worker_id: int,
            start_gate: Barrier = start_gate,
            epoch: int = epoch,
        ) -> tuple[list[dict[str, float]], int]:
            local_samples: list[dict[str, float]] = []
            local_budgeted = 0
            start_gate.wait(timeout=120.0)
            for operation in range(operations_per_epoch):
                observed, budgeted = _execute_operation(
                    storage,
                    run_id=run_id,
                    budget_key=budget_key,
                    seed=seed,
                    worker_id=worker_id,
                    epoch=epoch,
                    operation=operation,
                    lane="measured",
                )
                local_samples.append(observed)
                local_budgeted += int(budgeted)
            return local_samples, local_budgeted

        with ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix=f"plugpull-soak-{backend}"
        ) as pool:
            futures = [pool.submit(worker_task, worker_id) for worker_id in range(workers)]
            start_gate.wait(timeout=120.0)
            epoch_results = [future.result() for future in futures]

        epoch_effects = 0
        epoch_budgeted = 0
        for local_samples, local_budgeted in epoch_results:
            epoch_effects += len(local_samples)
            epoch_budgeted += local_budgeted
            for observed in local_samples:
                for stage, value in observed.items():
                    samples[stage].append(value)
        measured_effects += epoch_effects
        measured_budgeted += epoch_budgeted
        worker_epochs += workers
        epoch += 1

        if epoch % fault_every_epochs == 0 and fault_batches < max_fault_batches:
            batch = fault_batches
            for probe in FAULT_PROBES:
                fault_results.append(
                    _run_fault_probe(
                        storage,
                        run_id=run_id,
                        budget_key=budget_key,
                        seed=seed,
                        probe=probe,
                        batch=batch,
                    )
                )
            fault_batches += 1

        if epoch % max(1, fault_every_epochs * 2) == 0:
            integrity = storage.verify_integrity()
            if not integrity.ok:
                raise RuntimeError(
                    f"{backend} integrity checkpoint {epoch} failed: {integrity.violations}"
                )
            checkpoints.append(
                {
                    "epoch": epoch,
                    "elapsed_seconds": round(time.perf_counter() - measured_started, 3),
                    "completed_worker_effects": measured_effects,
                    "worker_epochs": worker_epochs,
                    "integrity_ok": True,
                    "rss_bytes": _current_rss_bytes(),
                    "database_bytes": _database_size_bytes(storage, backend, sqlite_path),
                }
            )

    elapsed_seconds = time.perf_counter() - measured_started
    cpu_seconds = time.process_time() - cpu_before
    rss_after = _current_rss_bytes()
    database_bytes_after = _database_size_bytes(storage, backend, sqlite_path)
    integrity = storage.verify_integrity()
    if not integrity.ok:
        raise RuntimeError(f"{backend} final integrity check failed: {integrity.violations}")

    counts = {
        name: int(_query_rows(storage, f"SELECT COUNT(*) AS count FROM {table}")[0]["count"])
        for name, table in (
            ("effects", "pp_effects"),
            ("attempts", "pp_attempts"),
            ("events", "pp_events"),
        )
    }
    committed = int(
        _query_rows(storage, "SELECT COUNT(*) AS count FROM pp_effects WHERE state = 'COMMITTED'")[
            0
        ]["count"]
    )
    budget_rows = _query_rows(
        storage,
        "SELECT COALESCE(SUM(held), 0) AS held, COALESCE(SUM(consumed), 0) AS consumed, "
        "COUNT(*) AS row_count FROM pp_budgets",
    )
    hold_rows = _query_rows(storage, "SELECT COUNT(*) AS count FROM pp_budget_holds")
    budget = {
        "row_count": int(budget_rows[0]["row_count"]),
        "held": float(budget_rows[0]["held"]),
        "consumed": float(budget_rows[0]["consumed"]),
        "hold_count": int(hold_rows[0]["count"]),
    }
    fault_effects = len(fault_results)
    expected_effects = warmup_effects + measured_effects + fault_effects
    expected_budgeted = warmup_budgeted + measured_budgeted + fault_effects
    if counts["effects"] != expected_effects or committed != expected_effects:
        raise AssertionError(
            f"{backend} expected {expected_effects} committed effects, observed {counts}"
        )
    if counts["attempts"] != expected_effects:
        raise AssertionError(
            f"{backend} expected {expected_effects} execution attempts, "
            f"observed {counts['attempts']}"
        )
    if budget["row_count"] != (1 if expected_budgeted else 0):
        raise AssertionError(f"{backend} unexpected budget row count: {budget}")
    if budget["hold_count"] != expected_budgeted or budget["held"] != 0.0:
        raise AssertionError(f"{backend} budget holds did not reconcile: {budget}")
    if budget["consumed"] != float(expected_budgeted):
        raise AssertionError(f"{backend} budget consumption mismatch: {budget}")
    if any(
        not item["verified"] or item["recovered_state"] != "COMMITTED" for item in fault_results
    ):
        raise AssertionError(f"{backend} has an unverified fault recovery probe")
    for stage, values in samples.items():
        if len(values) != measured_effects:
            raise AssertionError(
                f"{backend} recorded {len(values)} {stage} samples for {measured_effects} effects"
            )

    return {
        "backend": backend,
        "seed": seed,
        "repetition": repetition,
        "workers": workers,
        "duration_requested_seconds": duration_seconds,
        "duration_actual_seconds": round(elapsed_seconds, 3),
        "operations_per_worker_per_epoch": operations_per_epoch,
        "epochs": epoch,
        "worker_epochs": worker_epochs,
        "worker_pool_restarts": epoch,
        "warmup_effects": warmup_effects,
        "measured_worker_effects": measured_effects,
        "fault_recovery_effects": fault_effects,
        "total_committed_effects": expected_effects,
        "fault_batches": fault_batches,
        "fault_probes": fault_results,
        "throughput": {
            "worker_effects_per_second": round(measured_effects / elapsed_seconds, 3),
            "all_committed_effects_per_second": round(expected_effects / elapsed_seconds, 3),
        },
        "latency_ms": {stage: percentile_summary(values) for stage, values in samples.items()},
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
        },
        "counts": {
            **counts,
            "committed_effects": committed,
            "integrity_ok": integrity.ok,
            "integrity_violations": list(integrity.violations),
            "expected_budgeted_effects": expected_budgeted,
        },
        "budget": budget,
        "integrity_checkpoints": checkpoints,
        "passed": True,
    }


def _run_sqlite_soak(
    database: Path,
    *,
    seed: int,
    repetition: int,
    workers: int,
    duration_seconds: float,
    operations_per_epoch: int,
    warmup_operations_per_worker: int,
    fault_every_epochs: int,
    max_fault_batches: int,
) -> dict[str, Any]:
    storage = SQLiteStorage(
        database, clock=SystemClock(), settle_window_seconds=10.0, max_attempts=3
    )
    try:
        storage.initialize()
        return _run_soak_profile(
            storage,
            backend="sqlite",
            sqlite_path=database,
            seed=seed,
            repetition=repetition,
            workers=workers,
            duration_seconds=duration_seconds,
            operations_per_epoch=operations_per_epoch,
            warmup_operations_per_worker=warmup_operations_per_worker,
            fault_every_epochs=fault_every_epochs,
            max_fault_batches=max_fault_batches,
        )
    finally:
        configure_failpoints(None)
        storage.close()


def _run_postgres_soak(
    dsn: str,
    *,
    seed: int,
    repetition: int,
    workers: int,
    duration_seconds: float,
    operations_per_epoch: int,
    warmup_operations_per_worker: int,
    fault_every_epochs: int,
    max_fault_batches: int,
) -> dict[str, Any]:
    from plugpull.storage.postgres import PostgresStorage

    schema = f"plugpull_soakv4_{uuid4().hex[:16]}"
    storage = PostgresStorage(
        dsn,
        clock=SystemClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
        schema=schema,
    )
    try:
        storage.initialize()
        return _run_soak_profile(
            storage,
            backend="postgres",
            sqlite_path=None,
            seed=seed,
            repetition=repetition,
            workers=workers,
            duration_seconds=duration_seconds,
            operations_per_epoch=operations_per_epoch,
            warmup_operations_per_worker=warmup_operations_per_worker,
            fault_every_epochs=fault_every_epochs,
            max_fault_batches=max_fault_batches,
        )
    finally:
        configure_failpoints(None)
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_storage_soak_v4(
    *,
    postgres_dsn: str,
    seed: int = 20261229,
    repetitions: int = 2,
    workers: int = 8,
    duration_seconds: float = 15.0,
    operations_per_epoch: int = 5,
    warmup_operations_per_worker: int = 1,
    fault_every_epochs: int = 3,
    max_fault_batches: int = 5,
) -> dict[str, Any]:
    """Run paired, time-bounded soak trials against SQLite and PostgreSQL."""

    if not postgres_dsn or not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for a cross-backend soak result")
    _validate_parameters(
        seed=seed,
        repetitions=repetitions,
        workers=workers,
        duration_seconds=duration_seconds,
        operations_per_epoch=operations_per_epoch,
        warmup_operations_per_worker=warmup_operations_per_worker,
        fault_every_epochs=fault_every_epochs,
        max_fault_batches=max_fault_batches,
    )

    trials: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="plugpull-storage-soak-v4-") as temporary:
        root = Path(temporary)
        for repetition in range(repetitions):
            current_seed = seed + repetition
            order = ("sqlite", "postgres") if repetition % 2 == 0 else ("postgres", "sqlite")
            pair: dict[str, dict[str, Any]] = {}
            for backend in order:
                if backend == "sqlite":
                    profile = _run_sqlite_soak(
                        root / f"sqlite-{current_seed}-{repetition}.db",
                        seed=current_seed,
                        repetition=repetition,
                        workers=workers,
                        duration_seconds=duration_seconds,
                        operations_per_epoch=operations_per_epoch,
                        warmup_operations_per_worker=warmup_operations_per_worker,
                        fault_every_epochs=fault_every_epochs,
                        max_fault_batches=max_fault_batches,
                    )
                else:
                    profile = _run_postgres_soak(
                        postgres_dsn,
                        seed=current_seed,
                        repetition=repetition,
                        workers=workers,
                        duration_seconds=duration_seconds,
                        operations_per_epoch=operations_per_epoch,
                        warmup_operations_per_worker=warmup_operations_per_worker,
                        fault_every_epochs=fault_every_epochs,
                        max_fault_batches=max_fault_batches,
                    )
                pair[backend] = profile
                trials.append(profile)

            # This is a soak reliability gate, not a throughput equality gate:
            # time-bounded runs naturally complete different operation counts.
            passed = all(pair[name]["passed"] for name in ("sqlite", "postgres"))
            comparisons.append(
                {
                    "seed": current_seed,
                    "status": "PASS" if passed else "FAIL",
                    "sqlite_committed_effects": pair["sqlite"]["total_committed_effects"],
                    "postgres_committed_effects": pair["postgres"]["total_committed_effects"],
                    "sqlite_fault_batches": pair["sqlite"]["fault_batches"],
                    "postgres_fault_batches": pair["postgres"]["fault_batches"],
                    "both_integrity_clean": (
                        pair["sqlite"]["counts"]["integrity_ok"]
                        and pair["postgres"]["counts"]["integrity_ok"]
                    ),
                }
            )

    passed_count = sum(item["status"] == "PASS" for item in comparisons)
    failed_count = len(comparisons) - passed_count
    backend_summaries: dict[str, dict[str, Any]] = {}
    for backend in ("sqlite", "postgres"):
        backend_trials = [item for item in trials if item["backend"] == backend]
        backend_summaries[backend] = {
            "trial_count": len(backend_trials),
            "committed_effects_total": sum(
                item["total_committed_effects"] for item in backend_trials
            ),
            "duration_seconds_total": round(
                sum(item["duration_actual_seconds"] for item in backend_trials), 3
            ),
            "worker_effects_per_second_median": round(
                statistics.median(
                    item["throughput"]["worker_effects_per_second"] for item in backend_trials
                ),
                3,
            ),
            "end_to_end_latency_ms_trial_medians": {
                name: round(
                    statistics.median(
                        item["latency_ms"]["end_to_end"][name] for item in backend_trials
                    ),
                    3,
                )
                for name in ("p50", "p95", "p99")
            },
            "max_database_bytes_growth": max(
                item["resources"]["database_bytes_growth"] for item in backend_trials
            ),
            "max_rss_delta_bytes": max(
                (item["resources"]["rss_delta_bytes"] or 0) for item in backend_trials
            ),
            "all_integrity_clean": all(item["counts"]["integrity_ok"] for item in backend_trials),
        }

    return {
        "schema_version": 1,
        "suite": SUITE_NAME,
        "seed": seed,
        "repetitions": repetitions,
        "seeds": [seed + index for index in range(repetitions)],
        "workers": workers,
        "duration_requested_seconds_per_backend_trial": duration_seconds,
        "operations_per_epoch_per_worker": operations_per_epoch,
        "warmup_operations_per_worker": warmup_operations_per_worker,
        "fault_every_epochs": fault_every_epochs,
        "max_fault_batches": max_fault_batches,
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "sqlite_version": sqlite3.sqlite_version,
        },
        "methodology": {
            "backend_order": "alternates by repetition",
            "worker_model": "thread pools are recreated at each epoch to exercise worker churn",
            "fault_injection": (
                "six rollback / post-commit acknowledgement probes run between worker epochs"
            ),
            "integrity": (
                "periodic checkpoints plus final integrity verification and full "
                "row/budget reconciliation"
            ),
            "budget_contention": (
                "half of measured and warm-up operations share one high-capacity budget key; "
                "every recovery probe is budgeted"
            ),
            "performance_is_not_a_parity_gate": True,
            "resource_scope": (
                "client process CPU/RSS and backend database storage footprint; "
                "PostgreSQL server CPU/RAM are not measured"
            ),
        },
        "comparison": {
            "trial_count": len(comparisons),
            "passed": passed_count,
            "failed": failed_count,
            "all_passed": failed_count == 0,
            "trials": comparisons,
        },
        "backend_summaries": backend_summaries,
        "trials": trials,
        "interpretation": (
            "This is a bounded soak benchmark, not an unlimited production soak. "
            "Throughput and resource growth are environment-specific. Compare only on "
            "the same host, PostgreSQL configuration, and workload settings."
        ),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run a sustained SQLite/PostgreSQL soak with periodic fault recovery probes."
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"),
        help="PostgreSQL DSN (defaults to PLUGPULL_TEST_POSTGRES_DSN)",
    )
    parser.add_argument("--seed", type=int, default=20261229)
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--duration-seconds", type=float, default=15.0)
    parser.add_argument("--operations-per-epoch", type=int, default=5)
    parser.add_argument("--warmup-operations-per-worker", type=int, default=1)
    parser.add_argument("--fault-every-epochs", type=int, default=3)
    parser.add_argument("--max-fault-batches", type=int, default=5)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-soak-v4/report.json"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN or pass --postgres-dsn."
        )
    try:
        report = run_storage_soak_v4(
            postgres_dsn=args.postgres_dsn,
            seed=args.seed,
            repetitions=args.repetitions,
            workers=args.workers,
            duration_seconds=args.duration_seconds,
            operations_per_epoch=args.operations_per_epoch,
            warmup_operations_per_worker=args.warmup_operations_per_worker,
            fault_every_epochs=args.fault_every_epochs,
            max_fault_batches=args.max_fault_batches,
        )
    except (ValueError, RuntimeError, AssertionError) as exc:
        raise SystemExit(str(exc)) from exc

    output = args.output.expanduser().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    comparison = report["comparison"]
    print(f"Suite: {report['suite']}")
    print(f"Seeds: {', '.join(str(value) for value in report['seeds'])}")
    print(
        f"Trials: {comparison['passed']}/{comparison['trial_count']} passed; "
        f"{comparison['failed']} failed"
    )
    for backend in ("sqlite", "postgres"):
        summary = report["backend_summaries"][backend]
        print(
            f"{backend}: {summary['committed_effects_total']} committed effects; "
            f"{summary['worker_effects_per_second_median']} worker effects/s median; "
            f"end-to-end p95={summary['end_to_end_latency_ms_trial_medians']['p95']} ms"
        )
    print(f"Report: {output}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
