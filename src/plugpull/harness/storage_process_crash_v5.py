"""Cross-backend process-crash recovery under concurrent survivor traffic.

V5 extends the exception-based fault probes in V4 by terminating a separate
Python process with ``os._exit(137)`` at transaction boundaries. The parent
process reopens the durable state, retries or completes the interrupted effect,
and verifies that concurrent survivor workers also completed their effects.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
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
from plugpull.harness.storage_load_v3 import _current_rss_bytes, _database_size_bytes, _query_rows
from plugpull.harness.storage_soak_v4 import _make_spec
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-process-crash-v5"
EXPECTED_KILL_EXIT_CODE = 137
BUDGET_WINDOW_START = 0.0
BUDGET_LIMIT = 1_000_000_000.0

CRASH_PROBES: tuple[dict[str, str], ...] = (
    {
        "name": "intent_mid_transaction_process_kill",
        "stage": "intent",
        "point": "intent.mid_txn",
    },
    {
        "name": "intent_after_commit_process_kill",
        "stage": "intent",
        "point": "intent.after_commit",
    },
    {
        "name": "claim_mid_transaction_process_kill",
        "stage": "claim",
        "point": "claim.mid_txn",
    },
    {
        "name": "claim_after_commit_process_kill",
        "stage": "claim",
        "point": "claim.after_commit",
    },
    {
        "name": "complete_mid_transaction_process_kill",
        "stage": "complete",
        "point": "complete.mid_txn",
    },
    {
        "name": "complete_after_commit_process_kill",
        "stage": "complete",
        "point": "complete.after_commit",
    },
)


def _positive_int(name: str, value: int, *, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be an integer between 1 and {maximum}")


def _validate_parameters(
    *, seed: int, repetitions: int, background_workers: int, background_operations_per_fault: int
) -> None:
    if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed <= 2_147_483_647:
        raise ValueError("seed must be an integer between 0 and 2147483647")
    _positive_int("repetitions", repetitions, maximum=10)
    _positive_int("background_workers", background_workers, maximum=64)
    _positive_int("background_operations_per_fault", background_operations_per_fault, maximum=1000)


def _budget_request(key: str) -> BudgetRequest:
    return BudgetRequest(key, 1.0, BUDGET_WINDOW_START, BUDGET_LIMIT)


def _effect_state(storage: Storage, effect_id: str) -> dict[str, Any]:
    rows = _query_rows(
        storage,
        "SELECT effect_key, state, fence, attempt_count, version "
        "FROM pp_effects WHERE effect_id = ?",
        (effect_id,),
    )
    if len(rows) != 1:
        raise AssertionError(f"Expected one effect row for {effect_id}, found {len(rows)}")
    row = rows[0]
    return {
        "effect_key": str(row["effect_key"]),
        "state": str(row["state"]),
        "fence": int(row["fence"]),
        "attempt_count": int(row["attempt_count"]),
        "version": int(row["version"]),
    }


def _effect_by_key(storage: Storage, effect_key: str) -> dict[str, Any] | None:
    rows = _query_rows(
        storage,
        "SELECT effect_id, state, fence, attempt_count, version "
        "FROM pp_effects WHERE effect_key = ?",
        (effect_key,),
    )
    if len(rows) > 1:
        raise AssertionError(f"Effect key {effect_key!r} is not unique")
    if not rows:
        return None
    row = rows[0]
    return {
        "effect_id": str(row["effect_id"]),
        "state": str(row["state"]),
        "fence": int(row["fence"]),
        "attempt_count": int(row["attempt_count"]),
        "version": int(row["version"]),
    }


def _event_types(storage: Storage, effect_id: str) -> list[str]:
    rows = _query_rows(
        storage,
        "SELECT type FROM pp_events WHERE effect_id = ? ORDER BY event_id",
        (effect_id,),
    )
    return [str(row["type"]) for row in rows]


def _budget_hold_statuses(storage: Storage, effect_id: str) -> list[str]:
    rows = _query_rows(
        storage,
        "SELECT status FROM pp_budget_holds WHERE effect_id = ? ORDER BY budget_key",
        (effect_id,),
    )
    return [str(row["status"]) for row in rows]


def _allow(storage: Storage, effect: EffectRecord) -> None:
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(
            PolicyDecisionKind.ALLOW,
            "storage-process-crash-v5",
            "process-crash-recovery",
        ),
    )


def _outcome(reference: str, probe: str) -> ExecutionOutcome:
    return ExecutionOutcome(
        OutcomeKind.COMMITTED,
        {"process_crash_recovered": True, "probe": probe},
        provider_ref=reference,
    )


def _complete(storage: Storage, effect_id: str, fence: int, reference: str, probe: str) -> None:
    result = storage.complete(effect_id, fence, _outcome(reference, probe))
    if not isinstance(result, EffectRecord) or result.state is not EffectState.COMMITTED:
        raise AssertionError(f"Expected committed effect after recovery, received {result!r}")


def _execute_survivor_operation(
    storage: Storage,
    *,
    run_id: str,
    budget_key: str,
    seed: int,
    worker_id: int,
    fault_index: int,
    operation: int,
) -> tuple[dict[str, float], bool]:
    lane = f"survivor-{fault_index}"
    spec = _make_spec(
        run_id=run_id,
        seed=seed,
        worker_id=worker_id,
        epoch=fault_index,
        operation=operation,
        lane=lane,
    )
    budgeted = (worker_id + fault_index + operation) % 2 == 0
    requests = [_budget_request(budget_key)] if budgeted else []
    started = time.perf_counter_ns()

    stage = time.perf_counter_ns()
    effect = storage.record_intent(spec, requests).effect
    intent_ms = (time.perf_counter_ns() - stage) / 1_000_000.0

    stage = time.perf_counter_ns()
    storage.record_policy_decision(
        effect.effect_id,
        PolicyDecision(
            PolicyDecisionKind.ALLOW,
            "storage-process-crash-v5",
            "survivor-traffic",
        ),
    )
    policy_ms = (time.perf_counter_ns() - stage) / 1_000_000.0

    stage = time.perf_counter_ns()
    claim = storage.claim_execution(effect.effect_id, f"v5-survivor-{worker_id}", ttl=300.0)
    claim_ms = (time.perf_counter_ns() - stage) / 1_000_000.0
    if not isinstance(claim, Claim):
        raise AssertionError(f"Survivor could not claim its own effect: {claim!r}")

    stage = time.perf_counter_ns()
    result = storage.complete(
        effect.effect_id,
        claim.fence,
        ExecutionOutcome(
            OutcomeKind.COMMITTED,
            {"survivor": True, "worker": worker_id, "operation": operation},
            provider_ref=f"v5-survivor-{seed}-{fault_index}-{worker_id}-{operation}",
        ),
    )
    complete_ms = (time.perf_counter_ns() - stage) / 1_000_000.0
    if not isinstance(result, EffectRecord) or result.state is not EffectState.COMMITTED:
        raise AssertionError(f"Survivor effect did not commit: {result!r}")

    return (
        {
            "record_intent": intent_ms,
            "policy_decision": policy_ms,
            "claim_execution": claim_ms,
            "complete": complete_ms,
            "end_to_end": (time.perf_counter_ns() - started) / 1_000_000.0,
        },
        budgeted,
    )


def _child_environment(failpoint_file: Path) -> dict[str, str]:
    environment = os.environ.copy()
    environment["PLUGPULL_FAILPOINTS"] = str(failpoint_file)
    source_root = str(Path(__file__).resolve().parents[2])
    current_python_path = environment.get("PYTHONPATH")
    paths = [source_root]
    if current_python_path:
        paths.append(current_python_path)
    environment["PYTHONPATH"] = os.pathsep.join(paths)
    return environment


def _prepare_probe(
    storage: Storage,
    *,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    probe_index: int,
    probe: dict[str, str],
) -> tuple[EffectSpec, str | None, int | None]:
    spec = _make_spec(
        run_id=run_id,
        seed=seed,
        worker_id=-1000 - probe_index,
        epoch=repetition,
        operation=probe_index,
        lane=f"process-crash-{probe['name']}",
    )
    if probe["stage"] == "intent":
        return spec, None, None

    intent = storage.record_intent(spec, [_budget_request(budget_key)])
    if not intent.created:
        raise AssertionError(f"Probe effect unexpectedly already existed: {probe['name']}")
    _allow(storage, intent.effect)
    if probe["stage"] == "claim":
        return spec, intent.effect.effect_id, None

    claim = storage.claim_execution(intent.effect.effect_id, f"v5-setup-{probe_index}", ttl=300.0)
    if not isinstance(claim, Claim):
        raise AssertionError(f"Could not prepare completion crash probe: {claim!r}")
    return spec, intent.effect.effect_id, claim.fence


def _run_probe_with_survivors(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    probe_index: int,
    probe: dict[str, str],
    background_workers: int,
    background_operations_per_fault: int,
    temporary: Path,
) -> tuple[dict[str, Any], int, list[dict[str, float]], int]:
    spec, effect_id, initial_fence = _prepare_probe(
        storage,
        run_id=run_id,
        budget_key=budget_key,
        seed=seed,
        repetition=repetition,
        probe_index=probe_index,
        probe=probe,
    )
    start_survivors = Event()

    def survivor_task(worker: int) -> tuple[list[dict[str, float]], int]:
        samples: list[dict[str, float]] = []
        budgeted_count = 0
        start_survivors.wait(timeout=30.0)
        worker_id = 10_000 + repetition * 10_000 + probe_index * background_workers + worker
        for operation in range(background_operations_per_fault):
            observed, budgeted = _execute_survivor_operation(
                storage,
                run_id=run_id,
                budget_key=budget_key,
                seed=seed,
                worker_id=worker_id,
                fault_index=probe_index,
                operation=operation,
            )
            samples.append(observed)
            budgeted_count += int(budgeted)
        return samples, budgeted_count

    failpoint_file = temporary / f"failpoint-{backend}-{repetition}-{probe_index}.json"
    failpoint_file.write_text(
        json.dumps({"failpoints": [{"point": probe["point"], "hit": 1, "action": "KILL"}]}),
        encoding="utf-8",
    )
    ready_file = temporary / f"worker-ready-{backend}-{repetition}-{probe_index}"
    go_file = temporary / f"worker-go-{backend}-{repetition}-{probe_index}"

    process_started = time.perf_counter()
    process: subprocess.Popen[str] | None = None
    stdout = ""
    stderr = ""
    with ThreadPoolExecutor(
        max_workers=background_workers,
        thread_name_prefix=f"plugpull-v5-survivor-{backend}",
    ) as pool:
        futures = [pool.submit(survivor_task, worker) for worker in range(background_workers)]
        worker_id = -1000 - probe_index
        command = [
            sys.executable,
            "-m",
            "plugpull.harness.storage_crash_worker_v5",
            "--backend",
            backend,
            "--stage",
            probe["stage"],
            "--run-id",
            run_id,
            "--seed",
            str(seed),
            "--worker-id",
            str(worker_id),
            "--epoch",
            str(repetition),
            "--operation",
            str(probe_index),
            "--lane",
            f"process-crash-{probe['name']}",
            "--budget-key",
            budget_key,
            "--ready-file",
            str(ready_file),
            "--go-file",
            str(go_file),
        ]
        if sqlite_path is not None:
            command.extend(["--sqlite-path", str(sqlite_path)])
        if schema is not None:
            command.extend(["--schema", schema])
        if effect_id is not None:
            command.extend(["--effect-id", effect_id])
        if initial_fence is not None:
            command.extend(["--fence", str(initial_fence)])
        process_started = time.perf_counter()
        process = subprocess.Popen(
            command,
            env=_child_environment(failpoint_file),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        ready_deadline = time.perf_counter() + 30.0
        while not ready_file.exists() and time.perf_counter() < ready_deadline:
            if process.poll() is not None:
                start_survivors.set()
                stdout, stderr = process.communicate()
                raise RuntimeError(
                    f"Crash worker exited before ready for {probe['name']}; "
                    f"code={process.returncode}; stdout={stdout!r}; stderr={stderr!r}"
                )
            time.sleep(0.005)
        if not ready_file.exists():
            start_survivors.set()
            process.kill()
            stdout, stderr = process.communicate()
            raise TimeoutError(
                f"Crash worker did not become ready for {probe['name']}; "
                f"stdout={stdout!r}, stderr={stderr!r}"
            )

        # Both the child crash operation and survivor traffic are released from
        # an explicit handshake, ensuring their operations overlap in time.
        survivor_started = time.perf_counter()
        start_survivors.set()
        go_file.touch()
        try:
            stdout, stderr = process.communicate(timeout=45.0)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            raise TimeoutError(
                f"Crash worker timed out for {probe['name']}; stdout={stdout!r}, stderr={stderr!r}"
            )
        process_elapsed_ms = (time.perf_counter() - process_started) * 1_000.0
        survivors = [future.result(timeout=60.0) for future in futures]
        survivor_elapsed_ms = (time.perf_counter() - survivor_started) * 1_000.0

    if process is None:
        raise AssertionError("Crash worker process was not started")
    if process.returncode != EXPECTED_KILL_EXIT_CODE:
        raise RuntimeError(
            f"Expected child exit code {EXPECTED_KILL_EXIT_CODE} for {probe['name']}, "
            f"received {process.returncode}; stdout={stdout!r}; stderr={stderr!r}"
        )

    recovery_started = time.perf_counter()
    recovered_effect_id: str
    retry_created: bool | None = None
    observed_after_crash: dict[str, Any]
    journal_after_crash: list[str]
    budget_holds_after_crash: list[str]

    if probe["stage"] == "intent":
        persisted = _effect_by_key(storage, spec.effect_key)
        observed_after_crash = (
            {"present": False, "state": None, "attempt_count": None, "fence": None}
            if persisted is None
            else {"present": True, **persisted}
        )
        journal_after_crash = (
            [] if persisted is None else _event_types(storage, persisted["effect_id"])
        )
        budget_holds_after_crash = (
            [] if persisted is None else _budget_hold_statuses(storage, persisted["effect_id"])
        )
        if probe["point"] == "intent.mid_txn":
            if persisted is not None:
                raise AssertionError("Intent transaction process kill left a partial intent")
        elif persisted is None or persisted["state"] != "INTENDED":
            raise AssertionError("Post-commit intent process kill did not persist INTENDED")
        retried = storage.record_intent(spec, [_budget_request(budget_key)])
        retry_created = retried.created
        expected_created = probe["point"] == "intent.mid_txn"
        if retry_created is not expected_created:
            raise AssertionError(
                f"Intent retry created={retry_created}, expected {expected_created}"
            )
        if ("INTENT_RECORDED" in journal_after_crash) is not (not expected_created):
            raise AssertionError(
                f"Intent journal did not match commit boundary: {journal_after_crash}"
            )
        if len(budget_holds_after_crash) != (0 if expected_created else 1):
            raise AssertionError(
                f"Intent budget hold did not match commit boundary: {budget_holds_after_crash}"
            )
        _allow(storage, retried.effect)
        claim = storage.claim_execution(retried.effect.effect_id, "v5-intent-recovery", ttl=300.0)
        if not isinstance(claim, Claim):
            raise AssertionError(f"Intent recovery could not claim effect: {claim!r}")
        reference = f"v5-recovered-{seed}-{repetition}-{probe_index}"
        _complete(storage, retried.effect.effect_id, claim.fence, reference, probe["name"])
        recovered_effect_id = retried.effect.effect_id
    elif probe["stage"] == "claim":
        if effect_id is None:
            raise AssertionError("Claim probe has no prepared effect id")
        persisted = _effect_state(storage, effect_id)
        observed_after_crash = {"present": True, **persisted}
        journal_after_crash = _event_types(storage, effect_id)
        budget_holds_after_crash = _budget_hold_statuses(storage, effect_id)
        if "INTENT_RECORDED" not in journal_after_crash or len(budget_holds_after_crash) != 1:
            raise AssertionError(
                "Prepared claim effect lost its durable intent journal or budget hold"
            )
        if probe["point"] == "claim.mid_txn":
            if persisted["state"] != "INTENDED" or persisted["attempt_count"] != 0:
                raise AssertionError(f"Claim rollback left partial state: {persisted}")
            if "EXECUTION_CLAIMED" in journal_after_crash:
                raise AssertionError("Rolled-back claim left an EXECUTION_CLAIMED journal event")
            claim = storage.claim_execution(effect_id, "v5-claim-recovery", ttl=300.0)
            if not isinstance(claim, Claim):
                raise AssertionError(f"Claim recovery could not acquire claim: {claim!r}")
            fence = claim.fence
        else:
            if persisted["state"] != "EXECUTING" or persisted["attempt_count"] != 1:
                raise AssertionError(
                f"Claim acknowledgement loss did not persist claim: {persisted}"
            )
            fence = persisted["fence"]
        _complete(
            storage,
            effect_id,
            fence,
            f"v5-recovered-{seed}-{repetition}-{probe_index}",
            probe["name"],
        )
        recovered_effect_id = effect_id
    else:
        if effect_id is None or initial_fence is None:
            raise AssertionError("Completion probe has no prepared effect/fence")
        persisted = _effect_state(storage, effect_id)
        observed_after_crash = {"present": True, **persisted}
        journal_after_crash = _event_types(storage, effect_id)
        budget_holds_after_crash = _budget_hold_statuses(storage, effect_id)
        if "EXECUTION_CLAIMED" not in journal_after_crash or len(budget_holds_after_crash) != 1:
            raise AssertionError(
                "Prepared completion effect lost its durable claim journal or budget hold"
            )
        if probe["point"] == "complete.mid_txn":
            if persisted["state"] != "EXECUTING" or persisted["attempt_count"] != 1:
                raise AssertionError(f"Completion rollback left partial state: {persisted}")
            if "EXECUTION_COMMITTED" in journal_after_crash:
                raise AssertionError("Rolled-back completion left an EXECUTION_COMMITTED event")
            _complete(
                storage,
                effect_id,
                initial_fence,
                f"v5-recovered-{seed}-{repetition}-{probe_index}",
                probe["name"],
            )
        elif persisted["state"] != "COMMITTED":
            raise AssertionError(f"Completion after-commit crash lost commit: {persisted}")
        elif "EXECUTION_COMMITTED" not in journal_after_crash:
            raise AssertionError("Committed completion is missing its journal event")
        recovered_effect_id = effect_id

    final_state = _effect_state(storage, recovered_effect_id)
    if final_state["state"] != "COMMITTED":
        raise AssertionError(f"Recovered probe is not COMMITTED: {final_state}")
    recovery_ms = (time.perf_counter() - recovery_started) * 1_000.0

    survivor_samples: list[dict[str, float]] = []
    survivor_budgeted = 0
    for samples, budgeted_count in survivors:
        survivor_samples.extend(samples)
        survivor_budgeted += budgeted_count
    expected_survivors = background_workers * background_operations_per_fault
    if len(survivor_samples) != expected_survivors:
        raise AssertionError(
            f"Expected {expected_survivors} survivor effects, got {len(survivor_samples)}"
        )
    return (
        {
            "probe": probe["name"],
            "stage": probe["stage"],
            "failpoint": probe["point"],
            "child_exit_code": process.returncode,
            "process_crash_confirmed": True,
            "process_elapsed_ms": round(process_elapsed_ms, 3),
            "survivor_elapsed_ms": round(survivor_elapsed_ms, 3),
            "recovery_ms": round(recovery_ms, 3),
            "retry_created": retry_created,
            "observed_after_crash": observed_after_crash,
            "journal_after_crash": journal_after_crash,
            "budget_holds_after_crash": budget_holds_after_crash,
            "recovered_state": final_state["state"],
            "survivor_effects": len(survivor_samples),
            "survivor_budgeted_effects": survivor_budgeted,
            "survivor_latency_ms": {
                stage: percentile_summary([item[stage] for item in survivor_samples])
                for stage in (
                    "record_intent",
                    "policy_decision",
                    "claim_execution",
                    "complete",
                    "end_to_end",
                )
            },
        },
        len(survivor_samples),
        survivor_samples,
        survivor_budgeted,
    )


def _run_backend_trial(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    temporary: Path,
    seed: int,
    repetition: int,
    background_workers: int,
    background_operations_per_fault: int,
) -> dict[str, Any]:
    run_id = f"plugpull-process-crash-v5-{seed}-{repetition}-{backend}"
    budget_key = f"process-crash-v5-budget-{seed}-{repetition}-{backend}"
    storage.begin_run(run_id, f"storage-process-crash-v5:{seed}:{repetition}:{backend}")
    rss_before = _current_rss_bytes()
    database_before = _database_size_bytes(storage, backend, sqlite_path)
    cpu_before = time.process_time()
    started = time.perf_counter()

    probe_results: list[dict[str, Any]] = []
    survivor_samples: list[dict[str, float]] = []
    survivor_effects = 0
    survivor_budgeted = 0
    for probe_index, probe in enumerate(CRASH_PROBES):
        result, count, samples, budgeted = _run_probe_with_survivors(
            storage,
            backend=backend,
            sqlite_path=sqlite_path,
            schema=schema,
            run_id=run_id,
            budget_key=budget_key,
            seed=seed,
            repetition=repetition,
            probe_index=probe_index,
            probe=probe,
            background_workers=background_workers,
            background_operations_per_fault=background_operations_per_fault,
            temporary=temporary,
        )
        probe_results.append(result)
        survivor_effects += count
        survivor_samples.extend(samples)
        survivor_budgeted += budgeted

    elapsed = time.perf_counter() - started
    cpu_seconds = time.process_time() - cpu_before
    integrity = storage.verify_integrity()
    if not integrity.ok:
        raise RuntimeError(f"{backend} final integrity verification failed: {integrity.violations}")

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
    budget_row = _query_rows(
        storage,
        "SELECT COALESCE(SUM(held), 0) AS held, COALESCE(SUM(consumed), 0) AS consumed, "
        "COUNT(*) AS row_count FROM pp_budgets",
    )[0]
    hold_count = int(
        _query_rows(storage, "SELECT COUNT(*) AS count FROM pp_budget_holds")[0]["count"]
    )
    crash_effects = len(CRASH_PROBES)
    expected_effects = crash_effects + survivor_effects
    expected_budgeted = crash_effects + survivor_budgeted
    budget = {
        "row_count": int(budget_row["row_count"]),
        "hold_count": hold_count,
        "held": float(budget_row["held"]),
        "consumed": float(budget_row["consumed"]),
        "expected_budgeted_effects": expected_budgeted,
    }
    if counts["effects"] != expected_effects or committed != expected_effects:
        raise AssertionError(
            f"{backend} effect reconciliation mismatch: {counts}, "
            f"expected {expected_effects}"
        )
    if counts["attempts"] != expected_effects:
        raise AssertionError(
            f"{backend} attempt reconciliation mismatch: {counts}, "
            f"expected {expected_effects}"
        )
    if budget["row_count"] != 1 or budget["hold_count"] != expected_budgeted:
        raise AssertionError(f"{backend} budget hold reconciliation mismatch: {budget}")
    if budget["held"] != 0.0 or budget["consumed"] != float(expected_budgeted):
        raise AssertionError(f"{backend} budget balance mismatch: {budget}")
    if len(probe_results) != len(CRASH_PROBES) or any(
        item["child_exit_code"] != EXPECTED_KILL_EXIT_CODE
        or item["recovered_state"] != "COMMITTED"
        or item["survivor_effects"] != background_workers * background_operations_per_fault
        for item in probe_results
    ):
        raise AssertionError(f"{backend} did not pass all process-crash probes")

    recovery_values = [float(item["recovery_ms"]) for item in probe_results]
    survivor_latency = {
        stage: percentile_summary([item[stage] for item in survivor_samples])
        for stage in (
            "record_intent",
            "policy_decision",
            "claim_execution",
            "complete",
            "end_to_end",
        )
    }
    database_after = _database_size_bytes(storage, backend, sqlite_path)
    rss_after = _current_rss_bytes()
    return {
        "backend": backend,
        "seed": seed,
        "repetition": repetition,
        "background_workers": background_workers,
        "background_operations_per_worker_per_probe": background_operations_per_fault,
        "process_crashes": len(probe_results),
        "probes": probe_results,
        "survivor_effects": survivor_effects,
        "survivor_effects_per_second": round(survivor_effects / elapsed, 3),
        "recovery_latency_ms": percentile_summary(recovery_values),
        "survivor_latency_ms": survivor_latency,
        "duration_seconds": round(elapsed, 3),
        "resources": {
            "client_process_cpu_seconds": round(cpu_seconds, 6),
            "client_process_rss_before_bytes": rss_before,
            "client_process_rss_after_bytes": rss_after,
            "client_process_rss_delta_bytes": (
                None if rss_before is None or rss_after is None else rss_after - rss_before
            ),
            "database_bytes_before": database_before,
            "database_bytes_after": database_after,
            "database_bytes_growth": database_after - database_before,
        },
        "counts": {
            **counts,
            "committed_effects": committed,
            "integrity_ok": integrity.ok,
            "integrity_violations": list(integrity.violations),
        },
        "budget": budget,
        "passed": True,
    }


def _run_sqlite_trial(
    database: Path,
    *,
    temporary: Path,
    seed: int,
    repetition: int,
    background_workers: int,
    background_operations_per_fault: int,
) -> dict[str, Any]:
    storage = SQLiteStorage(
        database,
        clock=SystemClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    try:
        storage.initialize()
        return _run_backend_trial(
            storage,
            backend="sqlite",
            sqlite_path=database,
            schema=None,
            temporary=temporary,
            seed=seed,
            repetition=repetition,
            background_workers=background_workers,
            background_operations_per_fault=background_operations_per_fault,
        )
    finally:
        storage.close()


def _run_postgres_trial(
    dsn: str,
    *,
    schema: str,
    temporary: Path,
    seed: int,
    repetition: int,
    background_workers: int,
    background_operations_per_fault: int,
) -> dict[str, Any]:
    from plugpull.storage.postgres import PostgresStorage

    storage = PostgresStorage(
        dsn,
        clock=SystemClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
        schema=schema,
    )
    try:
        storage.initialize()
        return _run_backend_trial(
            storage,
            backend="postgres",
            sqlite_path=None,
            schema=schema,
            temporary=temporary,
            seed=seed,
            repetition=repetition,
            background_workers=background_workers,
            background_operations_per_fault=background_operations_per_fault,
        )
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_storage_process_crash_v5(
    *,
    postgres_dsn: str,
    seed: int = 20261229,
    repetitions: int = 2,
    background_workers: int = 4,
    background_operations_per_fault: int = 2,
) -> dict[str, Any]:
    """Run paired hard-process-crash probes while survivor traffic stays active."""

    if not postgres_dsn or not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for cross-backend process-crash validation")
    _validate_parameters(
        seed=seed,
        repetitions=repetitions,
        background_workers=background_workers,
        background_operations_per_fault=background_operations_per_fault,
    )

    trials: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="plugpull-process-crash-v5-") as temporary_name:
        temporary = Path(temporary_name)
        for repetition in range(repetitions):
            current_seed = seed + repetition
            backend_order = (
                ("sqlite", "postgres")
                if repetition % 2 == 0
                else ("postgres", "sqlite")
            )
            pair: dict[str, dict[str, Any]] = {}
            for backend in backend_order:
                if backend == "sqlite":
                    trial = _run_sqlite_trial(
                        temporary / f"sqlite-{current_seed}-{repetition}.db",
                        temporary=temporary,
                        seed=current_seed,
                        repetition=repetition,
                        background_workers=background_workers,
                        background_operations_per_fault=background_operations_per_fault,
                    )
                else:
                    schema = f"plugpull_crashv5_{uuid4().hex[:16]}"
                    trial = _run_postgres_trial(
                        postgres_dsn,
                        schema=schema,
                        temporary=temporary,
                        seed=current_seed,
                        repetition=repetition,
                        background_workers=background_workers,
                        background_operations_per_fault=background_operations_per_fault,
                    )
                pair[backend] = trial
                trials.append(trial)
            sqlite_probes = [item["probe"] for item in pair["sqlite"]["probes"]]
            postgres_probes = [item["probe"] for item in pair["postgres"]["probes"]]
            passed = (
                pair["sqlite"]["passed"]
                and pair["postgres"]["passed"]
                and sqlite_probes == postgres_probes == [item["name"] for item in CRASH_PROBES]
                and pair["sqlite"]["counts"]["integrity_ok"]
                and pair["postgres"]["counts"]["integrity_ok"]
            )
            comparisons.append(
                {
                    "seed": current_seed,
                    "status": "PASS" if passed else "FAIL",
                    "probe_names_match": sqlite_probes == postgres_probes,
                    "sqlite_survivor_effects": pair["sqlite"]["survivor_effects"],
                    "postgres_survivor_effects": pair["postgres"]["survivor_effects"],
                    "both_integrity_clean": (
                        pair["sqlite"]["counts"]["integrity_ok"]
                        and pair["postgres"]["counts"]["integrity_ok"]
                    ),
                    "both_budget_ledgers_reconciled": (
                        pair["sqlite"]["budget"]["held"] == 0.0
                        and pair["postgres"]["budget"]["held"] == 0.0
                    ),
                }
            )

    passed_count = sum(item["status"] == "PASS" for item in comparisons)
    failed_count = len(comparisons) - passed_count
    return {
        "schema_version": 1,
        "suite": SUITE_NAME,
        "seed": seed,
        "seeds": [seed + index for index in range(repetitions)],
        "repetitions": repetitions,
        "background_workers": background_workers,
        "background_operations_per_worker_per_fault": background_operations_per_fault,
        "fault_probes_per_backend_trial": len(CRASH_PROBES),
        "expected_process_crashes_per_backend": repetitions * len(CRASH_PROBES),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "sqlite_version": sqlite3.sqlite_version,
        },
        "methodology": {
            "crash_action": "KILL via os._exit(137) in an isolated Python worker process",
            "crash_boundaries": [item["point"] for item in CRASH_PROBES],
            "survivor_traffic": (
                "thread-pool workers execute committed effect lifecycles concurrently "
                "with each crash worker"
            ),
            "recovery": (
                "parent process verifies durable pre/post-crash state, performs required "
                "retry/completion, and checks COMMITTED outcome"
            ),
            "isolation": "fresh SQLite database and isolated PostgreSQL schema per backend trial",
            "performance_is_not_a_parity_gate": True,
            "resource_scope": (
                "orchestrator/client-process CPU and RSS plus database storage footprint; "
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
        "trials": trials,
        "interpretation": (
            "This benchmark validates hard process termination at storage transaction "
            "boundaries while independent survivor workers remain active. It is not a "
            "database-server crash test, machine power-loss test, multi-host network "
            "partition test, or a substitute for a production-duration soak."
        ),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Compare SQLite/PostgreSQL recovery after hard worker-process crashes "
            "under concurrent load."
        )
    )
    parser.add_argument("--postgres-dsn", default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"))
    parser.add_argument("--seed", type=int, default=20261229)
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--background-workers", type=int, default=4)
    parser.add_argument("--background-operations-per-fault", type=int, default=2)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-process-crash-v5/report.json"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN "
            "or pass --postgres-dsn."
        )
    try:
        report = run_storage_process_crash_v5(
            postgres_dsn=args.postgres_dsn,
            seed=args.seed,
            repetitions=args.repetitions,
            background_workers=args.background_workers,
            background_operations_per_fault=args.background_operations_per_fault,
        )
    except (ValueError, RuntimeError, AssertionError, TimeoutError) as exc:
        raise SystemExit(f"Process-crash V5 failed: {exc}") from exc
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    comparison = report["comparison"]
    print(f"Suite: {SUITE_NAME}")
    print(f"Seeds: {', '.join(str(item) for item in report['seeds'])}")
    print(
        f"Trials: {comparison['passed']}/{comparison['trial_count']} passed; "
        f"{comparison['failed']} failed"
    )
    for trial in report["trials"]:
        print(
            f"{trial['backend']}: {trial['process_crashes']} process crashes; "
            f"{trial['survivor_effects']} survivor effects; "
            f"recovery p95={trial['recovery_latency_ms']['p95']} ms"
        )
    print(f"Report: {args.output.resolve()}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
