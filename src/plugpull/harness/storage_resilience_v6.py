"""Cross-storage resilience under concurrent hard crashes and process replacement.

V6 runs long-lived survivor processes while pairs of crash workers are killed at
transaction boundaries. Fresh replacement processes then recover each interrupted
effect concurrently. SQLite and PostgreSQL receive the same fault-wave schedule;
wall-clock survivor counts are measured but are not used as parity assertions.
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
from pathlib import Path
from typing import Any
from uuid import uuid4

from plugpull.core.clock import SystemClock
from plugpull.core.storage import Storage
from plugpull.harness.benchmark import percentile_summary
from plugpull.harness.storage_load_v3 import (
    _current_rss_bytes,
    _database_size_bytes,
    _query_rows,
)
from plugpull.harness.storage_process_crash_v5 import (
    CRASH_PROBES,
    EXPECTED_KILL_EXIT_CODE,
    _child_environment,
    _effect_by_key,
    _effect_state,
    _event_types,
    _prepare_probe,
)
from plugpull.storage.sqlite import SQLiteStorage

SUITE_NAME = "storage-differential-resilience-v6"
WAVES: tuple[tuple[int, int], ...] = ((0, 1), (2, 3), (4, 5))


def _positive_int(name: str, value: int, *, minimum: int = 1, maximum: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer between {minimum} and {maximum}")


def _validate_parameters(
    *,
    seed: int,
    repetitions: int,
    survivor_workers: int,
    minimum_survivor_ops_per_phase: int,
    recovery_hold_ms: int,
) -> None:
    if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed <= 2_147_483_640:
        raise ValueError("seed must be an integer between 0 and 2147483640")
    _positive_int("repetitions", repetitions, maximum=5)
    _positive_int("survivor_workers", survivor_workers, maximum=16)
    _positive_int("minimum_survivor_ops_per_phase", minimum_survivor_ops_per_phase, maximum=100)
    if (
        isinstance(recovery_hold_ms, bool)
        or not isinstance(recovery_hold_ms, int)
        or not 0 <= recovery_hold_ms <= 5000
    ):
        raise ValueError("recovery_hold_ms must be an integer between 0 and 5000")


def _clean_child_environment() -> dict[str, str]:
    environment = os.environ.copy()
    environment.pop("PLUGPULL_FAILPOINTS", None)
    source_root = str(Path(__file__).resolve().parents[2])
    current_python_path = environment.get("PYTHONPATH")
    paths = [source_root]
    if current_python_path:
        paths.append(current_python_path)
    environment["PYTHONPATH"] = os.pathsep.join(paths)
    return environment


def _write_failpoint(path: Path, point: str) -> None:
    path.write_text(
        json.dumps({"failpoints": [{"point": point, "hit": 1, "action": "KILL"}]}),
        encoding="utf-8",
    )


def _read_progress(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return int(payload.get("completed", 0))
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return 0


def _worker_failure(handle: dict[str, Any]) -> str:
    error_path: Path = handle["error_file"]
    if error_path.exists():
        return error_path.read_text(encoding="utf-8", errors="replace")
    stdout_path: Path = handle["stdout_path"]
    stderr_path: Path = handle["stderr_path"]
    stdout = (
        stdout_path.read_text(encoding="utf-8", errors="replace")
        if stdout_path.exists()
        else ""
    )
    stderr = (
        stderr_path.read_text(encoding="utf-8", errors="replace")
        if stderr_path.exists()
        else ""
    )
    return f"stdout={stdout!r}; stderr={stderr!r}"


def _wait_for_files(
    paths: list[Path],
    processes: list[subprocess.Popen[str]],
    *,
    timeout: float,
    label: str,
) -> None:
    deadline = time.perf_counter() + timeout
    attempts = 0
    maximum_attempts = max(1, int(timeout / 0.005) + 1)
    while not all(path.exists() for path in paths):
        attempts += 1
        for index, process in enumerate(processes):
            if process.poll() is not None:
                raise RuntimeError(
                    f"Process {index} exited before {label}; code={process.returncode}"
                )
        if time.perf_counter() >= deadline or attempts >= maximum_attempts:
            missing = [str(path) for path in paths if not path.exists()]
            states = [process.poll() for process in processes]
            raise TimeoutError(
                f"Timed out waiting for {label}; missing={missing}; process_states={states}"
            )
        time.sleep(0.005)


def _wait_for_survivor_progress(
    handles: list[dict[str, Any]],
    baselines: list[int],
    *,
    increment: int,
    timeout: float,
    label: str,
) -> list[int]:
    targets = [baseline + increment for baseline in baselines]
    deadline = time.perf_counter() + timeout
    while True:
        counts: list[int] = []
        for index, handle in enumerate(handles):
            error_path: Path = handle["error_file"]
            if error_path.exists():
                raise RuntimeError(
                    f"Survivor {index} failed during {label}: {_worker_failure(handle)}"
                )
            process: subprocess.Popen[str] = handle["process"]
            if process.poll() is not None:
                raise RuntimeError(
                    f"Survivor {index} exited during {label}; code={process.returncode}; "
                    f"{_worker_failure(handle)}"
                )
            counts.append(_read_progress(handle["progress_file"]))
        if all(count >= target for count, target in zip(counts, targets, strict=True)):
            return counts
        if time.perf_counter() >= deadline:
            raise TimeoutError(
                f"Survivor progress stalled during {label}; counts={counts}; targets={targets}"
            )
        time.sleep(0.01)


def _launch_survivors(
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    workers: int,
    temporary: Path,
) -> tuple[list[dict[str, Any]], Path]:
    start_file = temporary / f"survivors-start-{backend}-{repetition}"
    handles: list[dict[str, Any]] = []
    for worker_index in range(workers):
        prefix = f"survivor-{backend}-{repetition}-{worker_index}"
        ready_file = temporary / f"{prefix}.ready"
        progress_file = temporary / f"{prefix}.progress.json"
        summary_file = temporary / f"{prefix}.summary.json"
        error_file = temporary / f"{prefix}.error.json"
        stdout_path = temporary / f"{prefix}.stdout.log"
        stderr_path = temporary / f"{prefix}.stderr.log"
        command = [
            sys.executable,
            "-m",
            "plugpull.harness.storage_resilience_worker_v6",
            "--role",
            "survivor",
            "--backend",
            backend,
            "--run-id",
            run_id,
            "--seed",
            str(seed),
            "--repetition",
            str(repetition),
            "--budget-key",
            budget_key,
            "--worker-index",
            str(worker_index),
            "--worker-id",
            str(20_000 + worker_index),
            "--ready-file",
            str(ready_file),
            "--go-file",
            str(start_file),
            "--stop-file",
            str(temporary / f"survivors-stop-{backend}-{repetition}"),
            "--progress-file",
            str(progress_file),
            "--summary-file",
            str(summary_file),
            "--error-file",
            str(error_file),
            "--max-operations",
            "100000",
        ]
        if sqlite_path is not None:
            command.extend(["--sqlite-path", str(sqlite_path)])
        if schema is not None:
            command.extend(["--schema", schema])
        stdout_handle = stdout_path.open("w", encoding="utf-8")
        stderr_handle = stderr_path.open("w", encoding="utf-8")
        process = subprocess.Popen(
            command,
            env=_clean_child_environment(),
            stdout=stdout_handle,
            stderr=stderr_handle,
            text=True,
        )
        handles.append(
            {
                "process": process,
                "ready_file": ready_file,
                "progress_file": progress_file,
                "summary_file": summary_file,
                "error_file": error_file,
                "stdout_path": stdout_path,
                "stderr_path": stderr_path,
                "stdout_handle": stdout_handle,
                "stderr_handle": stderr_handle,
            }
        )
    _wait_for_files(
        [handle["ready_file"] for handle in handles],
        [handle["process"] for handle in handles],
        timeout=30.0,
        label="survivor workers to become ready",
    )
    start_file.touch()
    _wait_for_survivor_progress(
        handles,
        [0] * workers,
        increment=1,
        timeout=60.0,
        label="initial survivor warm-up",
    )
    return handles, temporary / f"survivors-stop-{backend}-{repetition}"


def _launch_crash_workers(
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    indexed_probes: list[tuple[int, dict[str, str]]],
    temporary: Path,
) -> list[dict[str, Any]]:
    handles: list[dict[str, Any]] = []
    for probe_index, probe in indexed_probes:
        prefix = f"crash-{backend}-{repetition}-{probe_index}"
        failpoint_file = temporary / f"{prefix}.failpoints.json"
        ready_file = temporary / f"{prefix}.ready"
        go_file = temporary / f"{prefix}.go"
        _write_failpoint(failpoint_file, probe["point"])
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
            str(-1000 - probe_index),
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
        handle = {"probe_index": probe_index, "probe": probe, "go_file": go_file}
        handle["failpoint_file"] = failpoint_file
        handle["ready_file"] = ready_file
        handle["command"] = command
        handle["environment"] = _child_environment(failpoint_file)
        handles.append(handle)
    return handles


def _start_crash_processes(
    handles: list[dict[str, Any]],
    *,
    effect_ids: dict[int, str | None],
    fences: dict[int, int | None],
    timeout: float = 30.0,
) -> list[subprocess.Popen[str]]:
    processes: list[subprocess.Popen[str]] = []
    for handle in handles:
        command = list(handle["command"])
        index = handle["probe_index"]
        if effect_ids.get(index) is not None:
            command.extend(["--effect-id", str(effect_ids[index])])
        if fences.get(index) is not None:
            command.extend(["--fence", str(fences[index])])
        process = subprocess.Popen(
            command,
            env=handle["environment"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        handle["process"] = process
        processes.append(process)
    _wait_for_files(
        [handle["ready_file"] for handle in handles],
        processes,
        timeout=timeout,
        label="crash workers to become ready",
    )
    return processes


def _inspect_crash_boundary(
    storage: Storage,
    *,
    spec: Any,
    effect_id: str | None,
    probe: dict[str, str],
) -> dict[str, Any]:
    if probe["stage"] == "intent":
        persisted = _effect_by_key(storage, spec.effect_key)
        if probe["point"] == "intent.mid_txn":
            if persisted is not None:
                raise AssertionError(f"Intent rollback left a partial effect: {persisted}")
            return {"present": False, "state": None, "journal": [], "hold_statuses": []}
        if persisted is None or persisted["state"] != "INTENDED":
            raise AssertionError(f"Intent after-commit kill lost persisted row: {persisted}")
        journal = _event_types(storage, persisted["effect_id"])
        holds = _query_rows(
            storage,
            "SELECT status FROM pp_budget_holds WHERE effect_id = ?",
            (persisted["effect_id"],),
        )
        statuses = [str(row["status"]) for row in holds]
        if "INTENT_RECORDED" not in journal or len(statuses) != 1:
            raise AssertionError("Committed intent is missing journal event or budget hold")
        return {"present": True, **persisted, "journal": journal, "hold_statuses": statuses}

    if effect_id is None:
        raise AssertionError("Non-intent crash probe has no effect id")
    state = _effect_state(storage, effect_id)
    journal = _event_types(storage, effect_id)
    holds = _query_rows(
        storage,
        "SELECT status FROM pp_budget_holds WHERE effect_id = ?",
        (effect_id,),
    )
    statuses = [str(row["status"]) for row in holds]
    if len(statuses) != 1 or "INTENT_RECORDED" not in journal:
        raise AssertionError("Prepared effect lost its durable intent or budget hold")

    point = probe["point"]
    if point == "claim.mid_txn":
        expected = state["state"] == "INTENDED" and state["attempt_count"] == 0
        expected = expected and "EXECUTION_CLAIMED" not in journal
    elif point == "claim.after_commit":
        expected = state["state"] == "EXECUTING" and state["attempt_count"] == 1
        expected = expected and "EXECUTION_CLAIMED" in journal
    elif point == "complete.mid_txn":
        expected = state["state"] == "EXECUTING" and state["attempt_count"] == 1
        expected = expected and "EXECUTION_COMMITTED" not in journal
    elif point == "complete.after_commit":
        expected = state["state"] == "COMMITTED" and "EXECUTION_COMMITTED" in journal
    else:
        raise AssertionError(f"Unknown crash point: {point}")
    if not expected:
        raise AssertionError(
            f"Unexpected persisted state after {point}: state={state}, journal={journal}"
        )
    return {"present": True, **state, "journal": journal, "hold_statuses": statuses}


def _launch_recovery_workers(
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    probes: list[tuple[int, dict[str, str], str | None]],
    recovery_hold_ms: int,
    temporary: Path,
) -> list[dict[str, Any]]:
    handles: list[dict[str, Any]] = []
    for probe_index, probe, effect_id in probes:
        prefix = f"replacement-{backend}-{repetition}-{probe_index}"
        ready_file = temporary / f"{prefix}.ready"
        go_file = temporary / f"{prefix}.go"
        result_file = temporary / f"{prefix}.result.json"
        release_file = temporary / f"{prefix}.release"
        command = [
            sys.executable,
            "-m",
            "plugpull.harness.storage_resilience_worker_v6",
            "--role",
            "recover",
            "--backend",
            backend,
            "--run-id",
            run_id,
            "--seed",
            str(seed),
            "--repetition",
            str(repetition),
            "--budget-key",
            budget_key,
            "--ready-file",
            str(ready_file),
            "--go-file",
            str(go_file),
            "--stage",
            probe["stage"],
            "--point",
            probe["point"],
            "--probe-name",
            probe["name"],
            "--probe-index",
            str(probe_index),
            "--recovery-result-file",
            str(result_file),
            "--release-file",
            str(release_file),
            "--recovery-hold-ms",
            str(recovery_hold_ms),
        ]
        if sqlite_path is not None:
            command.extend(["--sqlite-path", str(sqlite_path)])
        if schema is not None:
            command.extend(["--schema", schema])
        if effect_id is not None:
            command.extend(["--effect-id", effect_id])
        process = subprocess.Popen(
            command,
            env=_clean_child_environment(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        handles.append(
            {
                "probe_index": probe_index,
                "probe": probe,
                "effect_id": effect_id,
                "process": process,
                "ready_file": ready_file,
                "go_file": go_file,
                "result_file": result_file,
                "release_file": release_file,
            }
        )
    _wait_for_files(
        [handle["ready_file"] for handle in handles],
        [handle["process"] for handle in handles],
        timeout=30.0,
        label="replacement workers to become ready",
    )
    return handles


def _finish_processes(
    handles: list[dict[str, Any]], *, expected_code: int, timeout: float = 60.0
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for handle in handles:
        process: subprocess.Popen[str] = handle["process"]
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            raise TimeoutError(
                f"Child process timed out; stdout={stdout!r}; stderr={stderr!r}"
            )
        if process.returncode != expected_code:
            raise RuntimeError(
                f"Child process exit code {process.returncode}; expected {expected_code}; "
                f"stdout={stdout!r}; stderr={stderr!r}"
            )
        results.append({"exit_code": process.returncode, "stdout": stdout, "stderr": stderr})
    return results


def _run_wave(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    run_id: str,
    budget_key: str,
    seed: int,
    repetition: int,
    wave_index: int,
    probe_indices: tuple[int, int],
    survivor_handles: list[dict[str, Any]],
    minimum_survivor_ops_per_phase: int,
    recovery_hold_ms: int,
    temporary: Path,
) -> tuple[list[dict[str, Any]], list[str]]:
    indexed_probes = [(index, CRASH_PROBES[index]) for index in probe_indices]
    prepared: list[tuple[int, dict[str, str], Any, str | None, int | None]] = []
    effect_ids: dict[int, str | None] = {}
    fences: dict[int, int | None] = {}
    for probe_index, probe in indexed_probes:
        spec, effect_id, fence = _prepare_probe(
            storage,
            run_id=run_id,
            budget_key=budget_key,
            seed=seed,
            repetition=repetition,
            probe_index=probe_index,
            probe=probe,
        )
        prepared.append((probe_index, probe, spec, effect_id, fence))
        effect_ids[probe_index] = effect_id
        fences[probe_index] = fence

    progress_before = [_read_progress(handle["progress_file"]) for handle in survivor_handles]
    _wait_for_survivor_progress(
        survivor_handles,
        progress_before,
        increment=minimum_survivor_ops_per_phase,
        timeout=90.0,
        label=f"survivor traffic before crash wave {wave_index}",
    )

    crash_handles = _launch_crash_workers(
        backend=backend,
        sqlite_path=sqlite_path,
        schema=schema,
        run_id=run_id,
        budget_key=budget_key,
        seed=seed,
        repetition=repetition,
        indexed_probes=indexed_probes,
        temporary=temporary,
    )
    _start_crash_processes(
        crash_handles,
        effect_ids=effect_ids,
        fences=fences,
    )
    crash_started = time.perf_counter()
    for handle in crash_handles:
        handle["go_file"].touch()
    _finish_processes(crash_handles, expected_code=EXPECTED_KILL_EXIT_CODE, timeout=45.0)
    crash_elapsed_ms = (time.perf_counter() - crash_started) * 1000.0
    crash_snapshots: dict[int, dict[str, Any]] = {}
    recovery_inputs: list[tuple[int, dict[str, str], str | None]] = []
    for probe_index, probe, spec, effect_id, _fence in prepared:
        snapshot = _inspect_crash_boundary(
            storage,
            spec=spec,
            effect_id=effect_id,
            probe=probe,
        )
        crash_snapshots[probe_index] = snapshot
        recovery_inputs.append((probe_index, probe, effect_id))

    recovery_handles = _launch_recovery_workers(
        backend=backend,
        sqlite_path=sqlite_path,
        schema=schema,
        run_id=run_id,
        budget_key=budget_key,
        seed=seed,
        repetition=repetition,
        probes=recovery_inputs,
        recovery_hold_ms=recovery_hold_ms,
        temporary=temporary,
    )
    progress_at_recovery_ready = [
        _read_progress(handle["progress_file"]) for handle in survivor_handles
    ]
    progress_before_recovery_release = _wait_for_survivor_progress(
        survivor_handles,
        progress_at_recovery_ready,
        increment=minimum_survivor_ops_per_phase,
        timeout=90.0,
        label=f"survivor traffic before replacement wave {wave_index} release",
    )
    recovery_started = time.perf_counter()
    for handle in recovery_handles:
        handle["go_file"].touch()
    _wait_for_files(
        [handle["result_file"] for handle in recovery_handles],
        [handle["process"] for handle in recovery_handles],
        timeout=60.0,
        label=f"replacement workers to recover wave {wave_index}",
    )
    recovery_completed_at = time.perf_counter()
    progress_at_recovery_completed = [
        _read_progress(handle["progress_file"]) for handle in survivor_handles
    ]
    # Replacement workers wait at a release barrier after completing recovery.
    # This lets the parent prove that every survivor still commits work while
    # both replacement processes remain alive, then release them together.
    progress_during_replacement = _wait_for_survivor_progress(
        survivor_handles,
        progress_at_recovery_completed,
        increment=minimum_survivor_ops_per_phase,
        timeout=90.0,
        label=f"survivor commits while replacements remain active in wave {wave_index}",
    )
    for handle in recovery_handles:
        process = handle["process"]
        if process.poll() is not None:
            raise RuntimeError(
                f"Replacement process exited before survivor-overlap barrier in wave {wave_index}; "
                f"code={process.returncode}"
            )
    survivor_overlap_ms = (time.perf_counter() - recovery_completed_at) * 1000.0
    for handle in recovery_handles:
        handle["release_file"].touch()
    recovery_process_results = _finish_processes(
        recovery_handles,
        expected_code=0,
        timeout=60.0,
    )
    recovery_elapsed_ms = (recovery_completed_at - recovery_started) * 1000.0

    probe_results: list[dict[str, Any]] = []
    for handle, process_result in zip(recovery_handles, recovery_process_results, strict=True):
        probe_index = handle["probe_index"]
        probe = handle["probe"]
        if not handle["result_file"].exists():
            raise RuntimeError(
                f"Replacement worker did not write result for {probe['name']}; "
                f"stdout={process_result['stdout']!r}; stderr={process_result['stderr']!r}"
            )
        replacement_result = json.loads(handle["result_file"].read_text(encoding="utf-8"))
        final_state = _effect_state(storage, replacement_result["effect_id"])
        if final_state["state"] != "COMMITTED":
            raise AssertionError(
                f"Replacement result not committed for {probe['name']}: {final_state}"
            )
        if replacement_result.get("recovered_state") != "COMMITTED":
            raise AssertionError(
                f"Replacement worker reported incomplete recovery: {replacement_result}"
            )
        probe_results.append(
            {
                "probe_index": probe_index,
                "wave_index": wave_index,
                "probe": probe["name"],
                "stage": probe["stage"],
                "failpoint": probe["point"],
                "crash_exit_code": EXPECTED_KILL_EXIT_CODE,
                "hard_process_crash_confirmed": True,
                "crash_boundary_observation": crash_snapshots[probe_index],
                "replacement_exit_code": process_result["exit_code"],
                "replacement_result": replacement_result,
                "recovered_state": final_state["state"],
                "concurrent_replacement_wave_ms": round(recovery_elapsed_ms, 3),
                "survivor_progress_at_recovery_ready": progress_at_recovery_ready,
                "survivor_progress_before_recovery_release": progress_before_recovery_release,
                "survivor_progress_at_recovery_completed": progress_at_recovery_completed,
                "survivor_progress_during_replacement": [
                    after - before
                    for before, after in zip(
                        progress_at_recovery_completed,
                        progress_during_replacement,
                        strict=True,
                    )
                ],
                "survivor_overlap_window_ms": round(survivor_overlap_ms, 3),
            }
        )

    crash_codes = [handle["process"].returncode for handle in crash_handles]
    if crash_codes != [EXPECTED_KILL_EXIT_CODE] * len(crash_handles):
        raise AssertionError(
            f"Crash wave {wave_index} did not terminate all targets: {crash_codes}"
        )
    return probe_results, [f"wave-{wave_index}:crash_ms={crash_elapsed_ms:.3f}"]


def _run_backend_trial(
    storage: Storage,
    *,
    backend: str,
    sqlite_path: Path | None,
    schema: str | None,
    temporary: Path,
    seed: int,
    repetition: int,
    survivor_workers: int,
    minimum_survivor_ops_per_phase: int,
    recovery_hold_ms: int,
) -> dict[str, Any]:
    run_id = f"plugpull-resilience-v6-{seed}-{repetition}-{backend}"
    budget_key = f"resilience-v6-budget-{seed}-{repetition}-{backend}"
    storage.begin_run(run_id, f"storage-differential-resilience-v6:{seed}:{repetition}:{backend}")

    database_before = _database_size_bytes(storage, backend, sqlite_path)
    rss_before = _current_rss_bytes()
    cpu_before = time.process_time()
    started = time.perf_counter()
    survivor_handles: list[dict[str, Any]] = []
    stop_file: Path | None = None
    probe_results: list[dict[str, Any]] = []
    wave_observations: list[str] = []
    try:
        survivor_handles, stop_file = _launch_survivors(
            backend=backend,
            sqlite_path=sqlite_path,
            schema=schema,
            run_id=run_id,
            budget_key=budget_key,
            seed=seed,
            repetition=repetition,
            workers=survivor_workers,
            temporary=temporary,
        )
        for wave_index, probe_indices in enumerate(WAVES):
            results, observations = _run_wave(
                storage,
                backend=backend,
                sqlite_path=sqlite_path,
                schema=schema,
                run_id=run_id,
                budget_key=budget_key,
                seed=seed,
                repetition=repetition,
                wave_index=wave_index,
                probe_indices=probe_indices,
                survivor_handles=survivor_handles,
                minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
                recovery_hold_ms=recovery_hold_ms,
                temporary=temporary,
            )
            probe_results.extend(results)
            wave_observations.extend(observations)
    finally:
        if stop_file is not None:
            stop_file.touch()
        survivor_failures: list[str] = []
        for handle in survivor_handles:
            process: subprocess.Popen[str] = handle["process"]
            try:
                stdout, stderr = process.communicate(timeout=45.0)
            except subprocess.TimeoutExpired:
                process.kill()
                stdout, stderr = process.communicate()
                survivor_failures.append(
                    f"survivor process timed out: stdout={stdout!r}; stderr={stderr!r}"
                )
            if process.returncode != 0:
                survivor_failures.append(
                    f"survivor exited {process.returncode}: {_worker_failure(handle)}"
                )
            handle["stdout_handle"].close()
            handle["stderr_handle"].close()
        if survivor_failures:
            raise RuntimeError("; ".join(survivor_failures))

    survivor_summaries = [
        json.loads(handle["summary_file"].read_text(encoding="utf-8"))
        for handle in survivor_handles
    ]
    survivor_effects = sum(int(item["completed"]) for item in survivor_summaries)
    elapsed_seconds = time.perf_counter() - started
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
    hold_rows = _query_rows(
        storage,
        "SELECT status, COUNT(*) AS count FROM pp_budget_holds GROUP BY status",
    )
    hold_counts = {str(row["status"]): int(row["count"]) for row in hold_rows}
    expected_effects = len(CRASH_PROBES) + survivor_effects
    budget = {
        "row_count": int(budget_row["row_count"]),
        "hold_count": sum(hold_counts.values()),
        "hold_status_counts": hold_counts,
        "held": float(budget_row["held"]),
        "consumed": float(budget_row["consumed"]),
        "expected_budgeted_effects": expected_effects,
    }
    if counts["effects"] != expected_effects or committed != expected_effects:
        raise AssertionError(
            f"{backend} effects did not reconcile: effects={counts['effects']}, "
            f"committed={committed}, expected={expected_effects}"
        )
    if counts["attempts"] != expected_effects:
        raise AssertionError(
            f"{backend} attempts={counts['attempts']} did not match "
            f"{expected_effects} committed effects"
        )
    if (
        budget["row_count"] != 1
        or budget["hold_count"] != expected_effects
        or budget["held"] != 0.0
        or budget["consumed"] != float(expected_effects)
        or hold_counts != {"CONSUMED": expected_effects}
    ):
        raise AssertionError(f"{backend} budget ledger did not reconcile: {budget}")
    if len(probe_results) != len(CRASH_PROBES):
        raise AssertionError(f"{backend} recovered {len(probe_results)} of 6 crash probes")
    if any(item["recovered_state"] != "COMMITTED" for item in probe_results):
        raise AssertionError(f"{backend} has an unrecovered target effect")
    if any(
        min(item["survivor_progress_during_replacement"], default=0)
        < minimum_survivor_ops_per_phase
        for item in probe_results
    ):
        raise AssertionError(f"{backend} survivor traffic stalled during replacement recovery")
    if any(
        int(item["completed"]) < minimum_survivor_ops_per_phase * 6
        for item in survivor_summaries
    ):
        raise AssertionError(f"{backend} survivor worker did not span all fault waves")

    recovery_times_by_wave = {
        int(item["wave_index"]): float(item["concurrent_replacement_wave_ms"])
        for item in probe_results
    }
    recovery_wave_times = [recovery_times_by_wave[index] for index in range(len(WAVES))]
    database_after = _database_size_bytes(storage, backend, sqlite_path)
    rss_after = _current_rss_bytes()
    return {
        "backend": backend,
        "seed": seed,
        "repetition": repetition,
        "survivor_workers": survivor_workers,
        "minimum_survivor_ops_per_worker_per_phase": minimum_survivor_ops_per_phase,
        "concurrent_crash_waves": len(WAVES),
        "concurrent_crash_processes_per_wave": len(WAVES[0]),
        "hard_process_crashes": len(probe_results),
        "replacement_recovery_processes": len(probe_results),
        "probe_results": probe_results,
        "wave_observations": wave_observations,
        "survivor_workers_summary": survivor_summaries,
        "survivor_effects": survivor_effects,
        "survivor_effects_per_second": round(survivor_effects / elapsed_seconds, 3),
        "concurrent_replacement_wave_latency_ms": percentile_summary(recovery_wave_times),
        "duration_seconds": round(elapsed_seconds, 3),
        "resources": {
            "orchestrator_cpu_seconds": round(cpu_seconds, 6),
            "orchestrator_rss_before_bytes": rss_before,
            "orchestrator_rss_after_bytes": rss_after,
            "orchestrator_rss_delta_bytes": (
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
    survivor_workers: int,
    minimum_survivor_ops_per_phase: int,
    recovery_hold_ms: int,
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
            survivor_workers=survivor_workers,
            minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
            recovery_hold_ms=recovery_hold_ms,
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
    survivor_workers: int,
    minimum_survivor_ops_per_phase: int,
    recovery_hold_ms: int,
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
            survivor_workers=survivor_workers,
            minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
            recovery_hold_ms=recovery_hold_ms,
        )
    finally:
        try:
            storage.drop_schema()
        finally:
            storage.close()


def run_storage_resilience_v6(
    *,
    postgres_dsn: str,
    seed: int = 20261229,
    repetitions: int = 2,
    survivor_workers: int = 4,
    minimum_survivor_ops_per_phase: int = 1,
    recovery_hold_ms: int = 20,
) -> dict[str, Any]:
    """Run paired crash/replacement waves under independent survivor processes."""

    if not postgres_dsn or not postgres_dsn.strip():
        raise ValueError("A PostgreSQL DSN is required for cross-backend resilience validation")
    _validate_parameters(
        seed=seed,
        repetitions=repetitions,
        survivor_workers=survivor_workers,
        minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
        recovery_hold_ms=recovery_hold_ms,
    )

    trials: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="plugpull-storage-resilience-v6-") as temporary_name:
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
                        survivor_workers=survivor_workers,
                        minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
                        recovery_hold_ms=recovery_hold_ms,
                    )
                else:
                    schema = f"plugpull_resv6_{uuid4().hex[:16]}"
                    trial = _run_postgres_trial(
                        postgres_dsn,
                        schema=schema,
                        temporary=temporary,
                        seed=current_seed,
                        repetition=repetition,
                        survivor_workers=survivor_workers,
                        minimum_survivor_ops_per_phase=minimum_survivor_ops_per_phase,
                        recovery_hold_ms=recovery_hold_ms,
                    )
                pair[backend] = trial
                trials.append(trial)

            sqlite_probes = [item["probe"] for item in pair["sqlite"]["probe_results"]]
            postgres_probes = [item["probe"] for item in pair["postgres"]["probe_results"]]
            expected_names = [item["name"] for item in CRASH_PROBES]
            observations_match = [
                item["crash_boundary_observation"].get("state")
                for item in pair["sqlite"]["probe_results"]
            ] == [
                item["crash_boundary_observation"].get("state")
                for item in pair["postgres"]["probe_results"]
            ]
            passed = (
                pair["sqlite"]["passed"]
                and pair["postgres"]["passed"]
                and sqlite_probes == postgres_probes == expected_names
                and observations_match
                and pair["sqlite"]["counts"]["integrity_ok"]
                and pair["postgres"]["counts"]["integrity_ok"]
                and pair["sqlite"]["budget"]["held"] == pair["postgres"]["budget"]["held"] == 0.0
            )
            comparisons.append(
                {
                    "seed": current_seed,
                    "status": "PASS" if passed else "FAIL",
                    "crash_probe_names_match": sqlite_probes == postgres_probes,
                    "crash_boundary_state_sequences_match": observations_match,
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
                    "survivor_counts_are_descriptive_not_parity_gated": True,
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
        "survivor_workers": survivor_workers,
        "minimum_survivor_ops_per_worker_per_phase": minimum_survivor_ops_per_phase,
        "recovery_hold_ms": recovery_hold_ms,
        "crash_probes_per_backend_trial": len(CRASH_PROBES),
        "crash_waves_per_backend_trial": len(WAVES),
        "crash_workers_per_wave": len(WAVES[0]),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "sqlite_version": sqlite3.sqlite_version,
        },
        "methodology": {
            "crash_action": "KILL via os._exit(137) in separate child processes",
            "crash_boundaries": [item["point"] for item in CRASH_PROBES],
            "crash_execution": (
                "two independent crash workers are released concurrently in each wave"
            ),
            "survivor_traffic": (
                "independent long-lived OS processes keep executing budgeted effect lifecycles "
                "through three paired crash waves; each wave contains two simultaneous "
                "hard-killed transaction workers and two concurrent replacement workers",
            ),
            "replacement": (
                "fresh independent worker processes recover both interrupted effects "
                "concurrently in each wave, then wait at a parent-controlled release barrier "
                "while survivor processes prove continued commit progress"
            ),
            "progress_gate": (
                "each survivor must commit a configured minimum before every crash wave "
                "and again after both replacement workers have completed recovery but before "
                "those processes are released"
            ),
            "storage_isolation": "fresh SQLite database and isolated PostgreSQL schema per trial",
            "survivor_counts_are_parity_gated": False,
            "resource_scope": (
                "orchestrator process CPU/RSS and database storage growth; child-process "
                "CPU/RSS and PostgreSQL server resource use are not aggregated"
            ),
            "not_tested": [
                "PostgreSQL server process crash or restart",
                "machine power loss",
                "multi-host network partition",
                "provider-side effects outside the storage abstraction",
            ],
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
            "V6 validates concurrent hard termination of storage worker processes, "
            "independent replacement-process recovery, and continued survivor-process "
            "progress across repeated fault waves. It does not simulate a database-server "
            "crash, machine power loss, or a distributed multi-host network failure."
        ),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Compare SQLite/PostgreSQL recovery during concurrent process-crash waves "
            "with long-lived survivor and replacement worker processes."
        )
    )
    parser.add_argument("--postgres-dsn", default=os.environ.get("PLUGPULL_TEST_POSTGRES_DSN"))
    parser.add_argument("--seed", type=int, default=20261229)
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--survivor-workers", type=int, default=4)
    parser.add_argument("--minimum-survivor-ops-per-phase", type=int, default=2)
    parser.add_argument("--recovery-hold-ms", type=int, default=20)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/storage-resilience-v6/report.json"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.postgres_dsn:
        raise SystemExit(
            "PostgreSQL DSN required. Set PLUGPULL_TEST_POSTGRES_DSN or pass --postgres-dsn."
        )
    try:
        report = run_storage_resilience_v6(
            postgres_dsn=args.postgres_dsn,
            seed=args.seed,
            repetitions=args.repetitions,
            survivor_workers=args.survivor_workers,
            minimum_survivor_ops_per_phase=args.minimum_survivor_ops_per_phase,
            recovery_hold_ms=args.recovery_hold_ms,
        )
    except (ValueError, RuntimeError, AssertionError, TimeoutError, OSError) as exc:
        raise SystemExit(f"Storage resilience V6 failed: {exc}") from exc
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
            f"{trial['backend']}: {trial['hard_process_crashes']} hard crashes; "
            f"{trial['replacement_recovery_processes']} replacement processes; "
            f"{trial['survivor_effects']} survivor effects; "
            f"replacement-wave p95={trial['concurrent_replacement_wave_latency_ms']['p95']} ms"
        )
    print(f"Report: {args.output.resolve()}")
    return 0 if comparison["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
