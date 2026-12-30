"""Seeded multi-crash schedule exploration with shrinking and exact replay.

Each schedule runs one two-step business workflow with two independent process
crashes: first after the refund commits, then after the receipt commits. A
surviving worker must observe the recovered durable state without issuing a
third provider request. Schedule parameters vary worker count, provider delay,
and competitor release order. Failed schedules can be minimized and replayed.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import platform
import random
import sqlite3
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, Literal

from plugpull.harness.concurrent_crash_recovery import (
    ConcurrentCrashRecoveryBenchmarkConfig,
    _admin_headers,
    _configure_oracle,
    _effect_observation,
    _logical_id,
    _oracle_truth,
    _reconcile_crashed_effect,
    _request_json,
    _restore_oracle_config,
    _truth_counts,
)
from plugpull.storage.sqlite import SQLiteStorage


@dataclass(frozen=True, slots=True)
class MultiCrashSchedule:
    """Fully materialized deterministic schedule for one workflow trial."""

    schedule_id: str
    seed: int
    trial_index: int
    worker_count: int
    lease_ttl_seconds: float
    refund_provider_delay_seconds: float
    receipt_provider_delay_seconds: float
    competitor_release_mode: Literal["burst", "staggered"]
    competitor_release_interval_ms: int

    def __post_init__(self) -> None:
        if not isinstance(self.schedule_id, str) or not self.schedule_id.strip():
            raise ValueError("schedule_id must be a non-empty string")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("schedule seed must be an integer")
        if (
            isinstance(self.trial_index, bool)
            or not isinstance(self.trial_index, int)
            or self.trial_index < 0
        ):
            raise ValueError("trial_index must be a non-negative integer")
        if (
            isinstance(self.worker_count, bool)
            or not isinstance(self.worker_count, int)
            or not 3 <= self.worker_count <= 64
        ):
            raise ValueError("worker_count must be between 3 and 64 for two crashes and a survivor")
        timings = (
            self.lease_ttl_seconds,
            self.refund_provider_delay_seconds,
            self.receipt_provider_delay_seconds,
        )
        if any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value <= 0
            for value in timings
        ):
            raise ValueError("schedule timings must be finite and positive")
        max_delay = max(
            self.refund_provider_delay_seconds,
            self.receipt_provider_delay_seconds,
        )
        if self.lease_ttl_seconds <= max_delay + 0.2:
            raise ValueError("lease TTL must exceed both provider delays by at least 0.2 seconds")
        if self.competitor_release_mode not in {"burst", "staggered"}:
            raise ValueError("competitor_release_mode must be burst or staggered")
        if (
            isinstance(self.competitor_release_interval_ms, bool)
            or not isinstance(self.competitor_release_interval_ms, int)
            or self.competitor_release_interval_ms < 0
        ):
            raise ValueError("competitor_release_interval_ms must be non-negative")
        if self.competitor_release_mode == "burst" and self.competitor_release_interval_ms != 0:
            raise ValueError("burst schedules must use a zero competitor release interval")

    def to_dict(self) -> dict[str, Any]:
        return {"schema_version": 1, **asdict(self)}

    @classmethod
    def from_mapping(cls, value: dict[str, Any]) -> MultiCrashSchedule:
        expected = {
            "schema_version",
            "schedule_id",
            "seed",
            "trial_index",
            "worker_count",
            "lease_ttl_seconds",
            "refund_provider_delay_seconds",
            "receipt_provider_delay_seconds",
            "competitor_release_mode",
            "competitor_release_interval_ms",
        }
        if set(value) != expected:
            missing = sorted(expected - set(value))
            extra = sorted(set(value) - expected)
            raise ValueError(f"invalid schedule fields; missing={missing}, extra={extra}")
        schema_version = value["schema_version"]
        if isinstance(schema_version, bool) or schema_version != 1:
            raise ValueError(f"unsupported schedule schema version: {schema_version!r}")
        schedule_id = value["schedule_id"]
        if not isinstance(schedule_id, str):
            raise ValueError("schedule_id must be a string")
        for field_name in (
            "seed",
            "trial_index",
            "worker_count",
            "competitor_release_interval_ms",
        ):
            field_value = value[field_name]
            if isinstance(field_value, bool) or not isinstance(field_value, int):
                raise ValueError(f"{field_name} must be an integer")
        for field_name in (
            "lease_ttl_seconds",
            "refund_provider_delay_seconds",
            "receipt_provider_delay_seconds",
        ):
            field_value = value[field_name]
            if isinstance(field_value, bool) or not isinstance(field_value, (int, float)):
                raise ValueError(f"{field_name} must be numeric")
        return cls(
            schedule_id=schedule_id,
            seed=value["seed"],
            trial_index=value["trial_index"],
            worker_count=value["worker_count"],
            lease_ttl_seconds=float(value["lease_ttl_seconds"]),
            refund_provider_delay_seconds=float(value["refund_provider_delay_seconds"]),
            receipt_provider_delay_seconds=float(value["receipt_provider_delay_seconds"]),
            competitor_release_mode=value["competitor_release_mode"],
            competitor_release_interval_ms=value["competitor_release_interval_ms"],
        )

    @classmethod
    def from_file(cls, path: str | Path) -> MultiCrashSchedule:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"cannot read schedule file {path!s}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("schedule file must contain a JSON object")
        return cls.from_mapping(payload)

    def write(self, path: str | Path) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        content = json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"
        target.write_text(content, encoding="utf-8")
        return target


@dataclass(frozen=True, slots=True)
class MultiCrashExplorationConfig:
    """Controls a seeded run or a one-schedule replay."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    seed: int = 20261240
    trials: int = 6
    concurrency_levels: tuple[int, ...] = (3, 5, 9)
    process_timeout_seconds: float = 120.0
    http_timeout_seconds: float = 10.0
    step_timeout_seconds: float = 45.0
    shrink_failures: bool = True
    replay_schedule_path: Path | None = None
    results_log_path: Path | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http://"):
            raise ValueError("oracle_url must be an http:// URL")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if isinstance(self.trials, bool) or not isinstance(self.trials, int) or self.trials < 1:
            raise ValueError("trials must be a positive integer")
        if not self.concurrency_levels:
            raise ValueError("concurrency_levels must not be empty")
        if len(set(self.concurrency_levels)) != len(self.concurrency_levels):
            raise ValueError("concurrency_levels must not contain duplicates")
        if any(
            isinstance(level, bool) or not isinstance(level, int) or not 3 <= level <= 64
            for level in self.concurrency_levels
        ):
            raise ValueError("exploration worker counts must be integers between 3 and 64")
        if any(
            not math.isfinite(value) or value <= 0
            for value in (
                self.process_timeout_seconds,
                self.http_timeout_seconds,
                self.step_timeout_seconds,
            )
        ):
            raise ValueError("exploration timeout values must be finite and positive")
        if self.process_timeout_seconds <= 2 * self.step_timeout_seconds:
            raise ValueError("process timeout must exceed twice the step timeout")
        if self.replay_schedule_path is not None and self.trials != 1:
            raise ValueError("replay mode runs exactly one schedule; set trials=1")


@dataclass(frozen=True, slots=True)
class _WorkerOrchestrationPaths:
    winner_gate: Path
    recovery_winner_gate: Path
    marker_dir: Path
    ready_dir: Path


class MultiCrashExplorationError(RuntimeError):
    """Raised when a multi-crash trial cannot be orchestrated safely."""


def generate_schedules(
    *,
    seed: int,
    trials: int,
    concurrency_levels: tuple[int, ...],
) -> tuple[MultiCrashSchedule, ...]:
    """Generate a repeatable schedule set with every requested worker level represented."""

    rng = random.Random(seed)
    levels = list(concurrency_levels)
    rng.shuffle(levels)
    delay_choices = (0.20, 0.24, 0.30, 0.36)
    lease_margin_choices = (0.55, 0.70, 0.90)
    schedules: list[MultiCrashSchedule] = []
    for index in range(trials):
        worker_count = levels[index % len(levels)]
        refund_delay = rng.choice(delay_choices)
        receipt_delay = rng.choice(delay_choices)
        lease_ttl = max(refund_delay, receipt_delay) + rng.choice(lease_margin_choices)
        release_mode: Literal["burst", "staggered"] = rng.choice(("burst", "staggered"))
        interval = 0 if release_mode == "burst" else rng.choice((5, 10, 15, 25))
        schedules.append(
            MultiCrashSchedule(
                schedule_id=f"seed-{seed}-trial-{index:03d}",
                seed=seed,
                trial_index=index,
                worker_count=worker_count,
                lease_ttl_seconds=round(lease_ttl, 3),
                refund_provider_delay_seconds=refund_delay,
                receipt_provider_delay_seconds=receipt_delay,
                competitor_release_mode=release_mode,
                competitor_release_interval_ms=interval,
            )
        )
    return tuple(schedules)


def shrink_candidates(schedule: MultiCrashSchedule) -> tuple[MultiCrashSchedule, ...]:
    """Return deterministic, strictly simpler schedule candidates for delta reduction."""

    candidates: list[MultiCrashSchedule] = []
    if schedule.worker_count > 3:
        candidates.append(replace(schedule, worker_count=3))
    if schedule.competitor_release_mode == "staggered":
        candidates.append(
            replace(schedule, competitor_release_mode="burst", competitor_release_interval_ms=0)
        )
    if schedule.refund_provider_delay_seconds > 0.20:
        candidates.append(replace(schedule, refund_provider_delay_seconds=0.20))
    if schedule.receipt_provider_delay_seconds > 0.20:
        candidates.append(replace(schedule, receipt_provider_delay_seconds=0.20))
    min_delay = max(
        0.20,
        schedule.refund_provider_delay_seconds,
        schedule.receipt_provider_delay_seconds,
    )
    minimum_lease = round(min_delay + 0.50, 3)
    if schedule.lease_ttl_seconds > minimum_lease:
        candidates.append(replace(schedule, lease_ttl_seconds=minimum_lease))
    return tuple(candidates)


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _reset_oracle(config: ConcurrentCrashRecoveryBenchmarkConfig) -> None:
    status, body = _request_json(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/reset",
        payload={"preserve_config": True},
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or body.get("status") != "reset":
        raise MultiCrashExplorationError(f"Could not reset Oracle state before trial: {body!r}")


def _wait_for_path(
    path: Path,
    *,
    timeout: float,
    description: str,
    processes: list[tuple[int, subprocess.Popen[str]]],
    allowed_exited: tuple[int, ...] = (),
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        exited = [
            (index, process.returncode)
            for index, process in processes
            if process.poll() is not None and index not in allowed_exited
        ]
        if exited:
            raise MultiCrashExplorationError(
                f"Workers exited before {description}: {exited}; expected marker {path}"
            )
        time.sleep(0.01)
    raise MultiCrashExplorationError(f"Timed out waiting for {description}: {path}")


def _parse_output(stdout: str) -> dict[str, Any] | None:
    for line in reversed(stdout.splitlines()):
        try:
            decoded = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(decoded, dict):
            return decoded
    return None


def _stop_processes(processes: list[tuple[int, subprocess.Popen[str]]]) -> None:
    for _, process in processes:
        if process.poll() is None:
            process.kill()
    for _, process in processes:
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.communicate(timeout=5)


def _start_workers(
    *,
    config: MultiCrashExplorationConfig,
    schedule: MultiCrashSchedule,
    run_id: str,
    order_id: str,
    runtime_db: Path,
    run_dir: Path,
) -> tuple[list[tuple[int, subprocess.Popen[str]]], _WorkerOrchestrationPaths]:
    repository_root = Path(__file__).resolve().parents[3]
    source_dir = repository_root / "src"
    old_path = os.environ.get("PYTHONPATH")
    python_path = str(source_dir) if not old_path else str(source_dir) + os.pathsep + old_path
    gates = {
        "winner": run_dir / "release-winner",
        "recovery_winner": run_dir / "release-recovery-winner",
        "competitors": run_dir / "release-competitors",
    }
    marker_dir = run_dir / "markers"
    ready_dir = run_dir / "ready"
    marker_dir.mkdir(parents=True, exist_ok=True)
    ready_dir.mkdir(parents=True, exist_ok=True)
    processes: list[tuple[int, subprocess.Popen[str]]] = []

    for worker_index in range(schedule.worker_count):
        if worker_index == 0:
            role = "winner"
            crash_step = "refund"
            provider_delay = schedule.refund_provider_delay_seconds
            gate = gates["winner"]
        elif worker_index == 1:
            role = "recovery_winner"
            crash_step = "receipt"
            provider_delay = schedule.receipt_provider_delay_seconds
            gate = gates["recovery_winner"]
        else:
            role = "competitor"
            crash_step = "receipt"
            provider_delay = 0.0
            gate = run_dir / f"release-competitor-{worker_index:03d}"

        ready_file = ready_dir / f"worker-{worker_index:03d}.ready"
        provider_started = marker_dir / f"worker-{worker_index:03d}-provider-started.json"
        crash_observed = marker_dir / f"worker-{worker_index:03d}-crash-observed.json"
        progress_file = marker_dir / f"worker-{worker_index:03d}-progress.json"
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
            "42.0",
            "--worker-id",
            f"multi-crash-{schedule.schedule_id}-{worker_index:03d}",
            "--role",
            role,
            "--crash-step",
            crash_step,
            "--ready-file",
            str(ready_file.resolve()),
            "--winner-release-file",
            str(gates["winner"].resolve()),
            "--recovery-winner-release-file",
            str(gates["recovery_winner"].resolve()),
            "--competitors-release-file",
            str(gate.resolve()),
            "--provider-started-file",
            str(provider_started.resolve()),
            "--crash-observed-file",
            str(crash_observed.resolve()),
            "--progress-file",
            str(progress_file.resolve()),
            "--provider-start-delay",
            str(provider_delay),
            "--lease-ttl",
            str(schedule.lease_ttl_seconds),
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
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        processes.append((worker_index, process))

    return processes, _WorkerOrchestrationPaths(
        winner_gate=gates["winner"],
        recovery_winner_gate=gates["recovery_winner"],
        marker_dir=marker_dir,
        ready_dir=ready_dir,
    )


def _collect_process(
    index: int,
    process: subprocess.Popen[str],
    *,
    timeout: float,
) -> dict[str, Any]:
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        process.kill()
        stdout, stderr = process.communicate(timeout=5)
        raise MultiCrashExplorationError(
            f"Worker {index} exceeded timeout; stdout={stdout[-1000:]!r}, stderr={stderr[-1000:]!r}"
        ) from exc
    return {
        "worker_index": index,
        "return_code": process.returncode,
        "output": _parse_output(stdout),
        "stdout": stdout[-2_000:],
        "stderr": stderr[-2_000:],
    }


def _run_schedule_once(
    config: MultiCrashExplorationConfig,
    schedule: MultiCrashSchedule,
    *,
    attempt_dir: Path,
) -> dict[str, Any]:
    _reset_oracle(
        ConcurrentCrashRecoveryBenchmarkConfig(
            oracle_url=config.oracle_url,
            work_dir=attempt_dir,
            concurrency_levels=(schedule.worker_count,),
            seed=schedule.seed,
            lease_ttl_seconds=schedule.lease_ttl_seconds,
            provider_start_delay_seconds=max(
                schedule.refund_provider_delay_seconds,
                schedule.receipt_provider_delay_seconds,
            ),
            process_timeout_seconds=config.process_timeout_seconds,
            http_timeout_seconds=config.http_timeout_seconds,
            step_timeout_seconds=config.step_timeout_seconds,
            crash_step="refund",
        )
    )

    run_id = f"plugpull-multi-crash-exploration-v1:{schedule.schedule_id}"
    order_id = f"order-{schedule.schedule_id}"
    runtime_db = attempt_dir / "runtime.sqlite3"
    runtime_db.parent.mkdir(parents=True, exist_ok=True)
    storage = SQLiteStorage(runtime_db, settle_window_seconds=0.0)
    storage.initialize()
    storage.close()

    crash_config = ConcurrentCrashRecoveryBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=attempt_dir,
        concurrency_levels=(schedule.worker_count,),
        seed=schedule.seed,
        lease_ttl_seconds=schedule.lease_ttl_seconds,
        provider_start_delay_seconds=max(
            schedule.refund_provider_delay_seconds,
            schedule.receipt_provider_delay_seconds,
        ),
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        step_timeout_seconds=config.step_timeout_seconds,
        crash_step="refund",
    )
    processes, paths = _start_workers(
        config=config,
        schedule=schedule,
        run_id=run_id,
        order_id=order_id,
        runtime_db=runtime_db,
        run_dir=attempt_dir,
    )
    marker_dir = paths.marker_dir
    ready_dir = paths.ready_dir
    process_by_index = {index: process for index, process in processes}
    timeout = config.process_timeout_seconds

    try:
        ready_deadline = time.monotonic() + timeout
        while len(list(ready_dir.glob("*.ready"))) < schedule.worker_count:
            exited = [
                (index, process.returncode)
                for index, process in processes
                if process.poll() is not None
            ]
            if exited:
                raise MultiCrashExplorationError(
                    f"workers exited before readiness completed: {exited}"
                )
            if time.monotonic() >= ready_deadline:
                raise MultiCrashExplorationError(
                    f"only {len(list(ready_dir.glob('*.ready')))} of "
                    f"{schedule.worker_count} workers became ready"
                )
            time.sleep(0.01)

        # Crash 1: designated winner commits refund, then exits before ledger completion.
        paths.winner_gate.write_text("go\n", encoding="utf-8")
        stage1_started = marker_dir / "worker-000-provider-started.json"
        stage1_crash = marker_dir / "worker-000-crash-observed.json"
        _wait_for_path(
            stage1_started,
            timeout=timeout,
            description="first worker to acquire the refund lease",
            processes=processes,
        )
        _wait_for_path(
            stage1_crash,
            timeout=timeout,
            description="Oracle-confirmed refund commit and first worker crash",
            processes=processes,
        )
        first_crash = _collect_process(0, process_by_index[0], timeout=timeout)
        first_marker = json.loads(stage1_crash.read_text(encoding="utf-8"))
        if first_crash["return_code"] != 86:
            raise MultiCrashExplorationError(
                f"first worker did not exit at refund commit boundary: {first_crash!r}"
            )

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
        refund_pre_reconcile = _oracle_truth(crash_config, refund_logical_id)
        refund_pre_counts = _truth_counts(refund_pre_reconcile)
        receipt_before_stage2 = _oracle_truth(crash_config, receipt_logical_id)
        receipt_before_counts = _truth_counts(receipt_before_stage2)
        if refund_pre_counts != {"provider_requests": 1, "effect_instances": 1}:
            raise MultiCrashExplorationError(
                "refund was not committed exactly once before first reconciliation: "
                f"{refund_pre_counts}"
            )
        if receipt_before_counts != {"provider_requests": 0, "effect_instances": 0}:
            raise MultiCrashExplorationError(
                f"receipt unexpectedly committed before the second crash: {receipt_before_counts}"
            )

        first_reconciliation = _reconcile_crashed_effect(
            replace(crash_config, crash_step="refund"),
            runtime_db=runtime_db,
            run_id=run_id,
            logical_id=refund_logical_id,
        )

        # Crash 2: a different worker replays the already-committed refund, then
        # commits the receipt and dies before persisting its local completion.
        paths.recovery_winner_gate.write_text("go\n", encoding="utf-8")
        stage2_started = marker_dir / "worker-001-provider-started.json"
        stage2_crash = marker_dir / "worker-001-crash-observed.json"
        stage2_progress = marker_dir / "worker-001-progress.json"
        _wait_for_path(
            stage2_started,
            timeout=timeout,
            description="second worker to pass the committed refund and claim the receipt",
            processes=processes,
            allowed_exited=(0,),
        )
        if not stage2_progress.exists():
            raise MultiCrashExplorationError("second worker did not persist predecessor progress")
        progress = json.loads(stage2_progress.read_text(encoding="utf-8"))
        if (
            progress.get("completed_step") != "refund"
            or progress.get("refund_state") != "COMMITTED"
            or progress.get("refund_executed_by_this_worker") is not False
        ):
            raise MultiCrashExplorationError(
                f"second worker did not resume from the committed refund: {progress!r}"
            )
        _wait_for_path(
            stage2_crash,
            timeout=timeout,
            description="Oracle-confirmed receipt commit and second worker crash",
            processes=processes,
            allowed_exited=(0,),
        )
        second_crash = _collect_process(1, process_by_index[1], timeout=timeout)
        second_marker = json.loads(stage2_crash.read_text(encoding="utf-8"))
        if second_crash["return_code"] != 86:
            raise MultiCrashExplorationError(
                f"second worker did not exit at receipt commit boundary: {second_crash!r}"
            )

        receipt_pre_reconcile = _oracle_truth(crash_config, receipt_logical_id)
        receipt_pre_counts = _truth_counts(receipt_pre_reconcile)
        refund_after_second_crash = _oracle_truth(crash_config, refund_logical_id)
        refund_after_second_counts = _truth_counts(refund_after_second_crash)
        if receipt_pre_counts != {"provider_requests": 1, "effect_instances": 1}:
            raise MultiCrashExplorationError(
                "receipt was not committed exactly once before second reconciliation: "
                f"{receipt_pre_counts}"
            )
        if refund_after_second_counts != {"provider_requests": 1, "effect_instances": 1}:
            raise MultiCrashExplorationError(
                f"prior refund was replayed during second crash: {refund_after_second_counts}"
            )

        second_reconciliation = _reconcile_crashed_effect(
            replace(crash_config, crash_step="receipt"),
            runtime_db=runtime_db,
            run_id=run_id,
            logical_id=receipt_logical_id,
        )

        # Finally release the remaining workers. Burst and staggered release are
        # two deterministic schedule families for race ordering around terminal state.
        competitor_gates = [
            attempt_dir / f"release-competitor-{index:03d}"
            for index in range(2, schedule.worker_count)
        ]
        if schedule.competitor_release_mode == "burst":
            for gate in competitor_gates:
                gate.write_text("go\n", encoding="utf-8")
        else:
            for gate in competitor_gates:
                gate.write_text("go\n", encoding="utf-8")
                if schedule.competitor_release_interval_ms:
                    time.sleep(schedule.competitor_release_interval_ms / 1_000)

        competitor_results = [
            _collect_process(index, process_by_index[index], timeout=timeout)
            for index in range(2, schedule.worker_count)
        ]
        refund = _effect_observation(
            crash_config,
            run_id=run_id,
            scope_path="workflow/payments",
            tool_name="payments.refund",
            effect_key=f"order:{order_id}:refund",
            step="refund",
        )
        receipt = _effect_observation(
            crash_config,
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
            ledger_attempt_count = int(
                connection.execute(
                    "SELECT COUNT(*) FROM pp_attempts a "
                    "JOIN pp_effects e ON e.effect_id = a.effect_id WHERE e.run_id = ?",
                    (run_id,),
                ).fetchone()[0]
            )

        completed_competitors = sum(
            item["return_code"] == 0
            and isinstance(item.get("output"), dict)
            and item["output"].get("status") == "completed"
            and len(item["output"].get("steps", [])) == 2
            for item in competitor_results
        )
        first_crash_matches = refund["request_worker_ids"] == [first_marker.get("worker_id")]
        second_crash_matches = receipt["request_worker_ids"] == [second_marker.get("worker_id")]
        passed = all(
            (
                first_crash["return_code"] == 86,
                second_crash["return_code"] == 86,
                first_marker.get("effect_committed") is True,
                second_marker.get("effect_committed") is True,
                first_marker.get("logical_id") == refund_logical_id,
                second_marker.get("logical_id") == receipt_logical_id,
                first_crash_matches,
                second_crash_matches,
                first_reconciliation.get("state") == "COMMITTED",
                first_reconciliation.get("oracle_lookup_status") == "FOUND",
                first_reconciliation.get("expired_leases") == 1,
                second_reconciliation.get("state") == "COMMITTED",
                second_reconciliation.get("oracle_lookup_status") == "FOUND",
                second_reconciliation.get("expired_leases") == 1,
                completed_competitors == schedule.worker_count - 2,
                refund["passed"],
                receipt["passed"],
                ledger_effect_count == 2,
                ledger_states == {"COMMITTED": 2},
                ledger_attempt_count == 2,
                refund_after_second_counts == {"provider_requests": 1, "effect_instances": 1},
            )
        )
        failures: list[str] = []
        checks = {
            "both_workers_crashed_at_the_requested_boundary": (
                first_crash["return_code"] == 86 and second_crash["return_code"] == 86
            ),
            "refund_committed_once_before_receipt_crash": (
                refund_after_second_counts == {"provider_requests": 1, "effect_instances": 1}
            ),
            "receipt_committed_once_before_reconciliation": (
                receipt_pre_counts == {"provider_requests": 1, "effect_instances": 1}
            ),
            "refund_reconciled_from_oracle": (
                first_reconciliation.get("state") == "COMMITTED"
                and first_reconciliation.get("oracle_lookup_status") == "FOUND"
            ),
            "receipt_reconciled_from_oracle": (
                second_reconciliation.get("state") == "COMMITTED"
                and second_reconciliation.get("oracle_lookup_status") == "FOUND"
            ),
            "crash_workers_match_provider_requests": first_crash_matches and second_crash_matches,
            "all_survivors_completed": completed_competitors == schedule.worker_count - 2,
            "ledger_has_exactly_two_committed_effects": (
                ledger_effect_count == 2 and ledger_states == {"COMMITTED": 2}
            ),
            "no_extra_provider_requests": (
                refund["provider_requests"] == 1 and receipt["provider_requests"] == 1
            ),
        }
        failures.extend(name for name, check_passed in checks.items() if not check_passed)
        return {
            "schedule": schedule.to_dict(),
            "passed": passed,
            "failure_signature": "|".join(failures) if failures else None,
            "worker_count": schedule.worker_count,
            "total_crash_events": 2,
            "crashed_workers": [first_crash, second_crash],
            "crash_markers": [first_marker, second_marker],
            "first_reconciliation": first_reconciliation,
            "second_reconciliation": second_reconciliation,
            "pre_receipt_crash_refund_truth": refund_after_second_counts,
            "pre_receipt_reconciliation_truth": receipt_pre_counts,
            "completed_competitors": completed_competitors,
            "expected_competitors": schedule.worker_count - 2,
            "competitor_results": competitor_results,
            "logical_effects": [refund, receipt],
            "provider_request_count": refund["provider_requests"] + receipt["provider_requests"],
            "provider_effect_instance_count": (
                refund["provider_effect_instances"] + receipt["provider_effect_instances"]
            ),
            "ledger_effect_count": ledger_effect_count,
            "ledger_states": ledger_states,
            "ledger_attempt_count": ledger_attempt_count,
            "first_crash_matches_provider_request": first_crash_matches,
            "second_crash_matches_provider_request": second_crash_matches,
            "recovery_winner_predecessor_progress": progress,
            "release_mode": schedule.competitor_release_mode,
            "checks": checks,
        }
    except BaseException:
        _stop_processes(processes)
        raise


def _run_schedule_captured(
    config: MultiCrashExplorationConfig,
    schedule: MultiCrashSchedule,
    *,
    attempt_dir: Path,
) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        result = _run_schedule_once(config, schedule, attempt_dir=attempt_dir)
    except Exception as exc:
        observed_crashes = len(list(attempt_dir.rglob("*-crash-observed.json")))
        error_summary = str(exc).split(":", maxsplit=1)[0]
        result = {
            "schedule": schedule.to_dict(),
            "passed": False,
            "failure_signature": f"exception:{type(exc).__name__}:{error_summary}",
            "error": str(exc),
            "total_crash_events": observed_crashes,
        }
    result["duration_ms"] = round((time.perf_counter() - started) * 1_000, 3)
    result["attempt_dir"] = str(attempt_dir)
    return result


def _minimize_failure(
    config: MultiCrashExplorationConfig,
    schedule: MultiCrashSchedule,
    *,
    initial_signature: str,
    output_dir: Path,
    max_attempts: int = 5,
) -> tuple[MultiCrashSchedule, list[dict[str, Any]]]:
    """Greedily reduce worker/timing complexity while preserving the failure signature."""

    current = schedule
    attempts: list[dict[str, Any]] = []
    rejected: set[str] = set()
    while len(attempts) < max_attempts:
        next_candidate: MultiCrashSchedule | None = None
        for candidate in shrink_candidates(current):
            candidate_key = json.dumps(candidate.to_dict(), sort_keys=True)
            if candidate_key not in rejected:
                next_candidate = candidate
                break
        if next_candidate is None:
            break

        candidate_result = _run_schedule_captured(
            config,
            next_candidate,
            attempt_dir=output_dir / f"shrink-{len(attempts):02d}-{uuid.uuid4().hex[:8]}",
        )
        accepted = (
            not candidate_result.get("passed")
            and candidate_result.get("failure_signature") == initial_signature
        )
        attempts.append(
            {
                "candidate": next_candidate.to_dict(),
                "accepted": accepted,
                "failure_signature": candidate_result.get("failure_signature"),
                "error": candidate_result.get("error"),
                "attempt_dir": candidate_result.get("attempt_dir"),
            }
        )
        if accepted:
            current = next_candidate
        else:
            rejected.add(json.dumps(next_candidate.to_dict(), sort_keys=True))
    return current, attempts


def _append_results_log(path: Path, entry: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(entry, sort_keys=True, separators=(",", ":")) + "\n")


def run_multi_crash_exploration(
    config: MultiCrashExplorationConfig,
) -> dict[str, Any]:
    """Explore seeded two-crash schedules, minimize reproducible failures, and emit replay files."""

    execution_id = uuid.uuid4().hex
    started_at = time.time()
    started = time.perf_counter()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    output_dir = config.work_dir / f"multi-crash-exploration-{execution_id}"
    output_dir.mkdir(parents=True, exist_ok=False)
    schedules_dir = output_dir / "schedules"
    schedules_dir.mkdir(parents=True, exist_ok=True)

    replay_schedule_path = config.replay_schedule_path
    replay_mode = replay_schedule_path is not None

    if replay_schedule_path is not None:
        schedules: tuple[MultiCrashSchedule, ...] = (
            MultiCrashSchedule.from_file(replay_schedule_path),
        )
    else:
        schedules = generate_schedules(
            seed=config.seed,
            trials=config.trials,
            concurrency_levels=config.concurrency_levels,
        )
    for schedule in schedules:
        schedule.write(schedules_dir / f"{schedule.schedule_id}.json")

    base_crash_config = ConcurrentCrashRecoveryBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=output_dir,
        concurrency_levels=(3,),
        seed=config.seed,
        lease_ttl_seconds=1.0,
        provider_start_delay_seconds=0.2,
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        step_timeout_seconds=config.step_timeout_seconds,
        crash_step="refund",
    )
    previous_oracle_config = _configure_oracle(base_crash_config)
    trial_results: list[dict[str, Any]] = []
    restore_error: str | None = None
    try:
        for index, schedule in enumerate(schedules):
            result = _run_schedule_captured(
                config,
                schedule,
                attempt_dir=output_dir / f"trial-{index:03d}",
            )
            if (
                not result.get("passed")
                and config.shrink_failures
                and not replay_mode
                and result.get("failure_signature")
            ):
                # Confirm the same failure once before spending attempts on shrinking.
                confirmation = _run_schedule_captured(
                    config,
                    schedule,
                    attempt_dir=output_dir / f"confirm-{index:03d}-{uuid.uuid4().hex[:8]}",
                )
                reproduced = not confirmation.get("passed") and confirmation.get(
                    "failure_signature"
                ) == result.get("failure_signature")
                result["failure_reproduced"] = reproduced
                result["confirmation_attempt"] = {
                    "passed": confirmation.get("passed"),
                    "failure_signature": confirmation.get("failure_signature"),
                    "attempt_dir": confirmation.get("attempt_dir"),
                }
                if reproduced:
                    minimized, shrink_attempts = _minimize_failure(
                        config,
                        schedule,
                        initial_signature=str(result["failure_signature"]),
                        output_dir=output_dir / f"shrink-trial-{index:03d}",
                    )
                    result["minimized_schedule"] = minimized.to_dict()
                    result["shrink_attempts"] = shrink_attempts
                    minimized_path = minimized.write(
                        schedules_dir / f"{schedule.schedule_id}-minimized.json"
                    )
                    result["minimized_schedule_path"] = str(minimized_path)
            trial_results.append(result)
    finally:
        try:
            _restore_oracle_config(base_crash_config, previous_oracle_config)
        except Exception as exc:  # restoration failure must fail the aggregate report
            restore_error = f"{type(exc).__name__}: {exc}"

    passed_count = sum(item.get("passed") is True for item in trial_results)
    failed_count = len(trial_results) - passed_count
    report_path = output_dir / "multi-crash-exploration-report.json"
    completed_at = time.time()
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_multi_crash_schedule_exploration_v1",
        "execution_id": execution_id,
        "started_at_unix": started_at,
        "completed_at_unix": completed_at,
        "duration_seconds": round(time.perf_counter() - started, 3),
        "oracle_url": config.oracle_url,
        "platform": platform.platform(),
        "python_version": platform.python_version(),
        "seed": config.seed,
        "replay_mode": replay_mode,
        "replay_schedule_path": (
            str(config.replay_schedule_path) if config.replay_schedule_path is not None else None
        ),
        "schedule_count": len(schedules),
        "passed_schedule_count": passed_count,
        "failed_schedule_count": failed_count,
        "total_worker_processes": sum(
            int(item.get("worker_count", item.get("schedule", {}).get("worker_count", 0)))
            for item in trial_results
        ),
        "total_crash_events": sum(int(item.get("total_crash_events", 0)) for item in trial_results),
        "total_provider_requests": sum(
            int(item.get("provider_request_count", 0)) for item in trial_results
        ),
        "total_provider_effect_instances": sum(
            int(item.get("provider_effect_instance_count", 0)) for item in trial_results
        ),
        "oracle_config_restored": restore_error is None,
        "oracle_config_restore_error": restore_error,
        "schedule_files": [str(schedules_dir / f"{item.schedule_id}.json") for item in schedules],
        "results": trial_results,
        "report_path": str(report_path),
    }
    report["passed"] = (
        bool(trial_results) and failed_count == 0 and report["oracle_config_restored"] is True
    )
    _write_json(report_path, report)
    results_log = config.results_log_path or Path("results/log.jsonl")
    report["results_log_path"] = str(results_log)
    _append_results_log(
        results_log,
        {
            "benchmark": "multi-crash-schedule-exploration-v1",
            "execution_id": execution_id,
            "seed": config.seed,
            "replay_mode": replay_mode,
            "schedule_count": len(schedules),
            "passed_schedule_count": passed_count,
            "failed_schedule_count": failed_count,
            "total_crash_events": report["total_crash_events"],
            "total_provider_requests": report["total_provider_requests"],
            "total_provider_effect_instances": report["total_provider_effect_instances"],
            "passed": report["passed"],
            "report_path": str(report_path),
            "platform": platform.platform(),
            "python_version": platform.python_version(),
        },
    )
    _write_json(report_path, report)
    return report
