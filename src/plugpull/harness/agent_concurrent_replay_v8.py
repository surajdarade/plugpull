"""Cross-framework concurrent agent replay and crash-recovery benchmark V8.

V8 runs independent native agent sessions across LangGraph, OpenAI Agents SDK,
and MCP. Each cohort shares one trusted run ID and business-effect key while
using independent framework state stores. The benchmark verifies one provider
execution and duplicate suppression across all sessions, then repeats the test
with a provider-committed/local-uncompleted crash followed by reconciliation and
concurrent cross-framework replay.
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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from plugpull.core.state_machine import EffectState
from plugpull.harness.agent_reliability import (
    AgentFramework,
    _oracle_truth,
    _truth_counts,
    parse_agent_frameworks,
)
from plugpull.harness.agent_session_reliability import (
    AgentSessionReliabilityBenchmarkConfig,
    _as_v1_config,
    _configure_oracle,
    _durable_logical_id_v2,
    _final_ledger_matches_crash_phase,
    _read_local_effect_snapshot,
    _reconcile_after_crash,
    _restore_oracle_config,
    _run_worker,
    _write_mcp_recovery_envelope,
)
from plugpull.storage.sqlite import SQLiteStorage

SCOPE_PATH = "agent/session-reliability-benchmark/payments"
TOOL_NAME = "payments.refund"
CRASH_PHASE = "provider_commit_before_local_completion"


@dataclass(frozen=True, slots=True)
class AgentConcurrentReplayV8Config:
    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs/agent-concurrent-replay-v8")
    frameworks: tuple[AgentFramework, ...] = ("langgraph", "openai-agents", "mcp")
    agents_per_framework: int = 2
    seed: int = 20261230
    amount: float = 42.0
    lease_ttl_seconds: float = 0.35
    process_timeout_seconds: float = 90.0
    http_timeout_seconds: float = 30.0
    contention_timeout_seconds: float = 15.0

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http"):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        allowed = {"langgraph", "openai-agents", "mcp"}
        if len(self.frameworks) < 2:
            raise ValueError("V8 requires at least two agent frameworks")
        if len(set(self.frameworks)) != len(self.frameworks):
            raise ValueError("frameworks must not contain duplicates")
        if any(item not in allowed for item in self.frameworks):
            raise ValueError(f"frameworks must be selected from {sorted(allowed)}")
        if (
            isinstance(self.agents_per_framework, bool)
            or not isinstance(self.agents_per_framework, int)
            or not 1 <= self.agents_per_framework <= 16
        ):
            raise ValueError("agents_per_framework must be an integer from 1 through 16")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        if isinstance(self.amount, bool) or not math.isfinite(self.amount) or self.amount <= 0:
            raise ValueError("amount must be finite and positive")
        timings = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
            self.contention_timeout_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in timings):
            raise ValueError("all timeout and lease values must be finite and positive")

    @property
    def worker_count(self) -> int:
        return len(self.frameworks) * self.agents_per_framework


def _initialize_runtime_db(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    storage = SQLiteStorage(path, settle_window_seconds=0.0)
    try:
        storage.initialize()
    finally:
        storage.close()


def _worker_command(
    config: AgentConcurrentReplayV8Config,
    *,
    framework: str,
    worker_id: str,
    runtime_db_path: Path,
    state_db_path: Path,
    pid_file: Path,
    ready_file: Path,
    gate_file: Path,
    run_id: str,
    effect_key: str,
    order_id: str,
) -> list[str]:
    return [
        sys.executable,
        "-m",
        "plugpull.harness.agent_concurrent_worker_v8",
        "--framework",
        framework,
        "--worker-id",
        worker_id,
        "--runtime-db-path",
        str(runtime_db_path.resolve()),
        "--state-db-path",
        str(state_db_path.resolve()),
        "--pid-file",
        str(pid_file.resolve()),
        "--ready-file",
        str(ready_file.resolve()),
        "--gate-file",
        str(gate_file.resolve()),
        "--oracle-url",
        config.oracle_url,
        "--run-id",
        run_id,
        "--effect-key",
        effect_key,
        "--session-id",
        f"plugpull-agent-concurrent-v8:{worker_id}",
        "--order-id",
        order_id,
        "--amount",
        str(config.amount),
        "--seed",
        str(config.seed),
        "--lease-ttl",
        str(config.lease_ttl_seconds),
        "--http-timeout",
        str(config.http_timeout_seconds),
        "--contention-timeout",
        str(config.contention_timeout_seconds),
        "--process-timeout",
        str(config.process_timeout_seconds),
    ]


def _parse_worker_output(stdout: str) -> dict[str, Any] | None:
    for line in reversed(stdout.splitlines()):
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _run_concurrent_cohort(
    config: AgentConcurrentReplayV8Config,
    *,
    execution_id: str,
    cohort_name: str,
    runtime_db_path: Path,
    run_id: str,
    effect_key: str,
    order_id: str,
) -> list[dict[str, Any]]:
    cohort_dir = config.work_dir / "cohorts" / execution_id / cohort_name
    cohort_dir.mkdir(parents=True, exist_ok=True)
    gate_file = cohort_dir / "release.gate"
    gate_file.unlink(missing_ok=True)
    processes: list[tuple[str, str, subprocess.Popen[str]]] = []

    for framework in config.frameworks:
        for replica in range(config.agents_per_framework):
            worker_id = f"{cohort_name}-{framework}-{replica:02d}"
            worker_dir = cohort_dir / worker_id
            worker_dir.mkdir(parents=True, exist_ok=True)
            ready_file = worker_dir / "ready.json"
            ready_file.unlink(missing_ok=True)
            (worker_dir / "mcp-server.pid").unlink(missing_ok=True)
            command = _worker_command(
                config,
                framework=framework,
                worker_id=worker_id,
                runtime_db_path=runtime_db_path,
                state_db_path=worker_dir / "framework-state.sqlite3",
                pid_file=worker_dir / "mcp-server.pid",
                ready_file=ready_file,
                gate_file=gate_file,
                run_id=run_id,
                effect_key=effect_key,
                order_id=order_id,
            )
            process = subprocess.Popen(
                command,
                cwd=str(Path.cwd()),
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            processes.append((framework, worker_id, process))

    ready_paths = [cohort_dir / worker_id / "ready.json" for _, worker_id, _ in processes]
    deadline = time.monotonic() + config.process_timeout_seconds
    while time.monotonic() < deadline:
        ready_count = sum(path.is_file() for path in ready_paths)
        exited_early = [item for item in processes if item[2].poll() is not None]
        if ready_count == len(processes):
            break
        if exited_early:
            break
        time.sleep(0.02)

    barrier_ready = all(path.is_file() for path in ready_paths)
    # Always release started workers, including startup-failure paths, so they
    # can emit diagnostics rather than hanging behind an orphaned barrier.
    gate_file.write_text("release\n", encoding="utf-8")

    results: list[dict[str, Any]] = []
    for framework, worker_id, process in processes:
        try:
            stdout_raw, stderr_raw = process.communicate(
                timeout=config.process_timeout_seconds
            )
            stdout = stdout_raw or ""
            stderr = stderr_raw or ""
            output = _parse_worker_output(stdout)
            results.append(
                {
                    "framework": framework,
                    "worker_id": worker_id,
                    "return_code": process.returncode,
                    "start_barrier_ready": barrier_ready,
                    "passed": (
                        barrier_ready
                        and process.returncode == 0
                        and output is not None
                        and output.get("status") == "completed"
                        and output.get("receipt_status") == "sent"
                        and output.get("refund_status") in {"committed", "already_committed"}
                    ),
                    "output": output,
                    "stdout": stdout,
                    "stderr": stderr,
                }
            )
        except subprocess.TimeoutExpired:
            process.kill()
            stdout_raw, stderr_raw = process.communicate()
            stdout = stdout_raw or ""
            stderr = stderr_raw or ""
            results.append(
                {
                    "framework": framework,
                    "worker_id": worker_id,
                    "return_code": process.returncode,
                    "start_barrier_ready": barrier_ready,
                    "passed": False,
                    "output": _parse_worker_output(stdout),
                    "stdout": stdout,
                    "stderr": stderr,
                    "failure": "worker_timeout",
                }
            )
    return results


def _runtime_integrity(path: Path) -> dict[str, Any]:
    storage = SQLiteStorage(path, settle_window_seconds=0.0)
    try:
        report = storage.verify_integrity()
        return {"ok": report.ok, "violations": list(report.violations)}
    finally:
        storage.close()


def _shared_effect_result(
    *,
    runtime_db_path: Path,
    run_id: str,
    effect_key: str,
    oracle_url: str,
    http_timeout: float,
    expected_terminal: str,
) -> dict[str, Any]:
    durable_key = _durable_logical_id_v2(run_id, effect_key)
    ledger = _read_local_effect_snapshot(runtime_db_path, durable_key)
    truth = _truth_counts(
        _oracle_truth(oracle_url, durable_key, timeout=http_timeout)
    )
    integrity = _runtime_integrity(runtime_db_path)
    event_types = [] if ledger is None else list(ledger.get("event_types", []))
    alternate_terminal = (
        "RECONCILE_COMMITTED"
        if expected_terminal == "EXECUTION_COMMITTED"
        else "EXECUTION_COMMITTED"
    )
    passed = (
        ledger is not None
        and ledger.get("state") == EffectState.COMMITTED.value
        and ledger.get("attempt_count") == 1
        and event_types.count(expected_terminal) == 1
        and alternate_terminal not in event_types
        and truth == {"provider_requests": 1, "effect_instances": 1}
        and integrity["ok"] is True
    )
    return {
        "passed": passed,
        "durable_effect_key": durable_key,
        "ledger": ledger,
        "oracle": truth,
        "integrity": integrity,
        "expected_terminal_event": expected_terminal,
    }


def _run_competing_identity_scenario(
    config: AgentConcurrentReplayV8Config,
    execution_id: str,
) -> dict[str, Any]:
    runtime_db_path = (
        config.work_dir
        / "runtime"
        / execution_id
        / "concurrent-shared-effect.sqlite3"
    )
    _initialize_runtime_db(runtime_db_path)
    run_id = f"plugpull-agent-concurrent-v8:{execution_id}:shared-race"
    effect_key = f"refund-order:{execution_id}:shared-race"
    order_id = f"order-v8-shared-race-{execution_id}"
    workers = _run_concurrent_cohort(
        config,
        execution_id=execution_id,
        cohort_name="shared-effect-race",
        runtime_db_path=runtime_db_path,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
    )
    effect = _shared_effect_result(
        runtime_db_path=runtime_db_path,
        run_id=run_id,
        effect_key=effect_key,
        oracle_url=config.oracle_url,
        http_timeout=config.http_timeout_seconds,
        expected_terminal="EXECUTION_COMMITTED",
    )
    committed_workers = sum(
        (item.get("output") or {}).get("refund_status") == "committed" for item in workers
    )
    suppressed_workers = sum(
        (item.get("output") or {}).get("refund_status") == "already_committed"
        for item in workers
    )
    unique_session_count = len(
        {(item.get("output") or {}).get("session_id") for item in workers}
    )
    passed = (
        len(workers) == config.worker_count
        and all(item["passed"] for item in workers)
        and committed_workers == 1
        and suppressed_workers == config.worker_count - 1
        and unique_session_count == config.worker_count
        and effect["passed"]
    )
    return {
        "scenario": "concurrent_cross_framework_shared_business_identity",
        "passed": passed,
        "worker_count": config.worker_count,
        "agents_per_framework": config.agents_per_framework,
        "frameworks": list(config.frameworks),
        "shared_run_id": run_id,
        "shared_effect_key": effect_key,
        "unique_session_count": unique_session_count,
        "committed_workers": committed_workers,
        "replay_suppressed_workers": suppressed_workers,
        "workers": workers,
        "effect_evidence": effect,
    }


def _run_crash_recovery_replay_scenario(
    config: AgentConcurrentReplayV8Config,
    execution_id: str,
) -> dict[str, Any]:
    runtime_db_path = (
        config.work_dir
        / "runtime"
        / execution_id
        / "crash-recovery-shared-effect.sqlite3"
    )
    _initialize_runtime_db(runtime_db_path)
    run_id = f"plugpull-agent-concurrent-v8:{execution_id}:crash-recovery"
    effect_key = f"refund-order:{execution_id}:crash-recovery"
    order_id = f"order-v8-crash-recovery-{execution_id}"
    durable_key = _durable_logical_id_v2(run_id, effect_key)
    crash_framework = "langgraph" if "langgraph" in config.frameworks else config.frameworks[0]
    owner_dir = config.work_dir / "crash-owner" / execution_id / crash_framework
    owner_dir.mkdir(parents=True, exist_ok=True)
    owner_state_path = owner_dir / "framework-state.sqlite3"
    owner_pid_path = owner_dir / "mcp-server.pid"
    owner_session = f"plugpull-agent-concurrent-v8-crash-owner:{execution_id}:{crash_framework}"

    session_config = AgentSessionReliabilityBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=config.work_dir,
        frameworks=(crash_framework,),
        seed=config.seed,
        lease_ttl_seconds=config.lease_ttl_seconds,
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        amount=config.amount,
    )
    if crash_framework == "mcp":
        _write_mcp_recovery_envelope(
            owner_state_path,
            run_id=run_id,
            effect_key=effect_key,
            session_id=owner_session,
            order_id=order_id,
            amount=config.amount,
        )
    crashed = _run_worker(
        session_config,
        framework=crash_framework,
        mode="crash",
        runtime_db_path=runtime_db_path,
        state_db_path=owner_state_path,
        pid_file=owner_pid_path,
        run_id=run_id,
        effect_key=effect_key,
        session_id=owner_session,
        order_id=order_id,
        transport_call_id=f"v8-crash-{execution_id[:12]}",
        crash_phase=CRASH_PHASE,
    )
    crash_observed = (
        crashed.return_code == 86
        if crash_framework != "mcp"
        else (
            crashed.return_code == 0
            and crashed.output is not None
            and crashed.output.get("status") == "transport_interrupted"
            and owner_pid_path.is_file()
        )
    )
    pre_truth = _truth_counts(
        _oracle_truth(config.oracle_url, durable_key, timeout=config.http_timeout_seconds)
    )
    pre_ledger = _read_local_effect_snapshot(runtime_db_path, durable_key)
    precondition_passed = (
        crash_observed
        and pre_truth == {"provider_requests": 1, "effect_instances": 1}
        and pre_ledger is not None
        and pre_ledger.get("state") == "EXECUTING"
    )
    reconciliation: dict[str, Any] | None = None
    reconciliation_error: str | None = None
    if precondition_passed:
        try:
            reconciliation = _reconcile_after_crash(
                runtime_db_path,
                run_id=run_id,
                logical_id=durable_key,
                oracle_url=config.oracle_url,
                lease_ttl_seconds=config.lease_ttl_seconds,
                http_timeout_seconds=config.http_timeout_seconds,
            )
        except Exception as exc:
            reconciliation_error = f"{type(exc).__name__}: {exc}"

    # Restore the original crashed framework checkpoint before the fresh,
    # concurrent sessions replay the same durable business identity.
    owner_recovery = None
    if precondition_passed and reconciliation is not None:
        owner_recovery = _run_worker(
            session_config,
            framework=crash_framework,
            mode="recover",
            runtime_db_path=runtime_db_path,
            state_db_path=owner_state_path,
            pid_file=owner_dir / "recovery-server.pid",
            run_id=run_id,
            effect_key=effect_key,
            session_id=owner_session,
            order_id=order_id,
            transport_call_id=f"v8-owner-replay-{execution_id[:8]}",
        )

    workers = _run_concurrent_cohort(
        config,
        execution_id=execution_id,
        cohort_name="post-crash-cross-framework-replay",
        runtime_db_path=runtime_db_path,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
    ) if precondition_passed and reconciliation is not None else []

    effect = _shared_effect_result(
        runtime_db_path=runtime_db_path,
        run_id=run_id,
        effect_key=effect_key,
        oracle_url=config.oracle_url,
        http_timeout=config.http_timeout_seconds,
        expected_terminal="RECONCILE_COMMITTED",
    )
    final_ledger = effect.get("ledger")
    terminal_valid = _final_ledger_matches_crash_phase(final_ledger, CRASH_PHASE)
    recovery_unique_sessions = len(
        {(item.get("output") or {}).get("session_id") for item in workers}
    )
    workers_passed = (
        len(workers) == config.worker_count
        and all(item["passed"] for item in workers)
        and all(
            (item.get("output") or {}).get("refund_status") == "already_committed"
            for item in workers
        )
        and recovery_unique_sessions == config.worker_count
    )
    owner_recovered = (
        owner_recovery is not None
        and owner_recovery.return_code == 0
        and owner_recovery.output is not None
        and owner_recovery.output.get("status") == "recovered"
        and owner_recovery.output.get("receipt_status") == "sent"
    )
    passed = (
        precondition_passed
        and reconciliation is not None
        and owner_recovered
        and workers_passed
        and effect["passed"]
        and terminal_valid
    )
    return {
        "scenario": "provider_crash_reconcile_then_concurrent_cross_framework_replay",
        "passed": passed,
        "crash_framework": crash_framework,
        "crash_observed": crash_observed,
        "crash_worker": crashed.to_dict(),
        "pre_recovery_oracle": pre_truth,
        "pre_recovery_ledger": pre_ledger,
        "reconciliation": reconciliation,
        "reconciliation_error": reconciliation_error,
        "original_session_recovery": None if owner_recovery is None else owner_recovery.to_dict(),
        "concurrent_worker_count": len(workers),
        "unique_session_count": recovery_unique_sessions,
        "workers": workers,
        "terminal_event_validation": terminal_valid,
        "effect_evidence": effect,
    }


def run_agent_concurrent_replay_v8(
    config: AgentConcurrentReplayV8Config,
) -> dict[str, Any]:
    config.work_dir.mkdir(parents=True, exist_ok=True)
    execution_id = uuid.uuid4().hex
    oracle_config = AgentSessionReliabilityBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=config.work_dir,
        frameworks=tuple(config.frameworks),
        seed=config.seed,
        lease_ttl_seconds=config.lease_ttl_seconds,
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        amount=config.amount,
    )
    previous_oracle_config = _configure_oracle(_as_v1_config(oracle_config))
    started_at = time.time()
    started = time.perf_counter()
    oracle_config_restored = False
    scenarios: list[dict[str, Any]] = []
    try:
        for name, scenario_runner in (
            (
                "concurrent_cross_framework_shared_business_identity",
                _run_competing_identity_scenario,
            ),
            (
                "provider_crash_reconcile_then_concurrent_cross_framework_replay",
                _run_crash_recovery_replay_scenario,
            ),
        ):
            try:
                scenarios.append(scenario_runner(config, execution_id))
            except Exception as exc:
                scenarios.append(
                    {"scenario": name, "passed": False, "failure": f"{type(exc).__name__}: {exc}"}
                )
    finally:
        _restore_oracle_config(_as_v1_config(oracle_config), previous_oracle_config)
        oracle_config_restored = True

    duration = time.perf_counter() - started
    passed_count = sum(item["passed"] for item in scenarios)
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_real_agent_concurrent_replay_v8",
        "passed": len(scenarios) == 2 and passed_count == 2 and oracle_config_restored,
        "seed": config.seed,
        "execution_id": execution_id,
        "frameworks": list(config.frameworks),
        "agents_per_framework": config.agents_per_framework,
        "agents_per_cohort": config.worker_count,
        "scenario_count": len(scenarios),
        "passed_scenarios": passed_count,
        "failed_scenarios": len(scenarios) - passed_count,
        "oracle_config_restored": oracle_config_restored,
        "duration_seconds": round(duration, 3),
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "scenarios": scenarios,
    }
    report_path = config.work_dir / "agent-concurrent-replay-v8-report.json"
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    report["report_path"] = str(report_path)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run concurrent cross-framework agent replay and recovery V8"
    )
    parser.add_argument("--oracle-url", default="http://127.0.0.1:8765")
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path("plugpull-runs/agent-concurrent-replay-v8"),
    )
    parser.add_argument("--agent-frameworks", default="langgraph,openai-agents,mcp")
    parser.add_argument("--agents-per-framework", type=int, default=2)
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, default=0.35)
    parser.add_argument("--process-timeout", type=float, default=90.0)
    parser.add_argument("--http-timeout", type=float, default=30.0)
    parser.add_argument("--contention-timeout", type=float, default=15.0)
    args = parser.parse_args()
    try:
        frameworks = parse_agent_frameworks(args.agent_frameworks)
        config = AgentConcurrentReplayV8Config(
            oracle_url=args.oracle_url,
            work_dir=args.work_dir,
            frameworks=frameworks,
            agents_per_framework=args.agents_per_framework,
            seed=args.seed,
            amount=args.amount,
            lease_ttl_seconds=args.lease_ttl,
            process_timeout_seconds=args.process_timeout,
            http_timeout_seconds=args.http_timeout,
            contention_timeout_seconds=args.contention_timeout,
        )
        report = run_agent_concurrent_replay_v8(config)
    except (ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
