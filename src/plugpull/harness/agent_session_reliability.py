"""Checkpoint/session crash-recovery benchmark for integrated agent frameworks."""

from __future__ import annotations

import json
import math
import platform
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from plugpull.core.state_machine import EffectState
from plugpull.harness.agent_reliability import (
    AgentFramework,
    AgentReliabilityBenchmarkError,
    _oracle_truth,
    _truth_counts,
)
from plugpull.harness.agent_reliability import _configure_oracle as _configure_oracle
from plugpull.harness.agent_reliability import _reconcile_after_crash as _reconcile_after_crash
from plugpull.harness.agent_reliability import _restore_oracle_config as _restore_oracle_config
from plugpull.storage.sqlite import SQLiteStorage

SessionWorkerMode = Literal["crash", "recover"]


class AgentSessionReliabilityBenchmarkError(RuntimeError):
    """Raised when a framework checkpoint/session recovery test is invalid."""


@dataclass(frozen=True, slots=True)
class AgentSessionReliabilityBenchmarkConfig:
    """Configuration for persistent framework-state recovery scenarios."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    frameworks: tuple[AgentFramework, ...] = ("langgraph", "openai-agents", "mcp")
    seed: int = 20261228
    lease_ttl_seconds: float = 0.35
    process_timeout_seconds: float = 60.0
    http_timeout_seconds: float = 30.0
    amount: float = 42.0

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http"):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        if not self.frameworks:
            raise ValueError("frameworks must contain at least one framework")
        allowed = {"langgraph", "openai-agents", "mcp"}
        if len(set(self.frameworks)) != len(self.frameworks):
            raise ValueError("frameworks must not contain duplicates")
        if any(framework not in allowed for framework in self.frameworks):
            raise ValueError(f"frameworks must be selected from {sorted(allowed)}")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        timings = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in timings):
            raise ValueError("benchmark timing values must be finite and positive")
        if not math.isfinite(self.amount) or self.amount <= 0:
            raise ValueError("amount must be finite and positive")


@dataclass(frozen=True, slots=True)
class SessionWorkerResult:
    return_code: int
    elapsed_ms: float
    output: dict[str, Any] | None
    stdout: str
    stderr: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _durable_logical_id_v2(run_id: str, effect_key: str) -> str:
    identity = json.dumps(
        [
            run_id,
            "agent/session-reliability-benchmark/payments",
            "payments.refund",
            effect_key,
        ],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return f"plugpull-tool-v1:{identity}"


def _write_mcp_recovery_envelope(
    path: Path,
    *,
    run_id: str,
    effect_key: str,
    session_id: str,
    order_id: str,
    amount: float,
) -> None:
    """Persist host-owned identity because MCP stdio sessions are process-scoped."""

    envelope = {
        "schema_version": 1,
        "run_id": run_id,
        "effect_key": effect_key,
        "session_id": session_id,
        "order_id": order_id,
        "amount": amount,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(envelope, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def _run_worker(
    config: AgentSessionReliabilityBenchmarkConfig,
    *,
    framework: AgentFramework,
    mode: SessionWorkerMode,
    runtime_db_path: Path,
    state_db_path: Path,
    pid_file: Path,
    run_id: str,
    effect_key: str,
    session_id: str,
    order_id: str,
    transport_call_id: str,
    crash_phase: str = "provider_commit_before_local_completion",
) -> SessionWorkerResult:
    command = [
        sys.executable,
        "-m",
        "plugpull.harness.agent_session_worker",
        "--framework",
        framework,
        "--mode",
        mode,
        "--runtime-db-path",
        str(runtime_db_path.resolve()),
        "--state-db-path",
        str(state_db_path.resolve()),
        "--pid-file",
        str(pid_file.resolve()),
        "--oracle-url",
        config.oracle_url,
        "--run-id",
        run_id,
        "--effect-key",
        effect_key,
        "--session-id",
        session_id,
        "--order-id",
        order_id,
        "--amount",
        str(config.amount),
        "--lease-ttl",
        str(config.lease_ttl_seconds),
        "--http-timeout",
        str(config.http_timeout_seconds),
        "--seed",
        str(config.seed),
        "--transport-call-id",
        transport_call_id,
        "--crash-phase",
        crash_phase,
    ]
    started = time.perf_counter()
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=config.process_timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise AgentSessionReliabilityBenchmarkError(
            f"{framework} {mode} worker exceeded {config.process_timeout_seconds}s"
        ) from exc
    output: dict[str, Any] | None = None
    for line in reversed(completed.stdout.splitlines()):
        try:
            candidate = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict):
            output = candidate
            break
    return SessionWorkerResult(
        return_code=completed.returncode,
        elapsed_ms=(time.perf_counter() - started) * 1_000,
        output=output,
        stdout=completed.stdout[-4_000:],
        stderr=completed.stderr[-4_000:],
    )


def _read_pid(path: Path) -> int | None:
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None


def _framework_state_path(base_dir: Path, framework: AgentFramework) -> Path:
    if framework == "langgraph":
        return base_dir / "langgraph-checkpoints.sqlite3"
    if framework == "openai-agents":
        return base_dir / "openai-agents-session.sqlite3"
    return base_dir / "mcp-recovery-envelope.json"


def _run_checkpoint_session_recovery(
    config: AgentSessionReliabilityBenchmarkConfig,
    framework: AgentFramework,
    execution_id: str,
    *,
    crash_phase: str = "provider_commit_before_local_completion",
    verify_pre_recovery_ledger: bool = False,
) -> dict[str, Any]:
    allowed_crash_phases = {
        "provider_commit_before_local_completion",
        "managed_commit_before_framework_ack",
    }
    if crash_phase not in allowed_crash_phases:
        raise ValueError(f"crash_phase must be one of {sorted(allowed_crash_phases)}")

    scenario_dir = config.work_dir / "runtime" / execution_id / framework
    scenario_dir.mkdir(parents=True, exist_ok=True)
    runtime_db_path = scenario_dir / "plugpull-runtime.sqlite3"
    state_db_path = _framework_state_path(scenario_dir, framework)
    session_id = f"plugpull-session-v2:{execution_id}:{config.seed}:{framework}"
    run_id = f"plugpull-agent-session-reliability-v2:{execution_id}:{config.seed}:{framework}"
    effect_key = f"refund-order:{execution_id}:{config.seed}:{framework}"
    order_id = f"agent-session-benchmark-{execution_id}-{config.seed}-{framework}"
    logical_id = _durable_logical_id_v2(run_id, effect_key)
    initial_call_id = f"tool-call-initial-{execution_id[:12]}"
    recovered_call_id = f"tool-call-recovered-{execution_id[:12]}"
    crash_pid_file = scenario_dir / "mcp-server-crash.pid"
    recovery_pid_file = scenario_dir / "mcp-server-recovery.pid"

    if framework == "mcp":
        _write_mcp_recovery_envelope(
            state_db_path,
            run_id=run_id,
            effect_key=effect_key,
            session_id=session_id,
            order_id=order_id,
            amount=config.amount,
        )

    if crash_phase == "provider_commit_before_local_completion":
        crashed = _run_worker(
            config,
            framework=framework,
            mode="crash",
            runtime_db_path=runtime_db_path,
            state_db_path=state_db_path,
            pid_file=crash_pid_file,
            run_id=run_id,
            effect_key=effect_key,
            session_id=session_id,
            order_id=order_id,
            transport_call_id=initial_call_id,
        )
    else:
        crashed = _run_worker(
            config,
            framework=framework,
            mode="crash",
            runtime_db_path=runtime_db_path,
            state_db_path=state_db_path,
            pid_file=crash_pid_file,
            run_id=run_id,
            effect_key=effect_key,
            session_id=session_id,
            order_id=order_id,
            transport_call_id=initial_call_id,
            crash_phase=crash_phase,
        )
    crash_observed = (
        crashed.return_code == 86
        if framework != "mcp"
        else (
            crashed.return_code == 0
            and crashed.output is not None
            and crashed.output.get("status") == "transport_interrupted"
            and _read_pid(crash_pid_file) is not None
        )
    )
    pre_reconciliation_truth = _oracle_truth(
        config.oracle_url,
        logical_id,
        timeout=config.http_timeout_seconds,
    )
    pre_counts = _truth_counts(pre_reconciliation_truth)
    pre_recovery_ledger = _read_local_effect_snapshot(runtime_db_path, logical_id)
    expected_pre_recovery_state = (
        "EXECUTING" if crash_phase == "provider_commit_before_local_completion" else "COMMITTED"
    )
    ledger_matches_boundary = (
        pre_recovery_ledger is not None
        and pre_recovery_ledger["state"] == expected_pre_recovery_state
    )
    if (
        not crash_observed
        or pre_counts
        != {
            "provider_requests": 1,
            "effect_instances": 1,
        }
        or (
            (verify_pre_recovery_ledger or crash_phase != "provider_commit_before_local_completion")
            and not ledger_matches_boundary
        )
    ):
        return {
            "scenario": "checkpoint-session-recovery",
            "passed": False,
            "crash_phase": crash_phase,
            "crash_observed": crash_observed,
            "crash_worker": crashed.to_dict(),
            "pre_reconciliation_oracle": pre_counts,
            "pre_recovery_ledger": pre_recovery_ledger,
            "reconciliation": None,
            "recovery_worker": None,
            "final_oracle": None,
            "failure": "Expected one provider commit followed by the configured crash boundary.",
        }

    if crash_phase == "provider_commit_before_local_completion":
        try:
            reconciliation = _reconcile_after_crash(
                runtime_db_path,
                run_id=run_id,
                logical_id=logical_id,
                oracle_url=config.oracle_url,
                lease_ttl_seconds=config.lease_ttl_seconds,
                http_timeout_seconds=config.http_timeout_seconds,
            )
        except AgentReliabilityBenchmarkError as exc:
            return {
                "scenario": "checkpoint-session-recovery",
                "passed": False,
                "crash_phase": crash_phase,
                "crash_observed": crash_observed,
                "crash_worker": crashed.to_dict(),
                "pre_reconciliation_oracle": pre_counts,
                "pre_recovery_ledger": pre_recovery_ledger,
                "reconciliation": None,
                "recovery_worker": None,
                "final_oracle": None,
                "failure": str(exc),
            }
    else:
        assert pre_recovery_ledger is not None
        reconciliation = {
            "state": pre_recovery_ledger["state"],
            "source": "plugpull_local_commit_before_framework_ack",
            "oracle_lookup_status": "NOT_REQUIRED",
            "oracle_effect_count": 1,
            "attempt_count": pre_recovery_ledger["attempt_count"],
            "event_types": pre_recovery_ledger["event_types"],
        }

    recovered = _run_worker(
        config,
        framework=framework,
        mode="recover",
        runtime_db_path=runtime_db_path,
        state_db_path=state_db_path,
        pid_file=recovery_pid_file,
        run_id=run_id,
        effect_key=effect_key,
        session_id=session_id,
        order_id=order_id,
        transport_call_id=recovered_call_id,
    )
    final_truth = _oracle_truth(
        config.oracle_url,
        logical_id,
        timeout=config.http_timeout_seconds,
    )
    final_counts = _truth_counts(final_truth)
    final_ledger = (
        _read_local_effect_snapshot(runtime_db_path, logical_id)
        if verify_pre_recovery_ledger
        else None
    )
    storage_integrity: dict[str, Any] | None = None
    if verify_pre_recovery_ledger:
        integrity_storage = SQLiteStorage(runtime_db_path, settle_window_seconds=0.0)
        integrity_storage.initialize()
        try:
            integrity = integrity_storage.verify_integrity()
            storage_integrity = {
                "ok": integrity.ok,
                "violations": list(integrity.violations),
            }
        finally:
            integrity_storage.close()
    recovery_output = recovered.output or {}
    state_restored = recovery_output.get("state_restored") is True
    effect_suppressed = recovery_output.get("refund_status") == "already_committed"
    receipt_completed = recovery_output.get("receipt_status") == "sent"
    recovered_transport_identity = (
        recovery_output.get("client_connection_generation")
        if framework == "mcp"
        else recovery_output.get("transport_call_id")
    )
    transport_identity_changed = (
        initial_call_id != recovered_call_id and recovered_transport_identity == recovered_call_id
    )
    mcp_server_restarted = True
    if framework == "mcp":
        crash_pid = _read_pid(crash_pid_file)
        recovery_pid = _read_pid(recovery_pid_file)
        mcp_server_restarted = (
            crash_pid is not None
            and recovery_pid is not None
            and crash_pid != recovery_pid
            and recovery_output.get("client_reconnected") is True
        )
    reconciliation_valid = reconciliation.get("state") == EffectState.COMMITTED.value and (
        (
            crash_phase == "provider_commit_before_local_completion"
            and reconciliation.get("oracle_lookup_status") == "FOUND"
            and reconciliation.get("oracle_effect_count") == 1
        )
        or (
            crash_phase == "managed_commit_before_framework_ack"
            and reconciliation.get("source") == "plugpull_local_commit_before_framework_ack"
        )
    )
    expected_terminal_event = (
        "RECONCILE_COMMITTED"
        if crash_phase == "provider_commit_before_local_completion"
        else "EXECUTION_COMMITTED"
    )
    final_ledger_valid = not verify_pre_recovery_ledger or _final_ledger_matches_crash_phase(
        final_ledger, crash_phase
    )
    passed = (
        crash_observed
        and pre_counts == {"provider_requests": 1, "effect_instances": 1}
        and (not verify_pre_recovery_ledger or ledger_matches_boundary)
        and (crash_phase == "provider_commit_before_local_completion" or ledger_matches_boundary)
        and reconciliation_valid
        and final_ledger_valid
        and (
            not verify_pre_recovery_ledger
            or (storage_integrity is not None and storage_integrity["ok"] is True)
        )
        and recovered.return_code == 0
        and recovery_output.get("status") == "recovered"
        and state_restored
        and effect_suppressed
        and receipt_completed
        and transport_identity_changed
        and mcp_server_restarted
        and final_counts == {"provider_requests": 1, "effect_instances": 1}
    )
    return {
        "scenario": "checkpoint-session-recovery",
        "passed": passed,
        "crash_phase": crash_phase,
        "crash_observed": crash_observed,
        "crash_worker": crashed.to_dict(),
        "pre_reconciliation_oracle": pre_counts,
        "pre_recovery_ledger": pre_recovery_ledger,
        "final_ledger": final_ledger,
        "final_ledger_validation": (
            {
                "expected_terminal_event": expected_terminal_event,
                "observed_event_types": (
                    list(final_ledger["event_types"]) if final_ledger is not None else []
                ),
                "passed": final_ledger_valid,
            }
            if verify_pre_recovery_ledger
            else None
        ),
        "storage_integrity": storage_integrity,
        "reconciliation": reconciliation,
        "recovery_worker": recovered.to_dict(),
        "recovery_state": {
            "restored": state_restored,
            "effect_replay_suppressed": effect_suppressed,
            "receipt_step_completed": receipt_completed,
            "application_transport_identity_changed": transport_identity_changed,
            "mcp_server_process_restarted": mcp_server_restarted if framework == "mcp" else None,
            "mcp_crash_server_pid": _read_pid(crash_pid_file) if framework == "mcp" else None,
            "mcp_recovery_server_pid": _read_pid(recovery_pid_file) if framework == "mcp" else None,
        },
        "final_oracle": final_counts,
    }


def _final_ledger_matches_crash_phase(
    ledger: dict[str, Any] | None,
    crash_phase: str,
) -> bool:
    """Validate the durable terminal event expected for the injected crash boundary.

    A provider-side commit followed by worker death is completed by Oracle
    reconciliation, so its terminal journal event is RECONCILE_COMMITTED. A
    framework-acknowledgement loss happens after the runtime commit and must
    retain EXECUTION_COMMITTED instead. Treating both paths as a normal runtime
    completion incorrectly marks successful reconciliation as a failed trial.
    """

    if ledger is None or ledger.get("state") != EffectState.COMMITTED.value:
        return False
    if ledger.get("attempt_count") != 1:
        return False

    event_types = set(ledger.get("event_types", []))
    if crash_phase == "provider_commit_before_local_completion":
        return "RECONCILE_COMMITTED" in event_types and "EXECUTION_COMMITTED" not in event_types
    if crash_phase == "managed_commit_before_framework_ack":
        return "EXECUTION_COMMITTED" in event_types and "RECONCILE_COMMITTED" not in event_types
    return False


def _read_local_effect_snapshot(db_path: Path, effect_key: str) -> dict[str, Any] | None:
    """Read the durable effect state and journal at the framework crash boundary."""

    import sqlite3

    if not db_path.is_file():
        return None
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        row = connection.execute(
            "SELECT effect_id, state, attempt_count, fence, version "
            "FROM pp_effects WHERE effect_key = ?",
            (effect_key,),
        ).fetchone()
        if row is None:
            return None
        events = connection.execute(
            "SELECT type FROM pp_events WHERE effect_id = ? ORDER BY event_id",
            (row["effect_id"],),
        ).fetchall()
        return {
            "effect_id": str(row["effect_id"]),
            "state": str(row["state"]),
            "attempt_count": int(row["attempt_count"]),
            "fence": int(row["fence"]),
            "version": int(row["version"]),
            "event_types": [str(event["type"]) for event in events],
        }
    finally:
        connection.close()


def run_agent_session_reliability_benchmark(
    config: AgentSessionReliabilityBenchmarkConfig,
) -> dict[str, Any]:
    """Crash after a provider commit, reconcile, and resume durable framework state."""

    config.work_dir.mkdir(parents=True, exist_ok=True)
    execution_id = uuid.uuid4().hex
    previous_oracle_config = _configure_oracle(
        # The v1 configuration object has the same Oracle and timeout contract.
        _as_v1_config(config)
    )
    started_at = time.time()
    started = time.perf_counter()
    results: list[dict[str, Any]] = []
    oracle_config_restored = False
    try:
        for framework in config.frameworks:
            scenario = _run_checkpoint_session_recovery(config, framework, execution_id)
            results.append(
                {
                    "framework": framework,
                    "passed": scenario["passed"],
                    "checkpoint_session_recovery": scenario,
                }
            )
    finally:
        _restore_oracle_config(_as_v1_config(config), previous_oracle_config)
        oracle_config_restored = True

    duration = time.perf_counter() - started
    passed = bool(results) and all(item["passed"] for item in results) and oracle_config_restored
    report: dict[str, Any] = {
        "schema_version": 2,
        "report_type": "plugpull_real_agent_session_reliability_benchmark",
        "passed": passed,
        "seed": config.seed,
        "execution_id": execution_id,
        "frameworks": list(config.frameworks),
        "framework_count": len(results),
        "scenario_count_per_framework": 1,
        "expected_provider_effects_per_framework": 1,
        "started_at_unix": started_at,
        "duration_seconds": round(duration, 3),
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "oracle_url": config.oracle_url,
        "oracle_config_restored": oracle_config_restored,
        "results": results,
    }
    report_path = config.work_dir / "agent-session-reliability-report.json"
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    report["report_path"] = str(report_path)
    return report


def _as_v1_config(config: AgentSessionReliabilityBenchmarkConfig) -> Any:
    from plugpull.harness.agent_reliability import AgentReliabilityBenchmarkConfig

    return AgentReliabilityBenchmarkConfig(
        oracle_url=config.oracle_url,
        work_dir=config.work_dir,
        frameworks=config.frameworks,
        seed=config.seed,
        lease_ttl_seconds=config.lease_ttl_seconds,
        process_timeout_seconds=config.process_timeout_seconds,
        http_timeout_seconds=config.http_timeout_seconds,
        amount=config.amount,
    )
