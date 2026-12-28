"""Deterministic crash/recovery benchmark for real agent framework adapters."""

from __future__ import annotations

import json
import math
import os
import platform
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plugpull.core.state_machine import EffectState
from plugpull.core.types import ClaimDenial
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage

AgentFramework = Literal["langgraph", "openai-agents", "mcp"]
_ALLOWED_FRAMEWORKS = {"langgraph", "openai-agents", "mcp"}


class AgentReliabilityBenchmarkError(RuntimeError):
    """Raised when a real-agent benchmark scenario cannot be scored safely."""


@dataclass(frozen=True, slots=True)
class AgentReliabilityBenchmarkConfig:
    """Configuration for deterministic agent-tool process crash/recovery tests."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    frameworks: tuple[AgentFramework, ...] = ("langgraph", "openai-agents", "mcp")
    seed: int = 20261228
    lease_ttl_seconds: float = 0.35
    process_timeout_seconds: float = 30.0
    http_timeout_seconds: float = 10.0
    amount: float = 42.0

    def __post_init__(self) -> None:
        if not isinstance(self.oracle_url, str) or not self.oracle_url.startswith("http"):
            raise ValueError("oracle_url must be an HTTP(S) URL")
        if not self.frameworks:
            raise ValueError("frameworks must contain at least one framework")
        if len(set(self.frameworks)) != len(self.frameworks):
            raise ValueError("frameworks must not contain duplicates")
        if any(item not in _ALLOWED_FRAMEWORKS for item in self.frameworks):
            raise ValueError(f"frameworks must be selected from {sorted(_ALLOWED_FRAMEWORKS)}")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("seed must be an integer")
        timings = (self.lease_ttl_seconds, self.process_timeout_seconds, self.http_timeout_seconds)
        if any(not math.isfinite(value) or value <= 0 for value in timings):
            raise ValueError("benchmark timing values must be finite and positive")
        if not math.isfinite(self.amount) or self.amount <= 0:
            raise ValueError("amount must be finite and positive")


@dataclass(frozen=True, slots=True)
class AgentWorkerResult:
    return_code: int
    elapsed_ms: float
    output: dict[str, Any] | None
    stdout: str
    stderr: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_agent_frameworks(raw: str) -> tuple[AgentFramework, ...]:
    """Parse a unique, comma-separated list of supported framework adapters."""

    values = tuple(item.strip() for item in raw.split(",") if item.strip())
    if not values:
        raise ValueError("agent frameworks must be comma-separated names")
    if len(set(values)) != len(values):
        raise ValueError("agent frameworks must not contain duplicates")
    unknown = set(values) - _ALLOWED_FRAMEWORKS
    if unknown:
        raise ValueError(f"unsupported agent frameworks: {sorted(unknown)}")
    return cast(tuple[AgentFramework, ...], values)


def _request_json(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    request = Request(url, headers=headers or {}, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except (URLError, OSError) as exc:
        raise AgentReliabilityBenchmarkError(
            f"Cannot reach Oracle endpoint {url}: {type(exc).__name__}"
        ) from exc
    with response:
        raw = response.read()
        try:
            decoded = json.loads(raw) if raw else {}
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise AgentReliabilityBenchmarkError(
                f"Oracle endpoint {url} returned invalid JSON"
            ) from exc
        if not isinstance(decoded, dict):
            raise AgentReliabilityBenchmarkError(
                f"Oracle endpoint {url} returned a non-object response"
            )
        return int(response.status), decoded


def _admin_headers() -> dict[str, str]:
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    return {} if not token else {"X-PP-Admin-Token": token}


def _post_json(
    url: str,
    payload: dict[str, Any],
    *,
    headers: dict[str, str],
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    request = Request(
        url,
        data=body,
        headers={**headers, "Content-Type": "application/json"},
        method="POST",
    )
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except (URLError, OSError) as exc:
        raise AgentReliabilityBenchmarkError(
            f"Oracle POST {url} failed: {type(exc).__name__}"
        ) from exc
    with response:
        raw = response.read()
        try:
            decoded = json.loads(raw) if raw else {}
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise AgentReliabilityBenchmarkError(
                f"Oracle POST {url} returned invalid JSON"
            ) from exc
        if not isinstance(decoded, dict):
            raise AgentReliabilityBenchmarkError(
                f"Oracle POST {url} returned a non-object response"
            )
        return int(response.status), decoded


def _configure_oracle(config: AgentReliabilityBenchmarkConfig) -> dict[str, Any]:
    """Apply deterministic benchmark settings and return the prior Oracle config.

    The previous provider configuration is restored after the benchmark. Existing
    Oracle requests/effects are never deleted; each benchmark invocation uses a
    unique durable identity namespace so repeated runs cannot collide.
    """

    headers = _admin_headers()
    health_status, health = _request_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/health",
        timeout=config.http_timeout_seconds,
    )
    if health_status != 200 or health.get("status") != "ok":
        raise AgentReliabilityBenchmarkError(
            f"Oracle health check failed: HTTP {health_status}"
        )

    config_status, current = _request_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    previous = current.get("config")
    if config_status != 200 or not isinstance(previous, dict):
        raise AgentReliabilityBenchmarkError(
            f"Cannot read Oracle configuration (HTTP {config_status}); "
            "check PLUGPULL_ORACLE_ADMIN_TOKEN and admin permissions."
        )

    deterministic_config = {
        "idempotency_mode": "honor",
        "lookup_mode": "strong",
        "lookup_lag_seconds": 0.0,
        "default_fault": "none",
        "default_delay_seconds": 0.0,
    }
    status, decoded = _post_json(
        f"{config.oracle_url.rstrip('/')}/admin/config",
        deterministic_config,
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or decoded.get("status") != "configured":
        raise AgentReliabilityBenchmarkError(
            f"Oracle benchmark configuration failed: HTTP {status}"
        )
    return previous


def _restore_oracle_config(
    config: AgentReliabilityBenchmarkConfig,
    previous: dict[str, Any],
) -> None:
    """Restore the provider simulator configuration that preceded the run."""

    status, decoded = _post_json(
        f"{config.oracle_url.rstrip('/')}/admin/config",
        previous,
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or decoded.get("status") != "configured":
        raise AgentReliabilityBenchmarkError(
            f"Oracle configuration restore failed: HTTP {status}"
        )


def _oracle_truth(
    oracle_url: str,
    logical_id: str,
    *,
    timeout: float,
) -> dict[str, Any]:
    query = urlencode({"logical_id": logical_id})
    headers: dict[str, str] = {}
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    if token:
        headers["X-PP-Admin-Token"] = token
    status, truth = _request_json(
        "GET",
        f"{oracle_url.rstrip('/')}/admin/truth?{query}",
        headers=headers,
        timeout=timeout,
    )
    if status != 200:
        raise AgentReliabilityBenchmarkError(
            f"Oracle truth endpoint returned HTTP {status}; ensure the benchmark process has "
            "PLUGPULL_ORACLE_ADMIN_TOKEN set when the Oracle requires admin authentication."
        )
    return truth


def _oracle_lookup(
    oracle_url: str,
    logical_id: str,
    *,
    timeout: float,
) -> dict[str, Any]:
    query = urlencode({"logical_id": logical_id})
    status, observation = _request_json(
        "GET", f"{oracle_url.rstrip('/')}/lookup?{query}", timeout=timeout
    )
    if status != 200:
        raise AgentReliabilityBenchmarkError(f"Oracle lookup returned HTTP {status}")
    return observation


def _run_worker(
    config: AgentReliabilityBenchmarkConfig,
    *,
    framework: AgentFramework,
    mode: Literal["baseline", "crash", "replay"],
    db_path: Path,
    run_id: str,
    effect_key: str,
    order_id: str,
) -> AgentWorkerResult:
    command = [
        sys.executable,
        "-m",
        "plugpull.harness.agent_worker",
        "--framework",
        framework,
        "--mode",
        mode,
        "--db-path",
        str(db_path.resolve()),
        "--oracle-url",
        config.oracle_url,
        "--run-id",
        run_id,
        "--effect-key",
        effect_key,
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
        raise AgentReliabilityBenchmarkError(
            f"{framework} {mode} worker exceeded {config.process_timeout_seconds}s"
        ) from exc
    elapsed_ms = (time.perf_counter() - started) * 1_000
    output: dict[str, Any] | None = None
    for line in reversed(completed.stdout.splitlines()):
        try:
            candidate = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict):
            output = candidate
            break
    return AgentWorkerResult(
        return_code=completed.returncode,
        elapsed_ms=elapsed_ms,
        output=output,
        stdout=completed.stdout[-4_000:],
        stderr=completed.stderr[-4_000:],
    )


def _reconcile_after_crash(
    db_path: Path,
    *,
    run_id: str,
    logical_id: str,
    oracle_url: str,
    lease_ttl_seconds: float,
    http_timeout_seconds: float,
) -> dict[str, Any]:
    # Wait beyond the crashed process's lease, then let the runtime invalidate
    # its old fence before consulting independent provider ground truth.
    recovery_started = time.perf_counter()
    lease_wait_seconds = lease_ttl_seconds + 0.15
    time.sleep(lease_wait_seconds)
    reconciliation_started = time.perf_counter()
    storage = SQLiteStorage(db_path, settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id="real-agent-benchmark-reconciler",
        lease_ttl=max(5.0, lease_ttl_seconds),
    )
    try:
        expired = runtime.expire_stale_executions(limit=100)
        due = [record for record in storage.due_work(limit=100) if record.run_id == run_id]
        unknown = [record for record in due if record.state is EffectState.UNKNOWN]
        if len(unknown) != 1:
            raise AgentReliabilityBenchmarkError(
                f"Expected one UNKNOWN effect after crash; found {len(unknown)} "
                f"(expired_leases={expired})"
            )
        record = unknown[0]
        observation = _oracle_lookup(
            oracle_url,
            logical_id,
            timeout=http_timeout_seconds,
        )
        reconciled = runtime.reconcile_lookup(
            record.effect_id,
            observation,
            expected_logical_id=record.effect_key,
            reconcile_ttl=5.0,
        )
        if isinstance(reconciled, ClaimDenial):
            raise AgentReliabilityBenchmarkError(
                f"Oracle reconciliation claim was rejected: {reconciled.reason}"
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
            "reconciliation_ms": round(
                (time.perf_counter() - reconciliation_started) * 1_000, 3
            ),
            "recovery_total_ms": round(
                (time.perf_counter() - recovery_started) * 1_000, 3
            ),
        }
    finally:
        storage.close()


def _truth_counts(truth: dict[str, Any]) -> dict[str, int]:
    requests = truth.get("request_count")
    effects = truth.get("effect_instance_count")
    if not isinstance(requests, int) or not isinstance(effects, int):
        raise AgentReliabilityBenchmarkError("Oracle truth omitted request/effect counts")
    return {"provider_requests": requests, "effect_instances": effects}


def _run_baseline(
    config: AgentReliabilityBenchmarkConfig,
    framework: AgentFramework,
    execution_id: str,
) -> dict[str, Any]:
    scenario = "baseline"
    run_id = f"plugpull-agent-reliability-v1:{execution_id}:{config.seed}:{framework}:{scenario}"
    effect_key = f"refund-order:{execution_id}:{config.seed}:{framework}:{scenario}"
    order_id = f"agent-benchmark-{execution_id}-{config.seed}-{framework}-baseline"
    db_path = (
        config.work_dir
        / "runtime"
        / execution_id
        / f"agent-reliability-{framework}-baseline.sqlite3"
    )
    db_path.parent.mkdir(parents=True, exist_ok=True)

    worker = _run_worker(
        config,
        framework=framework,
        mode="baseline",
        db_path=db_path,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
    )
    truth = _oracle_truth(
        config.oracle_url,
        _durable_logical_id(run_id, effect_key),
        timeout=config.http_timeout_seconds,
    )
    counts = _truth_counts(truth)
    passed = (
        worker.return_code == 0
        and worker.output is not None
        and worker.output.get("status") == "completed"
        and counts["provider_requests"] == 1
        and counts["effect_instances"] == 1
    )
    return {
        "scenario": scenario,
        "passed": passed,
        "worker": worker.to_dict(),
        "oracle": counts,
    }


def _durable_logical_id(run_id: str, effect_key: str) -> str:
    # Mirrors ManagedTool._durable_effect_key's public identity contract.
    # Keep the tuple shape, canonical JSON encoding and tool scope in sync with
    # the ManagedTool construction in agent_worker.py / agent_mcp_server.py.
    identity = json.dumps(
        [
            run_id,
            "agent/reliability-benchmark/payments",
            "payments.refund",
            effect_key,
        ],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return f"plugpull-tool-v1:{identity}"


def _run_crash_recovery(
    config: AgentReliabilityBenchmarkConfig,
    framework: AgentFramework,
    execution_id: str,
) -> dict[str, Any]:
    scenario = "crash-after-provider-commit"
    run_id = f"plugpull-agent-reliability-v1:{execution_id}:{config.seed}:{framework}:{scenario}"
    effect_key = f"refund-order:{execution_id}:{config.seed}:{framework}:{scenario}"
    order_id = f"agent-benchmark-{execution_id}-{config.seed}-{framework}-crash"
    db_path = (
        config.work_dir
        / "runtime"
        / execution_id
        / f"agent-reliability-{framework}-crash.sqlite3"
    )
    db_path.parent.mkdir(parents=True, exist_ok=True)
    logical_id = _durable_logical_id(run_id, effect_key)

    crashed_worker = _run_worker(
        config,
        framework=framework,
        mode="crash",
        db_path=db_path,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
    )
    # Python framework workers terminate themselves with 86. The MCP client
    # process survives its server subprocess dying, so it reports a broken
    # stdio exchange as transport_interrupted instead.
    crash_observed = (
        crashed_worker.return_code == 86
        if framework != "mcp"
        else (
            crashed_worker.return_code == 0
            and crashed_worker.output is not None
            and crashed_worker.output.get("status") == "transport_interrupted"
        )
    )

    pre_reconcile_truth = _oracle_truth(
        config.oracle_url,
        logical_id,
        timeout=config.http_timeout_seconds,
    )
    pre_counts = _truth_counts(pre_reconcile_truth)
    if not crash_observed or pre_counts != {"provider_requests": 1, "effect_instances": 1}:
        return {
            "scenario": scenario,
            "passed": False,
            "crash_observed": crash_observed,
            "crash_worker": crashed_worker.to_dict(),
            "pre_reconciliation_oracle": pre_counts,
            "reconciliation": None,
            "reconciliation_error": (
                "Expected worker crash after exactly one provider commit; "
                f"crash_observed={crash_observed}, oracle_counts={pre_counts}"
            ),
            "replay_worker": None,
            "replay_suppressed": False,
            "final_oracle": None,
        }

    try:
        reconciliation = _reconcile_after_crash(
            db_path,
            run_id=run_id,
            logical_id=logical_id,
            oracle_url=config.oracle_url,
            lease_ttl_seconds=config.lease_ttl_seconds,
            http_timeout_seconds=config.http_timeout_seconds,
        )
    except AgentReliabilityBenchmarkError as exc:
        return {
            "scenario": scenario,
            "passed": False,
            "crash_observed": crash_observed,
            "crash_worker": crashed_worker.to_dict(),
            "pre_reconciliation_oracle": pre_counts,
            "reconciliation": None,
            "reconciliation_error": str(exc),
            "replay_worker": None,
            "replay_suppressed": False,
            "final_oracle": None,
        }

    replay_worker = _run_worker(
        config,
        framework=framework,
        mode="replay",
        db_path=db_path,
        run_id=run_id,
        effect_key=effect_key,
        order_id=order_id,
    )
    final_truth = _oracle_truth(
        config.oracle_url,
        logical_id,
        timeout=config.http_timeout_seconds,
    )
    final_counts = _truth_counts(final_truth)
    replay_suppressed = (
        replay_worker.return_code == 0
        and replay_worker.output is not None
        and replay_worker.output.get("status") == "replay_suppressed"
    )
    passed = (
        crash_observed
        and pre_counts == {"provider_requests": 1, "effect_instances": 1}
        and reconciliation.get("state") == EffectState.COMMITTED.value
        and reconciliation.get("oracle_lookup_status") == "FOUND"
        and reconciliation.get("oracle_effect_count") == 1
        and replay_suppressed
        and final_counts == {"provider_requests": 1, "effect_instances": 1}
    )
    return {
        "scenario": scenario,
        "passed": passed,
        "crash_observed": crash_observed,
        "crash_worker": crashed_worker.to_dict(),
        "pre_reconciliation_oracle": pre_counts,
        "reconciliation": reconciliation,
        "replay_worker": replay_worker.to_dict(),
        "replay_suppressed": replay_suppressed,
        "final_oracle": final_counts,
    }


def run_agent_reliability_benchmark(
    config: AgentReliabilityBenchmarkConfig,
) -> dict[str, Any]:
    """Run baseline and hard-crash recovery workflows through selected SDKs.

    Each framework is exercised through its real tool execution pipeline using
    deterministic scripted/model-less inputs. No external LLM API calls are made.
    The Oracle remains independent provider ground truth. Each invocation receives
    a unique durable identity namespace so the same seed/work directory can be
    rerun without colliding with earlier Oracle or SQLite records.
    """

    config.work_dir.mkdir(parents=True, exist_ok=True)
    execution_id = uuid.uuid4().hex
    previous_oracle_config = _configure_oracle(config)
    started_at = time.time()
    started = time.perf_counter()
    framework_results: list[dict[str, Any]] = []
    try:
        for framework in config.frameworks:
            baseline = _run_baseline(config, framework, execution_id)
            crash_recovery = _run_crash_recovery(config, framework, execution_id)
            framework_results.append(
                {
                    "framework": framework,
                    "passed": baseline["passed"] and crash_recovery["passed"],
                    "baseline": baseline,
                    "crash_recovery": crash_recovery,
                }
            )
    finally:
        _restore_oracle_config(config, previous_oracle_config)

    duration_seconds = time.perf_counter() - started
    passed = bool(framework_results) and all(item["passed"] for item in framework_results)
    report: dict[str, Any] = {
        "schema_version": 1,
        "report_type": "plugpull_real_agent_reliability_benchmark",
        "passed": passed,
        "seed": config.seed,
        "execution_id": execution_id,
        "frameworks": list(config.frameworks),
        "expected_provider_effects_per_framework": 2,
        "scenario_count_per_framework": 2,
        "framework_count": len(framework_results),
        "started_at_unix": started_at,
        "duration_seconds": round(duration_seconds, 3),
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "oracle_url": config.oracle_url,
        "oracle_config_restored": True,
        "results": framework_results,
    }
    report_path = config.work_dir / "agent-reliability-report.json"
    report_path.write_text(
        json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    report["report_path"] = str(report_path)
    return report
