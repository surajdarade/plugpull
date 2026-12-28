"""Crash-point and provider-reconciliation fault matrix runner."""

from __future__ import annotations

import json
import math
import os
import queue
import random
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from plugpull.harness.transport import TcpFaultEvent, TcpFaultProxy


@dataclass(frozen=True, slots=True)
class FaultMatrixConfig:
    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    lease_ttl_seconds: float = 0.2
    process_timeout_seconds: float = 20.0
    http_timeout_seconds: float = 5.0
    eventual_lookup_lag_seconds: float = 60.0
    seed: int | None = None
    storage_writer_coordination: Literal["sqlite_native", "dedicated_queue"] = "sqlite_native"

    def __post_init__(self) -> None:
        values = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
            self.eventual_lookup_lag_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in values):
            raise ValueError("matrix timings must be finite and positive")
        if self.seed is not None and (
            isinstance(self.seed, bool) or not isinstance(self.seed, int)
        ):
            raise ValueError("matrix seed must be an integer or None")
        if self.storage_writer_coordination not in {"sqlite_native", "dedicated_queue"}:
            raise ValueError("unsupported matrix writer coordination")


@dataclass(frozen=True, slots=True)
class FaultMatrixCase:
    case_id: str
    crash_point: str
    lookup_mode: str
    expected_provider_requests: int
    expected_effect_instances: int
    expected_local_state: str


@dataclass(frozen=True, slots=True)
class FaultMatrixScore:
    passed: bool
    expected_provider_requests: int
    actual_provider_requests: int
    expected_effect_instances: int
    actual_effect_instances: int
    expected_local_state: str
    actual_local_state: str
    reconciliation_observed: bool
    oracle_requests_committed_normally: bool
    durable_state_journal_valid: bool
    observed_lookup_status: str | None
    storage_event_types: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class FaultMatrixResult:
    case: FaultMatrixCase
    logical_id: str
    initial_worker_exit_code: int
    recovery_worker_exit_code: int
    transport_event: dict[str, Any] | None
    recovery_event: dict[str, Any]
    oracle_truth: dict[str, Any]
    score: FaultMatrixScore

    def to_dict(self) -> dict[str, Any]:
        return {
            "case": asdict(self.case),
            "logical_id": self.logical_id,
            "initial_worker_exit_code": self.initial_worker_exit_code,
            "recovery_worker_exit_code": self.recovery_worker_exit_code,
            "transport_event": self.transport_event,
            "recovery_event": self.recovery_event,
            "oracle_truth": self.oracle_truth,
            "score": self.score.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class FaultMatrixReport:
    started_at_unix: float
    completed_at_unix: float
    oracle_url: str
    execution_seed: int | None
    storage_writer_coordination: str
    results: tuple[FaultMatrixResult, ...]
    report_path: Path

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(item.score.passed for item in self.results)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": 3,
            "report_type": "crash_point_reconciliation_matrix",
            "started_at_unix": self.started_at_unix,
            "completed_at_unix": self.completed_at_unix,
            "oracle_url": self.oracle_url,
            "execution_seed": self.execution_seed,
            "storage_writer_coordination": self.storage_writer_coordination,
            "passed": self.passed,
            "case_count": len(self.results),
            "results": [item.to_dict() for item in self.results],
        }


class FaultMatrixError(RuntimeError):
    """Raised when a crash-matrix case cannot be executed or verified safely."""


def build_fault_matrix_cases() -> tuple[FaultMatrixCase, ...]:
    """Return the deterministic v3 case plan.

    NOT_FOUND and unsupported lookup observations intentionally resolve to
    NEEDS_HUMAN in the current runtime. The matrix treats that fail-closed result
    as success and verifies that it does not cause a new provider dispatch.
    """

    cases: list[FaultMatrixCase] = [
        FaultMatrixCase(
            case_id="before_dispatch_strong_lookup",
            crash_point="before_dispatch",
            lookup_mode="strong",
            expected_provider_requests=0,
            expected_effect_instances=0,
            expected_local_state="NEEDS_HUMAN",
        )
    ]
    for crash_point in ("after_commit_before_response", "after_response_before_completion"):
        for lookup_mode in ("strong", "eventual", "absent"):
            final_state = "COMMITTED" if lookup_mode == "strong" else "NEEDS_HUMAN"
            cases.append(
                FaultMatrixCase(
                    case_id=f"{crash_point}_{lookup_mode}_lookup",
                    crash_point=crash_point,
                    lookup_mode=lookup_mode,
                    expected_provider_requests=1,
                    expected_effect_instances=1,
                    expected_local_state=final_state,
                )
            )
    cases.extend(
        (
            FaultMatrixCase(
                case_id="during_completion_transaction_strong_lookup",
                crash_point="during_completion_persistence",
                lookup_mode="strong",
                expected_provider_requests=1,
                expected_effect_instances=1,
                expected_local_state="COMMITTED",
            ),
            FaultMatrixCase(
                case_id="after_completion_commit_strong_lookup",
                crash_point="after_completion_commit",
                lookup_mode="strong",
                expected_provider_requests=1,
                expected_effect_instances=1,
                expected_local_state="COMMITTED",
            ),
        )
    )
    return tuple(cases)


def order_fault_matrix_cases(seed: int | None = None) -> tuple[FaultMatrixCase, ...]:
    """Return the v3 plan in a seed-reproducible execution order."""

    cases = list(build_fault_matrix_cases())
    if seed is not None:
        random.Random(seed).shuffle(cases)
    return tuple(cases)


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
        raise FaultMatrixError(f"Cannot reach Oracle at {url}: {exc.reason}") from exc
    with response:
        status = int(response.status)
        response_headers = response.headers
        raw = response.read()

        try:
            decoded = json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            body_prefix = raw[:512]

            content_type = response_headers.get("Content-Type")
            content_length = response_headers.get("Content-Length")
            server = response_headers.get("Server")

            raise FaultMatrixError(
                "Oracle returned invalid JSON response: "
                f"method={method!r}, "
                f"url={url!r}, "
                f"http_status={status}, "
                f"content_type={content_type!r}, "
                f"content_length={content_length!r}, "
                f"server={server!r}, "
                f"body_bytes={len(raw)}, "
                f"body_prefix={body_prefix!r}, "
                f"json_error={exc}"
            ) from exc

        if not isinstance(decoded, dict):
            raise FaultMatrixError(
                f"Oracle endpoint {url} returned a non-object response"
            )

        return status, decoded


def _admin_headers() -> dict[str, str]:
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    return {} if not token else {"X-PP-Admin-Token": token}


def _configure_oracle(config: FaultMatrixConfig, lookup_mode: str) -> None:
    base = config.oracle_url.rstrip("/")
    headers = _admin_headers()
    status, health = _request_json(
        "GET", f"{base}/health", headers=None, timeout=config.http_timeout_seconds
    )
    if status != 200 or health.get("status") != "ok":
        raise FaultMatrixError(f"Oracle health check failed: HTTP {status}, {health!r}")

    status, reset = _request_json(
        "POST",
        f"{base}/admin/reset",
        payload={"preserve_config": True},
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise FaultMatrixError(f"Could not reset Oracle: HTTP {status}, {reset!r}")

    status, configured = _request_json(
        "POST",
        f"{base}/admin/config",
        payload={
            "idempotency_mode": "honor",
            "lookup_mode": lookup_mode,
            "lookup_lag_seconds": (
                config.eventual_lookup_lag_seconds if lookup_mode == "eventual" else 0.0
            ),
            "default_fault": "none",
            "default_delay_seconds": 0.0,
        },
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise FaultMatrixError(f"Could not configure Oracle: HTTP {status}, {configured!r}")


def _reader(stream: Any, output: queue.Queue[str | None]) -> None:
    try:
        for line in stream:
            output.put(line.rstrip("\r\n"))
    finally:
        output.put(None)


def _start_worker(
    *,
    phase: str,
    oracle_url: str,
    logical_id: str,
    database: Path,
    lease_ttl: float,
    crash_point: str,
    source_root: Path,
    failpoint_plan: Path | None = None,
    writer_coordination: str = "sqlite_native",
) -> tuple[subprocess.Popen[str], queue.Queue[str | None]]:
    environment = os.environ.copy()
    environment.pop("PLUGPULL_FAILPOINTS", None)
    old_path = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        str(source_root) if not old_path else str(source_root) + os.pathsep + old_path
    )
    if failpoint_plan is not None:
        environment["PLUGPULL_FAILPOINTS"] = str(failpoint_plan)

    command = [
        sys.executable,
        "-m",
        "plugpull.harness.matrix_worker",
        "--phase",
        phase,
        "--oracle-url",
        oracle_url,
        "--logical-id",
        logical_id,
        "--database",
        str(database),
        "--lease-ttl",
        str(lease_ttl),
        "--crash-point",
        crash_point,
        "--writer-coordination",
        writer_coordination,
    ]
    process = subprocess.Popen(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
        env=environment,
    )
    assert process.stdout is not None
    output: queue.Queue[str | None] = queue.Queue()
    threading.Thread(target=_reader, args=(process.stdout, output), daemon=True).start()
    return process, output


def _wait_event(
    process: subprocess.Popen[str],
    output: queue.Queue[str | None],
    *,
    event_name: str,
    timeout: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    seen: list[str] = []
    while time.monotonic() < deadline:
        try:
            line = output.get(timeout=min(0.2, max(0.01, deadline - time.monotonic())))
        except queue.Empty:
            if process.poll() is not None:
                break
            continue
        if line is None:
            break
        seen.append(line)
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and value.get("event") == event_name:
            return value
    exit_code = process.poll()
    if exit_code is None:
        process.kill()
        exit_code = process.wait(timeout=5)
    raise FaultMatrixError(
        f"Worker PID {process.pid} did not emit {event_name!r}; "
        f"exit_code={exit_code}, output={seen!r}"
    )


def _transport_event_for_case(
    case: FaultMatrixCase,
    logical_id: str,
    proxy: TcpFaultProxy,
    timeout: float,
) -> TcpFaultEvent | None:
    if case.crash_point == "before_dispatch":
        return None
    expected_action = (
        "tcp_rst_after_upstream_success"
        if case.crash_point == "after_commit_before_response"
        else "upstream_response_forwarded"
    )
    event = proxy.wait_for_event(
        logical_id=logical_id,
        timeout=timeout,
        action=expected_action,
    )
    if event.upstream_status != 200:
        raise FaultMatrixError(f"Proxy event did not follow HTTP 200: {event.to_dict()!r}")
    if case.crash_point == "after_commit_before_response":
        if event.downstream_response_bytes != 0:
            raise FaultMatrixError("TCP reset case forwarded response bytes downstream")
    elif event.downstream_response_bytes <= 0:
        raise FaultMatrixError("Response-delivery case forwarded no response bytes")
    return event


def _run_initial_worker(
    *,
    case: FaultMatrixCase,
    logical_id: str,
    database: Path,
    proxy: TcpFaultProxy,
    config: FaultMatrixConfig,
    root: Path,
) -> tuple[int, int, TcpFaultEvent | None]:
    failpoint_name = {
        "during_completion_persistence": "complete.mid_txn",
        "after_completion_commit": "complete.after_commit",
    }.get(case.crash_point)
    plan_path: Path | None = None
    if failpoint_name is not None:
        plan_path = root / f"{case.case_id}-failpoints.json"
        plan_path.write_text(
            json.dumps(
                {"failpoints": [{"point": failpoint_name, "hit": 1, "action": "KILL"}]},
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    process, output = _start_worker(
        phase="initial",
        oracle_url=proxy.url,
        logical_id=logical_id,
        database=database,
        lease_ttl=config.lease_ttl_seconds,
        crash_point=case.crash_point,
        source_root=Path(__file__).resolve().parents[2],
        failpoint_plan=plan_path,
        writer_coordination=config.storage_writer_coordination,
    )

    if case.crash_point in {
        "before_dispatch",
        "after_commit_before_response",
        "after_response_before_completion",
    }:
        event = _wait_event(
            process,
            output,
            event_name="crash_point",
            timeout=config.process_timeout_seconds,
        )
        if event.get("stage") != case.crash_point:
            process.kill()
            process.wait(timeout=5)
            raise FaultMatrixError(f"Unexpected crash stage: {event!r}")
        transport_event = _transport_event_for_case(
            case, logical_id, proxy, config.process_timeout_seconds
        )
        if process.poll() is None:
            process.kill()
        exit_code = process.wait(timeout=5)
    else:
        # The worker self-terminates inside the requested SQLite transaction
        # boundary using PlugPull's real os._exit failpoint action.
        try:
            exit_code = process.wait(timeout=config.process_timeout_seconds)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise FaultMatrixError(
                f"Worker PID {process.pid} did not hit failpoint {failpoint_name!r}"
            ) from None
        transport_event = _transport_event_for_case(
            case, logical_id, proxy, config.process_timeout_seconds
        )
        if exit_code == 0:
            raise FaultMatrixError(
                f"Worker completed normally; expected failpoint kill at {failpoint_name!r}"
            )

    if exit_code == 0:
        raise FaultMatrixError(f"Worker was not terminated at crash point {case.crash_point!r}")
    return process.pid, exit_code, transport_event


def _run_recovery_worker(
    *,
    case: FaultMatrixCase,
    logical_id: str,
    database: Path,
    oracle_url: str,
    config: FaultMatrixConfig,
) -> tuple[int, int, dict[str, Any]]:
    process, output = _start_worker(
        phase="recover",
        oracle_url=oracle_url,
        logical_id=logical_id,
        database=database,
        lease_ttl=config.lease_ttl_seconds,
        crash_point=case.crash_point,
        source_root=Path(__file__).resolve().parents[2],
        writer_coordination=config.storage_writer_coordination,
    )
    event = _wait_event(
        process,
        output,
        event_name="completed",
        timeout=config.process_timeout_seconds,
    )
    try:
        exit_code = process.wait(timeout=5)
    except subprocess.TimeoutExpired as exc:
        diagnostics: list[str] = []
        while True:
            try:
                line = output.get_nowait()
            except queue.Empty:
                break
            if line is not None:
                diagnostics.append(line)
        process.kill()
        process.wait(timeout=5)
        raise FaultMatrixError(
            f"Recovery worker PID {process.pid} emitted completion but did not exit; "
            f"output={diagnostics!r}"
        ) from exc
    if exit_code != 0:
        raise FaultMatrixError(f"Recovery worker exited {exit_code}: {event!r}")
    return process.pid, exit_code, event


def _score_case(
    case: FaultMatrixCase,
    truth: dict[str, Any],
    recovery_event: dict[str, Any],
) -> FaultMatrixScore:
    counts = truth.get("logical_effect_counts")
    requests = truth.get("requests")
    if not isinstance(counts, dict) or not isinstance(requests, list):
        raise FaultMatrixError("Oracle truth response lacks counts or request records")
    actual_effects = counts.get(recovery_event.get("logical_id"), 0)
    if isinstance(actual_effects, bool) or not isinstance(actual_effects, int):
        raise FaultMatrixError("Oracle effect count has an invalid type")

    matching_requests = [
        request
        for request in requests
        if isinstance(request, dict)
        and request.get("logical_id") == recovery_event.get("logical_id")
    ]
    actual_requests = len(matching_requests)
    oracle_requests_committed_normally = all(
        request.get("fault_mode") == "none"
        and request.get("outcome") == "COMMITTED"
        and request.get("response_status") == 200
        and isinstance(request.get("idempotency_key"), str)
        and bool(request.get("idempotency_key"))
        for request in matching_requests
    )

    actual_state = recovery_event.get("local_state")
    trace = recovery_event.get("reconciliation_trace")
    reconciliation_observed = isinstance(trace, list) and any(
        isinstance(item, dict) and item.get("event") == "provider_lookup_completed"
        for item in trace
    )
    lookup_event = (
        next(
            (
                item
                for item in trace
                if isinstance(item, dict) and item.get("event") == "provider_lookup_completed"
            ),
            None,
        )
        if isinstance(trace, list)
        else None
    )
    raw_lookup_status = None if lookup_event is None else lookup_event.get("lookup_status")
    observed_lookup_status = raw_lookup_status if isinstance(raw_lookup_status, str) else None

    expected_lookup_status: str | None
    if case.crash_point == "after_completion_commit":
        expected_lookup_status = None
    elif case.lookup_mode == "absent":
        expected_lookup_status = "UNSUPPORTED"
    elif case.lookup_mode == "eventual" or case.crash_point == "before_dispatch":
        expected_lookup_status = "NOT_FOUND"
    else:
        expected_lookup_status = "FOUND"

    storage_events = recovery_event.get("storage_events")
    storage_event_type_values: list[str] = []
    if isinstance(storage_events, list):
        for item in storage_events:
            if isinstance(item, dict):
                event_type = item.get("type")
                if isinstance(event_type, str):
                    storage_event_type_values.append(event_type)
    storage_event_types = tuple(storage_event_type_values)
    if case.crash_point == "after_completion_commit":
        durable_state_journal_valid = "EXECUTION_COMMITTED" in storage_event_types
    else:
        expected_reconcile_event = (
            "RECONCILE_COMMITTED"
            if case.expected_local_state == "COMMITTED"
            else "RECONCILE_NEEDS_HUMAN"
        )
        durable_state_journal_valid = (
            "LEASE_EXPIRED" in storage_event_types
            and expected_reconcile_event in storage_event_types
        )

    needs_lookup = case.crash_point != "after_completion_commit"
    checks = {
        "provider request count": actual_requests == case.expected_provider_requests,
        "provider effect count": actual_effects == case.expected_effect_instances,
        "provider requests committed normally": oracle_requests_committed_normally,
        "recovered local state": actual_state == case.expected_local_state,
        "reconciliation observation": reconciliation_observed == needs_lookup,
        "provider lookup status": observed_lookup_status == expected_lookup_status,
        "durable state journal": durable_state_journal_valid,
    }
    failures = [label for label, ok in checks.items() if not ok]
    return FaultMatrixScore(
        passed=not failures,
        expected_provider_requests=case.expected_provider_requests,
        actual_provider_requests=actual_requests,
        expected_effect_instances=case.expected_effect_instances,
        actual_effect_instances=actual_effects,
        expected_local_state=case.expected_local_state,
        actual_local_state=str(actual_state),
        reconciliation_observed=reconciliation_observed,
        oracle_requests_committed_normally=oracle_requests_committed_normally,
        durable_state_journal_valid=durable_state_journal_valid,
        observed_lookup_status=observed_lookup_status,
        storage_event_types=storage_event_types,
        reason=(
            "Oracle truth, provider lookup, and durable recovery journal match the matrix contract."
            if not failures
            else "Failed checks: " + ", ".join(failures)
        ),
    )


def _run_case(
    *,
    case: FaultMatrixCase,
    config: FaultMatrixConfig,
    root: Path,
    proxy: TcpFaultProxy,
) -> FaultMatrixResult:
    _configure_oracle(config, case.lookup_mode)
    logical_id = f"plugpull-fault-matrix:{case.case_id}:{uuid.uuid4().hex}"
    database = root / f"{case.case_id}.sqlite3"
    first_pid, first_exit, transport_event = _run_initial_worker(
        case=case,
        logical_id=logical_id,
        database=database,
        proxy=proxy,
        config=config,
        root=root,
    )

    # Recovery latency includes lease-expiry wait, worker startup, provider lookup,
    # reconciliation, and the durable local-state read.
    recovery_started = time.perf_counter()
    # The controller, not the worker, waits for lease expiry after a hard crash.
    # A post-completion-commit crash already has terminal durable state and does
    # not need a lease-expiry delay before recovery.
    if case.crash_point != "after_completion_commit":
        time.sleep(config.lease_ttl_seconds * 1.25 + 0.02)
    recovery_pid, recovery_exit, recovery_event = _run_recovery_worker(
        case=case,
        logical_id=logical_id,
        database=database,
        oracle_url=config.oracle_url,
        config=config,
    )
    recovery_event["controller_recovery_latency_ms"] = round(
        (time.perf_counter() - recovery_started) * 1_000, 3
    )
    status, truth = _request_json(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/truth?logical_id={logical_id}",
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise FaultMatrixError(f"Cannot retrieve Oracle truth: HTTP {status}, {truth!r}")
    score = _score_case(case, truth, recovery_event)
    return FaultMatrixResult(
        case=case,
        logical_id=logical_id,
        initial_worker_exit_code=first_exit,
        recovery_worker_exit_code=recovery_exit,
        transport_event=None if transport_event is None else transport_event.to_dict(),
        recovery_event=recovery_event,
        oracle_truth=truth,
        score=score,
    )


def run_fault_matrix(config: FaultMatrixConfig) -> FaultMatrixReport:
    """Run the v3 crash-point and provider-reconciliation matrix."""

    parsed = urlsplit(config.oracle_url)
    upstream_host = parsed.hostname
    if parsed.scheme != "http" or upstream_host is None:
        raise FaultMatrixError("Fault Matrix v3 currently requires an http:// Oracle URL")
    if parsed.path not in {"", "/"} or parsed.query or parsed.fragment:
        raise FaultMatrixError("Oracle URL must not contain a path, query, or fragment")
    try:
        upstream_port = parsed.port or 80
    except ValueError as exc:
        raise FaultMatrixError(f"Invalid Oracle URL port: {config.oracle_url!r}") from exc

    started = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    root = config.work_dir / f"matrix-{uuid.uuid4().hex}"
    root.mkdir(parents=True, exist_ok=False)
    results: list[FaultMatrixResult] = []
    proxy = TcpFaultProxy(
        upstream_host=upstream_host,
        upstream_port=upstream_port,
        io_timeout_seconds=config.http_timeout_seconds,
    )
    with proxy:
        for case in order_fault_matrix_cases(config.seed):
            results.append(_run_case(case=case, config=config, root=root, proxy=proxy))

    report_path = root / "fault-matrix-report.json"
    report = FaultMatrixReport(
        started_at_unix=started,
        completed_at_unix=time.time(),
        oracle_url=config.oracle_url,
        execution_seed=config.seed,
        storage_writer_coordination=config.storage_writer_coordination,
        results=tuple(results),
        report_path=report_path,
    )
    report_path.write_text(
        json.dumps(report.to_dict(), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return report
