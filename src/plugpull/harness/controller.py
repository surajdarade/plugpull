"""Outside-plane controller for real subprocess crash/restart experiments."""

from __future__ import annotations

import json
import math
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from plugpull.harness.scorer import ScenarioScore, score_oracle_truth
from plugpull.harness.transport import TcpFaultProxy


@dataclass(frozen=True, slots=True)
class HarnessConfig:
    """Execution limits for one two-SUT crash comparison."""

    oracle_url: str = "http://127.0.0.1:8765"
    work_dir: Path = Path("plugpull-runs")
    lease_ttl_seconds: float = 0.5
    process_timeout_seconds: float = 20.0
    http_timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        numeric_values = (
            self.lease_ttl_seconds,
            self.process_timeout_seconds,
            self.http_timeout_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in numeric_values):
            raise ValueError("lease and timeout values must be finite and positive")


@dataclass(frozen=True, slots=True)
class ScenarioResult:
    name: str
    logical_id: str
    first_worker_pid: int
    first_worker_exit_code: int
    recovery_worker_pid: int
    recovery_worker_exit_code: int
    transport_event: dict[str, Any]
    score: ScenarioScore
    oracle_truth: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["score"] = self.score.to_dict()
        return value


@dataclass(frozen=True, slots=True)
class HarnessReport:
    started_at_unix: float
    completed_at_unix: float
    oracle_url: str
    transport_mode: str
    results: tuple[ScenarioResult, ...]
    report_path: Path

    @property
    def passed(self) -> bool:
        return all(result.score.passed for result in self.results)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": 2,
            "started_at_unix": self.started_at_unix,
            "completed_at_unix": self.completed_at_unix,
            "oracle_url": self.oracle_url,
            "transport_mode": self.transport_mode,
            "passed": self.passed,
            "results": [result.to_dict() for result in self.results],
        }


class HarnessError(RuntimeError):
    """Raised when the controller cannot safely complete an experiment."""


def _oracle_request(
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
        raise HarnessError(f"Cannot reach Effect Oracle at {url}: {exc.reason}") from exc
    with response:
        raw = response.read()
        decoded = json.loads(raw) if raw else {}
        if not isinstance(decoded, dict):
            raise HarnessError(f"Oracle endpoint {url} returned a non-object response")
        return int(response.status), decoded


def _admin_headers() -> dict[str, str]:
    token = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
    return {} if not token else {"X-PP-Admin-Token": token}


def _reader_thread(
    stream: Any,
    events: queue.Queue[str | None],
) -> None:
    try:
        for line in stream:
            events.put(line.rstrip("\r\n"))
    finally:
        events.put(None)


def _start_worker(
    *,
    mode: str,
    phase: str,
    oracle_url: str,
    logical_id: str,
    database: Path,
    lease_ttl: float,
) -> tuple[subprocess.Popen[str], queue.Queue[str | None]]:
    source_root = str(Path(__file__).resolve().parents[2])
    environment = os.environ.copy()
    # This controlled experiment owns its crash plan; ambient failpoints would
    # make child-process behavior non-deterministic.
    environment.pop("PLUGPULL_FAILPOINTS", None)
    existing_pythonpath = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        source_root if not existing_pythonpath else source_root + os.pathsep + existing_pythonpath
    )
    command = [
        sys.executable,
        "-m",
        "plugpull.harness.worker",
        "--mode",
        mode,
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
    messages: queue.Queue[str | None] = queue.Queue()
    reader = threading.Thread(target=_reader_thread, args=(process.stdout, messages), daemon=True)
    reader.start()
    return process, messages


def _wait_for_event(
    process: subprocess.Popen[str],
    messages: queue.Queue[str | None],
    *,
    expected_event: str,
    timeout: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    output: list[str] = []
    while time.monotonic() < deadline:
        try:
            line = messages.get(timeout=min(0.2, max(0.01, deadline - time.monotonic())))
        except queue.Empty:
            if process.poll() is not None:
                break
            continue
        if line is None:
            break
        output.append(line)
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict) and event.get("event") == expected_event:
            return event

    exit_code = process.poll()
    if exit_code is None:
        process.kill()
        exit_code = process.wait(timeout=5)
    raise HarnessError(
        f"Worker PID {process.pid} did not emit {expected_event!r}; "
        f"exit_code={exit_code}, output={output!r}"
    )


def _kill_at_crash_point(
    *,
    mode: str,
    request_url: str,
    logical_id: str,
    database: Path,
    config: HarnessConfig,
    proxy: TcpFaultProxy,
) -> tuple[int, int, dict[str, Any]]:
    process, messages = _start_worker(
        mode=mode,
        phase="initial",
        oracle_url=request_url,
        logical_id=logical_id,
        database=database,
        lease_ttl=config.lease_ttl_seconds,
    )
    worker_event = _wait_for_event(
        process,
        messages,
        expected_event="crash_point",
        timeout=config.process_timeout_seconds,
    )
    try:
        if worker_event.get("transport_outcome") != "tcp_connection_reset":
            raise HarnessError(f"Worker did not observe the expected TCP reset: {worker_event!r}")
        transport_event = proxy.wait_for_drop(
            logical_id=logical_id,
            timeout=config.process_timeout_seconds,
        )
        if transport_event.upstream_status < 200 or transport_event.upstream_status >= 300:
            raise HarnessError(
                "TCP proxy reset was not preceded by a successful upstream response: "
                f"{transport_event.to_dict()!r}"
            )
    except Exception:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        raise
    first_pid = process.pid
    # This is a real OS process kill issued by the controller, not a worker exit
    # code or a simulated marker. SQLite's execution lease is left untouched.
    process.kill()
    first_exit = process.wait(timeout=5)
    return first_pid, first_exit, transport_event.to_dict()


def _run_recovery_worker(
    *,
    mode: str,
    oracle_url: str,
    logical_id: str,
    database: Path,
    config: HarnessConfig,
) -> tuple[int, int]:
    process, messages = _start_worker(
        mode=mode,
        phase="recover",
        oracle_url=oracle_url,
        logical_id=logical_id,
        database=database,
        lease_ttl=config.lease_ttl_seconds,
    )
    event = _wait_for_event(
        process,
        messages,
        expected_event="completed",
        timeout=config.process_timeout_seconds,
    )
    exit_code = process.wait(timeout=5)
    if exit_code != 0:
        raise HarnessError(f"Recovery worker PID {process.pid} exited with {exit_code}: {event}")
    return process.pid, exit_code


def _prepare_oracle(config: HarnessConfig) -> None:
    headers = _admin_headers()
    status, health = _oracle_request(
        "GET",
        f"{config.oracle_url.rstrip('/')}/health",
        timeout=config.http_timeout_seconds,
    )
    if status != 200 or health.get("status") != "ok":
        raise HarnessError(f"Effect Oracle health check failed: HTTP {status}, {health!r}")

    status, configured = _oracle_request(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/config",
        payload={
            "idempotency_mode": "honor",
            "lookup_mode": "strong",
            "default_fault": "none",
        },
        headers=headers,
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise HarnessError(f"Cannot configure Effect Oracle: HTTP {status}, {configured!r}")


def _reset_oracle(config: HarnessConfig) -> None:
    status, response = _oracle_request(
        "POST",
        f"{config.oracle_url.rstrip('/')}/admin/reset",
        payload={"preserve_config": True},
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise HarnessError(f"Cannot reset Effect Oracle: HTTP {status}, {response!r}")


def _run_scenario(
    *, mode: str, config: HarnessConfig, root: Path, proxy: TcpFaultProxy
) -> ScenarioResult:
    logical_id = f"plugpull-crash-demo:{mode}:{uuid.uuid4().hex}"
    database = root / f"{mode}-runtime.sqlite3"
    first_pid, first_exit, transport_event = _kill_at_crash_point(
        mode=mode,
        request_url=proxy.url,
        logical_id=logical_id,
        database=database,
        config=config,
        proxy=proxy,
    )
    # Let the persisted execution lease become eligible for expiry. This sleep is
    # in the controller, outside the killed worker's process lifetime.
    time.sleep(config.lease_ttl_seconds * 1.1)
    recovery_pid, recovery_exit = _run_recovery_worker(
        mode=mode,
        oracle_url=config.oracle_url,
        logical_id=logical_id,
        database=database,
        config=config,
    )

    status, truth = _oracle_request(
        "GET",
        f"{config.oracle_url.rstrip('/')}/admin/truth?logical_id={logical_id}",
        headers=_admin_headers(),
        timeout=config.http_timeout_seconds,
    )
    if status != 200:
        raise HarnessError(f"Cannot retrieve Oracle ground truth: HTTP {status}, {truth!r}")
    score = score_oracle_truth(mode, logical_id, truth)
    return ScenarioResult(
        name=mode,
        logical_id=logical_id,
        first_worker_pid=first_pid,
        first_worker_exit_code=first_exit,
        recovery_worker_pid=recovery_pid,
        recovery_worker_exit_code=recovery_exit,
        transport_event=transport_event,
        score=score,
        oracle_truth=truth,
    )


def run_crash_comparison(config: HarnessConfig) -> HarnessReport:
    """Run naive and protected cases using a real post-commit TCP reset.

    A local proxy forwards the SUT's initial refund request to the independent
    Oracle. It waits for the Oracle's complete successful HTTP response, then
    abortively closes the worker-facing socket (TCP RST) without forwarding the
    response. Recovery and scoring requests bypass the proxy.
    """

    started = time.time()
    config.work_dir.mkdir(parents=True, exist_ok=True)
    run_root = config.work_dir / f"run-{uuid.uuid4().hex}"
    run_root.mkdir(parents=True, exist_ok=False)
    _prepare_oracle(config)

    parsed = urlsplit(config.oracle_url)
    upstream_host = parsed.hostname
    if parsed.scheme != "http" or not upstream_host:
        raise HarnessError("The v2 TCP fault proxy requires an http:// Oracle URL")
    if parsed.path not in {"", "/"} or parsed.query or parsed.fragment:
        raise HarnessError("The Oracle URL must not contain a path, query, or fragment")
    try:
        upstream_port = parsed.port or 80
    except ValueError as exc:
        raise HarnessError(f"Invalid Oracle URL port: {config.oracle_url!r}") from exc

    results: list[ScenarioResult] = []
    proxy = TcpFaultProxy(
        upstream_host=upstream_host,
        upstream_port=upstream_port,
        io_timeout_seconds=config.http_timeout_seconds,
    )
    with proxy:
        for mode in ("naive", "protected"):
            _reset_oracle(config)
            results.append(_run_scenario(mode=mode, config=config, root=run_root, proxy=proxy))

    completed = time.time()
    report = HarnessReport(
        started_at_unix=started,
        completed_at_unix=completed,
        oracle_url=config.oracle_url,
        transport_mode="tcp_rst_after_upstream_success",
        results=tuple(results),
        report_path=run_root / "report.json",
    )
    report.report_path.write_text(json.dumps(report.to_dict(), indent=2, sort_keys=True) + "\n")
    return report
