from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import pytest

from plugpull.harness.matrix import FaultMatrixConfig, run_fault_matrix


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_for_oracle(url: str, process: subprocess.Popen[str], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Oracle server exited early with code {process.returncode}")
        try:
            with urlopen(f"{url}/health", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, URLError):
            time.sleep(0.05)
    raise TimeoutError("Oracle server did not become healthy")


@pytest.mark.integration
def test_fault_matrix_records_crash_boundaries_and_reconciliation(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    source_root = Path(__file__).resolve().parents[2] / "src"
    port = _free_port()
    oracle_url = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "PYTHONPATH": str(source_root),
        "PLUGPULL_ORACLE_DB": str(tmp_path / "oracle.sqlite3"),
    }
    server = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "plugpull.sim.oracle.app:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "error",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    try:
        _wait_for_oracle(oracle_url, server)
        report = run_fault_matrix(
            FaultMatrixConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                lease_ttl_seconds=0.1,
                process_timeout_seconds=15,
                eventual_lookup_lag_seconds=30,
            )
        )
        assert report.passed
        assert len(report.results) == 9
        assert all(
            isinstance(result.recovery_event.get("controller_recovery_latency_ms"), (int, float))
            for result in report.results
        )

        by_id = {result.case.case_id: result for result in report.results}
        before = by_id["before_dispatch_strong_lookup"]
        assert before.score.actual_provider_requests == 0
        assert before.score.actual_effect_instances == 0
        assert before.score.actual_local_state == "NEEDS_HUMAN"
        assert before.transport_event is None

        for lookup_mode, expected_state, expected_lookup in (
            ("strong", "COMMITTED", "FOUND"),
            ("eventual", "NEEDS_HUMAN", "NOT_FOUND"),
            ("absent", "NEEDS_HUMAN", "UNSUPPORTED"),
        ):
            result = by_id[f"after_commit_before_response_{lookup_mode}_lookup"]
            assert result.score.actual_local_state == expected_state
            assert result.score.actual_effect_instances == 1
            assert result.transport_event is not None
            assert result.transport_event["action"] == "tcp_rst_after_upstream_success"
            trace = result.recovery_event["reconciliation_trace"]
            lookup = next(item for item in trace if item["event"] == "provider_lookup_completed")
            assert lookup["lookup_status"] == expected_lookup
            assert lookup["http_status"] in {200, 501}

        after_response = by_id["after_response_before_completion_strong_lookup"]
        assert after_response.transport_event is not None
        assert after_response.transport_event["action"] == "upstream_response_forwarded"
        assert after_response.transport_event["downstream_response_bytes"] > 0
        assert after_response.score.actual_local_state == "COMMITTED"

        during = by_id["during_completion_transaction_strong_lookup"]
        assert during.initial_worker_exit_code == 137
        assert during.score.actual_local_state == "COMMITTED"
        assert "LEASE_EXPIRED" in {item["type"] for item in during.recovery_event["storage_events"]}

        after_commit = by_id["after_completion_commit_strong_lookup"]
        assert after_commit.initial_worker_exit_code == 137
        assert after_commit.score.actual_local_state == "COMMITTED"
        assert not after_commit.score.reconciliation_observed
        assert "EXECUTION_COMMITTED" in {
            item["type"] for item in after_commit.recovery_event["storage_events"]
        }

        on_disk = json.loads(report.report_path.read_text(encoding="utf-8"))
        assert on_disk["schema_version"] == 3
        assert on_disk["passed"] is True
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
