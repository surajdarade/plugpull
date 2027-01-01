from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from plugpull.harness.controller import HarnessConfig, run_crash_comparison


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_for_oracle(url: str, process: subprocess.Popen[str], timeout: float = 10.0) -> None:
    from urllib.error import URLError
    from urllib.request import urlopen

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
def test_crash_harness_scores_naive_duplicate_and_protected_single_effect(
    tmp_path: Path,
) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("uvicorn")
    source_root = Path(__file__).resolve().parents[2] / "src"
    port = _free_port()
    oracle_url = f"http://127.0.0.1:{port}"
    database = tmp_path / "oracle-ground-truth.sqlite3"
    env = {
        **os.environ,
        "PYTHONPATH": str(source_root),
        "PLUGPULL_ORACLE_DB": str(database),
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
        report = run_crash_comparison(
            HarnessConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                lease_ttl_seconds=0.1,
                process_timeout_seconds=15,
            )
        )
        assert report.passed
        naive, protected = report.results
        assert naive.first_worker_exit_code != 0
        assert naive.recovery_worker_exit_code == 0
        assert protected.first_worker_exit_code != 0
        assert protected.recovery_worker_exit_code == 0
        assert naive.score.effect_count == 2
        assert naive.score.request_count == 2
        assert protected.score.effect_count == 1
        assert protected.score.request_count == 1
        assert protected.oracle_truth["requests"][0]["idempotency_key"]
        assert protected.score.passed
        assert report.transport_mode == "tcp_rst_after_upstream_success"
        for result in report.results:
            assert result.transport_event["action"] == "tcp_rst_after_upstream_success"
            assert result.transport_event["upstream_status"] == 200
            assert result.transport_event["downstream_response_bytes"] == 0
            assert result.transport_event["logical_id"] == result.logical_id
            assert result.oracle_truth["requests"][0]["fault_mode"] == "none"
            assert result.oracle_truth["requests"][0]["outcome"] == "COMMITTED"
            assert result.oracle_truth["requests"][0]["response_status"] == 200
            assert "x-pp-transport-fault" not in result.oracle_truth["requests"][0]["headers"]

        on_disk = json.loads(report.report_path.read_text(encoding="utf-8"))
        assert on_disk["schema_version"] == 2
        assert on_disk["passed"] is True
        assert on_disk["transport_mode"] == "tcp_rst_after_upstream_success"
        assert on_disk["results"][0]["score"]["effect_count"] == 2
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
