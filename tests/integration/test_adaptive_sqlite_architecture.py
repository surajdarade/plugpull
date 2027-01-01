from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import pytest

from plugpull.harness.adaptive_architecture import (
    AdaptiveSQLiteBenchmarkConfig,
    run_adaptive_sqlite_benchmark,
)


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
def test_adaptive_benchmark_selects_policy_and_verifies_oracle_truth(tmp_path: Path) -> None:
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
        report = run_adaptive_sqlite_benchmark(
            AdaptiveSQLiteBenchmarkConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                concurrency_levels=(1, 2),
                operations_per_worker=1,
                warmup_operations_per_worker=0,
                startup_samples=1,
                sqlite_busy_timeout_ms=10_000,
                seed=81228,
                lease_ttl_seconds=5.0,
                http_timeout_seconds=15.0,
                dedicated_queue_min_concurrency=2,
                minimum_queue_capacity=4,
                maximum_queue_capacity=8,
                queue_capacity_per_worker=2,
            )
        )

        assert report["schema_version"] == 1
        assert report["report_type"] == "plugpull_adaptive_sqlite_architecture_benchmark"
        assert report["passed"] is True
        assert report["policy_selection_valid"] is True
        assert len(report["results"]) == 6
        decisions = {item["concurrency"]: item for item in report["policy_decisions"]}
        assert decisions[1]["strategy"] == "thread_local+sqlite_native"
        assert decisions[2]["strategy"] == "thread_local+dedicated_queue"
        assert decisions[2]["writer_queue_capacity"] == 4

        for result in report["results"]:
            expected = result["concurrency"]
            assert result["passed"] is True
            assert result["completed_operations"] == expected
            assert result["oracle_truth"]["request_count"] == expected
            assert result["oracle_truth"]["effect_instance_count"] == expected
            assert result["sqlite_pragmas"]["journal_mode"] == "wal"
            assert result["sqlite_pragmas"]["synchronous"] == 2
            assert result["sqlite_diagnostics"]["sqlite_busy_errors"] == 0
        assert Path(report["report_path"]).exists()
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
