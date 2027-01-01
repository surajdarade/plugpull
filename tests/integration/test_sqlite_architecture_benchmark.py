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

from plugpull.harness.sqlite_architecture import (
    SQLiteArchitectureBenchmarkConfig,
    run_sqlite_architecture_benchmark,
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
def test_sqlite_architecture_benchmark_compares_six_strategies(tmp_path: Path) -> None:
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
        report = run_sqlite_architecture_benchmark(
            SQLiteArchitectureBenchmarkConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                concurrency_levels=(1, 3),
                operations_per_worker=1,
                warmup_operations_per_worker=0,
                startup_samples=1,
                sqlite_busy_timeout_ms=10_000,
                seed=80228,
                lease_ttl_seconds=5.0,
                http_timeout_seconds=15.0,
            )
        )

        assert report["schema_version"] == 1
        assert report["report_type"] == "plugpull_sqlite_concurrency_architecture_benchmark"
        assert report["passed"] is True
        assert len(report["architecture_strategies"]) == 6
        assert len(report["results"]) == 12
        for result in report["results"]:
            expected = result["concurrency"]
            assert result["passed"] is True
            assert result["completed_operations"] == expected
            assert result["oracle_truth"]["request_count"] == expected
            assert result["oracle_truth"]["effect_instance_count"] == expected
            diagnostics = result["sqlite_diagnostics"]
            assert diagnostics["transactions_committed"] == expected * 3
            assert diagnostics["sqlite_busy_errors"] == 0
            assert (
                diagnostics["connection_open_ms"]["sample_count"]
                == diagnostics["connections_opened"]
            )
            assert diagnostics["connection_mode"] in {"ephemeral", "thread_local"}
            assert diagnostics["writer_coordination"] in {
                "sqlite_native",
                "process_gate",
                "dedicated_queue",
            }
            pragmas = result["sqlite_pragmas"]
            assert pragmas["journal_mode"] == "wal"
            assert pragmas["synchronous"] == 2
            assert pragmas["busy_timeout_ms"] == 10_000
            if diagnostics["connection_mode"] == "thread_local":
                assert diagnostics["connection_reuses"] > 0
            if diagnostics["writer_coordination"] == "process_gate":
                assert diagnostics["writer_gate_wait_ms"]["sample_count"] == expected * 3
            else:
                assert diagnostics["writer_gate_wait_ms"]["sample_count"] == 0
            if diagnostics["writer_coordination"] == "dedicated_queue":
                queue_metrics = diagnostics["writer_queue"]
                assert queue_metrics["writer_connections_opened"] == 1
                assert queue_metrics["transactions_committed"] == expected * 3
                assert queue_metrics["capacity"] == 128
                assert queue_metrics["max_queue_depth"] <= 129
            else:
                assert "writer_queue" not in diagnostics
            assert result["wal_checkpoint"]["busy"] == 0
        report_path = Path(report["report_path"])
        assert report_path.exists()
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
