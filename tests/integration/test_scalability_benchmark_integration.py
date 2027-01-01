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

from plugpull.harness.scaling import (
    ScalabilityBenchmarkConfig,
    run_scalability_benchmark,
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
def test_scalability_benchmark_measures_shared_sqlite_contention(tmp_path: Path) -> None:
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
        report = run_scalability_benchmark(
            ScalabilityBenchmarkConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                concurrency_levels=(1, 3, 10),
                operations_per_worker=2,
                warmup_operations_per_worker=1,
                startup_samples=2,
                seed=24680,
                sqlite_busy_timeout_ms=10_000,
                lease_ttl_seconds=5.0,
                http_timeout_seconds=15.0,
            )
        )

        assert report["schema_version"] == 2
        assert report["report_type"] == "plugpull_scalability_benchmark"
        assert report["passed"] is True
        assert report["startup"]["sample_count"] == 2
        assert len(report["levels"]) == 3
        for level in report["levels"]:
            assert len(level["runs"]) == 2
            for run in level["runs"]:
                expected = level["concurrency"] * 2
                assert run["passed"] is True
                assert run["completed_operations"] == expected
                assert run["oracle_truth"]["request_count"] == expected
                assert run["oracle_truth"]["effect_instance_count"] == expected
            protected = next(run for run in level["runs"] if run["mode"] == "protected_runtime")
            direct = next(run for run in level["runs"] if run["mode"] == "naive_http_only")
            assert protected["sqlite_initialize_ms"] is not None
            assert protected["phase_latency_ms"]["prepare_ms"]["sample_count"] == expected
            assert direct["phase_latency_ms"]["prepare_ms"]["sample_count"] == 0

        report_path = Path(report["report_path"])
        on_disk = json.loads(report_path.read_text(encoding="utf-8"))
        assert on_disk["passed"] is True
        assert [level["concurrency"] for level in on_disk["levels"]] == [1, 3, 10]
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
