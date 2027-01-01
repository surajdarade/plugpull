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

from plugpull.harness.benchmark import (
    ReliabilityBenchmarkConfig,
    run_reliability_benchmark,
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
def test_reliability_benchmark_repeats_matrix_and_writes_report(tmp_path: Path) -> None:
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
        report = run_reliability_benchmark(
            ReliabilityBenchmarkConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                repetitions=1,
                normal_path_samples=2,
                warmup_samples=1,
                seed=12345,
                lease_ttl_seconds=0.1,
                process_timeout_seconds=15,
                eventual_lookup_lag_seconds=30,
            )
        )

        assert report["schema_version"] == 1
        assert report["report_type"] == "plugpull_reliability_benchmark"
        assert report["passed"] is True
        assert report["summary"]["total_case_executions"] == 9
        assert report["summary"]["duplicate_effect_instances"] == 0
        assert report["summary"]["unexpected_extra_effect_instances"] == 0
        assert report["summary"]["provider_request_amplification"] == 1.0
        assert report["summary"]["policy_correct_recovery_rate"] == 1.0
        assert report["summary"]["needs_human_case_count"] == 5
        assert report["summary"]["recovery_latency_ms"]["sample_count"] == 9
        assert report["normal_path_overhead"]["measured_samples_per_mode"] == 2
        assert report["normal_path_overhead"]["protected_runtime_latency_ms"]["sample_count"] == 2

        report_path = Path(report["report_path"])
        on_disk = json.loads(report_path.read_text(encoding="utf-8"))
        assert on_disk["passed"] is True
        assert len(on_disk["repetitions"]) == 1
        assert on_disk["repetitions"][0]["seed"] == 12345
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
