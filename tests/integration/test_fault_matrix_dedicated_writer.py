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

from plugpull.harness import matrix as matrix_module
from plugpull.harness.matrix import FaultMatrixConfig, run_fault_matrix


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_for_oracle(url: str, process: subprocess.Popen[str], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Oracle exited early: {process.returncode}")
        try:
            with urlopen(f"{url}/health", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, URLError):
            time.sleep(0.05)
    raise TimeoutError("Oracle did not become healthy")


@pytest.mark.integration
def test_dedicated_writer_recovers_representative_crash_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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
        representative_ids = {
            "after_response_before_completion_eventual_lookup",
            "during_completion_transaction_strong_lookup",
            "after_completion_commit_strong_lookup",
        }
        ordered_cases = matrix_module.order_fault_matrix_cases(20300101)
        selected_cases = tuple(case for case in ordered_cases if case.case_id in representative_ids)
        assert {case.case_id for case in selected_cases} == representative_ids
        monkeypatch.setattr(
            matrix_module,
            "order_fault_matrix_cases",
            lambda seed=None: selected_cases,
        )
        report = run_fault_matrix(
            FaultMatrixConfig(
                oracle_url=oracle_url,
                work_dir=tmp_path / "runs",
                lease_ttl_seconds=0.05,
                process_timeout_seconds=15.0,
                http_timeout_seconds=5.0,
                storage_writer_coordination="dedicated_queue",
                seed=20300101,
            )
        )
        assert report.passed is True
        payload = report.to_dict()
        assert payload["storage_writer_coordination"] == "dedicated_queue"
        assert payload["case_count"] == len(representative_ids)
        assert {item.case.case_id for item in report.results} == representative_ids
        assert all(item.score.passed for item in report.results)
        assert all(
            item.score.actual_effect_instances == item.case.expected_effect_instances
            for item in report.results
        )
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)
