from __future__ import annotations

import json
import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from urllib.request import Request, urlopen

import pytest

from plugpull.harness.concurrency_reliability import (
    ConcurrentEffectBenchmarkConfig,
    run_concurrent_effect_benchmark,
)
from plugpull.sim.oracle.app import create_app


@pytest.fixture
def concurrency_oracle_url(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[str]:
    pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    monkeypatch.delenv("PLUGPULL_ORACLE_ADMIN_TOKEN", raising=False)

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(128)
    port = int(listener.getsockname()[1])
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(tmp_path / "concurrency-oracle.sqlite3"),
            log_level="error",
            lifespan="on",
        )
    )
    thread = threading.Thread(
        target=server.run,
        kwargs={"sockets": [listener]},
        name="plugpull-concurrency-oracle",
        daemon=True,
    )
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        server.should_exit = True
        thread.join(timeout=5)
        listener.close()
        raise RuntimeError("Concurrency benchmark Oracle did not start")

    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()


@pytest.mark.integration
def test_concurrent_workers_dispatch_each_multistep_effect_once(
    tmp_path: Path,
    concurrency_oracle_url: str,
) -> None:
    report = run_concurrent_effect_benchmark(
        ConcurrentEffectBenchmarkConfig(
            oracle_url=concurrency_oracle_url,
            work_dir=tmp_path / "runs",
            concurrency_levels=(2, 4),
            seed=20261230,
            provider_delay_seconds=0.08,
            process_timeout_seconds=45.0,
            http_timeout_seconds=5.0,
            step_timeout_seconds=15.0,
            results_log_path=tmp_path / "results" / "log.jsonl",
        )
    )

    assert report["passed"] is True
    assert report["oracle_config_restored"] is True
    assert report["total_provider_requests"] == 4
    assert report["total_provider_effect_instances"] == 4
    assert all(item["completed_workers"] == item["worker_count"] for item in report["results"])
    assert all(item["winning_dispatches"] == 2 for item in report["results"])
    assert all(item["suppressed_invocations"] > 0 for item in report["results"])
    assert all(item["ledger_states"] == {"COMMITTED": 2} for item in report["results"])
    assert all(
        effect["provider_requests"] == 1
        and effect["provider_effect_instances"] == 1
        and len(effect["provider_request_ids"]) == 1
        and len(effect["provider_effect_ids"]) == 1
        and len(set(effect["request_worker_ids"])) == 1
        for item in report["results"]
        for effect in item["logical_effects"]
    )
    assert Path(report["report_path"]).is_file()
    assert Path(report["results_log_path"]).is_file()

    config_request = Request(f"{concurrency_oracle_url}/admin/config", method="GET")
    with urlopen(config_request, timeout=5) as response:
        restored_config = json.loads(response.read())["config"]
    assert restored_config["idempotency_mode"] == "honor"
    assert restored_config["default_fault"] == "none"


@pytest.mark.integration
def test_concurrent_crash_recovery_reconciles_winner_and_completes_receipt(
    tmp_path: Path,
    concurrency_oracle_url: str,
) -> None:
    from plugpull.harness.concurrent_crash_recovery import (
        ConcurrentCrashRecoveryBenchmarkConfig,
        run_concurrent_crash_recovery_benchmark,
    )

    report = run_concurrent_crash_recovery_benchmark(
        ConcurrentCrashRecoveryBenchmarkConfig(
            oracle_url=concurrency_oracle_url,
            work_dir=tmp_path / "crash-runs",
            concurrency_levels=(2, 3),
            seed=20261231,
            lease_ttl_seconds=1.2,
            provider_start_delay_seconds=0.25,
            process_timeout_seconds=35.0,
            http_timeout_seconds=5.0,
            step_timeout_seconds=12.0,
            results_log_path=tmp_path / "crash-results" / "log.jsonl",
        )
    )

    assert report["passed"] is True
    assert report["oracle_config_restored"] is True
    assert report["total_crashed_winners"] == 2
    assert report["total_provider_requests"] == 4
    assert report["total_provider_effect_instances"] == 4
    assert report["total_completed_competitors"] == 3
    for result in report["results"]:
        assert result["crashed_winner"]["return_code"] == 86
        assert result["pre_reconciliation_oracle"] == {
            "provider_requests": 1,
            "effect_instances": 1,
        }
        assert result["reconciliation"]["expired_leases"] == 1
        assert result["reconciliation"]["oracle_lookup_status"] == "FOUND"
        assert result["reconciliation"]["state"] == "COMMITTED"
        assert result["completed_competitors"] == result["worker_count"] - 1
        assert result["receipt_dispatchers"] == 1
        assert result["ledger_states"] == {"COMMITTED": 2}
        assert result["ledger_attempt_count"] == 2
        assert all(effect["passed"] for effect in result["logical_effects"])
        assert all(effect["provider_requests"] == 1 for effect in result["logical_effects"])
    assert Path(report["report_path"]).is_file()
    assert Path(report["results_log_path"]).is_file()

    config_request = Request(f"{concurrency_oracle_url}/admin/config", method="GET")
    with urlopen(config_request, timeout=5) as response:
        restored_config = json.loads(response.read())["config"]
    assert restored_config["idempotency_mode"] == "honor"
    assert restored_config["default_fault"] == "none"


@pytest.mark.integration
def test_multi_step_crash_recovery_preserves_refund_and_reconciles_receipt(
    tmp_path: Path,
    concurrency_oracle_url: str,
) -> None:
    from plugpull.harness.concurrent_crash_recovery import (
        ConcurrentCrashRecoveryBenchmarkConfig,
        run_concurrent_crash_recovery_benchmark,
    )

    report = run_concurrent_crash_recovery_benchmark(
        ConcurrentCrashRecoveryBenchmarkConfig(
            oracle_url=concurrency_oracle_url,
            work_dir=tmp_path / "multi-step-crash-runs",
            concurrency_levels=(2, 3),
            seed=20261232,
            lease_ttl_seconds=1.2,
            provider_start_delay_seconds=0.25,
            process_timeout_seconds=35.0,
            http_timeout_seconds=5.0,
            step_timeout_seconds=12.0,
            results_log_path=tmp_path / "multi-step-crash-results" / "log.jsonl",
            crash_step="receipt",
        )
    )

    assert report["passed"] is True
    assert report["report_type"] == "plugpull_multi_step_crash_recovery_benchmark"
    assert report["crash_step"] == "receipt"
    assert report["oracle_config_restored"] is True
    assert report["total_crashed_winners"] == 2
    assert report["total_provider_requests"] == 4
    assert report["total_provider_effect_instances"] == 4
    assert report["total_completed_competitors"] == 3
    for result in report["results"]:
        assert result["crashed_winner"]["return_code"] == 86
        assert result["pre_crash_prior_effect_oracle"] == {
            "provider_requests": 1,
            "effect_instances": 1,
        }
        assert result["pre_reconciliation_oracle"] == {
            "provider_requests": 1,
            "effect_instances": 1,
        }
        assert result["crash_step"] == "receipt"
        assert result["reconciliation"]["expired_leases"] == 1
        assert result["reconciliation"]["oracle_lookup_status"] == "FOUND"
        assert result["reconciliation"]["state"] == "COMMITTED"
        assert result["completed_competitors"] == result["worker_count"] - 1
        assert result["refund_dispatchers_after_crash"] == 0
        assert result["receipt_dispatchers_after_crash"] == 0
        assert result["crash_worker_matched_provider_request"] is True
        assert result["crash_marker_matched_logical_effect"] is True
        assert result["predecessor_effect_completed_by_crash_worker"] is True
        assert result["ledger_states"] == {"COMMITTED": 2}
        assert result["ledger_attempt_count"] == 2
        assert all(effect["passed"] for effect in result["logical_effects"])
        assert all(effect["provider_requests"] == 1 for effect in result["logical_effects"])
    assert Path(report["report_path"]).is_file()
    assert Path(report["results_log_path"]).is_file()

    config_request = Request(f"{concurrency_oracle_url}/admin/config", method="GET")
    with urlopen(config_request, timeout=5) as response:
        restored_config = json.loads(response.read())["config"]
    assert restored_config["idempotency_mode"] == "honor"
    assert restored_config["default_fault"] == "none"
