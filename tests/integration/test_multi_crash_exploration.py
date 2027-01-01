from __future__ import annotations

import json
import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from urllib.request import Request, urlopen

import pytest

from plugpull.harness.multi_crash_exploration import (
    MultiCrashExplorationConfig,
    run_multi_crash_exploration,
)
from plugpull.sim.oracle.app import create_app


@pytest.fixture
def multi_crash_oracle_url(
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
            create_app(tmp_path / "multi-crash-oracle.sqlite3"),
            log_level="error",
            lifespan="on",
        )
    )
    thread = threading.Thread(
        target=server.run,
        kwargs={"sockets": [listener]},
        name="plugpull-multi-crash-oracle",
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
        raise RuntimeError("Multi-crash exploration Oracle did not start")

    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()


@pytest.mark.integration
def test_two_crashes_in_one_workflow_reconcile_both_effects_and_replay_schedule(
    tmp_path: Path,
    multi_crash_oracle_url: str,
) -> None:
    config = MultiCrashExplorationConfig(
        oracle_url=multi_crash_oracle_url,
        work_dir=tmp_path / "runs",
        seed=20261240,
        trials=1,
        concurrency_levels=(3,),
        process_timeout_seconds=40.0,
        http_timeout_seconds=5.0,
        step_timeout_seconds=12.0,
        results_log_path=tmp_path / "results" / "log.jsonl",
    )
    report = run_multi_crash_exploration(config)

    assert report["passed"] is True
    assert report["schedule_count"] == 1
    assert report["passed_schedule_count"] == 1
    assert report["total_crash_events"] == 2
    assert report["total_provider_requests"] == 2
    assert report["total_provider_effect_instances"] == 2
    assert report["oracle_config_restored"] is True
    result = report["results"][0]
    assert [item["return_code"] for item in result["crashed_workers"]] == [86, 86]
    assert result["completed_competitors"] == 1
    assert result["ledger_states"] == {"COMMITTED": 2}
    assert result["ledger_attempt_count"] == 2
    assert result["recovery_winner_predecessor_progress"]["refund_executed_by_this_worker"] is False
    assert Path(report["report_path"]).is_file()

    schedule_path = Path(report["schedule_files"][0])
    replay_config = MultiCrashExplorationConfig(
        oracle_url=multi_crash_oracle_url,
        work_dir=tmp_path / "replays",
        seed=report["seed"],
        trials=1,
        concurrency_levels=(3,),
        process_timeout_seconds=40.0,
        http_timeout_seconds=5.0,
        step_timeout_seconds=12.0,
        replay_schedule_path=schedule_path,
        results_log_path=tmp_path / "results" / "replay-log.jsonl",
    )
    replay = run_multi_crash_exploration(replay_config)
    assert replay["passed"] is True
    assert replay["replay_mode"] is True
    assert replay["results"][0]["schedule"] == result["schedule"]
    assert replay["total_crash_events"] == 2

    request = Request(f"{multi_crash_oracle_url}/admin/config", method="GET")
    with urlopen(request, timeout=5) as response:
        restored = json.loads(response.read())["config"]
    assert restored["idempotency_mode"] == "honor"
    assert restored["default_fault"] == "none"
