from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from plugpull.harness.agent_concurrent_replay_v8 import (
    AgentConcurrentReplayV8Config,
    run_agent_concurrent_replay_v8,
)
from plugpull.sim.oracle.app import create_app


@pytest.fixture
def concurrent_agent_oracle_url(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[str]:
    pytest.importorskip("langgraph")
    pytest.importorskip("langgraph.checkpoint.sqlite")
    pytest.importorskip("agents")
    pytest.importorskip("agents.testing")
    pytest.importorskip("mcp")
    uvicorn = pytest.importorskip("uvicorn")
    monkeypatch.delenv("PLUGPULL_ORACLE_ADMIN_TOKEN", raising=False)

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(128)
    port = int(listener.getsockname()[1])
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(tmp_path / "agent-concurrent-replay-v8-oracle.sqlite3"),
            log_level="error",
            lifespan="on",
        )
    )
    thread = threading.Thread(
        target=server.run,
        kwargs={"sockets": [listener]},
        name="plugpull-agent-concurrent-replay-v8-oracle",
        daemon=True,
    )
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        server.should_exit = True
        thread.join(timeout=5)
        raise RuntimeError("V8 concurrent agent Oracle did not start")
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()


@pytest.mark.integration
def test_concurrent_agent_sessions_share_business_identity_and_recover_after_crash(
    tmp_path: Path,
    concurrent_agent_oracle_url: str,
) -> None:
    report = run_agent_concurrent_replay_v8(
        AgentConcurrentReplayV8Config(
            oracle_url=concurrent_agent_oracle_url,
            work_dir=tmp_path / "agent-concurrent-replay-v8",
            frameworks=("langgraph", "openai-agents", "mcp"),
            agents_per_framework=2,
            seed=20261230,
            lease_ttl_seconds=0.2,
            process_timeout_seconds=90,
            http_timeout_seconds=15,
            contention_timeout_seconds=15,
        )
    )

    assert report["passed"] is True
    assert report["scenario_count"] == 2
    race, recovery = report["scenarios"]
    assert race["passed"] is True
    assert race["committed_workers"] == 1
    assert race["replay_suppressed_workers"] == 5
    assert race["unique_session_count"] == 6
    assert recovery["passed"] is True
    assert recovery["concurrent_worker_count"] == 6
    assert Path(report["report_path"]).is_file()
