from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from plugpull.harness.agent_session_reliability import (
    AgentSessionReliabilityBenchmarkConfig,
    run_agent_session_reliability_benchmark,
)
from plugpull.sim.oracle.app import create_app


@pytest.fixture
def session_oracle_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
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
            create_app(tmp_path / "agent-session-oracle.sqlite3"),
            log_level="error",
            lifespan="on",
        )
    )
    thread = threading.Thread(
        target=server.run,
        kwargs={"sockets": [listener]},
        name="plugpull-agent-session-oracle",
        daemon=True,
    )
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        server.should_exit = True
        thread.join(timeout=5)
        raise RuntimeError("Session recovery Oracle did not start")

    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()


@pytest.mark.integration
def test_frameworks_restore_checkpoint_or_session_and_resume_after_crash(
    tmp_path: Path,
    session_oracle_url: str,
) -> None:
    report = run_agent_session_reliability_benchmark(
        AgentSessionReliabilityBenchmarkConfig(
            oracle_url=session_oracle_url,
            work_dir=tmp_path / "agent-session-runs",
            frameworks=("langgraph", "openai-agents", "mcp"),
            seed=20261229,
            lease_ttl_seconds=0.2,
            process_timeout_seconds=60,
            http_timeout_seconds=10,
        )
    )

    assert report["passed"] is True
    assert report["framework_count"] == 3
    assert all(item["passed"] for item in report["results"])
    assert Path(report["report_path"]).is_file()
