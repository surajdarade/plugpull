from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import uvicorn

from plugpull.harness.agent_reliability import (
    AgentReliabilityBenchmarkConfig,
    run_agent_reliability_benchmark,
)
from plugpull.sim.oracle.app import create_app


@pytest.fixture
def oracle_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    pytest.importorskip("langgraph")
    pytest.importorskip("langchain_core")
    pytest.importorskip("agents")
    pytest.importorskip("agents.testing")
    pytest.importorskip("mcp")
    monkeypatch.delenv("PLUGPULL_ORACLE_ADMIN_TOKEN", raising=False)

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(128)
    port = int(listener.getsockname()[1])

    server = uvicorn.Server(
        uvicorn.Config(
            create_app(tmp_path / "agent-reliability-oracle.sqlite3"),
            log_level="error",
            lifespan="on",
        )
    )
    thread = threading.Thread(
        target=server.run,
        kwargs={"sockets": [listener]},
        name="plugpull-agent-benchmark-oracle",
        daemon=True,
    )
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        server.should_exit = True
        thread.join(timeout=5)
        raise RuntimeError("Test Oracle did not start")

    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()


@pytest.mark.integration
def test_real_agent_frameworks_survive_provider_commit_process_crash(
    tmp_path: Path,
    oracle_url: str,
) -> None:
    report = run_agent_reliability_benchmark(
        AgentReliabilityBenchmarkConfig(
            oracle_url=oracle_url,
            work_dir=tmp_path / "agent-runs",
            frameworks=("langgraph", "openai-agents", "mcp"),
            seed=20261228,
            lease_ttl_seconds=0.2,
            process_timeout_seconds=30,
            http_timeout_seconds=10,
        )
    )

    assert report["passed"] is True
    assert len(report["results"]) == 3
    assert all(item["passed"] for item in report["results"])
    assert Path(report["report_path"]).is_file()
