from __future__ import annotations

import json
import shutil
import socket
import threading
import time
from argparse import Namespace
from pathlib import Path
from typing import Any

import pytest

from plugpull.evals.adapters.model import ModelAgentAdapter
from plugpull.evals.concurrent import (
    _TOOL_DESCRIPTION,
    _TOOL_NAME,
    _TOOL_SCHEMA,
    run_concurrent_cli,
)
from plugpull.evals.models import EvalContext
from plugpull.evals.providers.cassette import RecordingModelProvider
from plugpull.evals.providers.types import ProviderResponse, ProviderToolCall
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.tools.registry import EvalTool, ToolRegistry


class ScriptedCassetteProvider:
    name = "anthropic-messages"
    model = "claude-haiku-5-5"

    def __init__(self) -> None:
        self._calls = 0

    def complete(
        self,
        messages: Any,
        tools: Any,
        *,
        instructions: str,
        max_output_tokens: int,
    ) -> ProviderResponse:
        self._calls += 1
        if self._calls == 1:
            return ProviderResponse(
                text="",
                tool_calls=(
                    ProviderToolCall(
                        call_id="call-create-ticket-1",
                        name="create_support_ticket",
                        arguments={"ticket_id": "TKT-5001", "customer_id": "C-100"},
                    ),
                ),
                input_tokens=20,
                output_tokens=8,
                finish_reason="tool_use",
            )
        if self._calls == 2:
            return ProviderResponse(
                text="Support ticket TKT-5001 has been created for customer C-100.",
                input_tokens=28,
                output_tokens=12,
                finish_reason="stop",
            )
        raise AssertionError("scripted provider received an unexpected extra request")


def _write_replay_cassettes(directory: Path) -> None:
    dataset = DatasetRegistry.load_builtin("concurrent_execution")
    case = dataset.cases[0]
    condition_run_ids = {"direct": "v3-direct-fixture-run", "protected": "v3-protected-fixture-run"}
    tools = ToolRegistry(
        [
            EvalTool(
                name=_TOOL_NAME,
                description=_TOOL_DESCRIPTION,
                parameters=_TOOL_SCHEMA,
                handler=lambda _arguments, _context: {
                    "status": "committed",
                    "ticket_id": "TKT-5001",
                    "customer_id": "C-100",
                },
                side_effect=True,
            )
        ]
    )
    for condition, run_id in condition_run_ids.items():
        target = directory / condition / "fixture.jsonl"
        provider = RecordingModelProvider(ScriptedCassetteProvider(), target, run_id=run_id)
        adapter = ModelAgentAdapter(
            provider,
            tools,
            max_turns=3,
            max_tool_calls=1,
            max_output_tokens=512,
        )
        import asyncio

        asyncio.run(
            adapter.run(
                case,
                EvalContext(
                    run_id=run_id,
                    dataset_id=dataset.dataset_id,
                    dataset_version=dataset.version,
                    case_id=f"{case.case_id}-session-01",
                ),
            )
        )
        for index in range(1, 7):
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(target, target.parent / f"session-{index:02d}.jsonl")
        target.unlink()

    manifest = {
        "schema_version": "1.0",
        "benchmark": "plugpull-agent-evals-v3",
        "dataset_id": "concurrent_execution",
        "dataset_version": "1.0",
        "provider": "anthropic",
        "model": "claude-haiku-5-5",
        "session_count": 6,
        "condition_run_ids": condition_run_ids,
        "created_at": "2026-12-30T00:00:00Z",
    }
    (directory / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.integration
def test_v3_offline_replay_proves_direct_vs_protected_concurrency(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    from plugpull.sim.oracle.app import create_app

    cassette_dir = tmp_path / "cassettes"
    cassette_dir.mkdir()
    _write_replay_cassettes(cassette_dir)

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(128)
    oracle_url = f"http://127.0.0.1:{listener.getsockname()[1]}"
    app = create_app(tmp_path / "oracle-http.sqlite3")
    server = uvicorn.Server(uvicorn.Config(app, log_level="critical", access_log=False))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
    thread.start()
    try:
        import urllib.request

        deadline = time.monotonic() + 5.0
        while True:
            try:
                with urllib.request.urlopen(f"{oracle_url}/health", timeout=0.2) as response:
                    if response.status == 200:
                        break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

        report_path = tmp_path / "v3-report.json"
        exit_code = run_concurrent_cli(
            Namespace(
                provider="anthropic",
                model="claude-haiku-5-5",
                dataset="concurrent_execution",
                report=str(report_path),
                oracle_url=oracle_url,
                oracle_admin_token=None,
                sessions=6,
                timeout=5.0,
                wait_timeout=10.0,
                max_turns=3,
                max_output_tokens=512,
                max_total_tokens=8_000,
                provider_delay_ms=25,
                sqlite_db=None,
                input_price_per_million=None,
                output_price_per_million=None,
                record_cassette_dir=None,
                replay_cassette_dir=str(cassette_dir),
            )
        )
        assert exit_code == 0
        report = json.loads(report_path.read_text(encoding="utf-8"))
        assert report["passed"] is True
        direct = report["conditions"]["direct"]
        protected = report["conditions"]["protected"]
        assert direct["oracle"]["provider_requests"] == 6
        assert direct["oracle"]["provider_effects"] == 6
        assert direct["oracle"]["duplicate_effects"] == 5
        assert protected["oracle"]["provider_requests"] == 1
        assert protected["oracle"]["provider_effects"] == 1
        assert protected["oracle"]["duplicate_effects"] == 0
        assert protected["runtime_dispatch_count"] == 1
        assert report["protected_storage"]["integrity"]["ok"] is True
        assert report["protected_storage"]["integrity"]["violations"] == []
        assert all(session["cassette_responses"] == 2 for session in direct["sessions"])
        assert all(session["cassette_responses"] == 2 for session in protected["sessions"])
        assert report["comparison"]["duplicate_effects_prevented"] == 5

        # Replaying the same cassettes against the same Oracle must not reuse
        # the first execution's logical IDs or provider idempotency keys.
        replay_report_path = tmp_path / "v3-replay-again-report.json"
        replay_again_exit = run_concurrent_cli(
            Namespace(
                provider="anthropic",
                model="claude-haiku-5-5",
                dataset="concurrent_execution",
                report=str(replay_report_path),
                oracle_url=oracle_url,
                oracle_admin_token=None,
                sessions=6,
                timeout=5.0,
                wait_timeout=10.0,
                max_turns=3,
                max_output_tokens=512,
                max_total_tokens=8_000,
                provider_delay_ms=25,
                sqlite_db=None,
                input_price_per_million=None,
                output_price_per_million=None,
                record_cassette_dir=None,
                replay_cassette_dir=str(cassette_dir),
            )
        )
        assert replay_again_exit == 0
        replay_again = json.loads(replay_report_path.read_text(encoding="utf-8"))
        assert replay_again["passed"] is True
        assert replay_again["cassette_run_ids"] == report["cassette_run_ids"]
        assert replay_again["execution_run_ids"] != report["execution_run_ids"]
        assert replay_again["conditions"]["direct"]["oracle"]["provider_requests"] == 6
        assert replay_again["conditions"]["protected"]["oracle"]["provider_requests"] == 1
    finally:
        server.should_exit = True
        thread.join(timeout=5.0)
        listener.close()
