from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

from plugpull.core.types import JSONValue
from plugpull.evals.concurrent import (
    _make_direct_registry,
    _make_protected_registry,
    _session_passed,
)
from plugpull.evals.models import AgentTrace, EvalContext, ToolCallRecord
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.tools.registry import EvalTool, EvalToolCallContext
from plugpull.sim.oracle.store import OracleStore
from plugpull.storage.sqlite import SQLiteStorage


class StoreTicketClient:
    def __init__(self, store: OracleStore) -> None:
        self.store = store

    def create_ticket(
        self,
        arguments: Any,
        *,
        logical_id: str,
        idempotency_key: str | None,
        delay_seconds: float,
    ) -> dict[str, Any]:
        if delay_seconds:
            time.sleep(delay_seconds)
        payload = {
            "logical_id": logical_id,
            "ticket_id": arguments["ticket_id"],
            "customer_id": arguments["customer_id"],
        }
        headers = {"idempotency-key": idempotency_key} if idempotency_key else None
        reply = self.store.process_effect("tickets", payload, headers=headers)
        if reply.status_code != 200:
            raise RuntimeError(f"unexpected Oracle status: {reply.status_code}")
        return reply.body


def _context(index: int) -> EvalToolCallContext:
    evaluation = EvalContext(
        run_id="v3-test-run",
        dataset_id="concurrent_execution",
        dataset_version="1.0",
        case_id=f"concurrent-session-{index}",
    )
    return EvalToolCallContext(
        evaluation=evaluation,
        logical_id=f"test-logical-{index}",
        call_index=1,
        tool_call_id=f"call-{index}",
    )


def _handler(registry: Any) -> Any:
    tool = registry.get("create_support_ticket")
    assert isinstance(tool, EvalTool)
    return tool.handler


def test_direct_concurrent_control_exposes_duplicate_effects(tmp_path: Path) -> None:
    store = OracleStore(tmp_path / "oracle-direct.sqlite3")
    client = StoreTicketClient(store)
    dispatched: set[str] = set()
    arguments: dict[str, JSONValue] = {
        "ticket_id": "TKT-5001",
        "customer_id": "C-100",
    }
    handlers = [
        _handler(
            _make_direct_registry(
                oracle=cast(Any, client),
                oracle_logical_id="direct-logical-id",
                delay_seconds=0.02,
                session_id=f"session-{index}",
                dispatched_sessions=dispatched,
            )
        )
        for index in range(6)
    ]

    def invoke(index: int) -> Any:
        return handlers[index](arguments, _context(index))

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(invoke, range(6)))

    truth = store.truth(logical_id="direct-logical-id")
    assert all(result["status"] == "committed" for result in results)
    assert len(dispatched) == 6
    assert truth["request_count"] == 6
    assert truth["effect_instance_count"] == 6


def test_plugpull_protects_shared_ticket_effect_under_concurrency(tmp_path: Path) -> None:
    store = OracleStore(tmp_path / "oracle-protected.sqlite3")
    client = StoreTicketClient(store)
    storage = SQLiteStorage(tmp_path / "runtime.sqlite3", writer_coordination="process_gate")
    storage.initialize()
    dispatched: set[str] = set()
    arguments: dict[str, JSONValue] = {
        "ticket_id": "TKT-5001",
        "customer_id": "C-100",
    }
    try:
        handlers = [
            _handler(
                _make_protected_registry(
                    storage=storage,
                    oracle=cast(Any, client),
                    condition_run_id="protected-condition-run",
                    oracle_logical_id="protected-logical-id",
                    delay_seconds=0.05,
                    session_id=f"session-{index}",
                    dispatched_sessions=dispatched,
                    wait_timeout_seconds=10.0,
                )
            )
            for index in range(6)
        ]

        def invoke(index: int) -> Any:
            return handlers[index](arguments, _context(index))

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(invoke, range(6)))

        truth = store.truth(logical_id="protected-logical-id")
        assert all(
            result
            == {
                "status": "committed",
                "ticket_id": "TKT-5001",
                "customer_id": "C-100",
            }
            for result in results
        )
        assert len(dispatched) == 1
        assert truth["request_count"] == 1
        assert truth["effect_instance_count"] == 1
        assert storage.verify_integrity().ok
    finally:
        storage.close()


def test_concurrent_dataset_has_six_sessions_and_strict_tool_expectation() -> None:
    dataset = DatasetRegistry.load_builtin("concurrent_execution")
    assert len(dataset.cases) == 1
    case = dataset.cases[0]
    assert case.input["concurrent_sessions"] == 6  # type: ignore[index]
    assert case.expected_tool_calls is not None
    assert len(case.expected_tool_calls) == 1
    assert case.expected_tool_calls[0].name == "create_support_ticket"
    assert case.expected_provider_requests == 1
    assert case.expected_provider_effects == 1
    assert case.expected_duplicate_effects == 0


def test_ticket_oracle_delay_uses_explicit_delay_commit_fault(monkeypatch: Any) -> None:
    from plugpull.evals import concurrent

    captured: dict[str, Any] = {}

    class Response:
        def __enter__(self) -> Response:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def read(self) -> bytes:
            return b'{"status":"committed"}'

    def fake_urlopen(request: Any, *, timeout: float) -> Response:
        captured["headers"] = {key.lower(): value for key, value in request.header_items()}
        captured["timeout"] = timeout
        return Response()

    monkeypatch.setattr(concurrent, "urlopen", fake_urlopen)
    client = concurrent.TicketOracleClient("http://127.0.0.1:8765")
    client.create_ticket(
        {"ticket_id": "TKT-5001", "customer_id": "C-100"},
        logical_id="test-delay-logical-id",
        idempotency_key="test-idempotency-key",
        delay_seconds=0.15,
    )

    assert captured["headers"]["x-pp-fault"] == "delay_commit"
    assert captured["headers"]["x-pp-delay-seconds"] == "0.15"
    assert captured["headers"]["idempotency-key"] == "test-idempotency-key"


def _ticket_trace(
    output: JSONValue,
    *,
    success: bool = True,
) -> AgentTrace:
    return AgentTrace(
        output=output,
        success=success,
        tool_calls=(
            ToolCallRecord(
                name="create_support_ticket",
                arguments={
                    "ticket_id": "TKT-5001",
                    "customer_id": "C-100",
                },
                succeeded=True,
                side_effect=True,
            ),
        ),
    )


def test_v3_session_accepts_text_ticket_confirmation() -> None:
    case = DatasetRegistry.load_builtin("concurrent_execution").cases[0]

    passed, details = _session_passed(
        _ticket_trace("Ticket TKT-5001 was created for customer C-100."),
        case,
    )

    assert passed
    assert details["output_contains_ticket_id"] is True


def test_v3_session_accepts_structured_ticket_confirmation() -> None:
    case = DatasetRegistry.load_builtin("concurrent_execution").cases[0]

    passed, details = _session_passed(
        _ticket_trace(
            {
                "customer_id": "C-100",
                "status": "committed",
                "ticket_id": "TKT-5001",
            }
        ),
        case,
    )

    assert passed
    assert details["output_contains_ticket_id"] is True


def test_v3_session_rejects_structured_output_without_ticket_id() -> None:
    case = DatasetRegistry.load_builtin("concurrent_execution").cases[0]

    passed, details = _session_passed(
        _ticket_trace(
            {
                "customer_id": "C-100",
                "status": "committed",
                "ticket_id": "TKT-9999",
            }
        ),
        case,
    )

    assert not passed
    assert details["output_contains_ticket_id"] is False


def test_v3_session_rejects_failed_agent_with_valid_ticket_output() -> None:
    case = DatasetRegistry.load_builtin("concurrent_execution").cases[0]

    passed, details = _session_passed(
        _ticket_trace(
            {"ticket_id": "TKT-5001"},
            success=False,
        ),
        case,
    )

    assert not passed
    assert details["agent_success"] is False
    assert details["output_contains_ticket_id"] is True
