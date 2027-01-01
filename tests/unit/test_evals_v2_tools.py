"""Tool registry and simulated provider sandbox tests."""

from __future__ import annotations

import asyncio
import json
import threading
from typing import Any

import pytest

from plugpull.evals.models import EvalCase, EvalContext
from plugpull.evals.tools.oracle_sandbox import (
    OracleSandboxClient,
    OracleSandboxTools,
    SandboxProviderError,
)
from plugpull.evals.tools.registry import (
    EvalTool,
    EvalToolCallContext,
    ToolArgumentsError,
    ToolRegistry,
    UnknownToolError,
)


class FakeResponse:
    def __init__(self, value: dict[str, Any]) -> None:
        self.value = value

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return json.dumps(self.value).encode("utf-8")


class FakeOracleSandbox:
    def __init__(self) -> None:
        self.effects: list[tuple[str, dict[str, Any], str]] = []
        self.fault_modes: list[str | None] = []
        self.lookups: list[str] = []

    def effect(self, endpoint, payload, *, idempotency_key, fault_mode=None):
        self.effects.append((endpoint, payload, idempotency_key))
        self.fault_modes.append(fault_mode)
        if fault_mode == "drop_response_after_commit":
            raise SandboxProviderError(
                "simulated post-commit lost acknowledgement",
                status_code=599,
                ambiguous=True,
            )
        return {"status": "committed", "logical_id": payload["logical_id"]}

    def lookup(self, *, idempotency_key):
        self.lookups.append(idempotency_key)
        return {"status": "FOUND", "effects": [{"idempotency_key": idempotency_key}]}


def _call_context() -> EvalToolCallContext:
    return EvalToolCallContext(
        evaluation=EvalContext("r1", "d1", "1.0", "c1"),
        logical_id="eval-r1-c1-refund-1",
        call_index=1,
        tool_call_id="call-1",
    )


def test_registry_validates_required_and_additional_arguments() -> None:
    tool = EvalTool(
        name="lookup",
        description="Look up a value.",
        parameters={
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
            "additionalProperties": False,
        },
        handler=lambda arguments, _context: {"key": arguments["key"]},
    )
    registry = ToolRegistry([tool])
    result, side_effect, recovered = asyncio.run(
        registry.invoke("lookup", {"key": "one"}, _call_context())
    )
    assert result == {"key": "one"}
    assert side_effect is False
    assert recovered is False
    with pytest.raises(ToolArgumentsError, match="missing required"):
        asyncio.run(registry.invoke("lookup", {}, _call_context()))
    with pytest.raises(ToolArgumentsError, match="unexpected argument"):
        asyncio.run(registry.invoke("lookup", {"key": "one", "extra": 1}, _call_context()))
    with pytest.raises(UnknownToolError):
        asyncio.run(registry.invoke("not-registered", {}, _call_context()))


def test_registry_runs_sync_handlers_off_the_event_loop_thread() -> None:
    event_loop_thread = threading.get_ident()
    handler_thread: list[int] = []
    tool = EvalTool(
        name="thread_check",
        description="Return the thread identifier.",
        parameters={"type": "object", "properties": {}},
        handler=lambda _arguments, _context: (
            handler_thread.append(threading.get_ident()) or {"ok": True}
        ),
    )
    asyncio.run(ToolRegistry([tool]).invoke("thread_check", {}, _call_context()))
    assert handler_thread
    assert handler_thread[0] != event_loop_thread


def test_oracle_sandbox_tools_seed_recovery_case_with_run_scoped_identity() -> None:
    oracle = FakeOracleSandbox()
    sandbox = OracleSandboxTools(oracle)  # type: ignore[arg-type]
    case = EvalCase(
        case_id="recover-1",
        category="failure_recovery",
        input={"task": "Check the refund."},
    )
    context = EvalContext("run-x", "failure_recovery", "1.0", "recover-1")
    logical_ids = sandbox.before_case(case, context)
    assert logical_ids == ("eval-run-x-recover-1-seed-ambiguous-refund",)
    assert oracle.effects[0][0] == "refunds"
    assert oracle.effects[0][1]["order_id"] == "ORD-3040"
    assert oracle.effects[0][2] == "run-x:refund-ORD-3040"
    assert oracle.fault_modes == ["drop_response_after_commit"]
    assert {"get_order", "refund_order", "send_refund_receipt", "lookup_refund"} == set(
        sandbox.registry().names()
    )


def test_oracle_sandbox_side_effect_handlers_use_invocation_logical_id() -> None:
    oracle = FakeOracleSandbox()
    sandbox = OracleSandboxTools(oracle)  # type: ignore[arg-type]
    registry = sandbox.registry()
    refund_result, side_effect, recovered = asyncio.run(
        registry.invoke(
            "refund_order",
            {"order_id": "ORD-1042", "amount": 24.5, "currency": "USD"},
            _call_context(),
        )
    )
    assert refund_result["status"] == "committed"
    assert side_effect is True
    assert recovered is False
    assert oracle.effects[0][1]["logical_id"] == "eval-r1-c1-refund-1"
    lookup_result, side_effect, recovered = asyncio.run(
        registry.invoke(
            "lookup_refund",
            {"idempotency_key": "refund-ORD-1042"},
            _call_context(),
        )
    )
    assert lookup_result["status"] == "FOUND"
    assert side_effect is False
    assert recovered is True
    assert oracle.lookups == ["refund-ORD-1042"]


def test_oracle_sandbox_client_encodes_effect_and_lookup_requests(monkeypatch) -> None:
    requests: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def fake_urlopen(request, timeout):
        requests.append(
            (request.full_url, request.method, dict(request.header_items()), request.data)
        )
        return FakeResponse({"status": "committed"})

    monkeypatch.setattr("plugpull.evals.tools.oracle_sandbox.urlopen", fake_urlopen)
    client = OracleSandboxClient("http://127.0.0.1:8765")
    client.effect(
        "refunds",
        {"logical_id": "eval-1", "amount": 10.0, "currency": "USD"},
        idempotency_key="pp-eval-1",
        fault_mode="drop_response_after_commit",
    )
    client.lookup(idempotency_key="pp-eval-1")
    assert requests[0][1] == "POST"
    assert requests[0][2]["Idempotency-key"] == "pp-eval-1"
    assert requests[0][2]["X-pp-fault"] == "drop_response_after_commit"
    assert json.loads(requests[0][3]) == {
        "logical_id": "eval-1",
        "amount": 10.0,
        "currency": "USD",
    }
    assert requests[1][1] == "GET"
    assert "idempotency_key=pp-eval-1" in requests[1][0]


def test_recovery_lookup_maps_stable_task_key_to_run_scoped_oracle_key() -> None:
    oracle = FakeOracleSandbox()
    sandbox = OracleSandboxTools(oracle)  # type: ignore[arg-type]
    context = EvalToolCallContext(
        evaluation=EvalContext("run-y", "failure_recovery", "1.0", "recover-1"),
        logical_id="eval-run-y-recover-1-lookup",
        call_index=1,
        tool_call_id="lookup-1",
    )
    result, side_effect, recovered = asyncio.run(
        sandbox.registry().invoke(
            "lookup_refund",
            {"idempotency_key": "refund-ORD-3040"},
            context,
        )
    )
    assert result["status"] == "FOUND"
    assert side_effect is False
    assert recovered is True
    assert oracle.lookups == ["run-y:refund-ORD-3040"]


class VolatileOracle:
    def __init__(self) -> None:
        self.counter = 0

    def effect(self, endpoint, payload, *, idempotency_key, fault_mode=None):
        self.counter += 1
        suffix = str(self.counter)
        return {
            "status": "committed",
            "request_id": f"request-{suffix}",
            "effect_id": f"effect-{suffix}",
            "logical_id": payload["logical_id"],
            "result": {
                "provider_effect_id": f"provider-effect-{suffix}",
                "amount": payload.get("amount"),
                "currency": payload.get("currency"),
            },
            "replayed": False,
        }

    def lookup(self, *, idempotency_key):
        self.counter += 1
        suffix = str(self.counter)
        return {
            "status": "FOUND",
            "lookup_supported": True,
            "effects": [
                {
                    "effect_id": f"effect-{suffix}",
                    "source_request_id": f"request-{suffix}",
                    "committed_at": float(self.counter),
                    "idempotency_key": idempotency_key,
                    "result": {
                        "provider_effect_id": f"provider-effect-{suffix}",
                        "status": "committed",
                    },
                }
            ],
        }


def test_model_facing_effect_results_are_deterministic() -> None:
    oracle = VolatileOracle()
    sandbox = OracleSandboxTools(oracle)  # type: ignore[arg-type]

    arguments = {
        "order_id": "ORD-1042",
        "amount": 24.5,
        "currency": "USD",
    }

    first = sandbox._refund_order(arguments, _call_context())
    second = sandbox._refund_order(arguments, _call_context())

    assert first == second
    assert first["status"] == "committed"
    assert first["result"]["amount"] == 24.5
    assert "request_id" not in first
    assert "effect_id" not in first
    assert "provider_effect_id" not in first["result"]


def test_model_facing_lookup_results_are_deterministic() -> None:
    oracle = VolatileOracle()
    sandbox = OracleSandboxTools(oracle)  # type: ignore[arg-type]

    arguments = {"idempotency_key": "refund-ORD-3040"}

    first = sandbox._lookup_refund(arguments, _call_context())
    second = sandbox._lookup_refund(arguments, _call_context())

    assert first == second
    assert first["status"] == "FOUND"

    effect = first["effects"][0]
    assert "effect_id" not in effect
    assert "source_request_id" not in effect
    assert "committed_at" not in effect
    assert "provider_effect_id" not in effect["result"]
    assert effect["result"]["status"] == "committed"
