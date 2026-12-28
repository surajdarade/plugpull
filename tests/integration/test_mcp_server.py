from __future__ import annotations

from collections.abc import Mapping

import pytest
from pydantic import BaseModel, Field

mcp = pytest.importorskip("mcp", reason="install the optional plugpull[mcp] extra")

from mcp import Client  # noqa: E402
from mcp.server import MCPServer  # noqa: E402

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind  # noqa: E402
from plugpull.integrations.mcp import MCPManagedTool, create_mcp_server  # noqa: E402
from plugpull.integrations.tool import ManagedTool, ToolExecutionContext  # noqa: E402
from plugpull.runtime import EffectRuntime  # noqa: E402
from plugpull.storage.sqlite import SQLiteStorage  # noqa: E402


class RefundInput(BaseModel):
    order_id: str = Field(description="Business order identifier.")
    amount: float = Field(gt=0, description="Positive refund amount.")


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def runtime(tmp_path):
    storage = SQLiteStorage(tmp_path / "mcp-server-integration.sqlite3", settle_window_seconds=0.0)
    storage.initialize()
    instance = EffectRuntime(storage, worker_id="mcp-server-integration", lease_ttl=10.0)
    try:
        yield instance
    finally:
        storage.close()


def _adapter(runtime: EffectRuntime, provider_call, *, policy=None) -> MCPManagedTool:
    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="mcp/payments/refunds",
        contract_class=ContractClass.IDEMPOTENT_KEYED,
        provider_call=provider_call,
    )
    return MCPManagedTool(
        managed,
        input_model=RefundInput,
        description="Issue a refund for an order.",
        policy=policy or PolicyDecision(PolicyDecisionKind.ALLOW, "mcp-integration-test-v1"),
        run_id_resolver=lambda _ctx: "tenant-7/workflow-42",
        effect_key_resolver=lambda arguments, _ctx: f"refund:{arguments['order_id']}",
        title="Managed refund",
    )


@pytest.mark.anyio
async def test_mcp_client_discovers_and_calls_managed_tool(runtime: EffectRuntime) -> None:
    calls: list[tuple[dict[str, object], ToolExecutionContext]] = []

    def provider_call(arguments: Mapping[str, object], context: ToolExecutionContext):
        calls.append((dict(arguments), context))
        return {"refund_id": "refund-456", "status": "committed"}

    adapter = _adapter(runtime, provider_call)
    server = MCPServer("PlugPull Test", version="0.1.0")
    adapter.register(server)

    async with Client(server, raise_exceptions=True) as client:
        listed = await client.list_tools()
        tool = next(item for item in listed.tools if item.name == "payments_refund")
        assert "payload" in tool.input_schema["properties"]
        assert "ctx" not in tool.input_schema["properties"]

        result = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-456", "amount": 25.5}},
        )
        assert result.is_error is False
        structured = result.structured_content or {}
        assert structured["effect_state"] == "COMMITTED"
        assert structured["result"] == {"refund_id": "refund-456", "status": "committed"}

        duplicate = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-456", "amount": 25.5}},
        )
        assert duplicate.is_error is True

    assert len(calls) == 1
    assert calls[0][1].run_id == "tenant-7/workflow-42"


@pytest.mark.anyio
async def test_server_factory_registers_tools_and_rejects_duplicate_names(
    runtime: EffectRuntime,
) -> None:
    adapter = _adapter(runtime, lambda _arguments, _context: {"ok": True})
    server = create_mcp_server(name="PlugPull Test", tools=[adapter])

    async with Client(server, raise_exceptions=True) as client:
        listed = await client.list_tools()
        assert [tool.name for tool in listed.tools] == ["payments_refund"]

    with pytest.raises(ValueError, match="duplicate MCP tool name"):
        create_mcp_server(name="PlugPull Test", tools=[adapter, adapter])


@pytest.mark.anyio
async def test_mcp_policy_denial_is_reported_as_tool_error(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(
        runtime,
        provider_call,
        policy=PolicyDecision(PolicyDecisionKind.DENY, "refund-deny-v1", "not allowed"),
    )
    server = MCPServer("PlugPull Test")
    adapter.register(server)

    async with Client(server, raise_exceptions=True) as client:
        result = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-denied", "amount": 25.5}},
        )

    assert result.is_error is True
    assert calls == 0


@pytest.mark.anyio
async def test_argument_conflict_is_reported_as_tool_error(runtime: EffectRuntime) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        return {"ok": True}

    adapter = _adapter(runtime, provider_call)
    server = MCPServer("PlugPull Test")
    adapter.register(server)

    async with Client(server, raise_exceptions=True) as client:
        first = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-conflict", "amount": 25.5}},
        )
        conflict = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-conflict", "amount": 99.0}},
        )

    assert first.is_error is False
    assert conflict.is_error is True
    assert calls == 1


@pytest.mark.anyio
async def test_ambiguous_provider_failure_is_not_retried_by_mcp_tool(
    runtime: EffectRuntime,
) -> None:
    calls = 0

    def provider_call(_arguments, _context):
        nonlocal calls
        calls += 1
        raise TimeoutError("private provider detail")

    adapter = _adapter(runtime, provider_call)
    server = MCPServer("PlugPull Test")
    adapter.register(server)

    async with Client(server, raise_exceptions=True) as client:
        first = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-timeout", "amount": 25.5}},
        )
        second = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": "order-timeout", "amount": 25.5}},
        )

    assert first.is_error is True
    assert second.is_error is True
    assert calls == 1
