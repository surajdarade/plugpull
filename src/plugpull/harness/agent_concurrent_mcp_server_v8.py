"""MCP server process for V8 concurrent cross-session replay testing.

The parent initializes the shared runtime database before launching workers, so
this server deliberately does not rerun schema initialization concurrently.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.integrations.mcp import MCPManagedTool
from plugpull.integrations.tool import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class RefundArguments(BaseModel):
    order_id: str
    amount: float


class ReceiptArguments(BaseModel):
    order_id: str


def _provider_reference(value: Any) -> str | None:
    if not isinstance(value, dict):
        return None
    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def build_server(args: argparse.Namespace) -> tuple[Any, SQLiteStorage]:
    try:
        from mcp.server import MCPServer
        from mcp.server.mcpserver import Context
    except ImportError as exc:
        raise ImportError("V8 MCP worker requires the `mcp` optional dependency") from exc

    storage = SQLiteStorage(Path(args.runtime_db_path), settle_window_seconds=0.0)
    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-concurrent-v8-mcp-{args.worker_id}",
        lease_ttl=args.lease_ttl,
    )
    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework="mcp",
        seed=args.seed,
    )
    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/session-reliability-benchmark/payments",
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )
    adapter = MCPManagedTool(
        managed,
        input_model=RefundArguments,
        description="Execute one shared, durable V8 benchmark refund.",
        policy=PolicyDecision(PolicyDecisionKind.ALLOW, "agent-concurrent-replay-v8"),
        run_id_resolver=lambda _context: args.run_id,
        effect_key_resolver=lambda _arguments, _context: args.effect_key,
    )

    server = MCPServer(
        "PlugPull Concurrent Agent Benchmark V8",
        instructions="Concurrent workers use a host-owned shared business-effect identity.",
        version="8",
    )
    adapter.register(server)

    def send_receipt(payload: ReceiptArguments, ctx: Any) -> dict[str, str]:
        del ctx
        return {"status": "sent", "order_id": payload.order_id}

    send_receipt.__name__ = "send_receipt"
    send_receipt.__qualname__ = "send_receipt"
    send_receipt.__annotations__ = {
        "payload": ReceiptArguments,
        "ctx": Context,
        "return": dict[str, str],
    }
    server.tool(
        name="send_receipt",
        description="Record this agent session's safe receipt step.",
        structured_output=True,
    )(send_receipt)

    pid_path = Path(args.pid_file)
    pid_path.parent.mkdir(parents=True, exist_ok=True)
    pid_path.write_text(f"{os.getpid()}\n", encoding="utf-8")
    return server, storage


def main() -> int:
    parser = argparse.ArgumentParser(description="PlugPull V8 concurrent MCP server")
    parser.add_argument("--runtime-db-path", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--pid-file", required=True)
    args = parser.parse_args()

    server, storage = build_server(args)
    try:
        server.run(transport="stdio")
    finally:
        storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
