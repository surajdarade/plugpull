"""MCP stdio server process used by the real-agent reliability benchmark."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.integrations import ManagedTool
from plugpull.integrations.mcp import MCPManagedTool, create_mcp_server
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class RefundArguments(BaseModel):
    """Arguments accepted by the benchmark refund tool."""

    order_id: str
    amount: float


def _provider_reference(value: Any) -> str | None:
    """Extract a valid string provider reference from the provider response."""

    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def build_server(args: argparse.Namespace) -> tuple[Any, SQLiteStorage]:
    storage = SQLiteStorage(Path(args.db_path), settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-benchmark-mcp-{args.mode}",
        lease_ttl=args.lease_ttl,
    )
    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework="mcp",
        seed=args.seed,
        crash_after_commit=args.mode == "crash",
    )
    managed = ManagedTool(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/reliability-benchmark/payments",
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )
    adapter = MCPManagedTool(
        managed,
        input_model=RefundArguments,
        description="Issue a benchmark refund through PlugPull's managed runtime.",
        policy=PolicyDecision(PolicyDecisionKind.ALLOW, "agent-reliability-benchmark-v1"),
        run_id_resolver=lambda _context: args.run_id,
        effect_key_resolver=lambda _arguments, _context: args.effect_key,
    )
    return create_mcp_server(name="PlugPull Real-Agent Benchmark", tools=[adapter]), storage


def main() -> int:
    parser = argparse.ArgumentParser(description="PlugPull MCP benchmark server")
    parser.add_argument("--db-path", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--mode", choices=("baseline", "crash", "replay"), required=True)
    args = parser.parse_args()
    server, storage = build_server(args)
    try:
        server.run(transport="stdio")
    finally:
        storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
