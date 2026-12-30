"""MCP stdio server used by the checkpoint/session recovery benchmark."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.harness.agent_session_crash_hooks import make_benchmark_managed_tool_class
from plugpull.integrations.mcp import MCPManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


class RefundArguments(BaseModel):
    """Provider-side refund arguments."""

    order_id: str
    amount: float


class ReceiptArguments(BaseModel):
    """Safe follow-up tool arguments."""

    order_id: str


def _provider_reference(value: Any) -> str | None:
    """Extract a valid string provider reference from a provider response."""

    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def build_server(args: argparse.Namespace) -> tuple[Any, SQLiteStorage]:
    try:
        from mcp.server import MCPServer
        from mcp.server.mcpserver import Context
    except ImportError as exc:
        raise ImportError("MCP recovery benchmark requires the `mcp` optional dependency") from exc

    storage = SQLiteStorage(
        Path(args.runtime_db_path),
        settle_window_seconds=0.0,
    )
    storage.initialize()

    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-session-benchmark-mcp-{args.mode}",
        lease_ttl=args.lease_ttl,
    )

    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework="mcp",
        seed=args.seed,
        crash_after_commit=(
            args.mode == "crash"
            and args.crash_phase == "provider_commit_before_local_completion"
        ),
    )
    managed_tool_class = make_benchmark_managed_tool_class(
        crash_after_managed_commit=(
            args.mode == "crash"
            and args.crash_phase == "managed_commit_before_framework_ack"
        )
    )

    managed = managed_tool_class(
        runtime,
        name="payments.refund",
        version="1",
        scope_path="agent/session-reliability-benchmark/payments",
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )
    if hasattr(managed, "crash_after_managed_commit"):
        managed.crash_after_managed_commit = True  # type: ignore[attr-defined]

    adapter = MCPManagedTool(
        managed,
        input_model=RefundArguments,
        description="Issue the benchmark refund through PlugPull's durable runtime.",
        policy=PolicyDecision(
            PolicyDecisionKind.ALLOW,
            "agent-session-reliability-benchmark-v2",
        ),
        run_id_resolver=lambda _context: args.run_id,
        effect_key_resolver=lambda _arguments, _context: args.effect_key,
    )

    server = MCPServer(
        "PlugPull Session Recovery Benchmark",
        instructions=("Deterministic benchmark server. Request IDs are not effect identities."),
        version="2",
    )

    adapter.register(server)

    def send_receipt(
        payload: ReceiptArguments,
        ctx: Any,
    ) -> dict[str, str]:
        """Record a safe, deterministic follow-up step."""

        del ctx
        return {
            "status": "sent",
            "order_id": payload.order_id,
        }

    send_receipt.__name__ = "send_receipt"
    send_receipt.__qualname__ = "send_receipt"
    send_receipt.__annotations__ = {
        "payload": ReceiptArguments,
        "ctx": Context,
        "return": dict[str, str],
    }

    server.tool(
        name="send_receipt",
        description="Record the benchmark's safe receipt step.",
        structured_output=True,
    )(send_receipt)

    pid_file = Path(args.pid_file)
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    pid_file.write_text(
        f"{os.getpid()}\n",
        encoding="utf-8",
    )

    return server, storage


def main() -> int:
    parser = argparse.ArgumentParser(description="PlugPull MCP session-recovery benchmark server")
    parser.add_argument("--runtime-db-path", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument(
        "--mode",
        choices=("crash", "recover"),
        required=True,
    )
    parser.add_argument(
        "--crash-phase",
        choices=(
            "provider_commit_before_local_completion",
            "managed_commit_before_framework_ack",
        ),
        default="provider_commit_before_local_completion",
    )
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
