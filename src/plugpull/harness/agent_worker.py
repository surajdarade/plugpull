"""Framework worker subprocess for the real-agent reliability benchmark.

Each invocation launches one deterministic SDK workflow. The crash mode kills
that process (or its MCP stdio server subprocess) after the Oracle commits and
before ManagedTool persists its local completion.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.integrations import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


def _provider_reference(value: Any) -> str | None:
    """Extract a valid string provider reference from the provider response."""

    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def _managed_tool(args: argparse.Namespace) -> tuple[ManagedTool, SQLiteStorage]:
    storage = SQLiteStorage(Path(args.db_path), settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-benchmark-{args.framework}-{args.mode}",
        lease_ttl=args.lease_ttl,
    )
    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework=args.framework,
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
    return managed, storage


def _run_langgraph(args: argparse.Namespace) -> dict[str, Any]:
    from langchain_core.messages import AIMessage, ToolMessage
    from langchain_core.runnables import RunnableConfig
    from langgraph.graph import END, START, MessagesState, StateGraph
    from langgraph.prebuilt import ToolNode
    from pydantic import BaseModel

    from plugpull.integrations.langgraph import (
        LangGraphManagedTool,
        LangGraphManagedToolNotExecuted,
    )

    class RefundArguments(BaseModel):
        order_id: str
        amount: float

    managed, storage = _managed_tool(args)
    try:
        adapter = LangGraphManagedTool(
            managed,
            policy=PolicyDecision(
                PolicyDecisionKind.ALLOW,
                "agent-reliability-benchmark-v1",
            ),
            description="Issue a refund using the durable PlugPull runtime.",
            args_schema=RefundArguments,
            run_id_resolver=lambda _runtime: args.run_id,
            effect_key_resolver=lambda _arguments, _runtime: args.effect_key,
        )
        builder = StateGraph(MessagesState)
        builder.add_node("tools", ToolNode([adapter.as_tool()], handle_tool_errors=False))
        builder.add_edge(START, "tools")
        builder.add_edge("tools", END)
        graph = builder.compile()

        state: MessagesState = {
            "messages": [
                AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "name": "payments_refund",
                            "args": {
                                "order_id": args.order_id,
                                "amount": args.amount,
                            },
                            "id": f"pp-{args.framework}-{args.seed}-refund-call",
                            "type": "tool_call",
                        }
                    ],
                )
            ]
        }
        config: RunnableConfig = {"configurable": {"thread_id": args.run_id}}

        try:
            result = graph.invoke(state, config=config)
        except LangGraphManagedToolNotExecuted:
            if args.mode != "replay":
                raise
            return {"status": "replay_suppressed", "framework": args.framework}

        last_message = result["messages"][-1]
        if not isinstance(last_message, ToolMessage):
            raise RuntimeError("LangGraph did not produce a ToolMessage")
        return {"status": "completed", "framework": args.framework}
    finally:
        storage.close()


def _exception_chain_contains(
    error: BaseException,
    expected_type: type[BaseException],
) -> bool:
    """Find an expected adapter exception even when an SDK wraps callback errors."""

    pending: list[BaseException] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, expected_type):
            return True
        cause = current.__cause__
        context = current.__context__
        if cause is not None:
            pending.append(cause)
        if context is not None:
            pending.append(context)
    return False


def _run_openai_agents(args: argparse.Namespace) -> dict[str, Any]:
    from agents import Agent, RunConfig, Runner
    from agents.testing import ScriptedModel, assistant_message, function_call

    from plugpull.integrations.openai_agents import (
        OpenAIAgentsManagedTool,
        OpenAIAgentsManagedToolNotExecuted,
        OpenAIAgentsRunContext,
    )

    managed, storage = _managed_tool(args)
    try:
        adapter = OpenAIAgentsManagedTool(
            managed,
            description="Issue a refund using the durable PlugPull runtime.",
            params_json_schema={
                "type": "object",
                "properties": {
                    "order_id": {"type": "string"},
                    "amount": {"type": "number"},
                },
                "required": ["order_id", "amount"],
                "additionalProperties": False,
            },
            effect_key_resolver=lambda _arguments, _run_context, _tool_context: args.effect_key,
        )
        model = ScriptedModel(
            [
                [
                    function_call(
                        "payments_refund",
                        {"order_id": args.order_id, "amount": args.amount},
                        call_id=f"pp-{args.framework}-{args.seed}-refund-call",
                    )
                ],
                [assistant_message("The managed refund workflow finished.")],
            ]
        )
        agent = Agent(
            name="PlugPull Reliability Benchmark Agent",
            instructions="Use the refund tool for the requested refund.",
            model=model,
            tools=[adapter.as_tool()],
        )
        context = OpenAIAgentsRunContext(
            run_id=args.run_id,
            policy=PolicyDecision(
                PolicyDecisionKind.ALLOW,
                "agent-reliability-benchmark-v1",
            ),
        )
        try:
            result = asyncio.run(
                Runner.run(
                    agent,
                    f"Refund order {args.order_id} for {args.amount} USD.",
                    context=context,
                    run_config=RunConfig(tracing_disabled=True),
                )
            )
        except Exception as exc:
            if args.mode != "replay" or not _exception_chain_contains(
                exc,
                OpenAIAgentsManagedToolNotExecuted,
            ):
                raise
            return {"status": "replay_suppressed", "framework": args.framework}

        model.assert_complete()
        return {
            "status": "completed",
            "framework": args.framework,
            "final_output": result.final_output,
        }
    finally:
        storage.close()


async def _run_mcp(args: argparse.Namespace) -> dict[str, Any]:
    from mcp import Client, StdioServerParameters

    command_args = [
        "-m",
        "plugpull.harness.agent_mcp_server",
        "--db-path",
        args.db_path,
        "--oracle-url",
        args.oracle_url,
        "--run-id",
        args.run_id,
        "--effect-key",
        args.effect_key,
        "--lease-ttl",
        str(args.lease_ttl),
        "--http-timeout",
        str(args.http_timeout),
        "--seed",
        str(args.seed),
        "--mode",
        args.mode,
    ]
    server = StdioServerParameters(
        command=sys.executable,
        args=command_args,
        cwd=str(Path.cwd()),
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        async with Client(server) as client:
            listing = await client.list_tools()
            if not any(item.name == "payments_refund" for item in listing.tools):
                raise RuntimeError("MCP server did not register payments_refund")
            result = await client.call_tool(
                "payments_refund",
                {"payload": {"order_id": args.order_id, "amount": args.amount}},
            )
    except Exception as exc:
        if args.mode == "crash":
            # In crash mode the MCP server subprocess is expected to die after
            # the provider commit, interrupting the stdio JSON-RPC exchange.
            return {
                "status": "transport_interrupted",
                "framework": args.framework,
                "exception_type": type(exc).__name__,
            }
        raise

    if args.mode == "replay":
        if not result.is_error:
            raise RuntimeError("MCP replay unexpectedly returned a successful tool result")
        error_text = "\n".join(str(getattr(block, "text", "")) for block in result.content)
        if "MCP managed tool was not executed by PlugPull" not in error_text:
            raise RuntimeError(
                "MCP replay failed, but the response did not contain PlugPull's "
                "expected replay-suppression error"
            )
        return {"status": "replay_suppressed", "framework": args.framework}

    if result.is_error:
        raise RuntimeError("MCP baseline tool call returned isError=true")
    return {"status": "completed", "framework": args.framework}


def _emit(value: dict[str, Any]) -> None:
    print(json.dumps(value, sort_keys=True, separators=(",", ":")), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="PlugPull deterministic framework worker")
    parser.add_argument(
        "--framework",
        choices=("langgraph", "openai-agents", "mcp"),
        required=True,
    )
    parser.add_argument(
        "--mode",
        choices=("baseline", "crash", "replay"),
        required=True,
    )
    parser.add_argument("--db-path", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    args = parser.parse_args()

    if args.framework == "langgraph":
        result = _run_langgraph(args)
    elif args.framework == "openai-agents":
        result = _run_openai_agents(args)
    else:
        result = asyncio.run(_run_mcp(args))

    _emit(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
