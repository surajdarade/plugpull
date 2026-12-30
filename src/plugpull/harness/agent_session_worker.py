"""Framework workers for PlugPull's checkpoint/session recovery benchmark.

Each worker is a fresh OS process. Framework state is reopened from disk in
``recover`` mode while the runtime effect ledger remains independent.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, TypedDict

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.harness.agent_session_crash_hooks import make_benchmark_managed_tool_class
from plugpull.integrations import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage


def _provider_reference(value: Any) -> str | None:
    """Extract a valid string provider reference from a provider response."""

    if not isinstance(value, dict):
        return None

    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def _build_managed_tool(
    args: argparse.Namespace,
    *,
    framework: str,
) -> tuple[ManagedTool, SQLiteStorage]:
    runtime_db_path = Path(args.runtime_db_path)
    runtime_db_path.parent.mkdir(parents=True, exist_ok=True)
    storage = SQLiteStorage(runtime_db_path, settle_window_seconds=0.0)
    storage.initialize()
    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-session-benchmark-{framework}-{args.mode}",
        lease_ttl=args.lease_ttl,
    )
    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework=framework,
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
    return managed, storage


def _run_langgraph(args: argparse.Namespace) -> dict[str, Any]:
    import sqlite3

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph
    from pydantic import BaseModel

    from plugpull.core.state_machine import EffectState
    from plugpull.integrations.langgraph import (
        LangGraphManagedTool,
        LangGraphManagedToolNotExecuted,
    )

    class RefundArguments(BaseModel):
        order_id: str
        amount: float

    class WorkflowState(TypedDict, total=False):
        order_id: str
        amount: float
        plan_status: str
        refund_status: str
        receipt_status: str
        steps: list[str]

    managed, storage = _build_managed_tool(args, framework="langgraph")
    checkpoint_path = Path(args.state_db_path)
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    checkpoint_connection = sqlite3.connect(
        checkpoint_path,
        check_same_thread=False,
    )
    try:
        checkpointer = SqliteSaver(checkpoint_connection)
        checkpointer.setup()
        adapter = LangGraphManagedTool(
            managed,
            policy=PolicyDecision(
                PolicyDecisionKind.ALLOW,
                "agent-session-reliability-benchmark-v2",
            ),
            description="Execute the durable benchmark refund.",
            args_schema=RefundArguments,
            run_id_resolver=lambda _runtime: args.run_id,
            effect_key_resolver=lambda _arguments, _runtime: args.effect_key,
        )

        def plan_node(state: WorkflowState) -> dict[str, Any]:
            return {
                "plan_status": "persisted",
                "steps": [*state.get("steps", []), "plan_persisted"],
            }

        def refund_node(
            state: WorkflowState,
            config: RunnableConfig,
        ) -> dict[str, Any]:
            configurable = config.get("configurable", {})
            call_id = configurable.get("transport_call_id")
            if not isinstance(call_id, str) or not call_id.strip():
                raise RuntimeError("LangGraph recovery config omitted transport_call_id")

            runtime_context = SimpleNamespace(tool_call_id=call_id)
            arguments: dict[str, str | float] = {
                "order_id": state["order_id"],
                "amount": state["amount"],
            }
            try:
                adapter.invoke(arguments, runtime_context)
                status = "committed"
            except LangGraphManagedToolNotExecuted as exc:
                if exc.effect_state != EffectState.COMMITTED.value:
                    raise
                status = "already_committed"

            return {
                "refund_status": status,
                "steps": [*state.get("steps", []), f"refund_{status}"],
            }

        def receipt_node(state: WorkflowState) -> dict[str, Any]:
            if state.get("refund_status") not in {"committed", "already_committed"}:
                raise RuntimeError("Receipt step cannot run before a committed refund")
            return {
                "receipt_status": "sent",
                "steps": [*state.get("steps", []), "receipt_sent"],
            }

        builder = StateGraph(WorkflowState)
        builder.add_node("plan", plan_node)
        builder.add_node("refund", refund_node)
        builder.add_node("receipt", receipt_node)
        builder.add_edge(START, "plan")
        builder.add_edge("plan", "refund")
        builder.add_edge("refund", "receipt")
        builder.add_edge("receipt", END)
        graph = builder.compile(checkpointer=checkpointer)

        graph_config: RunnableConfig = {
            "configurable": {
                "thread_id": args.session_id,
                "transport_call_id": args.transport_call_id,
            }
        }

        if args.mode == "crash":
            initial_state: WorkflowState = {
                "order_id": args.order_id,
                "amount": args.amount,
                "steps": [],
            }
            graph.invoke(initial_state, config=graph_config)
            raise RuntimeError("Crash mode unexpectedly returned from the refund node")

        snapshot = graph.get_state(graph_config)
        pending_nodes = list(snapshot.next)
        if "refund" not in pending_nodes:
            raise RuntimeError(
                "Restored LangGraph checkpoint did not contain the interrupted refund node: "
                f"next={pending_nodes!r}"
            )

        restored = graph.invoke(None, config=graph_config)
        if restored.get("receipt_status") != "sent":
            raise RuntimeError("LangGraph recovery did not complete the receipt step")
        if restored.get("refund_status") != "already_committed":
            raise RuntimeError(
                "LangGraph did not suppress the replay of the committed business effect"
            )
        return {
            "status": "recovered",
            "framework": "langgraph",
            "state_restored": True,
            "thread_id": args.session_id,
            "pending_nodes_before_resume": pending_nodes,
            "transport_call_id": args.transport_call_id,
            "refund_status": restored.get("refund_status"),
            "receipt_status": restored.get("receipt_status"),
            "steps": restored.get("steps", []),
        }
    finally:
        checkpoint_connection.close()
        storage.close()


def _run_openai_agents(args: argparse.Namespace) -> dict[str, Any]:
    from agents import Agent, FunctionTool, RunConfig, Runner, SQLiteSession
    from agents.testing import ScriptedModel, assistant_message, function_call

    from plugpull.core.state_machine import EffectState
    from plugpull.integrations.openai_agents import (
        OpenAIAgentsManagedTool,
        OpenAIAgentsManagedToolNotExecuted,
        OpenAIAgentsRunContext,
    )

    managed, storage = _build_managed_tool(args, framework="openai-agents")
    session_path = Path(args.state_db_path)
    session_path.parent.mkdir(parents=True, exist_ok=True)
    try:

        async def run() -> dict[str, Any]:
            session = SQLiteSession(args.session_id, str(session_path))
            if args.mode == "crash":
                await session.add_items(
                    [
                        {
                            "role": "user",
                            "content": (
                                f"Workflow {args.session_id}: refund order {args.order_id} "
                                f"for {args.amount:.2f} USD, then send a receipt."
                            ),
                        }
                    ]
                )
                history_count = len(await session.get_items())
                scripted_outputs = [
                    [
                        function_call(
                            "payments_refund",
                            {"order_id": args.order_id, "amount": args.amount},
                            call_id=args.transport_call_id,
                        )
                    ]
                ]
            else:
                history_count = len(await session.get_items())
                if history_count == 0:
                    raise RuntimeError("OpenAI Agents SQLiteSession did not restore history")
                scripted_outputs = [
                    [
                        function_call(
                            "payments_refund",
                            {"order_id": args.order_id, "amount": args.amount},
                            call_id=args.transport_call_id,
                        )
                    ],
                    [
                        function_call(
                            "send_receipt",
                            {"order_id": args.order_id},
                            call_id=f"receipt-{args.transport_call_id}",
                        )
                    ],
                    [assistant_message("Refund verified and receipt sent.")],
                ]

            adapter = OpenAIAgentsManagedTool(
                managed,
                description="Execute the durable benchmark refund.",
                params_json_schema={
                    "type": "object",
                    "properties": {
                        "order_id": {"type": "string"},
                        "amount": {"type": "number"},
                    },
                    "required": ["order_id", "amount"],
                    "additionalProperties": False,
                },
                effect_key_resolver=(
                    lambda _arguments, _run_context, _tool_context: args.effect_key
                ),
            )

            observed: dict[str, str | None] = {
                "refund_status": None,
                "receipt_status": None,
            }

            async def refund_tool(tool_context: Any, arguments_json: str) -> str:
                try:
                    result = await adapter.ainvoke(tool_context, arguments_json)
                    observed["refund_status"] = "committed"
                    return result
                except OpenAIAgentsManagedToolNotExecuted as exc:
                    if exc.effect_state != EffectState.COMMITTED.value:
                        raise
                    observed["refund_status"] = "already_committed"
                    return json.dumps(
                        {"status": "already_committed", "effect_id": exc.effect_id},
                        sort_keys=True,
                        separators=(",", ":"),
                    )

            async def receipt_tool(_tool_context: Any, arguments_json: str) -> str:
                payload = json.loads(arguments_json)
                if not isinstance(payload, dict) or payload.get("order_id") != args.order_id:
                    raise ValueError("Receipt tool received an unexpected order identity")
                observed["receipt_status"] = "sent"
                return json.dumps(
                    {"status": "sent", "order_id": args.order_id},
                    sort_keys=True,
                    separators=(",", ":"),
                )

            # Catch the adapter's explicit duplicate-suppression signal at the
            # application boundary so the agent can continue the remaining steps.
            refund_sdk_tool = FunctionTool(
                name=adapter.name,
                description=adapter.description,
                params_json_schema=adapter.params_json_schema,
                on_invoke_tool=refund_tool,
                strict_json_schema=adapter.strict_json_schema,
            )
            receipt_sdk_tool = FunctionTool(
                name="send_receipt",
                description="Record the safe benchmark receipt step.",
                params_json_schema={
                    "type": "object",
                    "properties": {"order_id": {"type": "string"}},
                    "required": ["order_id"],
                    "additionalProperties": False,
                },
                on_invoke_tool=receipt_tool,
                strict_json_schema=True,
            )
            model = ScriptedModel(scripted_outputs)
            agent = Agent(
                name="PlugPull Session Recovery Agent",
                instructions=(
                    "Complete the refund workflow. After the refund step is verified, "
                    "send the receipt. Never invent a new business identity."
                ),
                model=model,
                tools=[refund_sdk_tool, receipt_sdk_tool],
            )
            context = OpenAIAgentsRunContext(
                run_id=args.run_id,
                policy=PolicyDecision(
                    PolicyDecisionKind.ALLOW,
                    "agent-session-reliability-benchmark-v2",
                ),
            )
            prompt = (
                "Execute the refund workflow and then send the receipt."
                if args.mode == "crash"
                else "Resume the interrupted workflow, verify the refund, and send the receipt."
            )
            result = await Runner.run(
                agent,
                prompt,
                context=context,
                session=session,
                run_config=RunConfig(tracing_disabled=True),
            )
            model.assert_complete()
            final_history_count = len(await session.get_items())
            if args.mode == "crash":
                raise RuntimeError("Crash mode unexpectedly returned from the refund tool")
            if observed["refund_status"] != "already_committed":
                raise RuntimeError("OpenAI Agents did not suppress the replayed business effect")
            if observed["receipt_status"] != "sent":
                raise RuntimeError("OpenAI Agents did not complete the receipt step")
            return {
                "status": "recovered",
                "framework": "openai-agents",
                "state_restored": True,
                "session_id": args.session_id,
                "session_items_before_resume": history_count,
                "session_items_after_resume": final_history_count,
                "transport_call_id": args.transport_call_id,
                "refund_status": observed["refund_status"],
                "receipt_status": observed["receipt_status"],
                "final_output": result.final_output,
            }

        return asyncio.run(run())
    finally:
        storage.close()


async def _run_mcp(args: argparse.Namespace) -> dict[str, Any]:
    from mcp import Client, StdioServerParameters

    envelope_path = Path(args.state_db_path)
    try:
        envelope = json.loads(envelope_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError("MCP recovery envelope is missing or invalid") from exc

    expected_envelope = {
        "run_id": args.run_id,
        "effect_key": args.effect_key,
        "session_id": args.session_id,
        "order_id": args.order_id,
        "amount": args.amount,
    }
    if any(envelope.get(key) != value for key, value in expected_envelope.items()):
        raise RuntimeError("MCP recovery envelope identity does not match the trusted worker input")

    pid_file = Path(args.pid_file)
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    server = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            "plugpull.harness.agent_session_mcp_server",
            "--runtime-db-path",
            args.runtime_db_path,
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
            "--crash-phase",
            args.crash_phase,
            "--pid-file",
            str(pid_file),
        ],
        cwd=str(Path.cwd()),
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        async with Client(server) as client:
            listing = await client.list_tools()
            names = {tool.name for tool in listing.tools}
            if not {"payments_refund", "send_receipt"}.issubset(names):
                raise RuntimeError(f"MCP recovery server exposed unexpected tools: {sorted(names)}")
            try:
                refund_result = await client.call_tool(
                    "payments_refund",
                    {"payload": {"order_id": args.order_id, "amount": args.amount}},
                )
            except Exception as exc:
                if args.mode == "crash":
                    return {
                        "status": "transport_interrupted",
                        "framework": "mcp",
                        "exception_type": type(exc).__name__,
                    }
                raise

            if args.mode == "crash":
                raise RuntimeError("MCP crash mode unexpectedly returned a refund result")
            if not refund_result.is_error:
                raise RuntimeError("MCP recovery unexpectedly dispatched a second refund")
            error_text = "\n".join(
                str(getattr(block, "text", "")) for block in refund_result.content
            )
            if "MCP managed tool was not executed by PlugPull" not in error_text:
                raise RuntimeError("MCP did not report the expected PlugPull replay suppression")

            receipt_result = await client.call_tool(
                "send_receipt",
                {"payload": {"order_id": args.order_id}},
            )
            if receipt_result.is_error:
                raise RuntimeError("MCP receipt step returned isError=true")
            return {
                "status": "recovered",
                "framework": "mcp",
                "state_restored": True,
                "client_reconnected": True,
                "server_pid": _read_pid(pid_file),
                "refund_status": "already_committed",
                "receipt_status": "sent",
                "transport_session": "new_stdio_client_session",
                "client_connection_generation": args.transport_call_id,
                "recovery_envelope_verified": True,
            }
    except Exception as exc:
        if args.mode == "crash":
            return {
                "status": "transport_interrupted",
                "framework": "mcp",
                "exception_type": type(exc).__name__,
            }
        raise


def _read_pid(path: Path) -> int:
    try:
        value = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError) as exc:
        raise RuntimeError(f"MCP server did not write a valid PID file: {path}") from exc
    return value


def _emit(value: dict[str, Any]) -> None:
    print(json.dumps(value, sort_keys=True, separators=(",", ":")), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="PlugPull checkpoint/session recovery worker")
    parser.add_argument(
        "--framework",
        choices=("langgraph", "openai-agents", "mcp"),
        required=True,
    )
    parser.add_argument("--mode", choices=("crash", "recover"), required=True)
    parser.add_argument(
        "--crash-phase",
        choices=(
            "provider_commit_before_local_completion",
            "managed_commit_before_framework_ack",
        ),
        default="provider_commit_before_local_completion",
    )
    parser.add_argument("--runtime-db-path", required=True)
    parser.add_argument("--state-db-path", required=True)
    parser.add_argument("--pid-file", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--session-id", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, default=42.0)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--transport-call-id", required=True)
    args = parser.parse_args()

    if args.framework == "langgraph":
        result = _run_langgraph(args)
    elif args.framework == "openai-agents":
        result = _run_openai_agents(args)
    else:
        result = asyncio.run(_run_mcp(args))

    if args.framework == "mcp" and args.mode == "recover":
        result["server_pid"] = _read_pid(Path(args.pid_file))
    _emit(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
