"""One native agent-framework session for V8 shared-identity concurrency tests."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, TypedDict

from plugpull.core.types import ContractClass, PolicyDecision, PolicyDecisionKind
from plugpull.harness.agent_provider import build_oracle_callbacks
from plugpull.harness.agent_session_reliability import _read_local_effect_snapshot
from plugpull.integrations.tool import ManagedTool
from plugpull.runtime import EffectRuntime
from plugpull.storage.sqlite import SQLiteStorage

SCOPE_PATH = "agent/session-reliability-benchmark/payments"
TOOL_NAME = "payments.refund"


def _provider_reference(value: Any) -> str | None:
    if not isinstance(value, dict):
        return None
    reference = value.get("provider_effect_id")
    return reference if isinstance(reference, str) else None


def _wait_for_committed(args: argparse.Namespace) -> dict[str, Any]:
    durable_key = _durable_key(args.run_id, args.effect_key)
    deadline = time.monotonic() + args.contention_timeout
    last_snapshot: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        last_snapshot = _read_local_effect_snapshot(Path(args.runtime_db_path), durable_key)
        if last_snapshot is not None and last_snapshot.get("state") == "COMMITTED":
            return last_snapshot
        if last_snapshot is not None and last_snapshot.get("state") in {
            "FAILED",
            "DENIED",
            "NEEDS_HUMAN",
        }:
            raise RuntimeError(
                f"shared effect reached an unexpected terminal state: {last_snapshot.get('state')}"
            )
        time.sleep(0.02)
    raise TimeoutError(
        "timed out waiting for the competing agent to commit the shared effect; "
        f"last_snapshot={last_snapshot!r}"
    )


def _durable_key(run_id: str, effect_key: str) -> str:
    identity = json.dumps(
        [run_id, SCOPE_PATH, TOOL_NAME, effect_key],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return f"plugpull-tool-v1:{identity}"


def _build_managed(args: argparse.Namespace) -> tuple[ManagedTool, SQLiteStorage]:
    storage = SQLiteStorage(Path(args.runtime_db_path), settle_window_seconds=0.0)
    runtime = EffectRuntime(
        storage,
        worker_id=f"agent-concurrent-v8-{args.framework}-{args.worker_id}",
        lease_ttl=args.lease_ttl,
    )
    provider_call, provider_lookup = build_oracle_callbacks(
        args.oracle_url,
        timeout_seconds=args.http_timeout,
        framework=args.framework,
        seed=args.seed,
    )
    managed = ManagedTool(
        runtime,
        name=TOOL_NAME,
        version="1",
        scope_path=SCOPE_PATH,
        contract_class=ContractClass.LOOKUP_RECONCILABLE,
        provider_call=provider_call,
        provider_lookup=provider_lookup,
        provider_reference=_provider_reference,
    )
    return managed, storage


def _resolve_langgraph_refund(adapter: Any, runtime_context: Any, args: argparse.Namespace) -> str:
    from plugpull.core.state_machine import EffectState
    from plugpull.integrations.langgraph import LangGraphManagedToolNotExecuted

    try:
        adapter.invoke(
            {"order_id": args.order_id, "amount": args.amount},
            runtime_context,
        )
        return "committed"
    except LangGraphManagedToolNotExecuted as exc:
        if exc.effect_state != EffectState.COMMITTED.value:
            _wait_for_committed(args)
            try:
                adapter.invoke(
                    {"order_id": args.order_id, "amount": args.amount},
                    runtime_context,
                )
                return "committed"
            except LangGraphManagedToolNotExecuted as replay:
                if replay.effect_state != EffectState.COMMITTED.value:
                    raise
                return "already_committed"
        return "already_committed"


def _run_langgraph(args: argparse.Namespace) -> dict[str, Any]:

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph
    from pydantic import BaseModel

    from plugpull.integrations.langgraph import LangGraphManagedTool

    class RefundArguments(BaseModel):
        order_id: str
        amount: float

    class WorkflowState(TypedDict, total=False):
        order_id: str
        amount: float
        refund_status: str
        receipt_status: str
        steps: list[str]

    managed, storage = _build_managed(args)
    state_path = Path(args.state_db_path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    checkpoint_connection = sqlite3.connect(state_path, check_same_thread=False)
    try:
        checkpointer = SqliteSaver(checkpoint_connection)
        checkpointer.setup()
        adapter = LangGraphManagedTool(
            managed,
            policy=PolicyDecision(PolicyDecisionKind.ALLOW, "agent-concurrent-replay-v8"),
            description="Execute the shared durable V8 refund.",
            args_schema=RefundArguments,
            run_id_resolver=lambda _runtime: args.run_id,
            effect_key_resolver=lambda _arguments, _runtime: args.effect_key,
        )

        def refund_node(state: WorkflowState, config: RunnableConfig) -> dict[str, Any]:
            call_id = config.get("configurable", {}).get("transport_call_id")
            if not isinstance(call_id, str) or not call_id:
                raise RuntimeError("LangGraph V8 worker has no transport call identity")
            status = _resolve_langgraph_refund(
                adapter,
                SimpleNamespace(tool_call_id=call_id),
                args,
            )
            return {
                "refund_status": status,
                "steps": [*state.get("steps", []), f"refund_{status}"],
            }

        def receipt_node(state: WorkflowState) -> dict[str, Any]:
            if state.get("refund_status") not in {"committed", "already_committed"}:
                raise RuntimeError("receipt cannot run before shared refund is committed")
            return {
                "receipt_status": "sent",
                "steps": [*state.get("steps", []), "receipt_sent"],
            }

        graph = StateGraph(WorkflowState)
        graph.add_node("refund", refund_node)
        graph.add_node("receipt", receipt_node)
        graph.add_edge(START, "refund")
        graph.add_edge("refund", "receipt")
        graph.add_edge("receipt", END)
        app = graph.compile(checkpointer=checkpointer)
        call_id = f"v8-call-{args.worker_id}"
        result = app.invoke(
            {"order_id": args.order_id, "amount": args.amount, "steps": []},
            config={"configurable": {"thread_id": args.session_id, "transport_call_id": call_id}},
        )
        if result.get("receipt_status") != "sent":
            raise RuntimeError("LangGraph V8 session did not complete receipt")
        return {
            "framework": args.framework,
            "worker_id": args.worker_id,
            "session_id": args.session_id,
            "refund_status": result.get("refund_status"),
            "receipt_status": result.get("receipt_status"),
            "steps": result.get("steps", []),
            "state_restored": True,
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

    managed, storage = _build_managed(args)
    state_path = Path(args.state_db_path)
    state_path.parent.mkdir(parents=True, exist_ok=True)

    async def run() -> dict[str, Any]:
        session = SQLiteSession(args.session_id, str(state_path))
        adapter = OpenAIAgentsManagedTool(
            managed,
            description="Execute the shared durable V8 refund.",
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
        observed: dict[str, str | None] = {"refund_status": None, "receipt_status": None}

        async def refund_tool(tool_context: Any, arguments_json: str) -> str:
            try:
                output = await adapter.ainvoke(tool_context, arguments_json)
                observed["refund_status"] = "committed"
                return output
            except OpenAIAgentsManagedToolNotExecuted as exc:
                if exc.effect_state != EffectState.COMMITTED.value:
                    _wait_for_committed(args)
                    try:
                        output = await adapter.ainvoke(tool_context, arguments_json)
                        observed["refund_status"] = "committed"
                        return output
                    except OpenAIAgentsManagedToolNotExecuted as replay:
                        if replay.effect_state != EffectState.COMMITTED.value:
                            raise
                observed["refund_status"] = "already_committed"
                return json.dumps(
                    {"status": "already_committed", "effect_id": exc.effect_id},
                    sort_keys=True,
                    separators=(",", ":"),
                )

        async def receipt_tool(_tool_context: Any, arguments_json: str) -> str:
            payload = json.loads(arguments_json)
            if payload.get("order_id") != args.order_id:
                raise ValueError("V8 receipt order identity mismatch")
            observed["receipt_status"] = "sent"
            return json.dumps({"status": "sent", "order_id": args.order_id}, separators=(",", ":"))

        refund_sdk_tool = FunctionTool(
            name=adapter.name,
            description=adapter.description,
            params_json_schema=adapter.params_json_schema,
            on_invoke_tool=refund_tool,
            strict_json_schema=adapter.strict_json_schema,
        )
        receipt_sdk_tool = FunctionTool(
            name="send_receipt",
            description="Record this agent session's safe receipt step.",
            params_json_schema={
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
                "additionalProperties": False,
            },
            on_invoke_tool=receipt_tool,
            strict_json_schema=True,
        )
        model = ScriptedModel(
            [
                [
                    function_call(
                        "payments_refund",
                        {"order_id": args.order_id, "amount": args.amount},
                        call_id=f"v8-refund-{args.worker_id}",
                    )
                ],
                [
                    function_call(
                        "send_receipt",
                        {"order_id": args.order_id},
                        call_id=f"v8-receipt-{args.worker_id}",
                    )
                ],
                [assistant_message("Refund verified and receipt sent.")],
            ]
        )
        agent = Agent(
            name="PlugPull Concurrent Agent V8",
            instructions="Use the trusted shared business-effect identity; then send the receipt.",
            model=model,
            tools=[refund_sdk_tool, receipt_sdk_tool],
        )
        context = OpenAIAgentsRunContext(
            run_id=args.run_id,
            policy=PolicyDecision(PolicyDecisionKind.ALLOW, "agent-concurrent-replay-v8"),
        )
        result = await Runner.run(
            agent,
            "Execute the shared refund and send this session's receipt.",
            context=context,
            session=session,
            run_config=RunConfig(tracing_disabled=True),
        )
        model.assert_complete()
        if observed["refund_status"] not in {"committed", "already_committed"}:
            raise RuntimeError("OpenAI Agents did not resolve the shared refund")
        if observed["receipt_status"] != "sent":
            raise RuntimeError("OpenAI Agents V8 session did not send its receipt")
        return {
            "framework": args.framework,
            "worker_id": args.worker_id,
            "session_id": args.session_id,
            "refund_status": observed["refund_status"],
            "receipt_status": observed["receipt_status"],
            "final_output": result.final_output,
            "state_restored": True,
        }

    try:
        return asyncio.run(run())
    finally:
        storage.close()


async def _run_mcp(args: argparse.Namespace) -> dict[str, Any]:
    from mcp import Client, StdioServerParameters

    pid_file = Path(args.pid_file)
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    server = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            "plugpull.harness.agent_concurrent_mcp_server_v8",
            "--runtime-db-path",
            str(Path(args.runtime_db_path).resolve()),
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
            "--worker-id",
            args.worker_id,
            "--pid-file",
            str(pid_file.resolve()),
        ],
        cwd=str(Path.cwd()),
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    async with Client(server) as client:
        listing = await client.list_tools()
        names = {tool.name for tool in listing.tools}
        if not {"payments_refund", "send_receipt"}.issubset(names):
            raise RuntimeError(f"V8 MCP worker exposed unexpected tools: {sorted(names)}")

        refund = await client.call_tool(
            "payments_refund",
            {"payload": {"order_id": args.order_id, "amount": args.amount}},
        )
        if refund.is_error:
            _wait_for_committed(args)
            replay = await client.call_tool(
                "payments_refund",
                {"payload": {"order_id": args.order_id, "amount": args.amount}},
            )
            if not replay.is_error:
                raise RuntimeError("MCP replay unexpectedly dispatched the shared effect")
            error_text = "\n".join(str(getattr(block, "text", "")) for block in replay.content)
            if "state=COMMITTED" not in error_text:
                raise RuntimeError(
                    f"MCP duplicate suppression did not observe COMMITTED: {error_text}"
                )
            refund_status = "already_committed"
        else:
            refund_status = "committed"

        receipt = await client.call_tool(
            "send_receipt",
            {"payload": {"order_id": args.order_id}},
        )
        if receipt.is_error:
            raise RuntimeError("MCP V8 receipt tool returned isError=true")
        return {
            "framework": args.framework,
            "worker_id": args.worker_id,
            "session_id": args.session_id,
            "refund_status": refund_status,
            "receipt_status": "sent",
            "client_session": "independent_stdio_session",
            "server_pid": int(pid_file.read_text(encoding="utf-8").strip()),
            "state_restored": True,
        }


def _preflight_framework(framework: str) -> None:
    """Load optional SDK modules before the parent releases the start barrier."""

    if framework == "langgraph":
        from langchain_core.runnables import RunnableConfig as _RunnableConfig
        from langgraph.checkpoint.sqlite import SqliteSaver as _SqliteSaver
        from langgraph.graph import END as _END
        from langgraph.graph import START as _START
        from langgraph.graph import StateGraph as _StateGraph
        from pydantic import BaseModel as _BaseModel

        del _RunnableConfig, _SqliteSaver, _END, _START, _StateGraph, _BaseModel
    elif framework == "openai-agents":
        from agents import Agent as _Agent
        from agents import FunctionTool as _FunctionTool
        from agents import RunConfig as _RunConfig
        from agents import Runner as _Runner
        from agents import SQLiteSession as _SQLiteSession
        from agents.testing import ScriptedModel as _ScriptedModel
        from pydantic import BaseModel as _BaseModel

        del _Agent, _FunctionTool, _RunConfig, _Runner, _SQLiteSession, _ScriptedModel, _BaseModel
    elif framework == "mcp":
        from mcp import Client as _Client
        from mcp import StdioServerParameters as _StdioServerParameters
        from mcp.server import MCPServer as _MCPServer
        from pydantic import BaseModel as _BaseModel

        del _Client, _StdioServerParameters, _MCPServer, _BaseModel
    else:
        raise ValueError(f"unsupported V8 agent framework: {framework}")


def _wait_for_gate(args: argparse.Namespace) -> None:
    ready_path = Path(args.ready_file)
    ready_path.parent.mkdir(parents=True, exist_ok=True)
    ready_path.write_text(
        json.dumps({"worker_id": args.worker_id, "framework": args.framework, "pid": os.getpid()}),
        encoding="utf-8",
    )
    gate = Path(args.gate_file)
    deadline = time.monotonic() + args.process_timeout
    while time.monotonic() < deadline:
        if gate.exists():
            return
        time.sleep(0.01)
    raise TimeoutError("V8 parent did not release the concurrent-start barrier")


def main() -> int:
    parser = argparse.ArgumentParser(description="One concurrent PlugPull V8 agent session")
    parser.add_argument("--framework", choices=("langgraph", "openai-agents", "mcp"), required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--runtime-db-path", required=True)
    parser.add_argument("--state-db-path", required=True)
    parser.add_argument("--pid-file", required=True)
    parser.add_argument("--ready-file", required=True)
    parser.add_argument("--gate-file", required=True)
    parser.add_argument("--oracle-url", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--effect-key", required=True)
    parser.add_argument("--session-id", required=True)
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--lease-ttl", type=float, required=True)
    parser.add_argument("--http-timeout", type=float, required=True)
    parser.add_argument("--contention-timeout", type=float, required=True)
    parser.add_argument("--process-timeout", type=float, required=True)
    args = parser.parse_args()

    started = time.perf_counter()
    try:
        _preflight_framework(args.framework)
        _wait_for_gate(args)
        if args.framework == "langgraph":
            result = _run_langgraph(args)
        elif args.framework == "openai-agents":
            result = _run_openai_agents(args)
        else:
            result = asyncio.run(_run_mcp(args))
        result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 3)
        result["status"] = "completed"
        print(json.dumps(result, sort_keys=True, separators=(",", ":")), flush=True)
        return 0
    except Exception as exc:
        failure = {
            "status": "failed",
            "framework": args.framework,
            "worker_id": args.worker_id,
            "exception_type": type(exc).__name__,
            "error": str(exc),
        }
        print(json.dumps(failure, sort_keys=True, separators=(",", ":")), flush=True)
        import traceback

        traceback.print_exc(file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
