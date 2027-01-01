"""LangGraph adapter for PlugPull-managed side-effecting tools.

The module keeps LangGraph and LangChain imports lazy so importing PlugPull's
framework-neutral integration package does not require either optional package.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

from plugpull.core.types import JSONValue, PolicyDecision
from plugpull.integrations._async import run_sync_cancellation_safe
from plugpull.integrations.tool import ManagedTool, ToolExecutionResult

LangGraphRuntime = Any
RunIdResolver = Callable[[LangGraphRuntime], str]
EffectKeyResolver = Callable[[Mapping[str, JSONValue], LangGraphRuntime], str]
PolicyResolver = Callable[[Mapping[str, JSONValue], LangGraphRuntime], PolicyDecision]


class LangGraphIntegrationError(RuntimeError):
    """Base error for PlugPull's LangGraph adapter."""


class LangGraphIdentityError(LangGraphIntegrationError):
    """Raised when LangGraph does not provide a stable tool/run identity."""


class LangGraphManagedToolNotExecuted(LangGraphIntegrationError):
    """Raised when PlugPull refuses to dispatch a repeated or non-ready effect."""

    def __init__(
        self,
        *,
        effect_id: str,
        effect_state: str,
        reason: str | None,
        tool_call_id: str,
    ) -> None:
        self.effect_id = effect_id
        self.effect_state = effect_state
        self.reason = reason
        self.tool_call_id = tool_call_id
        detail = reason or "PlugPull did not dispatch this invocation"
        super().__init__(
            f"LangGraph tool call {tool_call_id!r} was not executed by PlugPull: "
            f"effect={effect_id!r}, state={effect_state}, reason={detail}. "
            "Do not create a new tool-call identity to bypass an unresolved effect."
        )


class LangGraphManagedTool:
    """Expose a :class:`ManagedTool` as a LangGraph-compatible structured tool.

    ``thread_id`` is used as the default durable PlugPull ``run_id`` because it
    scopes a LangGraph conversation across checkpointed invocations. The
    ``tool_call_id`` is the default effect key, making a replay of the same
    checkpointed tool call resolve to the same durable effect. Applications
    with a stronger business identity should provide ``effect_key_resolver``.

    A durable ``PolicyDecision`` (or resolver) is mandatory. The model never
    supplies the policy decision, run identity, or effect identity.
    """

    def __init__(
        self,
        managed_tool: ManagedTool,
        *,
        policy: PolicyDecision | PolicyResolver,
        description: str,
        args_schema: Any,
        name: str | None = None,
        run_id_resolver: RunIdResolver | None = None,
        effect_key_resolver: EffectKeyResolver | None = None,
        return_direct: bool = False,
    ) -> None:
        if not isinstance(managed_tool, ManagedTool):
            raise TypeError("managed_tool must be a ManagedTool instance")
        if not isinstance(policy, PolicyDecision) and not callable(policy):
            raise TypeError("policy must be a PolicyDecision or policy resolver")
        if not isinstance(description, str) or not description.strip():
            raise ValueError("description must be a non-empty string")
        if args_schema is None:
            raise ValueError("args_schema is required to expose a precise model-facing tool schema")

        self.managed_tool = managed_tool
        self.policy = policy
        self.description = description.strip()
        self.args_schema = args_schema
        self.name = self._normalize_tool_name(name or managed_tool.name)
        self.run_id_resolver = run_id_resolver or self._default_run_id
        self.effect_key_resolver = effect_key_resolver or self._default_effect_key
        self.return_direct = return_direct

    def invoke(
        self,
        arguments: Mapping[str, JSONValue],
        runtime: LangGraphRuntime,
    ) -> JSONValue:
        """Synchronously execute a LangGraph tool call through ``ManagedTool``."""

        run_id, effect_key, policy, tool_call_id = self._resolve_invocation(
            arguments,
            runtime,
        )
        outcome: ToolExecutionResult = self.managed_tool.execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=arguments,
            policy=policy,
        )
        if not outcome.executed:
            raise LangGraphManagedToolNotExecuted(
                effect_id=outcome.effect.effect_id,
                effect_state=outcome.effect.state.value,
                reason=outcome.reason,
                tool_call_id=tool_call_id,
            )
        return outcome.value

    async def ainvoke(
        self,
        arguments: Mapping[str, JSONValue],
        runtime: LangGraphRuntime,
    ) -> JSONValue:
        """Run durable execution without abandoning it on caller cancellation."""

        return await run_sync_cancellation_safe(
            self.invoke,
            dict(arguments),
            runtime,
        )

    def as_tool(self) -> Any:
        """Return a ``StructuredTool`` ready for ``ToolNode`` or a LangGraph agent.

        Requires the optional ``langgraph`` extra. The tool schema is supplied by
        the caller so internal runtime metadata never appears as model arguments.
        """

        try:
            from langchain_core.tools import StructuredTool
            from langgraph.prebuilt import ToolRuntime
        except ImportError as exc:
            raise ImportError(
                "LangGraph integration requires the optional dependencies. "
                "Install PlugPull with `pip install 'plugpull[langgraph]'`."
            ) from exc

        adapter = self

        def invoke_tool(runtime: Any, **arguments: Any) -> JSONValue:
            """Execute the provider effect with PlugPull's durable guard."""

            return adapter.invoke(arguments, runtime)

        async def ainvoke_tool(runtime: Any, **arguments: Any) -> JSONValue:
            """Execute the provider effect asynchronously without blocking LangGraph."""

            return await adapter.ainvoke(arguments, runtime)

        # LangChain's schema builder and LangGraph's ToolNode both recognize
        # ToolRuntime by this concrete annotation. Assign it after definition so
        # the optional runtime type need not be imported at module load time.
        invoke_tool.__annotations__["runtime"] = ToolRuntime
        ainvoke_tool.__annotations__["runtime"] = ToolRuntime

        return StructuredTool.from_function(
            func=invoke_tool,
            coroutine=ainvoke_tool,
            name=self.name,
            description=self.description,
            args_schema=self.args_schema,
            return_direct=self.return_direct,
        )

    def _resolve_invocation(
        self,
        arguments: Mapping[str, JSONValue],
        runtime: LangGraphRuntime,
    ) -> tuple[str, str, PolicyDecision, str]:
        if not isinstance(arguments, Mapping):
            raise TypeError("LangGraph tool arguments must be a mapping")
        normalized_arguments = dict(arguments)
        tool_call_id = self._required_runtime_text(runtime, "tool_call_id")
        run_id = self.run_id_resolver(runtime)
        effect_key = self.effect_key_resolver(normalized_arguments, runtime)
        self._require_text(run_id, "run_id")
        self._require_text(effect_key, "effect_key")

        if isinstance(self.policy, PolicyDecision):
            decision = self.policy
        else:
            decision = self.policy(normalized_arguments, runtime)
        if not isinstance(decision, PolicyDecision):
            raise TypeError("policy resolver must return a PolicyDecision")
        return run_id, effect_key, decision, tool_call_id

    @classmethod
    def _default_run_id(cls, runtime: LangGraphRuntime) -> str:
        execution_info = getattr(runtime, "execution_info", None)
        thread_id = getattr(execution_info, "thread_id", None)
        if not isinstance(thread_id, str) or not thread_id.strip():
            config = getattr(runtime, "config", None)
            configurable = config.get("configurable", {}) if isinstance(config, Mapping) else {}
            thread_id = configurable.get("thread_id") if isinstance(configurable, Mapping) else None
        if not isinstance(thread_id, str) or not thread_id.strip():
            raise LangGraphIdentityError(
                "A stable LangGraph thread_id is required. Compile with a checkpointer "
                "and invoke with config={'configurable': {'thread_id': ...}}, or provide "
                "run_id_resolver."
            )
        return thread_id

    @staticmethod
    def _default_effect_key(
        _arguments: Mapping[str, JSONValue],
        runtime: LangGraphRuntime,
    ) -> str:
        tool_call_id = getattr(runtime, "tool_call_id", None)
        if not isinstance(tool_call_id, str) or not tool_call_id.strip():
            raise LangGraphIdentityError(
                "LangGraph did not provide tool_call_id. Provide effect_key_resolver "
                "when invoking the adapter outside ToolNode."
            )
        return f"langgraph-tool-call:{tool_call_id}"

    @staticmethod
    def _required_runtime_text(runtime: LangGraphRuntime, name: str) -> str:
        value = getattr(runtime, name, None)
        if not isinstance(value, str) or not value.strip():
            raise LangGraphIdentityError(f"LangGraph runtime is missing a stable {name}")
        return value

    @staticmethod
    def _normalize_tool_name(value: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("tool name must be a non-empty string")
        normalized = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip()).strip("_")
        if not normalized:
            raise ValueError("tool name must contain at least one alphanumeric character")
        return normalized

    @staticmethod
    def _require_text(value: str, field_name: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty string")
