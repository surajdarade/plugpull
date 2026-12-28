"""MCP server adapter for PlugPull-managed side-effecting tools.

The optional MCP SDK is imported only when a tool is registered or a server is
created. Durable identity and policy are supplied by trusted application code;
MCP request IDs and client-provided headers are deliberately not used as
idempotency identities.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast

from plugpull.core.errors import ArgsConflict
from plugpull.core.types import ContractClass, JSONValue, PolicyDecision
from plugpull.integrations.tool import ManagedTool, ToolExecutionResult, ToolInvocationError

MCPContext = Any
RunIdResolver = Callable[[MCPContext], str]
EffectKeyResolver = Callable[[Mapping[str, JSONValue], MCPContext], str]
PolicyResolver = Callable[[Mapping[str, JSONValue], MCPContext], PolicyDecision]


class MCPIntegrationError(RuntimeError):
    """Base error for PlugPull's MCP integration."""


class MCPIdentityError(MCPIntegrationError):
    """Raised when trusted application context cannot produce durable identity."""


class MCPManagedToolNotExecuted(MCPIntegrationError):
    """Raised when PlugPull refuses to dispatch a duplicate or non-ready effect."""

    def __init__(
        self,
        *,
        effect_id: str,
        effect_state: str,
        reason: str | None,
    ) -> None:
        self.effect_id = effect_id
        self.effect_state = effect_state
        self.reason = reason
        detail = reason or "PlugPull did not dispatch this invocation"
        super().__init__(
            "MCP managed tool was not executed by PlugPull: "
            f"effect={effect_id!r}, state={effect_state}, reason={detail}. "
            "Do not create a new business effect identity to bypass an unresolved effect."
        )


class MCPManagedTool:
    """Expose one framework-neutral ``ManagedTool`` as an MCP server tool.

    ``input_model`` is a Pydantic v2 model used by the official MCP Python SDK to
    publish a validated argument schema. The SDK injects its ``Context`` object
    into the handler; that context is passed to trusted application resolvers.

    A run ID and a business effect key are both mandatory. MCP's ``request_id``
    changes between protocol calls and is not a durable workflow identity. MCP
    request headers are client-provided unless an authentication layer validates
    them, so this adapter never interprets headers as identity by itself.

    The SDK executes synchronous tool handlers in a worker thread. That matches
    PlugPull's synchronous ``ManagedTool`` contract without blocking the MCP
    server event loop.
    """

    def __init__(
        self,
        managed_tool: ManagedTool,
        *,
        input_model: type[Any],
        description: str,
        policy: PolicyDecision | PolicyResolver,
        run_id_resolver: RunIdResolver,
        effect_key_resolver: EffectKeyResolver,
        name: str | None = None,
        title: str | None = None,
        idempotent_hint: bool | None = None,
        destructive_hint: bool = True,
        open_world_hint: bool | None = None,
    ) -> None:
        if not isinstance(managed_tool, ManagedTool):
            raise TypeError("managed_tool must be a ManagedTool instance")
        if not isinstance(input_model, type):
            raise TypeError("input_model must be a Pydantic BaseModel class")
        if not isinstance(description, str) or not description.strip():
            raise ValueError("description must be a non-empty string")
        if not isinstance(policy, PolicyDecision) and not callable(policy):
            raise TypeError("policy must be a PolicyDecision or policy resolver")
        if not callable(run_id_resolver):
            raise TypeError("run_id_resolver is required and must be callable")
        if not callable(effect_key_resolver):
            raise TypeError("effect_key_resolver is required and must be callable")
        if idempotent_hint is not None and not isinstance(idempotent_hint, bool):
            raise TypeError("idempotent_hint must be bool or None")
        if not isinstance(destructive_hint, bool):
            raise TypeError("destructive_hint must be bool")
        if open_world_hint is not None and not isinstance(open_world_hint, bool):
            raise TypeError("open_world_hint must be bool or None")

        self.managed_tool = managed_tool
        self.input_model = input_model
        self.description = description.strip()
        self.policy = policy
        self.run_id_resolver = run_id_resolver
        self.effect_key_resolver = effect_key_resolver
        self.name = self._normalize_tool_name(name or managed_tool.name)
        self.title = self._optional_text(title, "title")
        self.idempotent_hint = (
            managed_tool.contract_class is ContractClass.IDEMPOTENT_KEYED
            if idempotent_hint is None
            else idempotent_hint
        )
        self.destructive_hint = destructive_hint
        self.open_world_hint = open_world_hint

    def invoke(
        self,
        arguments: Mapping[str, Any],
        context: MCPContext,
    ) -> dict[str, JSONValue]:
        """Execute a tool invocation through PlugPull's durable lifecycle."""

        normalized_arguments = self._json_object(arguments)
        run_id = self._normalize_identity(self.run_id_resolver(context), "run_id")
        effect_key = self._normalize_identity(
            self.effect_key_resolver(normalized_arguments, context), "effect_key"
        )

        if isinstance(self.policy, PolicyDecision):
            decision = self.policy
        else:
            decision = self.policy(normalized_arguments, context)
        if not isinstance(decision, PolicyDecision):
            raise TypeError("policy resolver must return a PolicyDecision")

        outcome: ToolExecutionResult = self.managed_tool.execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=normalized_arguments,
            policy=decision,
        )
        if not outcome.executed:
            raise MCPManagedToolNotExecuted(
                effect_id=outcome.effect.effect_id,
                effect_state=outcome.effect.state.value,
                reason=outcome.reason,
            )

        # Keep protocol output explicit: the host can distinguish a committed
        # effect from an empty/null provider result and can correlate with audit.
        return {
            "effect_id": outcome.effect.effect_id,
            "effect_state": outcome.effect.state.value,
            "result": outcome.value,
        }

    def register(self, server: Any) -> Any:
        """Register the managed tool on an official MCP Python SDK v2 server.

        Returns the SDK's registered tool object. Requires ``plugpull[mcp]``.
        """

        try:
            from mcp.server.mcpserver import Context
            from mcp.server.mcpserver.exceptions import ToolError
            from mcp.types import ToolAnnotations
            from pydantic import BaseModel
        except ImportError as exc:
            raise ImportError(
                "MCP integration requires the official MCP Python SDK v2 and Pydantic. "
                "Install PlugPull with `pip install 'plugpull[mcp]'`."
            ) from exc

        if not issubclass(self.input_model, BaseModel):
            raise TypeError("input_model must subclass pydantic.BaseModel")
        if not callable(getattr(server, "tool", None)):
            raise TypeError("server must expose the MCPServer.tool decorator")

        adapter = self

        def invoke_managed_tool(payload: Any, ctx: Any) -> dict[str, JSONValue]:
            """Execute validated MCP input through PlugPull."""

            if not isinstance(payload, adapter.input_model):
                raise TypeError("MCP SDK did not provide the configured input model")
            arguments = payload.model_dump(mode="json")
            try:
                return adapter.invoke(arguments, ctx)
            except (MCPManagedToolNotExecuted, ArgsConflict) as exc:
                # ToolError returns isError=true and a model-readable explanation.
                raise ToolError(str(exc)) from exc
            except ToolInvocationError as exc:
                # ManagedTool's error text includes only the exception class and
                # durable state, not the provider's potentially sensitive message.
                raise ToolError(str(exc)) from exc

        invoke_managed_tool.__name__ = self.name
        invoke_managed_tool.__qualname__ = self.name
        invoke_managed_tool.__doc__ = self.description
        invoke_managed_tool.__annotations__ = {
            "payload": self.input_model,
            "ctx": Context,
            "return": dict[str, Any],
        }

        annotations = ToolAnnotations(
            read_only_hint=False,
            idempotent_hint=self.idempotent_hint,
            destructive_hint=self.destructive_hint,
            open_world_hint=self.open_world_hint,
        )
        return server.tool(
            name=self.name,
            title=self.title,
            description=self.description,
            annotations=annotations,
            structured_output=True,
        )(invoke_managed_tool)

    @classmethod
    def _json_object(cls, value: Mapping[str, Any]) -> dict[str, JSONValue]:
        if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
            raise TypeError("MCP tool arguments must be a string-keyed object")
        try:
            encoded = json.dumps(
                dict(value),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            decoded = json.loads(encoded)
        except (TypeError, ValueError) as exc:
            raise ValueError("MCP tool arguments must contain JSON-compatible values") from exc
        if not isinstance(decoded, dict):
            raise TypeError("MCP tool arguments must decode to an object")
        return cast(dict[str, JSONValue], decoded)

    @staticmethod
    def _normalize_tool_name(value: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("tool name must be a non-empty string")
        normalized = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip()).strip("_")
        if not normalized:
            raise ValueError("tool name must contain at least one alphanumeric character")
        if len(normalized) > 64:
            raise ValueError("normalized MCP tool name must not exceed 64 characters")
        return normalized

    @staticmethod
    def _optional_text(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty string when provided")
        return value.strip()

    @staticmethod
    def _normalize_identity(value: str, field_name: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise MCPIdentityError(f"trusted {field_name} resolver returned an empty value")
        return value.strip()


def create_mcp_server(
    *,
    name: str,
    tools: Iterable[MCPManagedTool],
    instructions: str | None = None,
    version: str | None = None,
) -> Any:
    """Create an official MCP SDK v2 server and register PlugPull-managed tools."""

    try:
        from mcp.server import MCPServer
    except ImportError as exc:
        raise ImportError(
            "MCP integration requires the official MCP Python SDK v2. "
            "Install PlugPull with `pip install 'plugpull[mcp]'`."
        ) from exc

    if not isinstance(name, str) or not name.strip():
        raise ValueError("name must be a non-empty string")
    server = MCPServer(
        name.strip(),
        instructions=instructions,
        version="" if version is None else version,
    )
    registered_names: set[str] = set()
    for managed_tool in tools:
        if not isinstance(managed_tool, MCPManagedTool):
            raise TypeError("tools must contain only MCPManagedTool instances")
        if managed_tool.name in registered_names:
            raise ValueError(f"duplicate MCP tool name: {managed_tool.name}")
        registered_names.add(managed_tool.name)
        managed_tool.register(server)
    return server
