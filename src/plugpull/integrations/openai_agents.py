"""OpenAI Agents SDK adapter for PlugPull-managed side-effecting tools.

The OpenAI Agents SDK dependency is imported lazily by :meth:`as_tool`, keeping
PlugPull's core, runtime, and framework-neutral integrations importable without
installing the optional SDK.
"""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from plugpull.core.types import JSONValue, PolicyDecision
from plugpull.integrations._async import run_sync_cancellation_safe
from plugpull.integrations.tool import ManagedTool, ToolExecutionResult


@dataclass(frozen=True, slots=True)
class OpenAIAgentsRunContext:
    """Trusted application context supplied to ``Runner.run(context=...)``.

    ``run_id`` must remain stable across a resumed/retried logical agent run.
    ``policy`` is application-owned and never appears in the model-facing tool
    schema. ``application_context`` carries optional application dependencies
    used by a policy resolver or effect-key resolver.
    """

    run_id: str
    policy: PolicyDecision | PolicyResolver
    application_context: Any = None
    input_fingerprint: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.run_id, str) or not self.run_id.strip():
            raise ValueError("run_id must be a non-empty stable string")
        if not isinstance(self.policy, PolicyDecision) and not callable(self.policy):
            raise TypeError("policy must be a PolicyDecision or policy resolver")
        if self.input_fingerprint is not None and (
            not isinstance(self.input_fingerprint, str) or not self.input_fingerprint.strip()
        ):
            raise ValueError("input_fingerprint must be a non-empty string when provided")


# These aliases deliberately use Any for the SDK-owned context object. The
# optional agents package is not imported at module load time.
PolicyResolver = Callable[[Mapping[str, JSONValue], OpenAIAgentsRunContext], PolicyDecision]
RunIdResolver = Callable[[OpenAIAgentsRunContext, Any], str]
EffectKeyResolver = Callable[[Mapping[str, JSONValue], OpenAIAgentsRunContext, Any], str]


class OpenAIAgentsIntegrationError(RuntimeError):
    """Base error for PlugPull's OpenAI Agents SDK adapter."""


class OpenAIAgentsIdentityError(OpenAIAgentsIntegrationError):
    """Raised when the SDK or application context lacks stable effect identity."""


class OpenAIAgentsManagedToolNotExecuted(OpenAIAgentsIntegrationError):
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
            f"OpenAI Agents tool call {tool_call_id!r} was not executed by PlugPull: "
            f"effect={effect_id!r}, state={effect_state}, reason={detail}. "
            "Do not create a new tool-call identity to bypass an unresolved effect."
        )


class OpenAIAgentsManagedTool:
    """Expose a framework-neutral ``ManagedTool`` as an Agents SDK ``FunctionTool``.

    The application passes an :class:`OpenAIAgentsRunContext` to ``Runner.run``.
    By default the PlugPull run ID comes from that trusted context and the
    effect key comes from the SDK's unique ``ToolContext.tool_call_id``. For
    workflows where a regenerated model call must deduplicate by business
    meaning (for example, one refund per order), supply ``effect_key_resolver``.

    The SDK's function-tool callback is asynchronous, while ``ManagedTool`` and
    its provider callback are synchronous. The adapter runs that durable path
    in a worker thread so it does not block the Agents SDK event loop.
    """

    def __init__(
        self,
        managed_tool: ManagedTool,
        *,
        description: str,
        params_json_schema: Mapping[str, Any],
        name: str | None = None,
        run_id_resolver: RunIdResolver | None = None,
        effect_key_resolver: EffectKeyResolver | None = None,
        strict_json_schema: bool = True,
    ) -> None:
        if not isinstance(managed_tool, ManagedTool):
            raise TypeError("managed_tool must be a ManagedTool instance")
        if not isinstance(description, str) or not description.strip():
            raise ValueError("description must be a non-empty string")
        if not isinstance(params_json_schema, Mapping):
            raise TypeError("params_json_schema must be a JSON Schema mapping")
        if not isinstance(strict_json_schema, bool):
            raise TypeError("strict_json_schema must be a bool")

        schema = copy.deepcopy(dict(params_json_schema))
        try:
            json.dumps(schema, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValueError("params_json_schema must be JSON-compatible") from exc
        if schema.get("type") != "object":
            raise ValueError("params_json_schema must describe an object")

        self.managed_tool = managed_tool
        self.description = description.strip()
        self.params_json_schema = schema
        self.name = self._normalize_tool_name(name or managed_tool.name)
        self.run_id_resolver = run_id_resolver or self._default_run_id
        self.effect_key_resolver = effect_key_resolver or self._default_effect_key
        self.strict_json_schema = strict_json_schema

    def invoke(self, tool_context: Any, arguments_json: str) -> JSONValue | None:
        """Synchronously execute one SDK tool invocation through PlugPull."""

        arguments = self._parse_arguments(arguments_json)
        run_context = self._run_context(tool_context)
        tool_call_id = self._required_runtime_text(tool_context, "tool_call_id")
        run_id = self.run_id_resolver(run_context, tool_context)
        effect_key = self.effect_key_resolver(arguments, run_context, tool_context)
        self._require_text(run_id, "run_id")
        self._require_text(effect_key, "effect_key")

        if isinstance(run_context.policy, PolicyDecision):
            decision = run_context.policy
        else:
            decision = run_context.policy(arguments, run_context)
        if not isinstance(decision, PolicyDecision):
            raise TypeError("policy resolver must return a PolicyDecision")

        outcome: ToolExecutionResult = self.managed_tool.execute(
            run_id=run_id,
            effect_key=effect_key,
            arguments=arguments,
            policy=decision,
            input_fingerprint=run_context.input_fingerprint,
        )
        if not outcome.executed:
            raise OpenAIAgentsManagedToolNotExecuted(
                effect_id=outcome.effect.effect_id,
                effect_state=outcome.effect.state.value,
                reason=outcome.reason,
                tool_call_id=tool_call_id,
            )
        return outcome.value

    async def ainvoke(self, tool_context: Any, arguments_json: str) -> str:
        """Run durable execution without abandoning it on caller cancellation.

        The Agents SDK expects a stringable function-tool result. String values
        are returned as text; other JSON values are encoded as compact JSON.
        """

        value = await run_sync_cancellation_safe(
            self.invoke,
            tool_context,
            arguments_json,
        )
        return self._format_output(value)

    def as_tool(self) -> Any:
        """Build an OpenAI Agents SDK ``FunctionTool`` for ``Agent.tools``.

        Requires the optional ``openai-agents`` extra. PlugPull's ``PolicyDecision``
        remains mandatory through :class:`OpenAIAgentsRunContext`; SDK tool approval
        UI is not a substitute for durable PlugPull policy/approval state.
        """

        try:
            from agents import FunctionTool
        except ImportError as exc:
            raise ImportError(
                "OpenAI Agents integration requires the optional dependency. "
                "Install PlugPull with `pip install 'plugpull[openai-agents]'`."
            ) from exc

        return FunctionTool(
            name=self.name,
            description=self.description,
            params_json_schema=copy.deepcopy(self.params_json_schema),
            on_invoke_tool=self.ainvoke,
            strict_json_schema=self.strict_json_schema,
        )

    @staticmethod
    def _parse_arguments(arguments_json: str) -> dict[str, JSONValue]:
        if not isinstance(arguments_json, str):
            raise TypeError("Agents SDK tool arguments must be a JSON string")

        def reject_non_standard_constant(value: str) -> None:
            raise ValueError(f"Non-standard JSON constant is not supported: {value}")

        try:
            decoded = json.loads(arguments_json, parse_constant=reject_non_standard_constant)
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError("Agents SDK supplied invalid tool argument JSON") from exc
        if not isinstance(decoded, dict) or any(not isinstance(key, str) for key in decoded):
            raise TypeError("Agents SDK tool arguments must decode to a JSON object")
        return decoded

    @staticmethod
    def _run_context(tool_context: Any) -> OpenAIAgentsRunContext:
        context = getattr(tool_context, "context", None)
        if not isinstance(context, OpenAIAgentsRunContext):
            raise OpenAIAgentsIdentityError(
                "Runner.run(context=...) must receive an OpenAIAgentsRunContext with a "
                "stable run_id and trusted policy decision/resolver."
            )
        return context

    @staticmethod
    def _default_run_id(
        run_context: OpenAIAgentsRunContext,
        _tool_context: Any,
    ) -> str:
        return run_context.run_id

    @classmethod
    def _default_effect_key(
        cls,
        _arguments: Mapping[str, JSONValue],
        _run_context: OpenAIAgentsRunContext,
        tool_context: Any,
    ) -> str:
        call_id = cls._required_runtime_text(tool_context, "tool_call_id")
        return f"openai-agents-tool-call:{call_id}"

    @staticmethod
    def _required_runtime_text(tool_context: Any, name: str) -> str:
        value = getattr(tool_context, name, None)
        if not isinstance(value, str) or not value.strip():
            raise OpenAIAgentsIdentityError(
                f"OpenAI Agents SDK ToolContext is missing a stable {name}"
            )
        return value

    @staticmethod
    def _normalize_tool_name(value: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("tool name must be a non-empty string")
        normalized = re.sub(r"[^A-Za-z0-9_-]+", "_", value.strip()).strip("_")
        if not normalized:
            raise ValueError("tool name must contain at least one alphanumeric character")
        if len(normalized) > 64:
            raise ValueError("normalized tool name must not exceed 64 characters")
        return normalized

    @staticmethod
    def _require_text(value: str, field_name: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name} must be a non-empty string")

    @staticmethod
    def _format_output(value: JSONValue | None) -> str:
        if isinstance(value, str):
            return value
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
