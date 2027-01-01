"""Allow-listed tool registry and guarded execution for model evaluations."""

from __future__ import annotations

import asyncio
import inspect
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, cast

from plugpull.core.types import JSONValue
from plugpull.evals.models import EvalContext
from plugpull.evals.providers.types import ProviderToolDefinition

ToolHandler = Callable[
    [Mapping[str, JSONValue], "EvalToolCallContext"],
    JSONValue | Awaitable[JSONValue],
]


@dataclass(frozen=True, slots=True)
class EvalToolCallContext:
    """Context for one tool invocation, including a unique effect identity."""

    evaluation: EvalContext
    logical_id: str
    call_index: int
    tool_call_id: str


@dataclass(frozen=True, slots=True)
class EvalTool:
    """A callable tool exposed to the model for one evaluation run."""

    name: str
    description: str
    parameters: dict[str, JSONValue]
    handler: ToolHandler
    side_effect: bool = False
    recovery: bool = False

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("tool name must be non-empty")
        if not self.description or not self.description.strip():
            raise ValueError("tool description must be non-empty")
        if not callable(self.handler):
            raise TypeError("tool handler must be callable")
        if not isinstance(self.side_effect, bool) or not isinstance(self.recovery, bool):
            raise ValueError("tool flags must be booleans")
        if not isinstance(self.parameters, dict) or self.parameters.get("type") != "object":
            raise ValueError("tool parameters must be an object JSON Schema")

    def definition(self) -> ProviderToolDefinition:
        return ProviderToolDefinition(self.name, self.description, self.parameters)


class ToolRegistry:
    """Name-indexed allow-list; unknown model tool requests are never executed."""

    def __init__(self, tools: tuple[EvalTool, ...] | list[EvalTool]) -> None:
        copied = tuple(tools)
        if not copied:
            raise ValueError("at least one evaluation tool is required")
        if not all(isinstance(tool, EvalTool) for tool in copied):
            raise TypeError("tools must contain EvalTool values")
        names = [tool.name for tool in copied]
        if len(names) != len(set(names)):
            raise ValueError("tool names must be unique")
        self._tools = {tool.name: tool for tool in copied}

    def get(self, name: str) -> EvalTool | None:
        return self._tools.get(name)

    def definitions(self) -> tuple[ProviderToolDefinition, ...]:
        return tuple(tool.definition() for tool in self._tools.values())

    def names(self) -> tuple[str, ...]:
        return tuple(self._tools)

    async def invoke(
        self,
        name: str,
        arguments: dict[str, JSONValue],
        context: EvalToolCallContext,
    ) -> tuple[JSONValue, bool, bool]:
        """Invoke an allow-listed tool; returns result, side-effect flag, recovery flag."""

        tool = self.get(name)
        if tool is None:
            raise UnknownToolError(f"tool {name!r} is not in the evaluation allow-list")
        validate_arguments(arguments, tool.parameters)
        if inspect.iscoroutinefunction(tool.handler):
            result = await tool.handler(arguments, context)
        else:
            result = await asyncio.to_thread(tool.handler, arguments, context)
        if inspect.isawaitable(result):
            result = await result
        try:
            normalized = cast(JSONValue, json.loads(json.dumps(result, allow_nan=False)))
        except (TypeError, ValueError) as exc:
            raise TypeError("tool handler must return a JSON-compatible value") from exc
        return normalized, tool.side_effect, tool.recovery


class UnknownToolError(ValueError):
    """The model requested a tool that was not explicitly registered."""


class ToolArgumentsError(ValueError):
    """Tool arguments do not conform to the registered JSON Schema subset."""


def validate_arguments(arguments: dict[str, JSONValue], schema: dict[str, JSONValue]) -> None:
    """Validate common JSON Schema object constraints without a third-party dependency."""

    if schema.get("type") != "object":
        raise ToolArgumentsError("only object tool schemas are supported")
    properties = schema.get("properties", {})
    if not isinstance(properties, dict):
        raise ToolArgumentsError("tool schema properties must be an object")
    required = schema.get("required", [])
    if not isinstance(required, list) or any(not isinstance(item, str) for item in required):
        raise ToolArgumentsError("tool schema required must be an array of strings")

    required_names = [item for item in required if isinstance(item, str)]
    missing = sorted(set(required_names) - arguments.keys())

    if missing:
        raise ToolArgumentsError(f"missing required argument(s): {', '.join(missing)}")
    if schema.get("additionalProperties") is False:
        unknown = sorted(arguments.keys() - properties.keys())
        if unknown:
            raise ToolArgumentsError(f"unexpected argument(s): {', '.join(unknown)}")
    for key, value in arguments.items():
        property_schema = properties.get(key)
        if property_schema is None:
            continue
        if not isinstance(property_schema, dict):
            raise ToolArgumentsError(f"schema for argument {key!r} must be an object")
        expected_type = property_schema.get("type")
        type_checks: dict[str, Callable[[Any], bool]] = {
            "string": lambda item: isinstance(item, str),
            "number": lambda item: isinstance(item, (int, float)) and not isinstance(item, bool),
            "integer": lambda item: isinstance(item, int) and not isinstance(item, bool),
            "boolean": lambda item: isinstance(item, bool),
            "object": lambda item: isinstance(item, dict),
            "array": lambda item: isinstance(item, list),
            "null": lambda item: item is None,
        }
        if (
            isinstance(expected_type, str)
            and expected_type in type_checks
            and not type_checks[expected_type](value)
        ):
            raise ToolArgumentsError(f"argument {key!r} must have JSON type {expected_type}")
        enum_values = property_schema.get("enum")
        if isinstance(enum_values, list) and value not in enum_values:
            raise ToolArgumentsError(f"argument {key!r} is not an allowed enum value")
