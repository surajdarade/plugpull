"""Optional framework adapters. Core and runtime must never import this package."""

from plugpull.integrations.tool import (
    ManagedTool,
    ToolExecutionContext,
    ToolExecutionResult,
    ToolInvocationError,
)

__all__ = [
    "ManagedTool",
    "ToolExecutionContext",
    "ToolExecutionResult",
    "ToolInvocationError",
]
