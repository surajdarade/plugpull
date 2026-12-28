"""Optional framework adapters. Core and runtime must never import this package."""

from plugpull.integrations.openai_agents import (
    OpenAIAgentsIdentityError,
    OpenAIAgentsIntegrationError,
    OpenAIAgentsManagedTool,
    OpenAIAgentsManagedToolNotExecuted,
    OpenAIAgentsRunContext,
)
from plugpull.integrations.tool import (
    ManagedTool,
    ToolExecutionContext,
    ToolExecutionResult,
    ToolInvocationError,
)

__all__ = [
    "ManagedTool",
    "OpenAIAgentsIdentityError",
    "OpenAIAgentsIntegrationError",
    "OpenAIAgentsManagedTool",
    "OpenAIAgentsManagedToolNotExecuted",
    "OpenAIAgentsRunContext",
    "ToolExecutionContext",
    "ToolExecutionResult",
    "ToolInvocationError",
]
