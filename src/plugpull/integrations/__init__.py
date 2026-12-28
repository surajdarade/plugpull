"""Optional framework adapters. Core and runtime must never import this package."""

from plugpull.integrations.mcp import (
    MCPIdentityError,
    MCPIntegrationError,
    MCPManagedTool,
    MCPManagedToolNotExecuted,
    create_mcp_server,
)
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
    "MCPIdentityError",
    "MCPIntegrationError",
    "MCPManagedTool",
    "MCPManagedToolNotExecuted",
    "create_mcp_server",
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
