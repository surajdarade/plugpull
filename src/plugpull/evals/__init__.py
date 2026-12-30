"""Provider-neutral evaluation framework for PlugPull-managed AI agents."""

from plugpull.evals.adapters import (
    AgentAdapter,
    AgentRunner,
    CallableAgentAdapter,
    ModelAgentAdapter,
    ModelPricing,
    ScriptedAgentAdapter,
)
from plugpull.evals.models import (
    AgentTrace,
    EvalCase,
    EvalCaseResult,
    EvalContext,
    EvalDataset,
    EvalRun,
    EvalRunMetrics,
    ExpectedToolCall,
    Score,
    ToolCallRecord,
)
from plugpull.evals.oracle import (
    EffectOracleClient,
    OracleEffectObservation,
    OracleEvidenceError,
)
from plugpull.evals.providers import (
    AnthropicMessagesProvider,
    GeminiInteractionsProvider,
    OpenAIResponsesProvider,
    ProviderAPIError,
)
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.runner import EvaluationRunner
from plugpull.evals.tools import EvalTool, OracleSandboxClient, OracleSandboxTools, ToolRegistry

__all__ = [
    "AgentAdapter",
    "AgentRunner",
    "AgentTrace",
    "AnthropicMessagesProvider",
    "CallableAgentAdapter",
    "DatasetRegistry",
    "EvalCase",
    "EvalCaseResult",
    "EvalContext",
    "EvalDataset",
    "EvalRun",
    "EvalRunMetrics",
    "EvaluationRunner",
    "EffectOracleClient",
    "EvalTool",
    "GeminiInteractionsProvider",
    "ExpectedToolCall",
    "OracleEffectObservation",
    "OracleEvidenceError",
    "OracleSandboxClient",
    "OracleSandboxTools",
    "OpenAIResponsesProvider",
    "ProviderAPIError",
    "ModelAgentAdapter",
    "ModelPricing",
    "Score",
    "ScriptedAgentAdapter",
    "ToolCallRecord",
    "ToolRegistry",
]
