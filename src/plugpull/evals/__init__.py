"""Provider-neutral evaluation framework for PlugPull-managed AI agents."""

from plugpull.evals.adapters import (
    AgentAdapter,
    AgentRunner,
    CallableAgentAdapter,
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
from plugpull.evals.registry import DatasetRegistry
from plugpull.evals.runner import EvaluationRunner

__all__ = [
    "AgentAdapter",
    "AgentRunner",
    "AgentTrace",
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
    "ExpectedToolCall",
    "OracleEffectObservation",
    "OracleEvidenceError",
    "Score",
    "ScriptedAgentAdapter",
    "ToolCallRecord",
]
