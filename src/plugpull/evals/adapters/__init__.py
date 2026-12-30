"""Provider-neutral agent adapters."""

from plugpull.evals.adapters.callable import AgentRunner, CallableAgentAdapter
from plugpull.evals.adapters.protocol import AgentAdapter
from plugpull.evals.adapters.scripted import ScriptedAgentAdapter

__all__ = ["AgentAdapter", "AgentRunner", "CallableAgentAdapter", "ScriptedAgentAdapter"]
