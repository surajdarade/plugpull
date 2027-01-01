"""Adapter for user-supplied sync or async agent execution functions."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable

from plugpull.evals.models import AgentTrace, EvalCase, EvalContext

AgentRunner = Callable[[EvalCase, EvalContext], AgentTrace | Awaitable[AgentTrace]]


class CallableAgentAdapter:
    """Wrap an existing LangGraph, OpenAI Agents, MCP, or custom agent runner.

    PlugPull deliberately does not import framework SDKs here. The callback owns
    model invocation and translates its observations into an ``AgentTrace``.
    """

    def __init__(self, name: str, runner: AgentRunner) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("adapter name must be a non-empty string")
        if not callable(runner):
            raise TypeError("runner must be callable")
        self._name = name.strip()
        self._runner = runner

    @property
    def name(self) -> str:
        return self._name

    async def run(self, case: EvalCase, context: EvalContext) -> AgentTrace:
        result = self._runner(case, context)
        if inspect.isawaitable(result):
            result = await result
        if not isinstance(result, AgentTrace):
            raise TypeError("agent runner must return an AgentTrace")
        return result
