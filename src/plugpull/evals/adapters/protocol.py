"""Agent adapter interface used by the evaluation runner."""

from __future__ import annotations

from typing import Protocol

from plugpull.evals.models import AgentTrace, EvalCase, EvalContext


class AgentAdapter(Protocol):
    """An adapter that executes one evaluation case and returns normalized evidence."""

    @property
    def name(self) -> str: ...

    async def run(self, case: EvalCase, context: EvalContext) -> AgentTrace:
        """Execute a case. Implementations may call real agents or test doubles."""
        ...
