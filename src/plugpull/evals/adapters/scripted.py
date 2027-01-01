"""Deterministic adapter for eval framework tests and contract checks."""

from __future__ import annotations

from collections.abc import Mapping

from plugpull.evals.models import AgentTrace, EvalCase, EvalContext


class ScriptedAgentAdapter:
    """Return preconfigured traces by case ID; never invokes a model or network."""

    def __init__(self, traces: Mapping[str, AgentTrace], *, name: str = "scripted") -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("adapter name must be a non-empty string")
        copied = dict(traces)
        if not copied:
            raise ValueError("at least one scripted trace is required")
        if any(not isinstance(key, str) or not key.strip() for key in copied):
            raise ValueError("scripted trace keys must be non-empty case IDs")
        if any(not isinstance(trace, AgentTrace) for trace in copied.values()):
            raise TypeError("scripted traces must be AgentTrace values")
        self._traces = copied
        self._name = name.strip()

    @property
    def name(self) -> str:
        return self._name

    async def run(self, case: EvalCase, context: EvalContext) -> AgentTrace:
        try:
            return self._traces[case.case_id]
        except KeyError as exc:
            raise KeyError(f"no scripted trace registered for case {case.case_id!r}") from exc
