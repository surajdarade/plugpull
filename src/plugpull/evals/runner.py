"""Asynchronous evaluation runner and run-level metric aggregation."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime

from plugpull.evals.adapters.protocol import AgentAdapter
from plugpull.evals.models import (
    AgentTrace,
    EvalCase,
    EvalCaseResult,
    EvalContext,
    EvalDataset,
    EvalRun,
    EvalRunMetrics,
)
from plugpull.evals.scorers import DEFAULT_SCORERS, Scorer


class EvaluationRunner:
    """Execute a dataset against an adapter and score normalized observations.

    Cases run sequentially by default. ``max_concurrency`` can be increased for
    independent datasets, but the caller is responsible for isolating run IDs,
    tool state, and provider identities between concurrent cases.
    """

    def __init__(
        self,
        scorers: tuple[Scorer, ...] = DEFAULT_SCORERS,
        *,
        max_concurrency: int = 1,
    ) -> None:
        if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int):
            raise ValueError("max_concurrency must be a positive integer")
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be a positive integer")
        if not scorers:
            raise ValueError("at least one scorer is required")
        names = [scorer.name for scorer in scorers]
        if len(names) != len(set(names)):
            raise ValueError("scorer names must be unique")
        self._scorers = tuple(scorers)
        self._max_concurrency = max_concurrency

    async def run(
        self, dataset: EvalDataset, adapter: AgentAdapter, *, run_id: str | None = None
    ) -> EvalRun:
        """Run every case and return a complete report; reuse run_id for deterministic replay."""

        if not isinstance(dataset, EvalDataset):
            raise TypeError("dataset must be an EvalDataset")
        if not isinstance(adapter.name, str) or not adapter.name.strip():
            raise ValueError("adapter name must be a non-empty string")

        if run_id is None:
            run_id = uuid.uuid4().hex
        elif not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("run_id must be a non-empty string when provided")
        started_at = _timestamp()
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def evaluate(case: EvalCase) -> EvalCaseResult:
            async with semaphore:
                started = time.perf_counter()
                try:
                    context = EvalContext(
                        run_id=run_id,
                        dataset_id=dataset.dataset_id,
                        dataset_version=dataset.version,
                        case_id=case.case_id,
                    )
                    trace = await adapter.run(case, context)
                    if not isinstance(trace, AgentTrace):
                        raise TypeError("agent adapter must return an AgentTrace")
                except Exception as exc:  # Adapter failures become explicit failed cases.
                    trace = AgentTrace(success=False, error=f"{type(exc).__name__}: {exc}")
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                # Runner-measured wall time is authoritative for the efficiency scorer.
                trace = replace(trace, duration_ms=elapsed_ms)
                scores = tuple(scorer.score(case, trace) for scorer in self._scorers)
                applicable = tuple(score for score in scores if score.applicable)
                passed = bool(applicable) and all(score.passed for score in applicable)
                return EvalCaseResult(case=case, trace=trace, scores=scores, passed=passed)

        results = tuple(await asyncio.gather(*(evaluate(case) for case in dataset.cases)))
        completed_at = _timestamp()
        metrics = _aggregate(results)
        return EvalRun(
            run_id=run_id,
            dataset_id=dataset.dataset_id,
            dataset_version=dataset.version,
            adapter_name=adapter.name,
            started_at=started_at,
            completed_at=completed_at,
            results=results,
            metrics=metrics,
        )


def _timestamp() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _aggregate(results: tuple[EvalCaseResult, ...]) -> EvalRunMetrics:
    total = len(results)
    passed = sum(result.passed for result in results)
    durations = [
        result.trace.duration_ms for result in results if result.trace.duration_ms is not None
    ]
    sums: dict[str, float] = defaultdict(float)
    counts: dict[str, int] = defaultdict(int)
    for result in results:
        for score in result.scores:
            if score.applicable:
                sums[score.name] += score.value
                counts[score.name] += 1
    return EvalRunMetrics(
        total_cases=total,
        passed_cases=passed,
        failed_cases=total - passed,
        pass_rate=passed / total if total else 0.0,
        score_means={name: sums[name] / counts[name] for name in sorted(sums)},
        score_coverage=dict(sorted(counts.items())),
        total_duration_ms=sum(durations),
        mean_duration_ms=sum(durations) / len(durations) if durations else 0.0,
    )
