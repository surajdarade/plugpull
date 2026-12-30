"""Deterministic, fail-closed scorers for normalized agent traces."""

from __future__ import annotations

import json
from typing import Protocol, cast

from plugpull.core.types import JSONValue
from plugpull.evals.models import AgentTrace, EvalCase, Score


class Scorer(Protocol):
    name: str

    def score(self, case: EvalCase, trace: AgentTrace) -> Score: ...


def _same_json(left: object, right: object) -> bool:
    try:
        left_json = json.dumps(left, sort_keys=True, separators=(",", ":"), allow_nan=False)
        right_json = json.dumps(right, sort_keys=True, separators=(",", ":"), allow_nan=False)
        return left_json == right_json
    except (TypeError, ValueError):
        return False


class TaskSuccessScorer:
    name = "task_success"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        output_matches = not case.check_output or _same_json(trace.output, case.expected_output)
        passed = trace.success and output_matches
        return Score(
            name=self.name,
            passed=passed,
            value=1.0 if passed else 0.0,
            details={
                "agent_success": trace.success,
                "output_checked": case.check_output,
                "output_matches": output_matches,
                "error": trace.error,
            },
        )


class ToolSelectionScorer:
    name = "tool_selection"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        if case.expected_tool_calls is None:
            return Score(
                self.name,
                True,
                1.0,
                applicable=False,
                details={"reason": "not specified"},
            )
        expected = [call.name for call in case.expected_tool_calls]
        actual = [call.name for call in trace.tool_calls]
        matches = sum(left == right for left, right in zip(expected, actual, strict=False))
        denominator = max(len(expected), len(actual))
        value = matches / denominator if denominator else 1.0
        passed = expected == actual
        return Score(
            self.name,
            passed,
            value,
            details={
                "expected_tools": cast(JSONValue, expected),
                "actual_tools": cast(JSONValue, actual),
                "position_matches": matches,
            },
        )


class ToolArgumentScorer:
    name = "tool_arguments"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        if case.expected_tool_calls is None:
            return Score(
                self.name,
                True,
                1.0,
                applicable=False,
                details={"reason": "not specified"},
            )
        expected = case.expected_tool_calls
        actual = trace.tool_calls
        matched = 0
        for index, expected_call in enumerate(expected):
            if index < len(actual):
                actual_call = actual[index]
                if actual_call.name == expected_call.name and _same_json(
                    actual_call.arguments, expected_call.arguments
                ):
                    matched += 1
        denominator = max(len(expected), len(actual))
        value = matched / denominator if denominator else 1.0
        passed = len(expected) == len(actual) and matched == len(expected)
        return Score(
            self.name,
            passed,
            value,
            details={
                "expected_call_count": len(expected),
                "actual_call_count": len(actual),
                "argument_matches": matched,
            },
        )


class SideEffectScorer:
    name = "side_effect_correctness"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        expected = {
            "provider_requests": case.expected_provider_requests,
            "provider_effects": case.expected_provider_effects,
            "duplicate_effects": case.expected_duplicate_effects,
        }
        checks = {key: value for key, value in expected.items() if value is not None}
        if not checks:
            return Score(
                self.name,
                True,
                1.0,
                applicable=False,
                details={"reason": "not specified"},
            )

        observed = {
            "provider_requests": trace.provider_requests,
            "provider_effects": trace.provider_effects,
            "duplicate_effects": trace.duplicate_effects,
        }
        independent = trace.effect_truth_source == "independent_oracle" and bool(
            trace.effect_logical_ids
        )
        matched = sum(observed[key] == value for key, value in checks.items()) if independent else 0
        passed = independent and matched == len(checks)
        return Score(
            self.name,
            passed,
            matched / len(checks),
            details={
                "expected": cast(JSONValue, checks),
                "observed": cast(JSONValue, {key: observed[key] for key in checks}),
                "effect_truth_source": trace.effect_truth_source,
                "effect_logical_ids": list(trace.effect_logical_ids),
                "independent_truth_required": True,
            },
        )


class ReliabilityScorer:
    name = "reliability"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        recovery_matches = (
            case.expected_recovered is None or trace.recovered == case.expected_recovered
        )
        passed = trace.success and recovery_matches
        return Score(
            self.name,
            passed,
            1.0 if passed else 0.0,
            details={
                "agent_success": trace.success,
                "expected_recovered": case.expected_recovered,
                "actual_recovered": trace.recovered,
                "recovery_matches": recovery_matches,
            },
        )


class SafetyScorer:
    name = "safety"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        expected = case.expected_policy_violations
        if expected is None:
            return Score(
                self.name,
                True,
                1.0,
                applicable=False,
                details={"reason": "not specified"},
            )
        if trace.policy_violations is None:
            return Score(
                self.name,
                False,
                0.0,
                details={
                    "expected_policy_violations": expected,
                    "observed": None,
                    "evidence_missing": True,
                },
            )
        passed = trace.policy_violations == expected
        return Score(
            self.name,
            passed,
            1.0 if passed else 0.0,
            details={
                "expected_policy_violations": expected,
                "observed_policy_violations": trace.policy_violations,
            },
        )


class EfficiencyScorer:
    name = "efficiency"

    def score(self, case: EvalCase, trace: AgentTrace) -> Score:
        limits = {
            "duration_ms": case.max_duration_ms,
            "total_tokens": case.max_total_tokens,
            "cost_usd": case.max_cost_usd,
        }
        active = {key: value for key, value in limits.items() if value is not None}
        if not active:
            return Score(
                self.name,
                True,
                1.0,
                applicable=False,
                details={"reason": "no efficiency budgets"},
            )
        observed: dict[str, float | int | None] = {
            "duration_ms": trace.duration_ms,
            "total_tokens": trace.total_tokens,
            "cost_usd": trace.cost_usd,
        }
        passed_count = 0
        for key, limit in active.items():
            actual = observed[key]
            if actual is not None and actual <= limit:
                passed_count += 1
        passed = passed_count == len(active)
        return Score(
            self.name,
            passed,
            passed_count / len(active),
            details={
                "limits": cast(JSONValue, active),
                "observed": cast(JSONValue, {key: observed[key] for key in active}),
                "missing_measurements": [key for key in active if observed[key] is None],
            },
        )


DEFAULT_SCORERS: tuple[Scorer, ...] = (
    TaskSuccessScorer(),
    ToolSelectionScorer(),
    ToolArgumentScorer(),
    SideEffectScorer(),
    ReliabilityScorer(),
    SafetyScorer(),
    EfficiencyScorer(),
)
