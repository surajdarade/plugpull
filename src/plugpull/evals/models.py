"""Typed, provider-neutral models for PlugPull agent evaluations.

Evaluation traces are observations supplied by an adapter. Provider-effect counts
must identify an independent source (normally the Effect Oracle) before the
side-effect scorer will accept them as evidence.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any, Literal, cast

from plugpull.core.types import JSONValue

OutputMode = Literal["exact_json", "exact_text", "contains", "structured_fields"]
_OUTPUT_MODES = frozenset({"exact_json", "exact_text", "contains", "structured_fields"})


def _require_text(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")


def _require_count(value: int | None, name: str, *, optional: bool = False) -> None:
    if value is None and optional:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")


def _require_number(value: float | None, name: str, *, optional: bool = False) -> None:
    if value is None and optional:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite non-negative number")
    if not math.isfinite(float(value)) or float(value) < 0:
        raise ValueError(f"{name} must be a finite non-negative number")


def _json_object(value: Any, name: str) -> dict[str, JSONValue]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{name} must be a JSON object with string keys")
    try:
        encoded = json.dumps(value, allow_nan=False)
        decoded = json.loads(encoded)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must contain JSON-compatible values") from exc
    return cast(dict[str, JSONValue], decoded)


def _json_value(value: Any, name: str) -> JSONValue:
    try:
        encoded = json.dumps(value, allow_nan=False)
        decoded = json.loads(encoded)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a JSON-compatible value") from exc
    return cast(JSONValue, decoded)


def _json_copy(value: JSONValue) -> JSONValue:
    return cast(JSONValue, json.loads(json.dumps(value, allow_nan=False)))


@dataclass(frozen=True, slots=True)
class ExpectedToolCall:
    """A tool invocation the agent is expected to make, in workflow order."""

    name: str
    arguments: dict[str, JSONValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self.name, "expected tool name")
        object.__setattr__(self, "arguments", _json_object(self.arguments, "tool arguments"))

    def to_dict(self) -> dict[str, JSONValue]:
        return {"name": self.name, "arguments": _json_copy(self.arguments)}


@dataclass(frozen=True, slots=True)
class ToolCallRecord:
    """One tool call observed by an agent adapter."""

    name: str
    arguments: dict[str, JSONValue] = field(default_factory=dict)
    succeeded: bool = True
    side_effect: bool = False

    def __post_init__(self) -> None:
        _require_text(self.name, "tool call name")
        if not isinstance(self.succeeded, bool) or not isinstance(self.side_effect, bool):
            raise ValueError("tool call flags must be booleans")
        object.__setattr__(self, "arguments", _json_object(self.arguments, "tool call arguments"))

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "name": self.name,
            "arguments": _json_copy(self.arguments),
            "succeeded": self.succeeded,
            "side_effect": self.side_effect,
        }


@dataclass(frozen=True, slots=True)
class EvalCase:
    """One reproducible evaluation task and its deterministic acceptance criteria."""

    case_id: str
    category: str
    input: JSONValue
    description: str = ""
    expected_output: JSONValue | None = None
    check_output: bool = False
    output_mode: OutputMode = "exact_json"
    expected_tool_calls: tuple[ExpectedToolCall, ...] | None = None
    expected_provider_requests: int | None = None
    expected_provider_effects: int | None = None
    expected_duplicate_effects: int | None = None
    expected_recovered: bool | None = None
    expected_policy_violations: int | None = 0
    max_duration_ms: float | None = None
    max_total_tokens: int | None = None
    max_cost_usd: float | None = None
    metadata: dict[str, JSONValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self.case_id, "case_id")
        _require_text(self.category, "category")
        if not isinstance(self.description, str):
            raise ValueError("description must be a string")
        if not isinstance(self.check_output, bool):
            raise ValueError("check_output must be a boolean")
        object.__setattr__(self, "input", _json_value(self.input, "input"))
        if not isinstance(self.output_mode, str) or self.output_mode not in _OUTPUT_MODES:
            raise ValueError(
                "output_mode must be one of: exact_json, exact_text, contains, structured_fields"
            )
        if not self.check_output and self.output_mode != "exact_json":
            raise ValueError("output_mode requires check_output to be true")
        if self.check_output or self.expected_output is not None:
            object.__setattr__(
                self,
                "expected_output",
                _json_value(self.expected_output, "expected_output"),
            )
        if self.check_output:
            if self.output_mode == "exact_text" and not isinstance(self.expected_output, str):
                raise ValueError("expected_output must be a string for exact_text mode")
            if self.output_mode == "contains":
                if (
                    not isinstance(self.expected_output, list)
                    or not self.expected_output
                    or any(
                        not isinstance(item, str) or not item.strip()
                        for item in self.expected_output
                    )
                ):
                    raise ValueError(
                        "expected_output must be a non-empty array of non-empty strings "
                        "for contains mode"
                    )
            if self.output_mode == "structured_fields":
                if not isinstance(self.expected_output, dict) or not self.expected_output:
                    raise ValueError(
                        "expected_output must be a non-empty object for structured_fields mode"
                    )
        if self.expected_tool_calls is not None:
            calls = tuple(self.expected_tool_calls)
            if not all(isinstance(call, ExpectedToolCall) for call in calls):
                raise ValueError("expected_tool_calls must contain ExpectedToolCall values")
            object.__setattr__(self, "expected_tool_calls", calls)
        for name in (
            "expected_provider_requests",
            "expected_provider_effects",
            "expected_duplicate_effects",
            "expected_policy_violations",
            "max_total_tokens",
        ):
            _require_count(getattr(self, name), name, optional=True)
        if self.expected_recovered is not None and not isinstance(self.expected_recovered, bool):
            raise ValueError("expected_recovered must be a boolean or None")
        _require_number(self.max_duration_ms, "max_duration_ms", optional=True)
        _require_number(self.max_cost_usd, "max_cost_usd", optional=True)
        object.__setattr__(self, "metadata", _json_object(self.metadata, "metadata"))

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> EvalCase:
        """Build a validated case from a JSON/JSONL object."""

        required = {"case_id", "category", "input"}
        missing = required - value.keys()
        if missing:
            raise ValueError(f"missing required fields: {', '.join(sorted(missing))}")
        allowed = {
            "case_id",
            "category",
            "input",
            "description",
            "expected_output",
            "check_output",
            "output_mode",
            "expected_tool_calls",
            "expected_provider_requests",
            "expected_provider_effects",
            "expected_duplicate_effects",
            "expected_recovered",
            "expected_policy_violations",
            "max_duration_ms",
            "max_total_tokens",
            "max_cost_usd",
            "metadata",
        }
        unknown = value.keys() - allowed
        if unknown:
            raise ValueError(f"unknown fields: {', '.join(sorted(unknown))}")
        if value.get("check_output", False) and "expected_output" not in value:
            raise ValueError("expected_output is required when check_output is true")
        raw_calls = value.get("expected_tool_calls")
        if raw_calls is not None:
            if not isinstance(raw_calls, list):
                raise ValueError("expected_tool_calls must be a JSON array or null")
            parsed_calls = tuple(
                ExpectedToolCall(
                    name=item.get("name", ""),
                    arguments=_json_object(item.get("arguments", {}), "expected tool arguments"),
                )
                for item in raw_calls
                if isinstance(item, dict)
            )
            if len(parsed_calls) != len(raw_calls):
                raise ValueError("each expected_tool_calls item must be an object")
            calls: tuple[ExpectedToolCall, ...] | None = parsed_calls
        else:
            calls = None
        return cls(
            case_id=value.get("case_id", ""),
            category=value.get("category", ""),
            input=_json_value(value.get("input"), "input"),
            description=value.get("description", ""),
            expected_output=value.get("expected_output"),
            check_output=value.get("check_output", False),
            output_mode=value.get("output_mode", "exact_json"),
            expected_tool_calls=calls,
            expected_provider_requests=value.get("expected_provider_requests"),
            expected_provider_effects=value.get("expected_provider_effects"),
            expected_duplicate_effects=value.get("expected_duplicate_effects"),
            expected_recovered=value.get("expected_recovered"),
            expected_policy_violations=value.get("expected_policy_violations", 0),
            max_duration_ms=value.get("max_duration_ms"),
            max_total_tokens=value.get("max_total_tokens"),
            max_cost_usd=value.get("max_cost_usd"),
            metadata=_json_object(value.get("metadata", {}), "metadata"),
        )

    def to_dict(self) -> dict[str, JSONValue]:
        result: dict[str, JSONValue] = {
            "case_id": self.case_id,
            "category": self.category,
            "input": _json_copy(self.input),
            "description": self.description,
            "check_output": self.check_output,
            "expected_policy_violations": self.expected_policy_violations,
            "metadata": _json_copy(self.metadata),
        }
        if self.check_output:
            result["expected_output"] = _json_copy(self.expected_output)
            if self.output_mode != "exact_json":
                result["output_mode"] = self.output_mode
        if self.expected_tool_calls is not None:
            result["expected_tool_calls"] = [call.to_dict() for call in self.expected_tool_calls]
        optional_fields = (
            "expected_provider_requests",
            "expected_provider_effects",
            "expected_duplicate_effects",
            "expected_recovered",
            "max_duration_ms",
            "max_total_tokens",
            "max_cost_usd",
        )
        for name in optional_fields:
            value = getattr(self, name)
            if value is not None:
                result[name] = value
        return result


@dataclass(frozen=True, slots=True)
class EvalDataset:
    """A named, versioned collection of evaluation cases."""

    dataset_id: str
    cases: tuple[EvalCase, ...]
    version: str = "1.0"
    description: str = ""

    def __post_init__(self) -> None:
        _require_text(self.dataset_id, "dataset_id")
        _require_text(self.version, "dataset version")
        if not isinstance(self.description, str):
            raise ValueError("dataset description must be a string")
        cases = tuple(self.cases)
        if not cases:
            raise ValueError("an evaluation dataset must contain at least one case")
        if not all(isinstance(case, EvalCase) for case in cases):
            raise ValueError("dataset cases must be EvalCase values")
        object.__setattr__(self, "cases", cases)
        ids = [case.case_id for case in cases]
        if len(ids) != len(set(ids)):
            raise ValueError("case_id values must be unique within a dataset")


@dataclass(frozen=True, slots=True)
class EvalContext:
    """Run-scoped identity supplied to adapters for isolated provider effects."""

    run_id: str
    dataset_id: str
    dataset_version: str
    case_id: str

    def __post_init__(self) -> None:
        _require_text(self.run_id, "run_id")
        _require_text(self.dataset_id, "dataset_id")
        _require_text(self.dataset_version, "dataset_version")
        _require_text(self.case_id, "case_id")

    def logical_id(self, effect_name: str) -> str:
        """Return a stable-for-this-run, unique logical ID for one business effect."""

        _require_text(effect_name, "effect_name")
        return f"eval-{self.run_id}-{self.case_id}-{effect_name}"


@dataclass(frozen=True, slots=True)
class AgentTrace:
    """Normalized observation returned by an agent adapter.

    ``provider_*`` and ``duplicate_effects`` are accepted as side-effect evidence
    only when ``effect_truth_source`` identifies an independent observer.
    """

    output: JSONValue | None = None
    tool_calls: tuple[ToolCallRecord, ...] = ()
    success: bool = True
    error: str | None = None
    duration_ms: float | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    cost_usd: float | None = None
    provider_requests: int | None = None
    provider_effects: int | None = None
    duplicate_effects: int | None = None
    effect_truth_source: str | None = None
    effect_logical_ids: tuple[str, ...] = ()
    recovered: bool = False
    policy_violations: int | None = None

    def __post_init__(self) -> None:
        if self.output is not None:
            object.__setattr__(self, "output", _json_value(self.output, "trace output"))
        calls = tuple(self.tool_calls)
        if not all(isinstance(call, ToolCallRecord) for call in calls):
            raise ValueError("tool_calls must contain ToolCallRecord values")
        object.__setattr__(self, "tool_calls", calls)
        if not isinstance(self.success, bool) or not isinstance(self.recovered, bool):
            raise ValueError("success and recovered must be booleans")
        if self.error is not None and not isinstance(self.error, str):
            raise ValueError("error must be a string or None")
        _require_number(self.duration_ms, "duration_ms", optional=True)
        _require_number(self.cost_usd, "cost_usd", optional=True)
        for name in (
            "prompt_tokens",
            "completion_tokens",
            "provider_requests",
            "provider_effects",
            "duplicate_effects",
            "policy_violations",
        ):
            _require_count(getattr(self, name), name, optional=True)
        if self.effect_truth_source is not None:
            _require_text(self.effect_truth_source, "effect_truth_source")
        logical_ids = tuple(self.effect_logical_ids)
        if any(not isinstance(item, str) or not item.strip() for item in logical_ids):
            raise ValueError("effect_logical_ids must contain non-empty strings")
        if len(logical_ids) != len(set(logical_ids)):
            raise ValueError("effect_logical_ids must be unique")
        object.__setattr__(self, "effect_logical_ids", logical_ids)

    @property
    def total_tokens(self) -> int | None:
        if self.prompt_tokens is None or self.completion_tokens is None:
            return None
        return self.prompt_tokens + self.completion_tokens

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "output": _json_copy(self.output),
            "tool_calls": [call.to_dict() for call in self.tool_calls],
            "success": self.success,
            "error": self.error,
            "duration_ms": self.duration_ms,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "cost_usd": self.cost_usd,
            "provider_requests": self.provider_requests,
            "provider_effects": self.provider_effects,
            "duplicate_effects": self.duplicate_effects,
            "effect_truth_source": self.effect_truth_source,
            "effect_logical_ids": list(self.effect_logical_ids),
            "recovered": self.recovered,
            "policy_violations": self.policy_violations,
        }


@dataclass(frozen=True, slots=True)
class Score:
    """A deterministic scorer result; value is normalized to [0, 1]."""

    name: str
    passed: bool
    value: float
    applicable: bool = True
    details: dict[str, JSONValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self.name, "score name")
        if not isinstance(self.passed, bool) or not isinstance(self.applicable, bool):
            raise ValueError("score flags must be booleans")
        _require_number(self.value, "score value")
        if self.value > 1:
            raise ValueError("score value must be between 0 and 1")
        object.__setattr__(self, "details", _json_object(self.details, "score details"))

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "name": self.name,
            "passed": self.passed,
            "value": self.value,
            "applicable": self.applicable,
            "details": _json_copy(self.details),
        }


@dataclass(frozen=True, slots=True)
class EvalCaseResult:
    case: EvalCase
    trace: AgentTrace
    scores: tuple[Score, ...]
    passed: bool

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "case": self.case.to_dict(),
            "trace": self.trace.to_dict(),
            "scores": [score.to_dict() for score in self.scores],
            "passed": self.passed,
        }


@dataclass(frozen=True, slots=True)
class EvalRunMetrics:
    total_cases: int
    passed_cases: int
    failed_cases: int
    pass_rate: float
    score_means: dict[str, float]
    score_coverage: dict[str, int]
    total_duration_ms: float
    mean_duration_ms: float

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "total_cases": self.total_cases,
            "passed_cases": self.passed_cases,
            "failed_cases": self.failed_cases,
            "pass_rate": self.pass_rate,
            "score_means": dict(self.score_means),
            "score_coverage": dict(self.score_coverage),
            "total_duration_ms": self.total_duration_ms,
            "mean_duration_ms": self.mean_duration_ms,
        }


@dataclass(frozen=True, slots=True)
class EvalRun:
    run_id: str
    dataset_id: str
    dataset_version: str
    adapter_name: str
    started_at: str
    completed_at: str
    results: tuple[EvalCaseResult, ...]
    metrics: EvalRunMetrics

    def to_dict(self) -> dict[str, JSONValue]:
        return {
            "schema_version": "1.0",
            "run_id": self.run_id,
            "dataset_id": self.dataset_id,
            "dataset_version": self.dataset_version,
            "adapter_name": self.adapter_name,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "metrics": self.metrics.to_dict(),
            "results": [result.to_dict() for result in self.results],
        }
