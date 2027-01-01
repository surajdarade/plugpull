"""Scoring helpers that use only independent Effect Oracle ground truth."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, cast

_EXPECTED_EFFECTS = {"naive": 2, "protected": 1}


@dataclass(frozen=True, slots=True)
class ScenarioScore:
    """One scenario's externally observed effect count and verdict."""

    name: str
    logical_id: str
    request_count: int
    effect_count: int
    expected_effect_count: int
    passed: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def score_oracle_truth(name: str, logical_id: str, truth: dict[str, Any]) -> ScenarioScore:
    """Score a scenario from an Oracle ``/admin/truth`` response.

    No SUT-reported result or local runtime state is accepted as input. Unknown
    scenario names fail closed rather than silently selecting a benchmark target.
    """

    if name not in _EXPECTED_EFFECTS:
        raise ValueError(f"Unsupported scenario name: {name!r}")

    raw_counts = truth.get("logical_effect_counts")
    raw_requests = truth.get("requests")
    raw_effects = truth.get("effects")
    if not isinstance(raw_counts, dict):
        raise ValueError("Oracle truth response is missing required ground-truth fields")
    if not isinstance(raw_requests, list):
        raise ValueError("Oracle truth response is missing required ground-truth fields")
    if not isinstance(raw_effects, list):
        raise ValueError("Oracle truth response is missing required ground-truth fields")

    # The runtime checks above validate the JSON container shapes. These casts
    # give mypy concrete element/key types without trusting their contents.
    counts = cast(dict[str, object], raw_counts)
    requests = cast(list[object], raw_requests)

    actual = counts.get(logical_id, 0)
    if isinstance(actual, bool) or not isinstance(actual, int) or actual < 0:
        raise ValueError("Oracle logical effect count must be a non-negative integer")

    request_count = 0
    for request in requests:
        if isinstance(request, dict) and request.get("logical_id") == logical_id:
            request_count += 1

    expected = _EXPECTED_EFFECTS[name]
    passed = actual == expected
    reason = (
        f"Oracle observed the expected {expected} effect instance(s)."
        if passed
        else f"Oracle observed {actual} effect instance(s); expected {expected}."
    )
    return ScenarioScore(
        name=name,
        logical_id=logical_id,
        request_count=request_count,
        effect_count=actual,
        expected_effect_count=expected,
        passed=passed,
        reason=reason,
    )
