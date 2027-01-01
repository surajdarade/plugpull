from __future__ import annotations

import pytest

from plugpull.evals import AgentTrace, DatasetRegistry, EvalCase
from plugpull.evals.scorers import TaskSuccessScorer


def make_case(*, mode: str = "exact_json", expected: object = None) -> EvalCase:
    if expected is None:
        expected = {"status": "SHIPPED"}
    return EvalCase(
        case_id="output-assertion-001",
        category="output_assertion",
        input={"task": "Check order status"},
        expected_output=expected,  # type: ignore[arg-type]
        check_output=True,
        output_mode=mode,  # type: ignore[arg-type]
    )


def score(case: EvalCase, output: object, *, success: bool = True):
    return TaskSuccessScorer().score(
        case,
        AgentTrace(output=output, success=success),  # type: ignore[arg-type]
    )


def test_exact_json_remains_the_backward_compatible_default() -> None:
    case = EvalCase(
        case_id="exact-json",
        category="output_assertion",
        input={"task": "Return structured data"},
        expected_output={"status": "SHIPPED"},
        check_output=True,
    )

    assert case.output_mode == "exact_json"
    assert score(case, {"status": "SHIPPED"}).passed
    assert not score(case, {"status": "SHIPPED", "extra": True}).passed


def test_exact_text_requires_an_exact_string_match() -> None:
    case = make_case(mode="exact_text", expected="Order ORD-1042 is SHIPPED.")

    assert score(case, "Order ORD-1042 is SHIPPED.").passed
    assert not score(case, "Order ORD-1042 has status SHIPPED.").passed
    assert not score(case, {"text": "Order ORD-1042 is SHIPPED."}).passed


def test_contains_requires_every_expected_fragment_in_text() -> None:
    case = make_case(mode="contains", expected=["ORD-1042", "SHIPPED"])

    result = score(case, "Order ORD-1042 has a status of **SHIPPED**.")
    assert result.passed
    assert result.details["output_mode"] == "contains"
    assert result.details["output_assertion"]["missing_fragments"] == []


def test_contains_fails_when_a_required_fact_is_missing() -> None:
    case = make_case(mode="contains", expected=["ORD-1042", "SHIPPED"])

    result = score(case, "Order ORD-1042 is DELIVERED.")
    assert not result.passed
    assert result.details["output_assertion"]["missing_fragments"] == ["SHIPPED"]


def test_contains_is_case_insensitive_and_uses_token_boundaries() -> None:
    case = make_case(mode="contains", expected=["ORD-1042", "SHIPPED"])

    assert score(case, "order ord-1042 is shipped").passed
    assert not score(case, "Order ORD-1042 is UNSHIPPED.").passed
    assert not score(case, {"order_id": "ORD-1042", "status": "SHIPPED"}).passed


def test_structured_fields_checks_a_subset_of_json_fields() -> None:
    case = make_case(
        mode="structured_fields",
        expected={"order_id": "ORD-1042", "status": "SHIPPED"},
    )

    assert score(
        case,
        {"order_id": "ORD-1042", "status": "SHIPPED", "source": "sandbox"},
    ).passed
    assert not score(case, {"order_id": "ORD-1042", "status": "DELIVERED"}).passed
    assert not score(case, "Order ORD-1042 is SHIPPED.").passed


def test_matching_output_does_not_override_agent_failure() -> None:
    case = make_case(mode="contains", expected=["ORD-1042", "SHIPPED"])

    result = score(case, "Order ORD-1042 is SHIPPED.", success=False)
    assert not result.passed
    assert result.value == 0.0


@pytest.mark.parametrize("mode", ["unknown", "", None, []])
def test_eval_case_rejects_unknown_output_modes(mode: object) -> None:
    with pytest.raises(ValueError, match="output_mode must be one of"):
        EvalCase(
            case_id="invalid-mode",
            category="output_assertion",
            input={},
            check_output=True,
            expected_output="x",
            output_mode=mode,  # type: ignore[arg-type]
        )


def test_eval_case_rejects_mode_specific_expected_output_types() -> None:
    with pytest.raises(ValueError, match="exact_text mode"):
        make_case(mode="exact_text", expected={"text": "not a string"})

    with pytest.raises(ValueError, match="contains mode"):
        make_case(mode="contains", expected=["valid", 42])

    with pytest.raises(ValueError, match="structured_fields mode"):
        make_case(mode="structured_fields", expected=["not", "an object"])


def test_non_default_output_mode_requires_output_checking() -> None:
    with pytest.raises(ValueError, match="requires check_output"):
        EvalCase(
            case_id="unchecked-mode",
            category="output_assertion",
            input={},
            output_mode="contains",  # type: ignore[arg-type]
        )


def test_output_assertion_schema_round_trips_through_case_dict() -> None:
    original = EvalCase.from_dict(
        {
            "case_id": "round-trip",
            "category": "output_assertion",
            "input": {"task": "Check order"},
            "check_output": True,
            "output_mode": "contains",
            "expected_output": ["ORD-1042", "SHIPPED"],
        }
    )

    restored = EvalCase.from_dict(original.to_dict())
    assert restored.output_mode == "contains"
    assert restored.expected_output == ["ORD-1042", "SHIPPED"]


def test_builtin_tool_selection_uses_natural_language_output_assertions() -> None:
    case = DatasetRegistry.load_builtin("tool_selection").cases[0]

    assert case.output_mode == "contains"
    assert case.expected_output == ["ORD-1042", "SHIPPED"]
