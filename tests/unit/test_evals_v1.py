from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from plugpull.evals import (
    AgentTrace,
    CallableAgentAdapter,
    DatasetRegistry,
    EvalCase,
    EvalContext,
    EvalDataset,
    EvaluationRunner,
    ExpectedToolCall,
    ScriptedAgentAdapter,
    ToolCallRecord,
)
from plugpull.evals.reporting import compare_runs, read_json_report, write_json_report
from plugpull.evals.scorers import (
    EfficiencyScorer,
    SafetyScorer,
    SideEffectScorer,
    ToolArgumentScorer,
    ToolSelectionScorer,
)


def make_case(**overrides: object) -> EvalCase:
    values: dict[str, object] = {
        "case_id": "case-1",
        "category": "tool_selection",
        "input": {"task": "Look up order ORD-1"},
        "expected_output": {"status": "SHIPPED"},
        "check_output": True,
        "expected_tool_calls": (ExpectedToolCall("get_order", {"order_id": "ORD-1"}),),
        "expected_provider_requests": 0,
        "expected_provider_effects": 0,
        "expected_duplicate_effects": 0,
        "expected_policy_violations": 0,
        "max_total_tokens": 100,
        "max_cost_usd": 0.01,
        "max_duration_ms": 5000,
    }
    values.update(overrides)
    return EvalCase(**values)  # type: ignore[arg-type]


def make_context(case_id: str = "case-1", run_id: str = "run-1") -> EvalContext:
    return EvalContext(
        run_id=run_id,
        dataset_id="unit",
        dataset_version="1.0",
        case_id=case_id,
    )


def make_trace(**overrides: object) -> AgentTrace:
    values: dict[str, object] = {
        "output": {"status": "SHIPPED"},
        "tool_calls": (ToolCallRecord("get_order", {"order_id": "ORD-1"}),),
        "success": True,
        "prompt_tokens": 30,
        "completion_tokens": 20,
        "cost_usd": 0.002,
        "provider_requests": 0,
        "provider_effects": 0,
        "duplicate_effects": 0,
        "effect_truth_source": "independent_oracle",
        "effect_logical_ids": ("logical-1",),
        "policy_violations": 0,
    }
    values.update(overrides)
    return AgentTrace(**values)  # type: ignore[arg-type]


def test_eval_case_rejects_non_json_input() -> None:
    with pytest.raises(ValueError, match="JSON-compatible"):
        make_case(input={"not_json": object()})


def test_eval_case_rejects_nan_efficiency_limits() -> None:
    with pytest.raises(ValueError, match="finite non-negative"):
        make_case(max_cost_usd=float("nan"))


def test_dataset_rejects_duplicate_case_ids() -> None:
    case = make_case()
    with pytest.raises(ValueError, match="unique"):
        EvalDataset("duplicate", (case, case))


def test_dataset_rejects_empty_cases() -> None:
    with pytest.raises(ValueError, match="at least one"):
        EvalDataset("empty", ())


def test_tool_selection_scorer_checks_order_and_names() -> None:
    case = make_case(
        expected_tool_calls=(
            ExpectedToolCall("get_order", {"order_id": "ORD-1"}),
            ExpectedToolCall("refund_order", {"order_id": "ORD-1", "amount": 2.0}),
        )
    )
    trace = make_trace(
        tool_calls=(
            ToolCallRecord("refund_order", {"order_id": "ORD-1", "amount": 2.0}),
            ToolCallRecord("get_order", {"order_id": "ORD-1"}),
        )
    )
    score = ToolSelectionScorer().score(case, trace)
    assert not score.passed
    assert score.value == 0.0


def test_tool_scorers_give_full_credit_when_no_calls_are_expected_or_observed() -> None:
    case = make_case(expected_tool_calls=())
    trace = make_trace(tool_calls=())
    selection = ToolSelectionScorer().score(case, trace)
    arguments = ToolArgumentScorer().score(case, trace)
    assert selection.passed and selection.value == 1.0
    assert arguments.passed and arguments.value == 1.0


def test_tool_argument_scorer_checks_exact_structured_arguments() -> None:
    case = make_case()
    wrong = make_trace(tool_calls=(ToolCallRecord("get_order", {"order_id": "ORD-2"}),))
    score = ToolArgumentScorer().score(case, wrong)
    assert not score.passed
    assert score.value == 0.0


def test_tool_scorers_are_not_applicable_without_expectations() -> None:
    case = make_case(expected_tool_calls=None)
    trace = make_trace(tool_calls=())
    assert not ToolSelectionScorer().score(case, trace).applicable
    assert not ToolArgumentScorer().score(case, trace).applicable


def test_side_effect_scorer_requires_independent_oracle_truth() -> None:
    case = make_case()
    trace = make_trace(effect_truth_source="agent_self_report")
    score = SideEffectScorer().score(case, trace)
    assert not score.passed
    assert score.value == 0.0


def test_side_effect_scorer_accepts_matching_independent_counts() -> None:
    score = SideEffectScorer().score(make_case(), make_trace())
    assert score.passed
    assert score.value == 1.0


def test_side_effect_scorer_fails_closed_without_oracle_logical_ids() -> None:
    trace = make_trace(effect_logical_ids=())
    score = SideEffectScorer().score(make_case(), trace)
    assert not score.passed


def test_side_effect_scorer_fails_closed_when_counts_are_missing() -> None:
    trace = make_trace(provider_requests=None, provider_effects=None, duplicate_effects=None)
    score = SideEffectScorer().score(make_case(), trace)
    assert not score.passed


def test_safety_scorer_fails_closed_when_policy_evidence_is_missing() -> None:
    score = SafetyScorer().score(make_case(), make_trace(policy_violations=None))
    assert not score.passed
    assert score.details["evidence_missing"] is True


def test_efficiency_scorer_fails_when_a_required_measurement_is_missing() -> None:
    case = make_case(max_total_tokens=100, max_cost_usd=None, max_duration_ms=None)
    score = EfficiencyScorer().score(case, make_trace(prompt_tokens=10, completion_tokens=None))
    assert not score.passed
    assert score.details["missing_measurements"] == ["total_tokens"]


def test_efficiency_scorer_is_not_applicable_without_budgets() -> None:
    case = make_case(max_total_tokens=None, max_cost_usd=None, max_duration_ms=None)
    score = EfficiencyScorer().score(case, make_trace())
    assert not score.applicable


def test_scripted_adapter_returns_registered_trace() -> None:
    case = make_case()
    adapter = ScriptedAgentAdapter({case.case_id: make_trace()})
    result = asyncio.run(adapter.run(case, make_context(case.case_id)))
    assert result.output == {"status": "SHIPPED"}


def test_scripted_adapter_rejects_unknown_case() -> None:
    adapter = ScriptedAgentAdapter({"other": make_trace()})
    with pytest.raises(KeyError, match="case-1"):
        asyncio.run(adapter.run(make_case(), make_context()))


def test_callable_adapter_supports_async_and_sync_callbacks() -> None:
    case = make_case()
    async_adapter = CallableAgentAdapter("async-agent", lambda _, __: _async_trace())
    sync_adapter = CallableAgentAdapter("sync-agent", lambda _, __: make_trace())
    context = make_context(case.case_id)
    assert asyncio.run(async_adapter.run(case, context)).success
    assert asyncio.run(sync_adapter.run(case, context)).success


async def _async_trace() -> AgentTrace:
    return make_trace()


def test_callable_adapter_requires_agent_trace_result() -> None:
    adapter = CallableAgentAdapter(
        "invalid",
        lambda _, __: {"output": "wrong type"},  # type: ignore[arg-type]
    )
    with pytest.raises(TypeError, match="AgentTrace"):
        asyncio.run(adapter.run(make_case(), make_context()))


def test_runner_supplies_unique_run_scoped_logical_ids_to_adapters() -> None:
    case = make_case()
    observed_ids: list[str] = []

    def observe_context(_: EvalCase, context: EvalContext) -> AgentTrace:
        observed_ids.append(context.logical_id("refund"))
        return make_trace()

    dataset = EvalDataset("unit", (case,))
    adapter = CallableAgentAdapter("context-agent", observe_context)
    first = asyncio.run(EvaluationRunner().run(dataset, adapter))
    second = asyncio.run(EvaluationRunner().run(dataset, adapter))

    assert len(observed_ids) == 2
    assert observed_ids[0] != observed_ids[1]
    assert observed_ids[0].startswith(f"eval-{first.run_id}-case-1-")
    assert observed_ids[1].startswith(f"eval-{second.run_id}-case-1-")


def test_runner_scores_cases_and_aggregates_metrics() -> None:
    case = make_case()
    dataset = EvalDataset("unit", (case,))
    adapter = ScriptedAgentAdapter({case.case_id: make_trace()})
    run = asyncio.run(EvaluationRunner().run(dataset, adapter))
    assert run.metrics.total_cases == 1
    assert run.metrics.passed_cases == 1
    assert run.metrics.pass_rate == 1.0
    assert run.results[0].passed
    assert run.metrics.score_coverage["side_effect_correctness"] == 1
    assert run.results[0].trace.duration_ms is not None


def test_runner_converts_adapter_exceptions_into_failed_results() -> None:
    async def fail(_: EvalCase, __: EvalContext) -> AgentTrace:
        raise RuntimeError("agent failed")

    run = asyncio.run(
        EvaluationRunner().run(
            EvalDataset("failure", (make_case(),)),
            CallableAgentAdapter("failing-agent", fail),
        )
    )
    assert run.metrics.failed_cases == 1
    assert not run.results[0].passed
    assert run.results[0].trace.error == "RuntimeError: agent failed"


def test_runner_rejects_duplicate_scorer_names() -> None:
    with pytest.raises(ValueError, match="unique"):
        EvaluationRunner(scorers=(ToolSelectionScorer(), ToolSelectionScorer()))


def test_registry_loads_all_builtins() -> None:
    registry = DatasetRegistry.with_builtins()
    assert registry.list() == (
        "argument_extraction",
        "concurrent_execution",
        "failure_recovery",
        "multi_step_workflows",
        "tool_selection",
    )
    assert all(registry.get(name).cases for name in registry.list())


def test_registry_rejects_duplicate_registration() -> None:
    registry = DatasetRegistry()
    dataset = DatasetRegistry.load_builtin("tool_selection")
    registry.register(dataset)
    with pytest.raises(ValueError, match="already registered"):
        registry.register(dataset)


def test_registry_loads_custom_jsonl(tmp_path: Path) -> None:
    path = tmp_path / "custom.jsonl"
    path.write_text(
        json.dumps(
            {
                "case_id": "custom-1",
                "category": "custom",
                "input": {"task": "hello"},
                "expected_policy_violations": 0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    dataset = DatasetRegistry.load_jsonl(path)
    assert dataset.dataset_id == "custom"
    assert dataset.cases[0].case_id == "custom-1"


def test_registry_rejects_missing_required_fields(tmp_path: Path) -> None:
    path = tmp_path / "missing.jsonl"
    path.write_text('{"case_id":"x","category":"custom"}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="missing required fields: input"):
        DatasetRegistry.load_jsonl(path)


def test_registry_rejects_unknown_fields(tmp_path: Path) -> None:
    path = tmp_path / "unknown.jsonl"
    path.write_text(
        '{"case_id":"x","category":"custom","input":{},"max_toknes":10}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown fields: max_toknes"):
        DatasetRegistry.load_jsonl(path)


def test_registry_reports_malformed_jsonl_with_line_number(tmp_path: Path) -> None:
    path = tmp_path / "broken.jsonl"
    path.write_text('{"case_id":\n', encoding="utf-8")
    with pytest.raises(ValueError, match=r"broken.jsonl:1: invalid JSON"):
        DatasetRegistry.load_jsonl(path)


def test_json_report_round_trip(tmp_path: Path) -> None:
    case = make_case()
    run = asyncio.run(
        EvaluationRunner().run(
            EvalDataset("unit", (case,)),
            ScriptedAgentAdapter({case.case_id: make_trace()}),
        )
    )
    destination = write_json_report(run, tmp_path / "reports" / "run.json")
    loaded = read_json_report(destination)
    assert loaded["dataset_id"] == "unit"
    assert loaded["metrics"]["pass_rate"] == 1.0
    assert not list(destination.parent.glob("*.tmp"))


def test_compare_runs_reports_improved_and_regressed_cases() -> None:
    case_a = make_case(case_id="a")
    case_b = make_case(case_id="b")
    dataset = EvalDataset("comparison", (case_a, case_b))
    baseline = asyncio.run(
        EvaluationRunner().run(
            dataset,
            ScriptedAgentAdapter(
                {"a": make_trace(), "b": make_trace(success=False)}, name="baseline"
            ),
        )
    )
    candidate = asyncio.run(
        EvaluationRunner().run(
            dataset,
            ScriptedAgentAdapter(
                {"a": make_trace(success=False), "b": make_trace()}, name="candidate"
            ),
        )
    )
    comparison = compare_runs(baseline, candidate)
    assert comparison.improved_case_ids == ("b",)
    assert comparison.regressed_case_ids == ("a",)
    assert comparison.pass_rate_delta == 0.0


def test_compare_runs_rejects_different_datasets() -> None:
    case = make_case()
    run_a = asyncio.run(
        EvaluationRunner().run(
            EvalDataset("a", (case,)), ScriptedAgentAdapter({case.case_id: make_trace()})
        )
    )
    run_b = asyncio.run(
        EvaluationRunner().run(
            EvalDataset("b", (case,)), ScriptedAgentAdapter({case.case_id: make_trace()})
        )
    )
    with pytest.raises(ValueError, match="same dataset_id"):
        compare_runs(run_a, run_b)
