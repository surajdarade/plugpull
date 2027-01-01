from __future__ import annotations

from plugpull.evals import DatasetRegistry


def test_built_in_datasets_cover_the_v1_categories() -> None:
    registry = DatasetRegistry.with_builtins()
    categories = {
        case.category for dataset_id in registry.list() for case in registry.get(dataset_id).cases
    }
    assert categories == {
        "tool_selection",
        "argument_extraction",
        "multi_step_workflows",
        "failure_recovery",
        "concurrent_execution",
    }


def test_side_effect_datasets_require_independent_provider_truth() -> None:
    registry = DatasetRegistry.with_builtins()
    side_effect_cases = [
        case
        for dataset_id in registry.list()
        for case in registry.get(dataset_id).cases
        if case.expected_provider_effects is not None
    ]
    assert side_effect_cases
    assert all(case.expected_duplicate_effects == 0 for case in side_effect_cases)
