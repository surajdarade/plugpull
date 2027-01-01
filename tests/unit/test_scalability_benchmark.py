from __future__ import annotations

import pytest

from plugpull.harness.scaling import (
    ScalabilityBenchmarkConfig,
    _summarize_workload,
    parse_concurrency_levels,
)


def test_parse_concurrency_levels() -> None:
    assert parse_concurrency_levels("1, 10,50, 100") == (1, 10, 50, 100)


@pytest.mark.parametrize("value", ["", "one,2", "1,1", "0", "1001"])
def test_parse_concurrency_levels_rejects_invalid_values(value: str) -> None:
    with pytest.raises(ValueError):
        parse_concurrency_levels(value)


def test_scalability_config_rejects_invalid_levels_and_counts() -> None:
    with pytest.raises(ValueError, match="concurrency_levels"):
        ScalabilityBenchmarkConfig(concurrency_levels=())
    with pytest.raises(ValueError, match="duplicates"):
        ScalabilityBenchmarkConfig(concurrency_levels=(1, 1))
    with pytest.raises(ValueError, match="between 1 and 1000"):
        ScalabilityBenchmarkConfig(concurrency_levels=(1001,))
    with pytest.raises(ValueError, match="operations_per_worker"):
        ScalabilityBenchmarkConfig(operations_per_worker=0)
    with pytest.raises(ValueError, match="warmup_operations_per_worker"):
        ScalabilityBenchmarkConfig(warmup_operations_per_worker=-1)
    with pytest.raises(ValueError, match="startup_samples"):
        ScalabilityBenchmarkConfig(startup_samples=0)


def test_summarize_workload_requires_one_effect_per_expected_logical_id() -> None:
    task_ids = ["effect-1", "effect-2"]
    results = [
        {"logical_id": task_ids[0], "status": "ok", "total_ms": 10.0},
        {"logical_id": task_ids[1], "status": "ok", "total_ms": 12.0},
    ]
    truth = {
        "request_count": 2,
        "effect_instance_count": 2,
        "logical_effect_counts": {task_ids[0]: 1, task_ids[1]: 1},
    }

    summary = _summarize_workload(
        mode="naive_http_only",
        concurrency=1,
        operations_per_worker=2,
        results=results,
        elapsed_seconds=0.02,
        task_ids=task_ids,
        truth=truth,
    )

    assert summary["passed"] is True
    assert summary["throughput_operations_per_second"] == 100.0
    assert summary["duplicate_logical_effects"] == 0


def test_summarize_workload_fails_on_duplicate_provider_effects() -> None:
    task_ids = ["effect-1", "effect-2"]
    results = [
        {"logical_id": task_ids[0], "status": "ok", "total_ms": 10.0},
        {"logical_id": task_ids[1], "status": "ok", "total_ms": 12.0},
    ]
    truth = {
        "request_count": 2,
        "effect_instance_count": 3,
        "logical_effect_counts": {task_ids[0]: 2, task_ids[1]: 1},
    }

    summary = _summarize_workload(
        mode="protected_runtime",
        concurrency=1,
        operations_per_worker=2,
        results=results,
        elapsed_seconds=0.02,
        task_ids=task_ids,
        truth=truth,
    )

    assert summary["passed"] is False
    assert summary["duplicate_logical_effects"] == 1
