from __future__ import annotations

import pytest

from plugpull.harness.benchmark import ReliabilityBenchmarkConfig, percentile_summary
from plugpull.harness.matrix import order_fault_matrix_cases


def test_percentile_summary_uses_nearest_rank_method() -> None:
    summary = percentile_summary([10.0, 1.0, 9.0, 2.0, 8.0, 3.0, 7.0, 4.0, 6.0, 5.0])

    assert summary == {
        "sample_count": 10,
        "min": 1.0,
        "mean": 5.5,
        "p50": 5.0,
        "p95": 10.0,
        "p99": 10.0,
        "max": 10.0,
    }


def test_percentile_summary_handles_empty_samples() -> None:
    summary = percentile_summary([])

    assert summary["sample_count"] == 0
    assert summary["p50"] is None
    assert summary["p95"] is None
    assert summary["p99"] is None


def test_benchmark_config_rejects_invalid_sample_counts() -> None:
    with pytest.raises(ValueError, match="repetitions"):
        ReliabilityBenchmarkConfig(repetitions=0)
    with pytest.raises(ValueError, match="normal_path_samples"):
        ReliabilityBenchmarkConfig(normal_path_samples=0)
    with pytest.raises(ValueError, match="warmup_samples"):
        ReliabilityBenchmarkConfig(warmup_samples=-1)


def test_fault_matrix_order_is_reproducible_for_a_seed() -> None:
    first = order_fault_matrix_cases(12345)
    second = order_fault_matrix_cases(12345)
    other = order_fault_matrix_cases(54321)

    assert [case.case_id for case in first] == [case.case_id for case in second]
    assert {case.case_id for case in first} == {case.case_id for case in other}
    assert [case.case_id for case in first] != [case.case_id for case in other]
