from __future__ import annotations

import pytest

from plugpull.harness.concurrency_reliability import (
    ConcurrentEffectBenchmarkConfig,
    parse_worker_counts,
)


def test_parse_worker_counts_accepts_supported_levels() -> None:
    assert parse_worker_counts("2, 4,8") == (2, 4, 8)


@pytest.mark.parametrize("raw", ["", "1", "65", "2,2", "two,4"])
def test_parse_worker_counts_rejects_invalid_values(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_worker_counts(raw)


def test_config_rejects_step_timeout_not_exceeding_http_timeout() -> None:
    with pytest.raises(ValueError, match="step_timeout_seconds"):
        ConcurrentEffectBenchmarkConfig(
            http_timeout_seconds=10.0,
            step_timeout_seconds=10.0,
            process_timeout_seconds=20.0,
        )


def test_config_rejects_process_timeout_not_exceeding_two_step_windows() -> None:
    with pytest.raises(ValueError, match="twice step_timeout_seconds"):
        ConcurrentEffectBenchmarkConfig(
            http_timeout_seconds=5.0,
            step_timeout_seconds=10.0,
            process_timeout_seconds=20.0,
        )


def test_config_requires_at_least_two_workers() -> None:
    with pytest.raises(ValueError, match="between 2 and 64"):
        ConcurrentEffectBenchmarkConfig(concurrency_levels=(1,))
