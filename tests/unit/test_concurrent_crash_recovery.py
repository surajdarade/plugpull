from __future__ import annotations

import pytest

from plugpull.harness.concurrent_crash_recovery import (
    ConcurrentCrashRecoveryBenchmarkConfig,
)


def test_config_accepts_concurrent_crash_recovery_defaults() -> None:
    config = ConcurrentCrashRecoveryBenchmarkConfig()

    assert config.concurrency_levels == (2, 4, 8)
    assert config.lease_ttl_seconds > config.provider_start_delay_seconds


@pytest.mark.parametrize("levels", [(1,), (2, 2), (65,), ()])
def test_config_rejects_invalid_concurrency_levels(levels: tuple[int, ...]) -> None:
    with pytest.raises(ValueError, match="concurrency"):
        ConcurrentCrashRecoveryBenchmarkConfig(concurrency_levels=levels)


def test_config_requires_lease_to_outlive_pre_provider_delay() -> None:
    with pytest.raises(ValueError, match="lease_ttl_seconds"):
        ConcurrentCrashRecoveryBenchmarkConfig(
            lease_ttl_seconds=0.5,
            provider_start_delay_seconds=0.4,
        )


def test_config_requires_step_timeout_to_cover_reconciliation_wait() -> None:
    with pytest.raises(ValueError, match="step_timeout_seconds"):
        ConcurrentCrashRecoveryBenchmarkConfig(
            lease_ttl_seconds=2.0,
            provider_start_delay_seconds=0.5,
            step_timeout_seconds=3.0,
            process_timeout_seconds=10.0,
        )


def test_config_requires_process_timeout_for_two_step_workflow() -> None:
    with pytest.raises(ValueError, match="twice step_timeout_seconds"):
        ConcurrentCrashRecoveryBenchmarkConfig(
            step_timeout_seconds=20.0,
            process_timeout_seconds=40.0,
        )


def test_config_accepts_receipt_crash_for_multi_step_recovery() -> None:
    config = ConcurrentCrashRecoveryBenchmarkConfig(crash_step="receipt")

    assert config.crash_step == "receipt"


def test_config_rejects_unknown_crash_step() -> None:
    with pytest.raises(ValueError, match="crash_step"):
        ConcurrentCrashRecoveryBenchmarkConfig(crash_step="email")
