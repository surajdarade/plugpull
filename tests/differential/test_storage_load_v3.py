from __future__ import annotations

import argparse
from pathlib import Path

import pytest

from plugpull.harness.storage_load_v3 import (
    _aggregate_profiles,
    _run_sqlite_profile,
    parse_workers,
    run_storage_load_v3,
)


def test_parse_workers_accepts_distinct_positive_counts() -> None:
    assert parse_workers("1, 2,4,8") == (1, 2, 4, 8)


@pytest.mark.parametrize("value", ["", "0,2", "1,-1", "1,1", "abc", "257"])
def test_parse_workers_rejects_invalid_counts(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        parse_workers(value)


def test_sqlite_plain_lifecycle_profile_has_valid_counts(tmp_path: Path) -> None:
    profile = _run_sqlite_profile(
        tmp_path / "plain.db",
        workload="plain_lifecycle",
        seed=20261229,
        workers=2,
        operations_per_worker=3,
        warmup_per_worker=1,
    )

    assert profile["measured_effects"] == 6
    assert profile["warmup_effects"] == 2
    assert profile["counts"]["effects"] == 8
    assert profile["counts"]["attempts"] == 8
    assert profile["counts"]["committed_effects"] == 8
    assert profile["counts"]["integrity_ok"] is True
    assert profile["budget"]["row_count"] == 0
    assert profile["throughput"]["effects_per_second"] > 0
    assert profile["latency_ms"]["end_to_end"]["sample_count"] == 6
    assert profile["resources"]["database_bytes_growth"] >= 0
    assert profile["sqlite_diagnostics"]["transactions_committed"] > 0


def test_sqlite_shared_budget_profile_reconciles_all_holds(tmp_path: Path) -> None:
    profile = _run_sqlite_profile(
        tmp_path / "budget.db",
        workload="shared_budget_contention",
        seed=20261229,
        workers=4,
        operations_per_worker=3,
        warmup_per_worker=1,
    )

    assert profile["measured_effects"] == 12
    assert profile["budget"]["row_count"] == 1
    assert profile["budget"]["hold_count"] == 16
    assert profile["budget"]["held"] == 0.0
    assert profile["budget"]["consumed"] == 16.0
    assert profile["counts"]["integrity_ok"] is True


def test_aggregate_profiles_uses_median_trial_throughput() -> None:
    def profile(throughput: float, p95: float) -> dict[str, object]:
        return {
            "backend": "sqlite",
            "workload": "plain_lifecycle",
            "workers": 2,
            "throughput": {
                "effects_per_second": throughput,
                "storage_transactions_per_second": throughput * 4,
            },
            "latency_ms": {
                "record_intent": {"p50": 1.0, "p95": p95, "p99": p95 + 1, "sample_count": 10},
                "policy_decision": {"p50": 1.0, "p95": p95, "p99": p95 + 1, "sample_count": 10},
                "claim_execution": {"p50": 1.0, "p95": p95, "p99": p95 + 1, "sample_count": 10},
                "complete": {"p50": 1.0, "p95": p95, "p99": p95 + 1, "sample_count": 10},
                "end_to_end": {"p50": 4.0, "p95": p95, "p99": p95 + 1, "sample_count": 10},
            },
            "resources": {"process_cpu_seconds": 1.0, "database_bytes_growth": 100.0},
        }

    aggregate = _aggregate_profiles(
        [profile(10.0, 8.0), profile(20.0, 12.0), profile(30.0, 16.0)],
        "sqlite",
    )
    assert len(aggregate) == 1
    assert aggregate[0]["effects_per_second_median"] == 20.0
    assert aggregate[0]["latency_ms_trial_percentile_medians"]["end_to_end"]["p95"] == 12.0


def test_run_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN"):
        run_storage_load_v3(postgres_dsn=" ")
