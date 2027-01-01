from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from plugpull.harness.storage_differential_v2 import (
    SCENARIO_NAMES,
    DeterministicClock,
    compare_backend_results,
    run_backend_suite,
    run_differential_v2,
)
from plugpull.storage.sqlite import SQLiteStorage


def test_sqlite_fault_and_concurrency_matrix_covers_all_cases(tmp_path: Path) -> None:
    storage = SQLiteStorage(
        tmp_path / "differential-v2.sqlite3",
        clock=DeterministicClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    storage.initialize()
    try:
        results = run_backend_suite(storage, seed=20261229)
    finally:
        storage.close()

    assert tuple(results) == SCENARIO_NAMES
    assert len(results) == 21
    assert all("execution_error" not in result for result in results.values())
    for name in SCENARIO_NAMES[:12]:
        result = results[name]
        assert result["snapshot"]["integrity"] == {"ok": True, "violations": []}
        assert result.get("rollback_verified", result.get("commit_survived_lost_ack")) is True
    assert results["concurrent_execution_claims_2"]["claim_winners"] == 1
    assert results["concurrent_execution_claims_4"]["claim_winners"] == 1
    assert results["concurrent_execution_claims_8"]["claim_winners"] == 1
    assert results["concurrent_completion_and_budget_finalization_2"]["completion_winners"] == 1
    assert results["concurrent_completion_and_budget_finalization_4"]["completion_winners"] == 1
    assert results["concurrent_completion_and_budget_finalization_8"]["completion_winners"] == 1
    assert (
        results["concurrent_completion_and_budget_finalization_8"]["budget_consumed_event_count"]
        == 1
    )
    assert results["concurrent_budget_reservations_2"]["reserved"] == 2
    assert results["concurrent_budget_reservations_4"]["reserved"] == 3
    assert results["concurrent_budget_reservations_8"]["reserved"] == 3


def test_sqlite_matrix_aggregate_outcomes_are_deterministic(tmp_path: Path) -> None:
    results = []
    for label in ("first", "second"):
        storage = SQLiteStorage(
            tmp_path / f"{label}.sqlite3",
            clock=DeterministicClock(),
            settle_window_seconds=10.0,
            max_attempts=3,
        )
        storage.initialize()
        try:
            results.append(run_backend_suite(storage, seed=20261230))
        finally:
            storage.close()

    comparison = compare_backend_results(results[0], results[1])
    assert comparison["scenario_count"] == 21
    assert comparison["all_passed"] is True


def test_comparison_reports_field_level_fault_matrix_mismatches() -> None:
    sqlite_results: dict[str, dict[str, Any]] = {
        "intent_mid_transaction_rollback": {"rollback_verified": True}
    }
    postgres_results = {"intent_mid_transaction_rollback": {"rollback_verified": False}}

    report = compare_backend_results(sqlite_results, postgres_results)

    first = report["scenarios"][0]
    assert first["status"] == "MISMATCH"
    assert first["differences"] == ["$.rollback_verified: True != False"]
    assert report["all_passed"] is False


def test_comparison_marks_backend_execution_errors() -> None:
    sqlite_results = {
        "intent_mid_transaction_rollback": {
            "execution_error": {"type": "FailpointError", "message": "injected"}
        }
    }
    postgres_results = {"intent_mid_transaction_rollback": {"rollback_verified": True}}

    report = compare_backend_results(sqlite_results, postgres_results)

    first = report["scenarios"][0]
    assert first["status"] == "ERROR"
    assert "SQLite execution error" in first["differences"][0]
    assert report["all_passed"] is False


def test_comparison_detects_missing_scenarios() -> None:
    report = compare_backend_results({}, {})

    assert report["scenario_count"] == len(SCENARIO_NAMES)
    assert report["passed"] == 0
    assert report["failed"] == len(SCENARIO_NAMES)


def test_differential_v2_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN is required"):
        run_differential_v2(postgres_dsn="", seed=1, repetitions=1)


def test_differential_v2_validates_repetition_count() -> None:
    with pytest.raises(ValueError, match="repetitions must be between 1 and 100"):
        run_differential_v2(postgres_dsn="postgresql://unused", seed=1, repetitions=0)
