from __future__ import annotations

from pathlib import Path

import pytest

from plugpull.harness.storage_differential import (
    SCENARIO_NAMES,
    DeterministicClock,
    compare_backend_results,
    run_backend_suite,
    run_differential,
)
from plugpull.storage.sqlite import SQLiteStorage


def _run_sqlite(path: Path) -> dict:
    storage = SQLiteStorage(
        path,
        clock=DeterministicClock(),
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    try:
        storage.initialize()
        return run_backend_suite(storage, seed=20261229)
    finally:
        storage.close()


def test_sqlite_differential_suite_is_deterministic(tmp_path: Path) -> None:
    first = _run_sqlite(tmp_path / "first.sqlite3")
    second = _run_sqlite(tmp_path / "second.sqlite3")

    comparison = compare_backend_results(first, second)

    assert comparison["all_passed"] is True
    assert comparison["passed"] == len(SCENARIO_NAMES)
    assert comparison["failed"] == 0


def test_comparison_reports_field_level_mismatches() -> None:
    name = SCENARIO_NAMES[0]
    sqlite = {name: {"effect": {"state": "COMMITTED"}, "events": ["INTENT"]}}
    postgres = {name: {"effect": {"state": "UNKNOWN"}, "events": ["INTENT", "COMMIT"]}}

    comparison = compare_backend_results(sqlite, postgres)

    assert comparison["all_passed"] is False
    assert comparison["failed"] == len(SCENARIO_NAMES)
    mismatch = comparison["scenarios"][0]
    assert mismatch["status"] == "MISMATCH"
    assert any("effect.state" in item for item in mismatch["differences"])
    assert any("events" in item for item in mismatch["differences"])


def test_comparison_detects_missing_scenario() -> None:
    comparison = compare_backend_results({}, {})

    assert comparison["all_passed"] is False
    assert comparison["failed"] == len(SCENARIO_NAMES)
    assert all(item["status"] == "MISMATCH" for item in comparison["scenarios"])


def test_differential_run_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN is required"):
        run_differential(postgres_dsn=" ", seed=20261229)
