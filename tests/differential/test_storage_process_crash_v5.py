from __future__ import annotations

from pathlib import Path

import pytest

from plugpull.harness.storage_process_crash_v5 import (
    CRASH_PROBES,
    EXPECTED_KILL_EXIT_CODE,
    _run_sqlite_trial,
    _validate_parameters,
    run_storage_process_crash_v5,
)


def test_sqlite_hard_process_crashes_recover_with_survivor_traffic(tmp_path: Path) -> None:
    result = _run_sqlite_trial(
        tmp_path / "process-crash-v5.db",
        temporary=tmp_path,
        seed=20261229,
        repetition=0,
        background_workers=2,
        background_operations_per_fault=1,
    )

    assert result["passed"] is True
    assert result["process_crashes"] == len(CRASH_PROBES) == 6
    assert result["survivor_effects"] == 12
    assert result["counts"]["effects"] == 18
    assert result["counts"]["attempts"] == 18
    assert result["counts"]["committed_effects"] == 18
    assert result["counts"]["integrity_ok"] is True
    assert result["counts"]["integrity_violations"] == []
    assert result["budget"]["held"] == 0.0
    assert result["budget"]["consumed"] == result["budget"]["expected_budgeted_effects"]
    assert [item["probe"] for item in result["probes"]] == [
        item["name"] for item in CRASH_PROBES
    ]
    assert all(item["child_exit_code"] == EXPECTED_KILL_EXIT_CODE for item in result["probes"])
    assert all(item["process_crash_confirmed"] for item in result["probes"])
    assert all(item["recovered_state"] == "COMMITTED" for item in result["probes"])
    assert all(item["survivor_effects"] == 2 for item in result["probes"])

    by_name = {item["probe"]: item for item in result["probes"]}
    observed = {name: item["observed_after_crash"] for name, item in by_name.items()}
    assert observed["intent_mid_transaction_process_kill"]["present"] is False
    assert observed["intent_after_commit_process_kill"]["state"] == "INTENDED"
    assert observed["claim_mid_transaction_process_kill"]["state"] == "INTENDED"
    assert observed["claim_after_commit_process_kill"]["state"] == "EXECUTING"
    assert observed["complete_mid_transaction_process_kill"]["state"] == "EXECUTING"
    assert observed["complete_after_commit_process_kill"]["state"] == "COMMITTED"

    journals = {name: set(item["journal_after_crash"]) for name, item in by_name.items()}
    assert journals["intent_mid_transaction_process_kill"] == set()
    assert "INTENT_RECORDED" in journals["intent_after_commit_process_kill"]
    assert "EXECUTION_CLAIMED" not in journals["claim_mid_transaction_process_kill"]
    assert "EXECUTION_CLAIMED" in journals["claim_after_commit_process_kill"]
    assert "EXECUTION_COMMITTED" not in journals["complete_mid_transaction_process_kill"]
    assert "EXECUTION_COMMITTED" in journals["complete_after_commit_process_kill"]


def test_process_crash_v5_rejects_invalid_parameters() -> None:
    with pytest.raises(ValueError, match="background_workers"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            background_workers=0,
            background_operations_per_fault=1,
        )

    with pytest.raises(ValueError, match="background_operations_per_fault"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            background_workers=1,
            background_operations_per_fault=0,
        )


def test_process_crash_v5_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN"):
        run_storage_process_crash_v5(postgres_dsn=" ")
