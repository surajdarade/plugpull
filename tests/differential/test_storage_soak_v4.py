from __future__ import annotations

from pathlib import Path

import pytest

from plugpull.harness.storage_soak_v4 import (
    FAULT_PROBES,
    _run_sqlite_soak,
    _validate_parameters,
    run_storage_soak_v4,
)


def test_sqlite_soak_repeats_worker_epochs_and_recovers_faults(tmp_path: Path) -> None:
    profile = _run_sqlite_soak(
        tmp_path / "soak.db",
        seed=20261229,
        repetition=0,
        workers=2,
        duration_seconds=0.03,
        operations_per_epoch=1,
        warmup_operations_per_worker=1,
        fault_every_epochs=1,
        max_fault_batches=1,
    )

    assert profile["passed"] is True
    assert profile["epochs"] >= 1
    assert profile["worker_epochs"] == profile["epochs"] * 2
    assert profile["worker_pool_restarts"] == profile["epochs"]
    assert profile["fault_batches"] == 1
    assert [item["name"] for item in profile["fault_probes"]] == list(FAULT_PROBES)
    assert all(item["verified"] for item in profile["fault_probes"])
    assert profile["counts"]["effects"] == profile["counts"]["committed_effects"]
    assert profile["counts"]["integrity_ok"] is True
    assert profile["budget"]["held"] == 0.0
    assert profile["budget"]["hold_count"] == profile["counts"]["expected_budgeted_effects"]
    assert profile["throughput"]["worker_effects_per_second"] > 0
    assert profile["latency_ms"]["end_to_end"]["sample_count"] == profile[
        "measured_worker_effects"
    ]


def test_validation_rejects_invalid_soak_parameters() -> None:
    with pytest.raises(ValueError, match="workers"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            workers=0,
            duration_seconds=1.0,
            operations_per_epoch=1,
            warmup_operations_per_worker=0,
            fault_every_epochs=1,
            max_fault_batches=1,
        )

    with pytest.raises(ValueError, match="duration_seconds"):
        _validate_parameters(
            seed=1,
            repetitions=1,
            workers=1,
            duration_seconds=0.0,
            operations_per_epoch=1,
            warmup_operations_per_worker=0,
            fault_every_epochs=1,
            max_fault_batches=1,
        )


def test_run_requires_postgres_dsn() -> None:
    with pytest.raises(ValueError, match="PostgreSQL DSN"):
        run_storage_soak_v4(postgres_dsn=" ")
