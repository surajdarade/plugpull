from __future__ import annotations

import pytest

from plugpull.storage.adaptive import AdaptiveSQLitePolicy
from plugpull.storage.sqlite import SQLiteStorage


def test_for_workload_selects_and_reports_native_strategy(tmp_path) -> None:
    storage = SQLiteStorage.for_workload(
        tmp_path / "adaptive-low.sqlite3",
        expected_concurrency=1,
    )
    try:
        assert storage.connection_mode == "thread_local"
        assert storage.writer_coordination == "sqlite_native"
        decision = storage.adaptive_decision
        assert decision is not None
        assert decision["strategy"] == "thread_local+sqlite_native"
        storage.initialize()
        diagnostics = storage.diagnostics_snapshot()
        assert diagnostics["adaptive_policy"]["expected_concurrency"] == 1
    finally:
        storage.close()


def test_for_workload_selects_bounded_queue_for_high_concurrency(tmp_path) -> None:
    policy = AdaptiveSQLitePolicy(
        dedicated_queue_min_concurrency=4,
        queue_capacity_per_worker=3,
        minimum_queue_capacity=16,
        maximum_queue_capacity=32,
    )
    storage = SQLiteStorage.for_workload(
        tmp_path / "adaptive-high.sqlite3",
        expected_concurrency=8,
        policy=policy,
    )
    try:
        assert storage.connection_mode == "thread_local"
        assert storage.writer_coordination == "dedicated_queue"
        assert storage.writer_queue_capacity == 24
        storage.initialize()
        diagnostics = storage.diagnostics_snapshot()
        assert diagnostics["adaptive_policy"]["strategy"] == "thread_local+dedicated_queue"
        assert diagnostics["writer_queue"]["capacity"] == 24
        assert storage.pragma_snapshot()["synchronous"] == 2
    finally:
        storage.close()


def test_explicit_storage_defaults_are_unchanged(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "default.sqlite3")
    try:
        assert storage.connection_mode == "ephemeral"
        assert storage.writer_coordination == "sqlite_native"
        assert storage.adaptive_decision is None
        assert "adaptive_policy" not in storage.diagnostics_snapshot()
    finally:
        storage.close()


def test_policy_is_fixed_for_storage_instance_lifetime(tmp_path) -> None:
    storage = SQLiteStorage.for_workload(
        tmp_path / "fixed-policy.sqlite3",
        expected_concurrency=16,
    )
    original = storage.adaptive_decision
    try:
        assert original is not None
        assert storage.adaptive_decision == original
        assert storage.writer_coordination == "dedicated_queue"
    finally:
        storage.close()


def test_for_workload_rejects_invalid_concurrency_without_opening_queue(tmp_path) -> None:
    with pytest.raises(ValueError, match="expected_concurrency"):
        SQLiteStorage.for_workload(
            tmp_path / "invalid.sqlite3",
            expected_concurrency=0,
        )
