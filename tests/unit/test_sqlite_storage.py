from __future__ import annotations

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from plugpull.storage.sqlite import SQLiteStorage


def test_initialize_creates_schema_and_metadata(tmp_path) -> None:
    database = tmp_path / "plugpull.db"
    storage = SQLiteStorage(database)

    storage.initialize()
    storage.initialize()  # initialization is idempotent

    with storage.connection() as connection:
        table_names = {
            row[0]
            for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        assert {
            "pp_meta",
            "pp_runs",
            "pp_effects",
            "pp_attempts",
            "pp_events",
            "pp_approvals",
            "pp_budgets",
            "pp_budget_holds",
        }.issubset(table_names)

        metadata = dict(connection.execute("SELECT key, value FROM pp_meta").fetchall())
        assert metadata == {
            "schema_version": "1",
            "created_by": "plugpull",
            "backend": "sqlite",
        }

        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"


def test_connection_argument_configures_busy_timeout(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "busy-timeout.db", busy_timeout_ms=1_234)
    storage.initialize()

    with storage.connection() as connection:
        assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 1_234


def test_transaction_rolls_back_on_exception(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "plugpull.db")
    storage.initialize()

    with (
        pytest.raises(RuntimeError, match="force rollback"),
        storage.transaction() as connection,
    ):
        connection.execute(
            "INSERT INTO pp_meta(key, value) VALUES (?, ?)",
            ("rollback_test", "should_not_exist"),
        )
        raise RuntimeError("force rollback")

    with storage.connection() as connection:
        assert (
            connection.execute("SELECT 1 FROM pp_meta WHERE key = ?", ("must_rollback",)).fetchone()
            is None
        )


def test_foreign_keys_reject_effect_without_run(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "plugpull.db")
    storage.initialize()

    with pytest.raises(sqlite3.IntegrityError), storage.transaction() as connection:
        connection.execute(
            """
                INSERT INTO pp_effects (
                    effect_id, effect_key, run_id, scope_path, tool, tool_version,
                    contract_class, key_material_hash, args_fingerprint, state,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
            (
                "effect-1",
                "key-1",
                "missing-run",
                "root",
                "refund",
                "v1",
                "BLIND",
                "hash",
                "args",
                "INTENDED",
                1.0,
                1.0,
            ),
        )


def test_thread_local_connections_are_reused_per_thread_and_closed(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "thread-local.db", connection_mode="thread_local")
    storage.initialize()

    barrier = threading.Barrier(2)

    def connection_ids() -> tuple[int, int]:
        with storage.connection() as first:
            first_id = id(first)
            barrier.wait(timeout=3)
        with storage.connection() as second:
            second_id = id(second)
        return first_id, second_id

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: connection_ids(), range(2)))

    assert all(first == second for first, second in results)
    assert results[0][0] != results[1][0]
    diagnostics = storage.diagnostics_snapshot()
    assert diagnostics["connection_mode"] == "thread_local"
    assert diagnostics["connections_opened"] == 3  # initializer + one per worker

    storage.close()
    with pytest.raises(RuntimeError, match="closed"), storage.connection():
        pass


def test_thread_local_storage_refuses_close_with_active_context(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "active.db", connection_mode="thread_local")
    storage.initialize()

    with storage.connection(), pytest.raises(RuntimeError, match="active"):
        storage.close()

    storage.close()


def test_process_gate_records_writer_wait_and_transaction_metrics(tmp_path) -> None:
    storage = SQLiteStorage(
        tmp_path / "writer-gate.db",
        writer_coordination="process_gate",
    )
    storage.initialize()

    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(lambda index: storage.begin_run(f"run-{index}"), range(8)))

    diagnostics = storage.diagnostics_snapshot()
    assert diagnostics["writer_coordination"] == "process_gate"
    assert diagnostics["transactions_attempted"] == 8
    assert diagnostics["transactions_started"] == 8
    assert diagnostics["transactions_committed"] == 8
    assert diagnostics["transactions_rolled_back"] == 0
    assert diagnostics["writer_gate_wait_ms"]["sample_count"] == 8
    assert diagnostics["begin_immediate_wait_ms"]["sample_count"] == 8
    assert diagnostics["commit_latency_ms"]["sample_count"] == 8
    assert diagnostics["sqlite_busy_errors"] == 0
    storage.close()


def test_native_writer_coordination_does_not_take_process_gate(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "native-writer.db")
    storage.initialize()
    storage.begin_run("run-1")

    diagnostics = storage.diagnostics_snapshot()
    assert diagnostics["writer_coordination"] == "sqlite_native"
    assert diagnostics["writer_gate_wait_ms"]["sample_count"] == 0
    assert diagnostics["begin_immediate_wait_ms"]["sample_count"] == 1


def test_passive_checkpoint_reports_wal_frames_and_file_sizes(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "checkpoint.db")
    storage.initialize()
    storage.begin_run("run-1")

    checkpoint = storage.checkpoint_passive()

    assert checkpoint["busy"] == 0
    assert checkpoint["log_frames"] >= 0
    assert checkpoint["checkpointed_frames"] >= 0
    assert checkpoint["wal_bytes_before"] >= 0
    assert checkpoint["wal_bytes_after"] >= 0


def test_process_gate_is_shared_by_storage_instances_for_same_database(tmp_path) -> None:
    database = tmp_path / "shared-gate.db"
    first = SQLiteStorage(database, writer_coordination="process_gate")
    second = SQLiteStorage(database, writer_coordination="process_gate")
    first.initialize()
    entered = threading.Event()
    release = threading.Event()

    def hold_writer() -> None:
        with first.transaction():
            entered.set()
            if not release.wait(timeout=3):
                raise TimeoutError("test did not release the first writer")

    def wait_for_writer() -> None:
        if not entered.wait(timeout=3):
            raise TimeoutError("first writer did not enter its transaction")
        second.begin_run("second-run")

    with ThreadPoolExecutor(max_workers=2) as executor:
        first_future = executor.submit(hold_writer)
        second_future = executor.submit(wait_for_writer)
        assert entered.wait(timeout=3)
        time.sleep(0.05)
        release.set()
        first_future.result(timeout=3)
        second_future.result(timeout=3)

    second_diagnostics = second.diagnostics_snapshot()
    assert second_diagnostics["writer_gate_wait_ms"]["sample_count"] == 1
    assert second_diagnostics["writer_gate_wait_ms"]["max"] >= 20.0


def test_pragma_snapshot_preserves_full_durability_and_wal(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "pragma-snapshot.db", busy_timeout_ms=1_234)
    storage.initialize()

    pragmas = storage.pragma_snapshot()

    assert pragmas["journal_mode"] == "wal"
    assert pragmas["synchronous"] == 2  # SQLite FULL
    assert pragmas["busy_timeout_ms"] == 1_234
    assert pragmas["page_size_bytes"] > 0
    assert pragmas["wal_autocheckpoint_pages"] > 0


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"busy_timeout_ms": True}, "busy_timeout_ms"),
        ({"busy_timeout_ms": False}, "busy_timeout_ms"),
        ({"settle_window_seconds": True}, "settle_window_seconds"),
        ({"settle_window_seconds": False}, "settle_window_seconds"),
        ({"max_attempts": True}, "max_attempts"),
        ({"writer_queue_capacity": True}, "writer_queue_capacity"),
        (
            {"writer_queue_admission_timeout_seconds": True},
            "writer_queue_admission_timeout_seconds",
        ),
        ({"busy_timeout_ms": 1.5}, "busy_timeout_ms"),
        ({"max_attempts": 1.5}, "max_attempts"),
        ({"writer_queue_capacity": 1.5}, "writer_queue_capacity"),
    ],
)
def test_sqlite_storage_rejects_boolean_numeric_configuration(
    tmp_path, kwargs: dict[str, int | float | bool], field: str
) -> None:
    with pytest.raises(ValueError, match=field):
        SQLiteStorage(tmp_path / f"invalid-{field}.db", **kwargs)


def test_online_backup_is_verified_and_does_not_overwrite_existing_file(tmp_path) -> None:
    database = tmp_path / "source.db"
    backup = tmp_path / "backups" / "snapshot.db"
    storage = SQLiteStorage(database)
    storage.initialize()
    with storage.transaction() as connection:
        connection.execute(
            "INSERT INTO pp_meta(key, value) VALUES (?, ?)",
            ("backup_probe", "durable"),
        )

    result = storage.backup_to(backup)
    assert result["integrity"] == "ok"
    assert result["size_bytes"] > 0

    restored = sqlite3.connect(backup)
    try:
        assert restored.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert restored.execute(
            "SELECT value FROM pp_meta WHERE key = 'backup_probe'"
        ).fetchone() == ("durable",)
    finally:
        restored.close()

    with pytest.raises(FileExistsError):
        storage.backup_to(backup)
    storage.close()


def test_online_backup_rejects_source_path_and_invalid_options(tmp_path) -> None:
    database = tmp_path / "source.db"
    storage = SQLiteStorage(database)
    storage.initialize()

    with pytest.raises(ValueError, match="differ from the source"):
        storage.backup_to(database)
    with pytest.raises(ValueError, match="pages"):
        storage.backup_to(tmp_path / "bad-pages.db", pages=True)
    with pytest.raises(ValueError, match="sleep_seconds"):
        storage.backup_to(tmp_path / "bad-sleep.db", sleep_seconds=float("nan"))
    storage.close()


def test_health_check_reports_verified_sqlite_backend(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "health.db", busy_timeout_ms=321)
    storage.initialize()

    health = storage.health_check()

    assert health == {
        "status": "ok",
        "backend": "sqlite",
        "schema_version": "1",
        "journal_mode": "wal",
        "synchronous": 2,
        "busy_timeout_ms": 321,
    }
    storage.close()


def test_close_can_be_retried_after_writer_queue_drain_timeout(tmp_path, monkeypatch) -> None:
    storage = SQLiteStorage(
        tmp_path / "close-retry.db",
        writer_coordination="dedicated_queue",
        writer_queue_admission_timeout_seconds=0.1,
    )
    storage.initialize()
    with storage.transaction() as connection:
        connection.execute("SELECT 1")

    writer = storage._writer_queue
    assert writer is not None
    original_close = writer.close
    calls = 0

    def fail_once(timeout_seconds=30.0):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("simulated writer drain timeout")
        return original_close(timeout_seconds)

    monkeypatch.setattr(writer, "close", fail_once)
    with pytest.raises(TimeoutError, match="simulated writer drain timeout"):
        storage.close()

    assert storage._closed is False
    with pytest.raises(RuntimeError, match="closing"), storage.connection():
        pass

    storage.close()
    assert storage._closed is True


@pytest.mark.parametrize("limit", [True, False, 1.5, 0, -1])
def test_sweeper_rejects_invalid_limits(tmp_path, limit) -> None:
    storage = SQLiteStorage(tmp_path / "invalid-limit.db")
    storage.initialize()
    with pytest.raises(ValueError, match="positive integer"):
        storage.expire_leases(limit=limit)
    storage.close()


def test_commit_failure_is_not_masked_by_rollback_failure(tmp_path, monkeypatch) -> None:
    class FakeConnection:
        row_factory = None

        def __init__(self) -> None:
            self.in_transaction = False

        def execute(self, statement, parameters=()):
            if statement == "BEGIN IMMEDIATE":
                self.in_transaction = True
            return None

        def commit(self) -> None:
            raise OSError("original commit failure")

        def rollback(self) -> None:
            raise RuntimeError("secondary rollback failure")

        def close(self) -> None:
            return None

    storage = SQLiteStorage(tmp_path / "commit-rollback.db")
    connection = FakeConnection()
    monkeypatch.setattr(storage, "_open_connection", lambda: connection)

    with pytest.raises(OSError, match="original commit failure"), storage.transaction():
        pass

    storage.close()


def test_online_backup_rejects_call_from_active_transaction(tmp_path) -> None:
    storage = SQLiteStorage(tmp_path / "backup-in-transaction.db", connection_mode="thread_local")
    storage.initialize()

    with storage.transaction(), pytest.raises(RuntimeError, match="active transaction"):
        storage.backup_to(tmp_path / "must-not-exist.db")

    assert not (tmp_path / "must-not-exist.db").exists()
    storage.close()


def test_concurrent_close_attempts_are_serialized(tmp_path, monkeypatch) -> None:
    storage = SQLiteStorage(
        tmp_path / "concurrent-close.db",
        writer_coordination="dedicated_queue",
    )
    storage.initialize()
    writer = storage._writer_queue
    assert writer is not None
    original_close = writer.close
    entered = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    calls = 0

    def blocked_close(timeout_seconds=30.0):
        nonlocal calls
        with lock:
            calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return original_close(timeout_seconds)

    monkeypatch.setattr(writer, "close", blocked_close)
    errors: list[BaseException] = []

    def close_storage() -> None:
        try:
            storage.close()
        except BaseException as exc:
            errors.append(exc)

    first = threading.Thread(target=close_storage)
    second = threading.Thread(target=close_storage)
    first.start()
    assert entered.wait(timeout=1.0)
    second.start()
    time.sleep(0.02)
    release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert not first.is_alive()
    assert not second.is_alive()
    assert not errors
    assert calls == 1
    assert storage._closed is True
