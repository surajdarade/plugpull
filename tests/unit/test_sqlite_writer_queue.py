from __future__ import annotations

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from plugpull.failpoints import FailpointTriggered, configure_failpoints
from plugpull.storage.sqlite import SQLiteStorage
from plugpull.storage.writer_queue import SQLiteWriterQueue


@pytest.fixture(autouse=True)
def reset_failpoints():
    configure_failpoints(None)
    yield
    configure_failpoints(None)


def _storage(path, *, capacity: int = 8) -> SQLiteStorage:
    storage = SQLiteStorage(
        path,
        connection_mode="thread_local",
        writer_coordination="dedicated_queue",
        writer_queue_capacity=capacity,
        writer_queue_admission_timeout_seconds=5.0,
        busy_timeout_ms=5_000,
    )
    storage.initialize()
    return storage


def test_dedicated_writer_serializes_concurrent_transactions(tmp_path) -> None:
    storage = _storage(tmp_path / "serialized.db", capacity=4)
    active = 0
    maximum_active = 0
    lock = threading.Lock()

    def write(index: int) -> None:
        nonlocal active, maximum_active
        with storage.transaction() as connection:
            with lock:
                active += 1
                maximum_active = max(maximum_active, active)
            connection.execute(
                "INSERT INTO pp_meta(key, value) VALUES (?, ?)",
                (f"writer-{index}", str(index)),
            )
            time.sleep(0.005)
            with lock:
                active -= 1

    try:
        with ThreadPoolExecutor(max_workers=12) as executor:
            list(executor.map(write, range(48)))
        with storage.connection() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM pp_meta WHERE key LIKE 'writer-%'"
            ).fetchone()[0]
        diagnostics = storage.diagnostics_snapshot()
        queue = diagnostics["writer_queue"]
        assert count == 48
        assert maximum_active == 1
        assert diagnostics["transactions_committed"] == 48
        assert queue["transactions_begun"] == 48
        assert queue["transactions_committed"] == 48
        assert queue["worker_thread_name"] == "plugpull-sqlite-writer"
        assert queue["commands_completed"] == 48 * 3
        # Bounded queue plus the active-transaction continuation slot.
        assert queue["max_queue_depth"] <= 5
    finally:
        storage.close()


def test_queue_capacity_applies_backpressure_without_deadlocking_active_writer(tmp_path) -> None:
    storage = _storage(tmp_path / "backpressure.db", capacity=1)
    first_entered = threading.Event()
    release_first = threading.Event()
    second_started = threading.Event()
    third_started = threading.Event()

    def hold_first() -> None:
        with storage.transaction() as connection:
            connection.execute("INSERT INTO pp_meta(key, value) VALUES ('first', '1')")
            first_entered.set()
            if not release_first.wait(5):
                raise TimeoutError("test did not release first writer")

    def second() -> None:
        if not first_entered.wait(5):
            raise TimeoutError("first writer did not enter")
        second_started.set()
        storage.begin_run("second-run")

    def third() -> None:
        if not first_entered.wait(5):
            raise TimeoutError("first writer did not enter")
        third_started.set()
        storage.begin_run("third-run")

    with ThreadPoolExecutor(max_workers=3) as executor:
        first_future = executor.submit(hold_first)
        assert first_entered.wait(3)
        second_future = executor.submit(second)
        assert second_started.wait(3)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            queue = storage.diagnostics_snapshot()["writer_queue"]
            if queue["queue_depth"] == 1:
                break
            time.sleep(0.005)
        assert storage.diagnostics_snapshot()["writer_queue"]["queue_depth"] == 1
        third_future = executor.submit(third)
        assert third_started.wait(3)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if storage.diagnostics_snapshot()["writer_queue"]["backpressure_events"] > 0:
                break
            time.sleep(0.005)
        try:
            assert storage.diagnostics_snapshot()["writer_queue"]["backpressure_events"] > 0
        finally:
            release_first.set()
        first_future.result(timeout=5)
        second_future.result(timeout=5)
        third_future.result(timeout=5)

    try:
        with storage.connection() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM pp_runs WHERE run_id IN ('second-run', 'third-run')"
            ).fetchone()[0]
        queue = storage.diagnostics_snapshot()["writer_queue"]
        assert count == 2
        assert queue["max_queue_depth"] == 2  # pending capacity plus reserved active commit slot
        assert queue["admission_wait_ms"]["sample_count"] >= 1
    finally:
        storage.close()


def test_executemany_is_one_queued_batch_command(tmp_path) -> None:
    storage = _storage(tmp_path / "batch.db")
    try:
        with storage.transaction() as connection:
            cursor = connection.executemany(
                "INSERT INTO pp_meta(key, value) VALUES (?, ?)",
                [(f"batch-{index}", str(index)) for index in range(10)],
            )
            assert cursor.rowcount == 10
        queue = storage.diagnostics_snapshot()["writer_queue"]
        assert queue["executemany_calls"] == 1
        assert queue["executemany_rows"] == 10
        with storage.connection() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM pp_meta WHERE key LIKE 'batch-%'"
            ).fetchone()[0]
        assert count == 10
    finally:
        storage.close()


def test_queue_transaction_rolls_back_on_exception(tmp_path) -> None:
    storage = _storage(tmp_path / "rollback.db")
    try:
        with (
            pytest.raises(RuntimeError, match="force rollback"),
            storage.transaction() as connection,
        ):
            connection.execute("INSERT INTO pp_meta(key, value) VALUES ('rollback-me', 'x')")
            raise RuntimeError("force rollback")
        with storage.connection() as connection:
            row = connection.execute(
                "SELECT value FROM pp_meta WHERE key = 'rollback-me'"
            ).fetchone()
        assert row is None
        diagnostics = storage.diagnostics_snapshot()
        assert diagnostics["transactions_rolled_back"] == 1
        assert diagnostics["writer_queue"]["transactions_rolled_back"] == 1
    finally:
        storage.close()


@pytest.mark.parametrize(
    ("point", "expected_runs"),
    [
        ("run.begin.mid_txn", 0),
        ("run.begin.after_commit", 1),
    ],
)
def test_writer_queue_preserves_failpoint_transaction_semantics(
    tmp_path, point: str, expected_runs: int
) -> None:
    storage = _storage(tmp_path / f"failpoint-{point.replace('.', '-')}.db")
    configure_failpoints(
        {"failpoints": [{"point": point, "hit": 1, "action": "RAISE", "arg": point}]}
    )
    try:
        with pytest.raises(FailpointTriggered, match=point):
            storage.begin_run("failpoint-run")
        configure_failpoints(None)
        with storage.connection() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM pp_runs WHERE run_id = 'failpoint-run'"
            ).fetchone()[0]
        assert count == expected_runs
    finally:
        configure_failpoints(None)
        storage.close()


def test_queue_close_drains_and_rejects_future_transactions(tmp_path) -> None:
    storage = _storage(tmp_path / "close.db")
    storage.begin_run("before-close")
    queue = storage._writer_queue
    assert queue is not None
    storage.close()
    with pytest.raises(RuntimeError, match="closed"):
        storage.begin_run("after-close")
    assert queue.diagnostics_snapshot()["active_transaction"] is False


def test_writer_queue_rejects_invalid_capacity(tmp_path) -> None:
    with pytest.raises(ValueError, match="capacity"):
        SQLiteStorage(
            tmp_path / "invalid.db",
            writer_coordination="dedicated_queue",
            writer_queue_capacity=0,
        )


def test_writer_queue_keeps_full_synchronous_durability(tmp_path) -> None:
    storage = _storage(tmp_path / "durability.db")
    try:
        storage.begin_run("durable-run")
        pragmas = storage.pragma_snapshot()
        assert pragmas["journal_mode"] == "wal"
        assert pragmas["synchronous"] == 2
        assert pragmas["busy_timeout_ms"] == 5_000
    finally:
        storage.close()


def test_writer_queue_shutdown_waits_for_active_transaction_then_drains(tmp_path) -> None:
    database = tmp_path / "queue-shutdown-drain.sqlite3"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE records (value TEXT PRIMARY KEY)")

    writer = SQLiteWriterQueue(
        database,
        busy_timeout_ms=5_000,
        capacity=1,
        admission_timeout_seconds=2.0,
    )
    transaction, _ = writer.begin_transaction()
    transaction.execute("INSERT INTO records(value) VALUES ('durable')")

    with ThreadPoolExecutor(max_workers=1) as executor:
        close_future = executor.submit(writer.close, 5.0)
        time.sleep(0.05)
        assert not close_future.done()
        with pytest.raises(RuntimeError, match="shutting down"):
            writer.begin_transaction()
        # The active transaction retains its reserved continuation slot and is
        # allowed to finish even after the queue stops admitting new work.
        transaction.commit()
        close_future.result(timeout=5)

    diagnostics = writer.diagnostics_snapshot()
    assert diagnostics["active_transaction"] is False
    assert diagnostics["transactions_committed"] == 1
    with sqlite3.connect(database) as connection:
        row = connection.execute("SELECT value FROM records").fetchone()
    assert row == ("durable",)


@pytest.mark.parametrize(
    ("point", "expected_runs"),
    [
        ("run.begin.mid_txn", 0),
        ("run.begin.after_commit", 1),
    ],
)
def test_process_kill_recovers_writer_queue_transaction_boundary(
    tmp_path, point: str, expected_runs: int
) -> None:
    import os
    import subprocess
    import sys
    from pathlib import Path

    database = tmp_path / f"process-kill-{point.replace('.', '-')}.sqlite3"
    source_root = Path(__file__).resolve().parents[2] / "src"
    script = f"""
from plugpull.failpoints import configure_failpoints
from plugpull.storage.sqlite import SQLiteStorage
from plugpull.storage.writer_queue import SQLiteWriterQueue
storage = SQLiteStorage({str(database)!r}, writer_coordination="dedicated_queue")
storage.initialize()
configure_failpoints({{"failpoints": [{{"point": {point!r}, "hit": 1, "action": "KILL"}}]}})
storage.begin_run("crash-run")
"""
    environment = os.environ.copy()
    existing = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        str(source_root) if not existing else os.pathsep.join((str(source_root), existing))
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        check=False,
        env=environment,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert completed.returncode == 137, completed.stderr

    with sqlite3.connect(database) as connection:
        count = connection.execute(
            "SELECT COUNT(*) FROM pp_runs WHERE run_id = 'crash-run'"
        ).fetchone()[0]
    assert count == expected_runs


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"busy_timeout_ms": True}, "busy_timeout_ms"),
        ({"busy_timeout_ms": False}, "busy_timeout_ms"),
        ({"busy_timeout_ms": -1}, "busy_timeout_ms"),
        ({"capacity": True}, "capacity"),
        ({"admission_timeout_seconds": True}, "admission_timeout"),
        ({"admission_timeout_seconds": float("nan")}, "admission_timeout"),
        ({"admission_timeout_seconds": float("inf")}, "admission_timeout"),
        ({"busy_timeout_ms": 1.5}, "busy_timeout_ms"),
        ({"capacity": 1.5}, "capacity"),
    ],
)
def test_writer_queue_rejects_invalid_numeric_configuration(
    tmp_path, kwargs: dict[str, int | float | bool], field: str
) -> None:
    config = {"busy_timeout_ms": 5_000, **kwargs}

    with pytest.raises(ValueError, match=field):
        SQLiteWriterQueue(tmp_path / "invalid-queue.db", **config)
