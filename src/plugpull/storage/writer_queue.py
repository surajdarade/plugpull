"""Bounded, transaction-aware SQLite writer thread.

The queue owns exactly one SQLite connection on one dedicated thread. Callers
submit SQL commands synchronously and receive detached cursor snapshots. A
transaction identifier pins the writer to one caller from BEGIN through
COMMIT/ROLLBACK, so statements from different transactions can never
interleave on the writer connection.

The queue is process-local. SQLite's own WAL locking remains authoritative
for coordination with other processes.
"""

from __future__ import annotations

import math
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast
from uuid import uuid4


@dataclass(slots=True)
class _Command:
    transaction_id: str
    operation: Callable[[sqlite3.Connection], Any]
    begin: bool = False
    end_kind: str | None = None
    enqueued_at: float = field(default_factory=time.perf_counter)
    started_at: float | None = None
    completed: threading.Event = field(default_factory=threading.Event)
    result: Any = None
    error: BaseException | None = None


@dataclass(slots=True)
class _CursorSnapshot:
    """Cursor values detached from the writer thread's live cursor."""

    rows: list[sqlite3.Row]
    rowcount: int
    lastrowid: int | None
    _offset: int = 0

    def fetchone(self) -> sqlite3.Row | None:
        if self._offset >= len(self.rows):
            return None
        row = self.rows[self._offset]
        self._offset += 1
        return row

    def fetchall(self) -> list[sqlite3.Row]:
        rows = self.rows[self._offset :]
        self._offset = len(self.rows)
        return rows

    def __iter__(self) -> Iterator[sqlite3.Row]:
        while (row := self.fetchone()) is not None:
            yield row


class _QueuedConnection:
    """Synchronous connection facade bound to one queued transaction."""

    def __init__(self, writer: SQLiteWriterQueue, transaction_id: str) -> None:
        self._writer = writer
        self._transaction_id = transaction_id
        self._in_transaction = True

    @property
    def in_transaction(self) -> bool:
        return self._in_transaction

    def execute(self, sql: str, parameters: Sequence[Any] | dict[str, Any] = ()) -> _CursorSnapshot:
        def operation(connection: sqlite3.Connection) -> _CursorSnapshot:
            cursor = connection.execute(sql, parameters)
            rows = cursor.fetchall() if cursor.description is not None else []
            return _CursorSnapshot(rows, cursor.rowcount, cursor.lastrowid)

        return cast(_CursorSnapshot, self._writer._submit(self._transaction_id, operation))

    def executemany(self, sql: str, seq_of_parameters: Iterable[Sequence[Any]]) -> _CursorSnapshot:
        parameters = tuple(tuple(row) for row in seq_of_parameters)

        def operation(connection: sqlite3.Connection) -> _CursorSnapshot:
            cursor = connection.executemany(sql, parameters)
            rows = cursor.fetchall() if cursor.description is not None else []
            return _CursorSnapshot(rows, cursor.rowcount, cursor.lastrowid)

        self._writer._record_executemany(len(parameters))
        return cast(_CursorSnapshot, self._writer._submit(self._transaction_id, operation))

    def commit(self) -> None:
        self._writer._submit(
            self._transaction_id,
            lambda connection: connection.commit(),
            end_kind="commit",
        )
        self._in_transaction = False

    def rollback(self) -> None:
        try:
            self._writer._submit(
                self._transaction_id,
                lambda connection: connection.rollback(),
                end_kind="rollback",
            )
        finally:
            self._in_transaction = False


class SQLiteWriterQueue:
    """A bounded FIFO of SQLite write-transaction commands.

    Transactions acquire the writer in FIFO BEGIN order and retain ownership
    until COMMIT/ROLLBACK. The active transaction may enqueue its next command
    even when the bounded waiting queue is full, preventing self-deadlock.
    """

    def __init__(
        self,
        database: str | Path,
        *,
        busy_timeout_ms: int,
        capacity: int = 128,
        admission_timeout_seconds: float = 30.0,
        thread_name: str = "plugpull-sqlite-writer",
    ) -> None:
        if (
            isinstance(busy_timeout_ms, bool)
            or not isinstance(busy_timeout_ms, int)
            or busy_timeout_ms < 0
        ):
            raise ValueError("busy_timeout_ms must be a non-negative integer")

        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("writer queue capacity must be a positive integer")

        if (
            isinstance(admission_timeout_seconds, bool)
            or not math.isfinite(admission_timeout_seconds)
            or admission_timeout_seconds <= 0
        ):
            raise ValueError("writer_queue_admission_timeout_seconds must be finite and positive")
        self.database = str(database)
        self.busy_timeout_ms = busy_timeout_ms
        self.capacity = capacity
        self.admission_timeout_seconds = admission_timeout_seconds
        self.thread_name = thread_name
        self._condition = threading.Condition()
        self._pending: deque[_Command] = deque()
        self._active_transaction_id: str | None = None
        self._thread: threading.Thread | None = None
        self._startup_event = threading.Event()
        self._startup_error: BaseException | None = None
        self._accepting = True
        self._stopping = False
        self._closed = False
        self._metrics_lock = threading.Lock()
        self._metrics: dict[str, int] = {
            "commands_submitted": 0,
            "commands_completed": 0,
            "backpressure_events": 0,
            "executemany_calls": 0,
            "executemany_rows": 0,
            "transactions_begun": 0,
            "transactions_committed": 0,
            "transactions_rolled_back": 0,
            "max_queue_depth": 0,
            "writer_connections_opened": 0,
        }
        self._samples: dict[str, list[float]] = {
            "admission_wait_ms": [],
            "queue_wait_ms": [],
            "service_ms": [],
            "connection_open_ms": [],
        }

    def _ensure_started(self) -> None:
        with self._condition:
            if self._closed:
                raise RuntimeError("SQLite writer queue is closed")
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run,
                    name=self.thread_name,
                    daemon=False,
                )
                self._thread.start()
        self._startup_event.wait()
        if self._startup_error is not None:
            raise RuntimeError("SQLite writer thread failed to initialize") from self._startup_error

    def _open_writer_connection(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.database,
            timeout=self.busy_timeout_ms / 1_000,
            isolation_level=None,
            check_same_thread=True,
        )
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        except BaseException:
            connection.close()
            raise
        return connection

    def begin_transaction(self) -> tuple[_QueuedConnection, float]:
        self._ensure_started()
        transaction_id = uuid4().hex

        def begin(connection: sqlite3.Connection) -> float:
            started = time.perf_counter()
            connection.execute("BEGIN IMMEDIATE")
            return (time.perf_counter() - started) * 1_000

        begin_wait_ms = cast(float, self._submit(transaction_id, begin, begin=True))
        return _QueuedConnection(self, transaction_id), begin_wait_ms

    def _submit(
        self,
        transaction_id: str,
        operation: Callable[[sqlite3.Connection], Any],
        *,
        begin: bool = False,
        end_kind: str | None = None,
    ) -> Any:
        self._ensure_started()
        command = _Command(transaction_id, operation, begin=begin, end_kind=end_kind)
        admission_started = time.perf_counter()
        blocked = False
        deadline = admission_started + self.admission_timeout_seconds
        with self._condition:
            while len(self._pending) >= self.capacity and (
                transaction_id != self._active_transaction_id
            ):
                if not blocked:
                    blocked = True
                    with self._metrics_lock:
                        self._metrics["backpressure_events"] += 1
                if not self._accepting:
                    raise RuntimeError("SQLite writer queue is shutting down")
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    with self._metrics_lock:
                        self._samples["admission_wait_ms"].append(
                            (time.perf_counter() - admission_started) * 1_000
                        )
                    raise TimeoutError("SQLite writer queue admission timed out")
                self._condition.wait(remaining)
            if blocked:
                with self._metrics_lock:
                    self._samples["admission_wait_ms"].append(
                        (time.perf_counter() - admission_started) * 1_000
                    )
            if self._closed or self._stopping:
                raise RuntimeError("SQLite writer queue is closed")
            if not self._accepting and transaction_id != self._active_transaction_id:
                raise RuntimeError("SQLite writer queue is shutting down")
            self._pending.append(command)
            with self._metrics_lock:
                self._metrics["commands_submitted"] += 1
                self._metrics["max_queue_depth"] = max(
                    self._metrics["max_queue_depth"], len(self._pending)
                )
            self._condition.notify_all()

        command.completed.wait()
        if command.error is not None:
            raise command.error
        return command.result

    def _take_next(self) -> _Command | None:
        with self._condition:
            while True:
                if self._active_transaction_id is None:
                    if self._pending:
                        command = self._pending.popleft()
                        self._condition.notify_all()
                        return command
                    if self._stopping:
                        return None
                else:
                    for index, command in enumerate(self._pending):
                        if command.transaction_id == self._active_transaction_id:
                            del self._pending[index]
                            self._condition.notify_all()
                            return command
                self._condition.wait()

    def _run(self) -> None:
        connection: sqlite3.Connection | None = None
        connection_started = time.perf_counter()
        try:
            connection = self._open_writer_connection()
            with self._metrics_lock:
                self._metrics["writer_connections_opened"] += 1
                self._samples["connection_open_ms"].append(
                    (time.perf_counter() - connection_started) * 1_000
                )
        except BaseException as exc:
            self._startup_error = exc
            self._startup_event.set()
            return
        self._startup_event.set()
        try:
            while (command := self._take_next()) is not None:
                command.started_at = time.perf_counter()
                try:
                    command.result = command.operation(connection)
                except BaseException as exc:
                    command.error = exc
                    if command.end_kind == "rollback":
                        with suppress(sqlite3.Error):
                            connection.rollback()
                finally:
                    if command.begin and command.error is None:
                        with self._condition:
                            self._active_transaction_id = command.transaction_id
                    if command.end_kind == "rollback" or (
                        command.end_kind == "commit" and command.error is None
                    ):
                        with self._condition:
                            self._active_transaction_id = None
                    started = command.started_at
                    assert started is not None
                    with self._metrics_lock:
                        self._metrics["commands_completed"] += 1
                        self._samples["queue_wait_ms"].append(
                            (started - command.enqueued_at) * 1_000
                        )
                        self._samples["service_ms"].append((time.perf_counter() - started) * 1_000)
                        if command.begin and command.error is None:
                            self._metrics["transactions_begun"] += 1
                        if command.end_kind == "commit" and command.error is None:
                            self._metrics["transactions_committed"] += 1
                        elif command.end_kind == "rollback":
                            self._metrics["transactions_rolled_back"] += 1
                    command.completed.set()
                    with self._condition:
                        self._condition.notify_all()
        finally:
            if connection.in_transaction:
                connection.rollback()
            connection.close()

    def _record_executemany(self, row_count: int) -> None:
        with self._metrics_lock:
            self._metrics["executemany_calls"] += 1
            self._metrics["executemany_rows"] += row_count

    @staticmethod
    def _summary(values: list[float]) -> dict[str, float | int | None]:
        if not values:
            return {
                "sample_count": 0,
                "mean": None,
                "p50": None,
                "p95": None,
                "p99": None,
                "max": None,
            }
        ordered = sorted(values)

        def nearest_rank(fraction: float) -> float:
            index = max(0, int(fraction * len(ordered) + 0.999999999) - 1)
            return round(ordered[index], 3)

        return {
            "sample_count": len(ordered),
            "mean": round(sum(ordered) / len(ordered), 3),
            "p50": nearest_rank(0.50),
            "p95": nearest_rank(0.95),
            "p99": nearest_rank(0.99),
            "max": round(ordered[-1], 3),
        }

    def diagnostics_snapshot(self) -> dict[str, Any]:
        with self._condition:
            queue_depth = len(self._pending)
            active = self._active_transaction_id is not None
            thread = self._thread
        with self._metrics_lock:
            metrics = dict(self._metrics)
            samples = {name: list(values) for name, values in self._samples.items()}
        return {
            **metrics,
            "enabled": True,
            "capacity": self.capacity,
            "queue_depth": queue_depth,
            "active_transaction": active,
            "worker_thread_name": None if thread is None else thread.name,
            "worker_thread_ident": None if thread is None else thread.ident,
            "admission_wait_ms": self._summary(samples["admission_wait_ms"]),
            "queue_wait_ms": self._summary(samples["queue_wait_ms"]),
            "service_ms": self._summary(samples["service_ms"]),
            "connection_open_ms": self._summary(samples["connection_open_ms"]),
            "connection_open_ms_samples": samples["connection_open_ms"],
        }

    def close(self, timeout_seconds: float = 30.0) -> None:
        """Stop admission, drain accepted commands, then close on the owner thread."""

        with self._condition:
            if self._closed:
                return
            if self._thread is None:
                self._closed = True
                self._accepting = False
                return
            self._accepting = False
            deadline = time.monotonic() + timeout_seconds
            while self._pending or self._active_transaction_id is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Timed out draining SQLite writer queue")
                self._condition.wait(remaining)
            self._stopping = True
            self._condition.notify_all()
            thread = self._thread
        thread.join(timeout_seconds)
        if thread.is_alive():
            raise TimeoutError("SQLite writer thread did not stop")
        with self._condition:
            self._closed = True
