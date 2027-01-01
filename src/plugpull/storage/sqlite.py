"""Durable SQLite implementation of the PlugPull storage protocol.

SQLite is the single-host backend. The implementation uses WAL, FULL synchronous
commits, BEGIN IMMEDIATE transactions, and compare-and-set predicates. Every
state-changing operation appends its event in the same transaction.
"""

from __future__ import annotations

import math
import os
import sqlite3
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from plugpull.core.clock import Clock, SystemClock
from plugpull.core.errors import SchemaVersionError
from plugpull.storage._relational import RelationalStorage
from plugpull.storage._relational import hit_transaction_failpoint as _hit_transaction_failpoint
from plugpull.storage.adaptive import AdaptiveSQLiteDecision, AdaptiveSQLitePolicy
from plugpull.storage.writer_queue import SQLiteWriterQueue

SCHEMA_VERSION = "1"


class _WriterLock(Protocol):
    def acquire(self) -> bool: ...

    def release(self) -> None: ...


_PROCESS_WRITER_GATES: dict[str, _WriterLock] = {}
_PROCESS_WRITER_GATES_LOCK = threading.Lock()


def _process_writer_gate(database: str) -> _WriterLock:
    """Return the process-wide writer gate for one canonical database path."""

    key = str(Path(database).resolve())
    with _PROCESS_WRITER_GATES_LOCK:
        gate = _PROCESS_WRITER_GATES.get(key)
        if gate is None:
            gate = threading.RLock()
            _PROCESS_WRITER_GATES[key] = gate
        return gate


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS pp_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pp_runs (
    run_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    input_fingerprint TEXT,
    meta TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS pp_effects (
    effect_id TEXT PRIMARY KEY,
    effect_key TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES pp_runs(run_id),
    scope_path TEXT NOT NULL,
    tool TEXT NOT NULL,
    tool_version TEXT NOT NULL,
    contract_class TEXT NOT NULL,
    key_material_hash TEXT NOT NULL,
    args_fingerprint TEXT NOT NULL,
    args_redacted TEXT,
    state TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0,
    fence INTEGER NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_expires_at REAL,
    not_before REAL,
    settle_until REAL,
    reconcile_owner TEXT,
    reconcile_lease_expires_at REAL,
    reconcile_attempts INTEGER NOT NULL DEFAULT 0,
    policy_version TEXT,
    policy_decision TEXT,
    policy_reason TEXT,
    provider_ref TEXT,
    result TEXT,
    result_fingerprint TEXT,
    error_class TEXT,
    error_detail TEXT,
    postcondition TEXT,
    parent_effect_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    terminal_at REAL
);
CREATE INDEX IF NOT EXISTS pp_effects_run ON pp_effects(run_id);
CREATE INDEX IF NOT EXISTS pp_effects_lease ON pp_effects(state, lease_expires_at);
CREATE INDEX IF NOT EXISTS pp_effects_due ON pp_effects(state, not_before);
CREATE INDEX IF NOT EXISTS pp_effects_unknown ON pp_effects(state, settle_until);

CREATE TABLE IF NOT EXISTS pp_attempts (
    attempt_id TEXT PRIMARY KEY,
    effect_id TEXT NOT NULL REFERENCES pp_effects(effect_id),
    attempt_no INTEGER NOT NULL,
    fence INTEGER NOT NULL,
    worker_id TEXT NOT NULL,
    started_at REAL NOT NULL,
    ended_at REAL,
    outcome TEXT,
    latency_ms REAL,
    provider_request_id TEXT,
    error_detail TEXT,
    UNIQUE (effect_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS pp_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    run_id TEXT NOT NULL,
    effect_id TEXT,
    type TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT,
    fence INTEGER,
    worker_id TEXT,
    payload TEXT,
    prev_hash TEXT,
    hash TEXT
);
CREATE INDEX IF NOT EXISTS pp_events_effect ON pp_events(effect_id, event_id);
CREATE INDEX IF NOT EXISTS pp_events_run ON pp_events(run_id, event_id);

CREATE TABLE IF NOT EXISTS pp_approvals (
    approval_id TEXT PRIMARY KEY,
    effect_id TEXT NOT NULL REFERENCES pp_effects(effect_id),
    args_fingerprint TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_at REAL NOT NULL,
    expires_at REAL,
    decided_by TEXT,
    decided_at REAL,
    reason TEXT
);

CREATE TABLE IF NOT EXISTS pp_budgets (
    budget_key TEXT NOT NULL,
    window_start REAL NOT NULL,
    limit_amount REAL NOT NULL,
    held REAL NOT NULL DEFAULT 0,
    consumed REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (budget_key, window_start)
);

CREATE TABLE IF NOT EXISTS pp_budget_holds (
    effect_id TEXT NOT NULL,
    budget_key TEXT NOT NULL,
    window_start REAL NOT NULL,
    amount REAL NOT NULL,
    status TEXT NOT NULL,
    PRIMARY KEY (effect_id, budget_key)
);
"""


class SQLiteStorage(RelationalStorage):
    """File-backed, single-host implementation of :class:`Storage`."""

    def __init__(
        self,
        database: str | Path,
        *,
        busy_timeout_ms: int = 5_000,
        clock: Clock | None = None,
        settle_window_seconds: float = 30.0,
        max_attempts: int = 5,
        connection_mode: Literal["ephemeral", "thread_local"] = "ephemeral",
        writer_coordination: Literal["sqlite_native", "process_gate", "dedicated_queue"] = (
            "sqlite_native"
        ),
        writer_queue_capacity: int = 128,
        writer_queue_admission_timeout_seconds: float = 30.0,
    ) -> None:
        if (
            isinstance(busy_timeout_ms, bool)
            or not isinstance(busy_timeout_ms, int)
            or busy_timeout_ms < 0
        ):
            raise ValueError("busy_timeout_ms must be a non-negative integer")
        if isinstance(settle_window_seconds, bool) or (
            not math.isfinite(settle_window_seconds) or settle_window_seconds < 0
        ):
            raise ValueError("settle_window_seconds must be finite and non-negative")
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")

        self.database = str(database)
        if self.database == ":memory:":
            raise ValueError("PlugPull's initial SQLite backend requires a file-backed database")
        if connection_mode not in {"ephemeral", "thread_local"}:
            raise ValueError("connection_mode must be 'ephemeral' or 'thread_local'")
        if writer_coordination not in {"sqlite_native", "process_gate", "dedicated_queue"}:
            raise ValueError(
                "writer_coordination must be 'sqlite_native', 'process_gate', or 'dedicated_queue'"
            )
        if (
            isinstance(writer_queue_capacity, bool)
            or not isinstance(writer_queue_capacity, int)
            or writer_queue_capacity < 1
        ):
            raise ValueError("writer_queue_capacity must be a positive integer")
        if isinstance(writer_queue_admission_timeout_seconds, bool) or (
            not math.isfinite(writer_queue_admission_timeout_seconds)
            or writer_queue_admission_timeout_seconds <= 0
        ):
            raise ValueError("writer_queue_admission_timeout_seconds must be finite and positive")

        self.busy_timeout_ms = busy_timeout_ms
        self.clock = clock or SystemClock()
        self.settle_window_seconds = settle_window_seconds
        self.max_attempts = max_attempts
        self.connection_mode = connection_mode
        self.writer_coordination = writer_coordination
        self.writer_queue_capacity = writer_queue_capacity
        self.writer_queue_admission_timeout_seconds = writer_queue_admission_timeout_seconds
        self._adaptive_decision: AdaptiveSQLiteDecision | None = None
        self._writer_queue = (
            SQLiteWriterQueue(
                self.database,
                busy_timeout_ms=self.busy_timeout_ms,
                capacity=writer_queue_capacity,
                admission_timeout_seconds=writer_queue_admission_timeout_seconds,
            )
            if writer_coordination == "dedicated_queue"
            else None
        )
        self._thread_connections = threading.local()
        self._lifecycle_lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._connection_registry_lock = threading.Lock()
        self._managed_connections: list[sqlite3.Connection] = []
        self._writer_gate = (
            _process_writer_gate(self.database)
            if writer_coordination == "process_gate"
            else threading.RLock()
        )
        self._diagnostics_lock = threading.Lock()
        self._closed = False
        self._closing = False
        self._active_connection_contexts = 0
        self._active_transaction_contexts = 0
        self._diagnostic_counters: dict[str, int] = {
            "connections_opened": 0,
            "connection_contexts": 0,
            "connection_reuses": 0,
            "max_active_connection_contexts": 0,
            "transactions_attempted": 0,
            "transactions_started": 0,
            "transactions_committed": 0,
            "transactions_rolled_back": 0,
            "sqlite_busy_errors": 0,
        }
        self._diagnostic_samples: dict[str, list[float]] = {
            "connection_open_ms": [],
            "writer_gate_wait_ms": [],
            "begin_immediate_wait_ms": [],
            "commit_latency_ms": [],
            "transaction_duration_ms": [],
        }
        Path(self.database).parent.mkdir(parents=True, exist_ok=True)

    @classmethod
    def for_workload(
        cls,
        database: str | Path,
        *,
        expected_concurrency: int,
        policy: AdaptiveSQLitePolicy | None = None,
        busy_timeout_ms: int = 5_000,
        clock: Clock | None = None,
        settle_window_seconds: float = 30.0,
        max_attempts: int = 5,
    ) -> SQLiteStorage:
        """Construct storage using a deterministic workload-aware policy.

        Selection is fixed for the lifetime of this instance. Callers must
        drain/close the instance before creating another one for a different
        workload profile; active transactions are never migrated.
        """

        effective_policy = policy or AdaptiveSQLitePolicy()
        decision = effective_policy.select(expected_concurrency)
        storage = cls(
            database,
            busy_timeout_ms=busy_timeout_ms,
            clock=clock,
            settle_window_seconds=settle_window_seconds,
            max_attempts=max_attempts,
            connection_mode=decision.connection_mode,
            writer_coordination=decision.writer_coordination,
            writer_queue_capacity=decision.writer_queue_capacity,
            writer_queue_admission_timeout_seconds=(
                decision.writer_queue_admission_timeout_seconds
            ),
        )
        storage._adaptive_decision = decision
        return storage

    @property
    def adaptive_decision(self) -> dict[str, str | int | float] | None:
        """Return the immutable construction-time policy decision, if adaptive."""

        decision = self._adaptive_decision
        return None if decision is None else decision.to_dict()

    def _open_connection(self) -> sqlite3.Connection:
        open_started = time.perf_counter()
        connection = sqlite3.connect(
            self.database,
            timeout=self.busy_timeout_ms / 1_000,
            isolation_level=None,
            check_same_thread=self.connection_mode != "thread_local",
        )
        try:
            connection.row_factory = sqlite3.Row
            # sqlite3.connect(timeout=...) already configures SQLite busy_timeout.
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA synchronous = FULL")
        except BaseException:
            connection.close()
            raise
        with self._diagnostics_lock:
            self._diagnostic_counters["connections_opened"] += 1
            self._diagnostic_samples["connection_open_ms"].append(
                (time.perf_counter() - open_started) * 1_000
            )
        return connection

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        """Yield a configured connection using the selected lifecycle strategy.

        ``ephemeral`` opens and closes one connection per context. ``thread_local``
        reuses one connection per calling thread; call :meth:`close` only after all
        worker threads have completed to release the managed connections.
        """

        persistent = self.connection_mode == "thread_local"
        connection: sqlite3.Connection
        with self._lifecycle_lock:
            if self._closed or self._closing:
                raise RuntimeError("SQLiteStorage is closed or closing")
            if persistent:
                cached = getattr(self._thread_connections, "connection", None)
                if cached is None:
                    connection = self._open_connection()
                    self._thread_connections.connection = connection
                    with self._connection_registry_lock:
                        self._managed_connections.append(connection)
                else:
                    connection = cast(sqlite3.Connection, cached)
                    with self._diagnostics_lock:
                        self._diagnostic_counters["connection_reuses"] += 1
            else:
                connection = self._open_connection()
            with self._diagnostics_lock:
                self._active_connection_contexts += 1
                self._diagnostic_counters["connection_contexts"] += 1
                self._diagnostic_counters["max_active_connection_contexts"] = max(
                    self._diagnostic_counters["max_active_connection_contexts"],
                    self._active_connection_contexts,
                )
        try:
            yield connection
        finally:
            with self._lifecycle_lock, self._diagnostics_lock:
                self._active_connection_contexts -= 1
            if not persistent:
                connection.close()

    def close(self) -> None:
        """Stop admission, drain the writer, and release managed connections.

        A drain timeout leaves the instance in a closing state. Calling ``close``
        again retries the drain instead of incorrectly treating the backend as
        fully closed and leaking its writer thread. Concurrent close attempts are
        serialized so only one caller owns the shutdown sequence.
        """

        with self._close_lock:
            with self._lifecycle_lock:
                if self._closed:
                    return
                if self._active_connection_contexts or self._active_transaction_contexts:
                    raise RuntimeError(
                        "Cannot close SQLiteStorage while connection or transaction "
                        "contexts are active"
                    )
                self._closing = True
                with self._connection_registry_lock:
                    connections = list(self._managed_connections)

            # Do not mark the backend fully closed until the writer has drained
            # successfully. SQLiteWriterQueue.close() is intentionally retryable
            # after a timeout.
            if self._writer_queue is not None:
                self._writer_queue.close(self.writer_queue_admission_timeout_seconds)
            for connection in connections:
                connection.close()

            with self._lifecycle_lock:
                with self._connection_registry_lock:
                    self._managed_connections.clear()
                self._closed = True
                self._closing = False

    def backup_to(
        self,
        destination: str | Path,
        *,
        overwrite: bool = False,
        pages: int = 256,
        sleep_seconds: float = 0.05,
    ) -> dict[str, str | int]:
        """Create and verify an online SQLite backup, then atomically publish it.

        The backup is built in the destination directory and is not exposed at
        its final path until SQLite's integrity check and PlugPull schema checks
        pass. Existing backups are preserved unless ``overwrite=True``.
        """

        if not isinstance(destination, (str, Path)) or not str(destination).strip():
            raise ValueError("destination must be a non-empty path")
        if not isinstance(overwrite, bool):
            raise TypeError("overwrite must be a bool")
        if isinstance(pages, bool) or not isinstance(pages, int) or pages < 1:
            raise ValueError("pages must be a positive integer")
        if (
            isinstance(sleep_seconds, bool)
            or not isinstance(sleep_seconds, (int, float))
            or not math.isfinite(sleep_seconds)
            or sleep_seconds < 0
        ):
            raise ValueError("sleep_seconds must be finite and non-negative")

        target = Path(destination).expanduser().resolve()
        source_path = Path(self.database).expanduser().resolve()
        if target == source_path:
            raise ValueError("backup destination must differ from the source database")
        if target.exists() and not overwrite:
            raise FileExistsError(target)
        target.parent.mkdir(parents=True, exist_ok=True)

        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".backup.tmp", dir=target.parent
        )
        os.close(descriptor)
        temporary = Path(temporary_name)
        try:
            with self.connection() as source:
                if source.in_transaction:
                    raise RuntimeError("SQLite backup cannot run inside an active transaction")
                snapshot = sqlite3.connect(str(temporary), isolation_level=None)
                try:
                    source.backup(
                        snapshot,
                        pages=pages,
                        sleep=float(sleep_seconds),
                    )
                finally:
                    snapshot.close()

            verification = sqlite3.connect(f"{temporary.resolve().as_uri()}?mode=ro", uri=True)
            try:
                integrity_rows = verification.execute("PRAGMA integrity_check").fetchall()
                if integrity_rows != [("ok",)]:
                    raise RuntimeError(f"SQLite backup integrity check failed: {integrity_rows!r}")
                metadata = dict(verification.execute("SELECT key, value FROM pp_meta").fetchall())
                if metadata.get("schema_version") != SCHEMA_VERSION:
                    raise SchemaVersionError(
                        "SQLite backup has an unsupported schema version: "
                        f"{metadata.get('schema_version')!r}"
                    )
                if metadata.get("backend") != "sqlite":
                    raise SchemaVersionError(
                        f"SQLite backup backend marker is invalid: {metadata.get('backend')!r}"
                    )
            finally:
                verification.close()

            with temporary.open("rb+") as backup_file:
                os.fsync(backup_file.fileno())

            if overwrite:
                os.replace(temporary, target)
            else:
                # A hard-link publish is atomic and will not overwrite a backup
                # created by another process after the initial existence check.
                os.link(temporary, target)
                temporary.unlink()
            try:
                parent_descriptor = os.open(target.parent, os.O_RDONLY)
            except OSError:
                # Directory fsync is not supported on every platform/filesystem.
                pass
            else:
                try:
                    os.fsync(parent_descriptor)
                finally:
                    os.close(parent_descriptor)

            return {
                "path": str(target),
                "size_bytes": target.stat().st_size,
                "integrity": "ok",
            }
        finally:
            if temporary.exists():
                temporary.unlink()

    def health_check(self) -> dict[str, str | int]:
        """Check database connectivity, schema identity, and SQLite durability settings."""

        with self.connection() as connection:
            connection.execute("SELECT 1").fetchone()
            row = connection.execute(
                "SELECT value FROM pp_meta WHERE key = 'schema_version'"
            ).fetchone()
            backend = connection.execute(
                "SELECT value FROM pp_meta WHERE key = 'backend'"
            ).fetchone()
        if row is None or str(row[0]) != SCHEMA_VERSION:
            found = None if row is None else str(row[0])
            raise SchemaVersionError(
                f"Unsupported SQLite schema version: {found!r}; expected {SCHEMA_VERSION!r}"
            )
        if backend is None or str(backend[0]) != "sqlite":
            found_backend = None if backend is None else str(backend[0])
            raise SchemaVersionError(
                f"Storage schema backend mismatch: found {found_backend!r}; expected 'sqlite'"
            )
        durability = self.pragma_snapshot()
        if durability["journal_mode"] != "wal":
            raise RuntimeError(
                f"SQLite journal mode must be WAL, found {durability['journal_mode']!r}"
            )
        if int(durability["synchronous"]) != 2:
            raise RuntimeError(
                f"SQLite synchronous mode must be FULL (2), found {durability['synchronous']!r}"
            )
        return {
            "status": "ok",
            "backend": "sqlite",
            "schema_version": str(row[0]),
            "journal_mode": str(durability["journal_mode"]),
            "synchronous": int(durability["synchronous"]),
            "busy_timeout_ms": int(durability["busy_timeout_ms"]),
        }

    def pragma_snapshot(self) -> dict[str, int | str]:
        """Return the connection's effective durability and WAL configuration."""

        with self.connection() as connection:
            journal_mode = connection.execute("PRAGMA journal_mode").fetchone()
            synchronous = connection.execute("PRAGMA synchronous").fetchone()
            busy_timeout = connection.execute("PRAGMA busy_timeout").fetchone()
            page_size = connection.execute("PRAGMA page_size").fetchone()
            wal_autocheckpoint = connection.execute("PRAGMA wal_autocheckpoint").fetchone()
        if journal_mode is None:
            raise RuntimeError("SQLite did not return journal_mode")
        if synchronous is None:
            raise RuntimeError("SQLite did not return synchronous")
        if busy_timeout is None:
            raise RuntimeError("SQLite did not return busy_timeout")
        if page_size is None:
            raise RuntimeError("SQLite did not return page_size")
        if wal_autocheckpoint is None:
            raise RuntimeError("SQLite did not return wal_autocheckpoint")
        return {
            "journal_mode": str(journal_mode[0]).lower(),
            "synchronous": int(synchronous[0]),
            "busy_timeout_ms": int(busy_timeout[0]),
            "page_size_bytes": int(page_size[0]),
            "wal_autocheckpoint_pages": int(wal_autocheckpoint[0]),
        }

    @staticmethod
    def _sample_summary(values: list[float]) -> dict[str, float | int | None]:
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
            index = max(0, math.ceil(fraction * len(ordered)) - 1)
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
        """Return thread-safe connection and transaction timing diagnostics."""

        with self._diagnostics_lock:
            counters = dict(self._diagnostic_counters)
            samples = {name: list(values) for name, values in self._diagnostic_samples.items()}
        result: dict[str, Any] = {
            **counters,
            "connection_mode": self.connection_mode,
            "writer_coordination": self.writer_coordination,
            "connection_open_ms": self._sample_summary(samples["connection_open_ms"]),
            "writer_gate_wait_ms": self._sample_summary(samples["writer_gate_wait_ms"]),
            "begin_immediate_wait_ms": self._sample_summary(samples["begin_immediate_wait_ms"]),
            "commit_latency_ms": self._sample_summary(samples["commit_latency_ms"]),
            "transaction_duration_ms": self._sample_summary(samples["transaction_duration_ms"]),
        }
        if self._adaptive_decision is not None:
            result["adaptive_policy"] = self._adaptive_decision.to_dict()
        if self._writer_queue is not None:
            queue_diagnostics = self._writer_queue.diagnostics_snapshot()
            result["writer_queue"] = queue_diagnostics
            writer_open_samples = queue_diagnostics["connection_open_ms_samples"]
            result["connections_opened"] = counters["connections_opened"] + int(
                queue_diagnostics["writer_connections_opened"]
            )
            result["connection_open_ms"] = self._sample_summary(
                samples["connection_open_ms"] + list(writer_open_samples)
            )
        return result

    def checkpoint_passive(self) -> dict[str, int | None]:
        """Collect WAL checkpoint state using a non-blocking PASSIVE checkpoint."""

        wal_path = Path(f"{self.database}-wal")
        before_bytes = wal_path.stat().st_size if wal_path.exists() else 0
        with self.connection() as connection:
            row = connection.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        after_bytes = wal_path.stat().st_size if wal_path.exists() else 0
        if row is None:
            raise RuntimeError("SQLite did not return WAL checkpoint statistics")
        return {
            "busy": int(row[0]),
            "log_frames": int(row[1]),
            "checkpointed_frames": int(row[2]),
            "wal_bytes_before": before_bytes,
            "wal_bytes_after": after_bytes,
        }

    def _record_sample(self, name: str, value: float) -> None:
        with self._diagnostics_lock:
            self._diagnostic_samples[name].append(value)

    def _increment_counter(self, name: str) -> None:
        with self._diagnostics_lock:
            self._diagnostic_counters[name] += 1

    @contextmanager
    def _writer_reservation(self) -> Iterator[None]:
        if self.writer_coordination != "process_gate":
            yield
            return
        started = time.perf_counter()
        self._writer_gate.acquire()
        self._record_sample("writer_gate_wait_ms", (time.perf_counter() - started) * 1_000)
        try:
            yield
        finally:
            self._writer_gate.release()

    def initialize(self) -> None:
        """Create the current schema idempotently and verify its schema version."""

        with self.connection() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(SCHEMA_SQL)
            metadata = (
                ("schema_version", SCHEMA_VERSION),
                ("created_by", "plugpull"),
                ("backend", "sqlite"),
            )
            connection.executemany(
                "INSERT INTO pp_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
                metadata,
            )
            row = connection.execute(
                "SELECT value FROM pp_meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None or row["value"] != SCHEMA_VERSION:
                found = None if row is None else row["value"]
                raise SchemaVersionError(
                    f"Unsupported SQLite schema version: {found!r}; expected {SCHEMA_VERSION!r}"
                )

    @contextmanager
    def _dedicated_writer_transaction(
        self, *, failpoint_operation: str | None
    ) -> Iterator[sqlite3.Connection]:
        """Execute a transaction through the dedicated writer thread."""

        writer = self._writer_queue
        if writer is None:
            raise RuntimeError("dedicated writer queue is not configured")
        if failpoint_operation is not None:
            _hit_transaction_failpoint(failpoint_operation, "before_txn")
        try:
            queued_connection, begin_wait_ms = writer.begin_transaction()
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if "locked" in message or "busy" in message:
                self._increment_counter("sqlite_busy_errors")
            raise
        self._record_sample("begin_immediate_wait_ms", begin_wait_ms)
        self._increment_counter("transactions_started")
        try:
            yield cast(sqlite3.Connection, queued_connection)
            if failpoint_operation is not None:
                _hit_transaction_failpoint(failpoint_operation, "mid_txn")
        except BaseException as exc:
            if isinstance(exc, sqlite3.OperationalError):
                message = str(exc).lower()
                if "locked" in message or "busy" in message:
                    self._increment_counter("sqlite_busy_errors")
            if queued_connection.in_transaction:
                with suppress(Exception):
                    queued_connection.rollback()
            self._increment_counter("transactions_rolled_back")
            raise
        else:
            commit_started = time.perf_counter()
            try:
                queued_connection.commit()
            except BaseException as exc:
                if isinstance(exc, sqlite3.OperationalError):
                    message = str(exc).lower()
                    if "locked" in message or "busy" in message:
                        self._increment_counter("sqlite_busy_errors")
                if queued_connection.in_transaction:
                    with suppress(Exception):
                        queued_connection.rollback()
                self._increment_counter("transactions_rolled_back")
                raise
            self._record_sample("commit_latency_ms", (time.perf_counter() - commit_started) * 1_000)
            self._increment_counter("transactions_committed")
        if failpoint_operation is not None:
            _hit_transaction_failpoint(failpoint_operation, "after_commit")

    @contextmanager
    def transaction(
        self,
        *,
        failpoint_operation: str | None = None,
    ) -> Iterator[sqlite3.Connection]:
        """Run one BEGIN IMMEDIATE transaction with optional crash boundaries.

        The mid-transaction failpoint executes inside the rollback guard. The
        after-commit failpoint executes only after SQLite has committed, so a
        raised exception at that point accurately models a lost acknowledgement.
        """

        transaction_started = time.perf_counter()
        with self._lifecycle_lock:
            if self._closed or self._closing:
                raise RuntimeError("SQLiteStorage is closed or closing")
            self._active_transaction_contexts += 1
        self._increment_counter("transactions_attempted")
        try:
            if self.writer_coordination == "dedicated_queue":
                with self._dedicated_writer_transaction(
                    failpoint_operation=failpoint_operation
                ) as connection:
                    yield connection
                return
            with self._writer_reservation(), self.connection() as connection:
                if failpoint_operation is not None:
                    _hit_transaction_failpoint(failpoint_operation, "before_txn")
                begin_started = time.perf_counter()
                try:
                    connection.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    message = str(exc).lower()
                    if "locked" in message or "busy" in message:
                        self._increment_counter("sqlite_busy_errors")
                    raise
                self._record_sample(
                    "begin_immediate_wait_ms", (time.perf_counter() - begin_started) * 1_000
                )
                self._increment_counter("transactions_started")
                try:
                    yield connection
                    if failpoint_operation is not None:
                        _hit_transaction_failpoint(failpoint_operation, "mid_txn")
                except BaseException as exc:
                    if isinstance(exc, sqlite3.OperationalError):
                        message = str(exc).lower()
                        if "locked" in message or "busy" in message:
                            self._increment_counter("sqlite_busy_errors")
                    if connection.in_transaction:
                        with suppress(Exception):
                            connection.rollback()
                    self._increment_counter("transactions_rolled_back")
                    raise
                else:
                    commit_started = time.perf_counter()
                    try:
                        connection.commit()
                    except BaseException as exc:
                        if isinstance(exc, sqlite3.OperationalError):
                            message = str(exc).lower()
                            if "locked" in message or "busy" in message:
                                self._increment_counter("sqlite_busy_errors")
                        if connection.in_transaction:
                            with suppress(Exception):
                                connection.rollback()
                        self._increment_counter("transactions_rolled_back")
                        raise
                    self._record_sample(
                        "commit_latency_ms", (time.perf_counter() - commit_started) * 1_000
                    )
                    self._increment_counter("transactions_committed")
                if failpoint_operation is not None:
                    _hit_transaction_failpoint(failpoint_operation, "after_commit")
        finally:
            self._record_sample(
                "transaction_duration_ms", (time.perf_counter() - transaction_started) * 1_000
            )
            with self._lifecycle_lock:
                self._active_transaction_contexts -= 1
