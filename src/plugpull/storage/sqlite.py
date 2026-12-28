"""Durable SQLite implementation of the PlugPull storage protocol.

SQLite is the single-host backend. The implementation uses WAL, FULL synchronous
commits, BEGIN IMMEDIATE transactions, and compare-and-set predicates. Every
state-changing operation appends its event in the same transaction.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal, Protocol, cast
from uuid import UUID, uuid4, uuid5

from plugpull.core.clock import Clock, SystemClock
from plugpull.core.errors import (
    ApprovalNotFound,
    ArgsConflict,
    BudgetExceeded,
    EffectNotFound,
    InvalidState,
    RunNotFound,
    SchemaVersionError,
)
from plugpull.core.state_machine import EffectState, assert_transition_allowed
from plugpull.core.storage import Storage
from plugpull.core.types import (
    ApprovalRecord,
    ApprovalStatus,
    BudgetRequest,
    Claim,
    ClaimDenial,
    EffectRecord,
    EffectSpec,
    ExecutionOutcome,
    IntegrityReport,
    OutcomeKind,
    PolicyDecision,
    PolicyDecisionKind,
    ReconcileKind,
    ReconcileResolution,
    RecordIntentResult,
    RunRecord,
    RunStatus,
)
from plugpull.failpoints import fp
from plugpull.storage.adaptive import AdaptiveSQLiteDecision, AdaptiveSQLitePolicy
from plugpull.storage.writer_queue import SQLiteWriterQueue

SCHEMA_VERSION = "1"
# This namespace is an immutable part of the effect-id derivation contract.
# Changing it after publishing durable ledgers would change provider idempotency keys.
PLUGPULL_NAMESPACE = UUID("8d987b35-5708-4f9e-9a91-bb7a1b3bfc31")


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


def _hit_transaction_failpoint(operation: str, phase: str) -> None:
    """Dispatch statically catalogued failpoints around storage transactions."""

    match (operation, phase):
        case ("runtime.prepare", "before_txn"):
            fp("runtime.prepare.before_txn")
        case ("runtime.prepare", "mid_txn"):
            fp("runtime.prepare.mid_txn")
        case ("runtime.prepare", "after_commit"):
            fp("runtime.prepare.after_commit")
        case ("run.begin", "before_txn"):
            fp("run.begin.before_txn")
        case ("run.begin", "mid_txn"):
            fp("run.begin.mid_txn")
        case ("run.begin", "after_commit"):
            fp("run.begin.after_commit")
        case ("intent", "before_txn"):
            fp("intent.before_txn")
        case ("intent", "mid_txn"):
            fp("intent.mid_txn")
        case ("intent", "after_commit"):
            fp("intent.after_commit")
        case ("policy", "before_txn"):
            fp("policy.before_persist")
        case ("policy", "mid_txn"):
            fp("policy.mid_persist")
        case ("policy", "after_commit"):
            fp("policy.after_persist")
        case ("claim", "before_txn"):
            fp("claim.before_txn")
        case ("claim", "mid_txn"):
            fp("claim.mid_txn")
        case ("claim", "after_commit"):
            fp("claim.after_commit")
        case ("complete", "before_txn"):
            fp("complete.before_txn")
        case ("complete", "mid_txn"):
            fp("complete.mid_txn")
        case ("complete", "after_commit"):
            fp("complete.after_commit")
        case ("sweeper", "before_txn"):
            fp("sweeper.before_expire")
        case ("sweeper", "mid_txn"):
            fp("sweeper.mid_expire")
        case ("sweeper", "after_commit"):
            fp("sweeper.after_expire")
        case ("reconcile.claim", "before_txn"):
            fp("reconcile.before_claim")
        case ("reconcile.claim", "mid_txn"):
            fp("reconcile.mid_claim")
        case ("reconcile.claim", "after_commit"):
            fp("reconcile.after_claim")
        case ("reconcile.resolve", "before_txn"):
            fp("reconcile.before_resolve")
        case ("reconcile.resolve", "mid_txn"):
            fp("reconcile.mid_resolve")
        case ("reconcile.resolve", "after_commit"):
            fp("reconcile.after_resolve")
        case ("approval.request", "before_txn"):
            fp("approval.before_request")
        case ("approval.request", "mid_txn"):
            fp("approval.mid_request")
        case ("approval.request", "after_commit"):
            fp("approval.requested")
        case _:
            raise ValueError(
                f"Unknown transaction failpoint operation/phase: {operation!r}/{phase!r}"
            )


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


class SQLiteStorage(Storage):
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
        if busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be non-negative")
        if not math.isfinite(settle_window_seconds) or settle_window_seconds < 0:
            raise ValueError("settle_window_seconds must be finite and non-negative")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.database = str(database)
        if self.database == ":memory:":
            raise ValueError("PlugPull's initial SQLite backend requires a file-backed database")
        if connection_mode not in {"ephemeral", "thread_local"}:
            raise ValueError("connection_mode must be 'ephemeral' or 'thread_local'")
        if writer_coordination not in {"sqlite_native", "process_gate", "dedicated_queue"}:
            raise ValueError(
                "writer_coordination must be 'sqlite_native', 'process_gate', or 'dedicated_queue'"
            )
        if writer_queue_capacity < 1:
            raise ValueError("writer_queue_capacity must be at least 1")
        if not math.isfinite(writer_queue_admission_timeout_seconds) or (
            writer_queue_admission_timeout_seconds <= 0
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
        self._connection_registry_lock = threading.Lock()
        self._managed_connections: list[sqlite3.Connection] = []
        self._writer_gate = (
            _process_writer_gate(self.database)
            if writer_coordination == "process_gate"
            else threading.RLock()
        )
        self._diagnostics_lock = threading.Lock()
        self._closed = False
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
            if self._closed:
                raise RuntimeError("SQLiteStorage is closed")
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
        """Stop new work and release all managed SQLite connections."""

        with self._lifecycle_lock:
            if self._closed:
                return
            if self._active_connection_contexts or self._active_transaction_contexts:
                raise RuntimeError(
                    "Cannot close SQLiteStorage while connection or transaction contexts are active"
                )
            self._closed = True
            with self._connection_registry_lock:
                connections = list(self._managed_connections)
                self._managed_connections.clear()

        if self._writer_queue is not None:
            self._writer_queue.close(self.writer_queue_admission_timeout_seconds)
        for connection in connections:
            connection.close()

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

    def events_for_effect(self, effect_id: str) -> list[dict[str, Any]]:
        """Return the append-only event history for one effect.

        This read-only audit surface is intended for diagnostics and the crash
        harness. State changes remain owned by the Storage protocol methods.
        """

        with self.connection() as connection:
            rows = connection.execute(
                "SELECT * FROM pp_events WHERE effect_id = ? ORDER BY event_id",
                (effect_id,),
            ).fetchall()
        events: list[dict[str, Any]] = []
        for row in rows:
            raw_payload = row["payload"]
            payload = json.loads(raw_payload) if raw_payload is not None else None
            events.append(
                {
                    "event_id": int(row["event_id"]),
                    "timestamp_unix": float(row["ts"]),
                    "type": str(row["type"]),
                    "from_state": row["from_state"],
                    "to_state": row["to_state"],
                    "fence": None if row["fence"] is None else int(row["fence"]),
                    "worker_id": row["worker_id"],
                    "payload": payload,
                }
            )
        return events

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
            if self._closed:
                raise RuntimeError("SQLiteStorage is closed")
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
                        connection.rollback()
                    self._increment_counter("transactions_rolled_back")
                    raise
                else:
                    commit_started = time.perf_counter()
                    try:
                        connection.commit()
                    except sqlite3.OperationalError as exc:
                        message = str(exc).lower()
                        if "locked" in message or "busy" in message:
                            self._increment_counter("sqlite_busy_errors")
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

    def begin_run(self, run_id: str, input_fingerprint: str | None = None) -> RunRecord:
        self._require_text(run_id, "run_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="run.begin") as connection:
            cursor = connection.execute(
                """INSERT INTO pp_runs (
                       run_id, status, input_fingerprint, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(run_id) DO NOTHING""",
                (run_id, RunStatus.ACTIVE.value, input_fingerprint, now, now),
            )
            created = cursor.rowcount == 1
            row = connection.execute("SELECT * FROM pp_runs WHERE run_id = ?", (run_id,)).fetchone()
            assert row is not None
            if created:
                self._event(
                    connection,
                    run_id=run_id,
                    event_type="RUN_BEGAN",
                    payload={"input_fingerprint": input_fingerprint},
                )
            return self._run_record(row)

    def record_intent(
        self,
        effect: EffectSpec,
        budget_requests: Sequence[BudgetRequest] = (),
    ) -> RecordIntentResult:
        self._validate_effect_spec(effect)
        self._validate_budget_requests(budget_requests)
        now = self.clock.now()
        with self.transaction(failpoint_operation="intent") as connection:
            result, conflict = self._record_intent_in_transaction(
                connection,
                effect,
                now=now,
                budget_requests=budget_requests,
            )

        # Commit the ARGS_CONFLICT event before reporting the domain error.
        if conflict is not None:
            raise conflict
        assert result is not None
        return result

    def _record_intent_in_transaction(
        self,
        connection: sqlite3.Connection,
        effect: EffectSpec,
        *,
        now: float,
        budget_requests: Sequence[BudgetRequest] = (),
        verify_run: bool = True,
    ) -> tuple[RecordIntentResult | None, ArgsConflict | None]:
        """Apply intent admission inside a caller-owned transaction."""

        if verify_run:
            run = connection.execute(
                "SELECT run_id FROM pp_runs WHERE run_id = ?", (effect.run_id,)
            ).fetchone()
            if run is None:
                raise RunNotFound(f"Run {effect.run_id!r} has not been admitted")

        existing = connection.execute(
            "SELECT * FROM pp_effects WHERE effect_key = ?", (effect.effect_key,)
        ).fetchone()
        if existing is not None:
            if existing["args_fingerprint"] != effect.args_fingerprint:
                conflict = ArgsConflict(effect.effect_key, existing["effect_id"])
                self._event(
                    connection,
                    run_id=effect.run_id,
                    effect_id=existing["effect_id"],
                    event_type="ARGS_CONFLICT",
                    payload={
                        "incoming_args_fingerprint": effect.args_fingerprint,
                        "existing_args_fingerprint": existing["args_fingerprint"],
                    },
                )
                return None, conflict
            return RecordIntentResult(self._effect_record(existing), False), None

        effect_id = str(uuid5(PLUGPULL_NAMESPACE, effect.effect_key))
        redacted = self._json_dumps(effect.args_redacted)
        connection.execute(
            """INSERT INTO pp_effects (
                   effect_id, effect_key, run_id, scope_path, tool, tool_version,
                   contract_class, key_material_hash, args_fingerprint,
                   args_redacted, state, version, fence, attempt_count,
                   parent_effect_id, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, ?)""",
            (
                effect_id,
                effect.effect_key,
                effect.run_id,
                effect.scope_path,
                effect.tool,
                effect.tool_version,
                effect.contract_class.value,
                effect.key_material_hash,
                effect.args_fingerprint,
                redacted,
                EffectState.INTENDED.value,
                effect.parent_effect_id,
                now,
                now,
            ),
        )
        for request in budget_requests:
            self._reserve_budget(connection, effect_id, request)
        self._event(
            connection,
            run_id=effect.run_id,
            effect_id=effect_id,
            event_type="INTENT_RECORDED",
            from_state=None,
            to_state=EffectState.INTENDED,
            payload={
                "effect_key": effect.effect_key,
                "tool": effect.tool,
                "contract_class": effect.contract_class.value,
            },
        )
        if budget_requests:
            self._event(
                connection,
                run_id=effect.run_id,
                effect_id=effect_id,
                event_type="BUDGET_RESERVED",
                payload={
                    "holds": [
                        {
                            "budget_key": item.budget_key,
                            "amount": item.amount,
                            "window_start": item.window_start,
                        }
                        for item in budget_requests
                    ]
                },
            )
        row = connection.execute(
            "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
        ).fetchone()
        assert row is not None
        return RecordIntentResult(self._effect_record(row), True), None

    def record_policy_decision(
        self,
        effect_id: str,
        decision: PolicyDecision,
    ) -> PolicyDecision:
        self._require_text(decision.version, "policy version")
        now = self.clock.now()
        with self.transaction(failpoint_operation="policy") as connection:
            return self._record_policy_decision_in_transaction(
                connection,
                effect_id,
                decision,
                now=now,
            )

    def _record_policy_decision_in_transaction(
        self,
        connection: sqlite3.Connection,
        effect_id: str,
        decision: PolicyDecision,
        *,
        now: float,
    ) -> PolicyDecision:
        """Apply first-wins policy persistence inside a caller-owned transaction."""

        row = self._effect_row(connection, effect_id)
        if row["policy_decision"] is not None:
            return PolicyDecision(
                PolicyDecisionKind(row["policy_decision"]),
                row["policy_version"],
                row["policy_reason"],
            )
        if EffectState(row["state"]) is not EffectState.INTENDED:
            raise InvalidState("A policy decision can only be recorded for INTENDED effects")

        target: EffectState | None = None
        if decision.decision is PolicyDecisionKind.DENY:
            target = EffectState.DENIED
        elif decision.decision is PolicyDecisionKind.REQUIRE_APPROVAL:
            target = EffectState.AWAITING_APPROVAL

        connection.execute(
            """UPDATE pp_effects
               SET policy_version = ?, policy_decision = ?, policy_reason = ?,
                   updated_at = ?, version = version + 1
               WHERE effect_id = ? AND policy_decision IS NULL""",
            (decision.version, decision.decision.value, decision.reason, now, effect_id),
        )
        if target is None:
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="POLICY_ALLOWED",
                payload={"version": decision.version, "reason": decision.reason},
            )
        else:
            updated_row = self._effect_row(connection, effect_id)
            self._transition(
                connection,
                updated_row,
                target,
                event_type=f"POLICY_{decision.decision.value}",
                payload={"version": decision.version, "reason": decision.reason},
                now=now,
            )
            if target is EffectState.DENIED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
        return decision

    def prepare_effect(
        self,
        effect: EffectSpec,
        decision: PolicyDecision,
        *,
        input_fingerprint: str | None = None,
    ) -> EffectRecord:
        """Atomically admit a run, record intent, and persist its policy decision.

        This hot-path operation preserves the event order of the three legacy
        operations but commits them in one FULL-synchronous SQLite transaction.
        A crash before commit leaves none of the preparation records visible; a
        crash after commit leaves the complete prepared effect visible.
        """

        self._validate_effect_spec(effect)
        self._require_text(decision.version, "policy version")
        now = self.clock.now()
        conflict: ArgsConflict | None = None
        prepared: EffectRecord | None = None

        with self.transaction(failpoint_operation="runtime.prepare") as connection:
            created_run = (
                connection.execute(
                    """INSERT INTO pp_runs (
                       run_id, status, input_fingerprint, created_at, updated_at
                   ) VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(run_id) DO NOTHING""",
                    (effect.run_id, RunStatus.ACTIVE.value, input_fingerprint, now, now),
                ).rowcount
                == 1
            )
            if created_run:
                self._event(
                    connection,
                    run_id=effect.run_id,
                    event_type="RUN_BEGAN",
                    payload={"input_fingerprint": input_fingerprint},
                )

            intent, conflict = self._record_intent_in_transaction(
                connection,
                effect,
                now=now,
                verify_run=False,
            )
            if conflict is None:
                assert intent is not None
                self._record_policy_decision_in_transaction(
                    connection,
                    intent.effect.effect_id,
                    decision,
                    now=now,
                )
                row = self._effect_row(connection, intent.effect.effect_id)
                prepared = self._effect_record(row)

        # As with the legacy API, persist the conflict event before raising.
        if conflict is not None:
            raise conflict
        assert prepared is not None
        return prepared

    def request_approval(
        self,
        effect_id: str,
        *,
        expires_at: float | None,
    ) -> ApprovalRecord:
        now = self.clock.now()
        if expires_at is not None and (not math.isfinite(expires_at) or expires_at <= now):
            raise ValueError("expires_at must be finite and in the future")
        with self.transaction(failpoint_operation="approval.request") as connection:
            effect = self._effect_row(connection, effect_id)
            existing = connection.execute(
                "SELECT * FROM pp_approvals WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if existing is not None:
                return self._approval_record(existing)
            if (
                EffectState(effect["state"]) is not EffectState.AWAITING_APPROVAL
                or effect["policy_decision"] != PolicyDecisionKind.REQUIRE_APPROVAL.value
                or effect["policy_version"] is None
            ):
                raise InvalidState("Approval requires a persisted REQUIRE_APPROVAL decision")

            approval_id = str(uuid5(PLUGPULL_NAMESPACE, f"approval:{effect_id}"))
            connection.execute(
                """INSERT INTO pp_approvals (
                       approval_id, effect_id, args_fingerprint, policy_version,
                       status, requested_at, expires_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    approval_id,
                    effect_id,
                    effect["args_fingerprint"],
                    effect["policy_version"],
                    ApprovalStatus.PENDING.value,
                    now,
                    expires_at,
                ),
            )
            self._event(
                connection,
                run_id=effect["run_id"],
                effect_id=effect_id,
                event_type="APPROVAL_REQUESTED",
                payload={"approval_id": approval_id, "expires_at": expires_at},
            )
            created = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            assert created is not None
            return self._approval_record(created)

    def decide_approval(
        self,
        approval_id: str,
        *,
        granted: bool,
        who: str,
        reason: str | None = None,
    ) -> ApprovalRecord:
        self._require_text(who, "who")
        now = self.clock.now()
        with self.transaction() as connection:
            approval = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            if approval is None:
                raise ApprovalNotFound(f"Approval {approval_id!r} does not exist")
            if approval["status"] != ApprovalStatus.PENDING.value:
                return self._approval_record(approval)

            effect = self._effect_row(connection, approval["effect_id"])
            valid = (
                effect["args_fingerprint"] == approval["args_fingerprint"]
                and effect["policy_version"] == approval["policy_version"]
                and EffectState(effect["state"]) is EffectState.AWAITING_APPROVAL
            )
            expired = approval["expires_at"] is not None and now >= approval["expires_at"]
            was_granted = granted and valid and not expired
            status = (
                ApprovalStatus.GRANTED
                if was_granted
                else (ApprovalStatus.EXPIRED if expired else ApprovalStatus.DENIED)
            )
            final_reason = reason
            if not valid:
                final_reason = "approval binding no longer matches effect arguments or policy"
            elif expired:
                final_reason = "approval expired before decision"

            connection.execute(
                """UPDATE pp_approvals
                   SET status = ?, decided_by = ?, decided_at = ?, reason = ?
                   WHERE approval_id = ? AND status = 'PENDING'""",
                (status.value, who, now, final_reason, approval_id),
            )
            target = EffectState.INTENDED if was_granted else EffectState.DENIED
            self._transition(
                connection,
                effect,
                target,
                event_type="APPROVAL_GRANTED" if was_granted else "APPROVAL_DENIED",
                payload={"approval_id": approval_id, "who": who, "reason": final_reason},
                now=now,
            )
            if not was_granted:
                self._finalize_budget_rows(connection, effect["effect_id"], "RELEASED")
            updated = connection.execute(
                "SELECT * FROM pp_approvals WHERE approval_id = ?", (approval_id,)
            ).fetchone()
            assert updated is not None
            return self._approval_record(updated)

    def claim_execution(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        self._validate_ttl(ttl)
        self._require_text(worker_id, "worker_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="claim") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.INTENDED:
                return ClaimDenial(f"effect_not_intended:{row['state']}")
            if row["policy_decision"] == PolicyDecisionKind.ALLOW.value:
                policy_allows = True
            elif row["policy_decision"] == PolicyDecisionKind.REQUIRE_APPROVAL.value:
                approval = connection.execute(
                    """SELECT 1 FROM pp_approvals
                       WHERE effect_id = ? AND status = 'GRANTED'
                         AND args_fingerprint = ? AND policy_version = ?""",
                    (effect_id, row["args_fingerprint"], row["policy_version"]),
                ).fetchone()
                policy_allows = approval is not None
            else:
                policy_allows = False
            if not policy_allows:
                return ClaimDenial("policy_not_allowed_or_approval_missing")
            if row["not_before"] is not None and row["not_before"] > now:
                return ClaimDenial("retry_not_due")

            assert_transition_allowed(EffectState.INTENDED, EffectState.EXECUTING)
            fence = int(row["fence"]) + 1
            attempt_no = int(row["attempt_count"]) + 1
            expires = now + ttl
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, fence = ?, attempt_count = ?, lease_owner = ?,
                       lease_expires_at = ?, not_before = NULL, settle_until = NULL,
                       updated_at = ?,
                       version = version + 1
                   WHERE effect_id = ? AND state = 'INTENDED' AND fence = ?""",
                (
                    EffectState.EXECUTING.value,
                    fence,
                    attempt_no,
                    worker_id,
                    expires,
                    now,
                    effect_id,
                    row["fence"],
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("claim_race_lost")
            connection.execute(
                """INSERT INTO pp_attempts (
                       attempt_id, effect_id, attempt_no, fence, worker_id, started_at
                   ) VALUES (?, ?, ?, ?, ?, ?)""",
                (self._new_id(), effect_id, attempt_no, fence, worker_id, now),
            )
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="EXECUTION_CLAIMED",
                from_state=EffectState.INTENDED,
                to_state=EffectState.EXECUTING,
                fence=fence,
                worker_id=worker_id,
                payload={"attempt_no": attempt_no, "lease_expires_at": expires},
            )
            return Claim(fence=fence, attempt_no=attempt_no)

    def renew_lease(self, effect_id: str, fence: int, *, ttl: float) -> bool:
        self._validate_ttl(ttl)
        now = self.clock.now()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return False
            current_expiry = row["lease_expires_at"]
            if (
                EffectState(row["state"]) is not EffectState.EXECUTING
                or int(row["fence"]) != fence
                or current_expiry is None
                or current_expiry <= now
            ):
                return False
            expires = max(float(current_expiry), now + ttl)
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET lease_expires_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'EXECUTING' AND fence = ?
                     AND lease_expires_at > ?""",
                (expires, now, effect_id, fence, now),
            )
            if cursor.rowcount == 1:
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=effect_id,
                    event_type="LEASE_RENEWED",
                    fence=fence,
                    worker_id=row["lease_owner"],
                    payload={"lease_expires_at": expires},
                )
                return True
            return False

    def complete(
        self,
        effect_id: str,
        fence: int,
        outcome: ExecutionOutcome,
    ) -> EffectRecord | ClaimDenial:
        now = self.clock.now()
        with self.transaction(failpoint_operation="complete") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.EXECUTING or int(row["fence"]) != fence:
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=effect_id,
                    event_type="STALE_COMPLETION_REJECTED",
                    fence=fence,
                    payload={"current_fence": row["fence"], "current_state": row["state"]},
                )
                return ClaimDenial("stale_fence_or_state")

            current_state = EffectState(row["state"])
            if outcome.kind is OutcomeKind.COMMITTED:
                target = EffectState.COMMITTED
            elif outcome.kind is OutcomeKind.FAILED:
                target = EffectState.FAILED
            elif outcome.kind is OutcomeKind.RETRY:
                target = (
                    EffectState.FAILED
                    if int(row["attempt_count"]) >= self.max_attempts
                    else EffectState.INTENDED
                )
            else:
                target = EffectState.UNKNOWN

            assert_transition_allowed(current_state, target)
            result_json = self._json_dumps(outcome.result)
            result_fingerprint = None
            if result_json is not None:
                result_fingerprint = hashlib.sha256(result_json.encode("utf-8")).hexdigest()
            settle_until = (
                now + self.settle_window_seconds if target is EffectState.UNKNOWN else None
            )
            not_before = outcome.not_before if target is EffectState.INTENDED else None
            if not_before is not None and (not math.isfinite(not_before) or not_before < now):
                raise ValueError("retry not_before must be finite and not in the past")
            terminal_at = now if target in {EffectState.COMMITTED, EffectState.FAILED} else None

            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = ?, result_fingerprint = ?, provider_ref = ?,
                       error_class = ?, error_detail = ?, not_before = ?, settle_until = ?,
                       lease_owner = NULL, lease_expires_at = NULL,
                       reconcile_owner = NULL, reconcile_lease_expires_at = NULL,
                       terminal_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'EXECUTING' AND fence = ?""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    outcome.provider_ref,
                    outcome.error_class,
                    outcome.error_detail,
                    not_before,
                    settle_until,
                    terminal_at,
                    now,
                    effect_id,
                    fence,
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("completion_race_lost")
            attempt_outcome = (
                "RETRY_EXHAUSTED"
                if outcome.kind is OutcomeKind.RETRY and target is EffectState.FAILED
                else outcome.kind.value
            )
            connection.execute(
                """UPDATE pp_attempts
                   SET ended_at = ?, outcome = ?, error_detail = ?
                   WHERE effect_id = ? AND fence = ? AND ended_at IS NULL""",
                (now, attempt_outcome, outcome.error_detail, effect_id, fence),
            )
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type=f"EXECUTION_{attempt_outcome}",
                from_state=current_state,
                to_state=target,
                fence=fence,
                worker_id=row["lease_owner"],
                payload={
                    "provider_ref": outcome.provider_ref,
                    "error_class": outcome.error_class,
                    "error_detail": outcome.error_detail,
                    "not_before": not_before,
                    "settle_until": settle_until,
                },
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            elif target is EffectState.FAILED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
            updated = self._effect_row(connection, effect_id)
            return self._effect_record(updated)

    def expire_leases(self, *, limit: int) -> int:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        now = self.clock.now()
        expired_count = 0
        with self.transaction(failpoint_operation="sweeper") as connection:
            rows = connection.execute(
                """SELECT * FROM pp_effects
                   WHERE state = 'EXECUTING' AND lease_expires_at <= ?
                   ORDER BY lease_expires_at, effect_id LIMIT ?""",
                (now, limit),
            ).fetchall()
            for row in rows:
                assert_transition_allowed(EffectState.EXECUTING, EffectState.UNKNOWN)
                old_fence = int(row["fence"])
                new_fence = old_fence + 1
                settle_until = now + self.settle_window_seconds
                cursor = connection.execute(
                    """UPDATE pp_effects
                       SET state = 'UNKNOWN', fence = ?, settle_until = ?,
                           lease_owner = NULL, lease_expires_at = NULL,
                           updated_at = ?, version = version + 1
                       WHERE effect_id = ? AND state = 'EXECUTING'
                         AND fence = ? AND lease_expires_at <= ?""",
                    (new_fence, settle_until, now, row["effect_id"], old_fence, now),
                )
                if cursor.rowcount != 1:
                    continue
                connection.execute(
                    """UPDATE pp_attempts
                       SET ended_at = ?, outcome = 'LEASE_EXPIRED'
                       WHERE effect_id = ? AND fence = ? AND ended_at IS NULL""",
                    (now, row["effect_id"], old_fence),
                )
                self._event(
                    connection,
                    run_id=row["run_id"],
                    effect_id=row["effect_id"],
                    event_type="LEASE_EXPIRED",
                    from_state=EffectState.EXECUTING,
                    to_state=EffectState.UNKNOWN,
                    fence=new_fence,
                    worker_id=row["lease_owner"],
                    payload={"previous_fence": old_fence, "settle_until": settle_until},
                )
                expired_count += 1
        return expired_count

    def claim_reconcile(
        self,
        effect_id: str,
        worker_id: str,
        *,
        ttl: float,
    ) -> Claim | ClaimDenial:
        self._validate_ttl(ttl)
        self._require_text(worker_id, "worker_id")
        now = self.clock.now()
        with self.transaction(failpoint_operation="reconcile.claim") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if EffectState(row["state"]) is not EffectState.UNKNOWN:
                return ClaimDenial(f"effect_not_unknown:{row['state']}")
            lease_expiry = row["reconcile_lease_expires_at"]
            if lease_expiry is not None and lease_expiry > now:
                return ClaimDenial("reconcile_already_claimed")

            fence = int(row["fence"]) + 1
            expires = now + ttl
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET fence = ?, reconcile_owner = ?, reconcile_lease_expires_at = ?,
                       reconcile_attempts = reconcile_attempts + 1,
                       updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'UNKNOWN' AND fence = ?
                     AND (reconcile_lease_expires_at IS NULL
                          OR reconcile_lease_expires_at <= ?)""",
                (fence, worker_id, expires, now, effect_id, row["fence"], now),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("reconcile_claim_race_lost")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="RECONCILE_CLAIMED",
                fence=fence,
                worker_id=worker_id,
                payload={"lease_expires_at": expires},
            )
            return Claim(fence=fence, attempt_no=int(row["reconcile_attempts"]) + 1)

    def resolve_unknown(
        self,
        effect_id: str,
        reconcile_fence: int,
        resolution: ReconcileResolution,
    ) -> EffectRecord | ClaimDenial:
        now = self.clock.now()
        with self.transaction(failpoint_operation="reconcile.resolve") as connection:
            row = connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone()
            if row is None:
                return ClaimDenial("effect_not_found")
            if (
                EffectState(row["state"]) is not EffectState.UNKNOWN
                or int(row["fence"]) != reconcile_fence
                or row["reconcile_lease_expires_at"] is None
                or row["reconcile_lease_expires_at"] <= now
            ):
                return ClaimDenial("stale_reconcile_fence_or_lease")

            if resolution.kind is ReconcileKind.FAILED:
                raise InvalidState("FAILED is reserved for explicit operator resolution")
            if resolution.kind is ReconcileKind.COMMITTED:
                target = EffectState.COMMITTED
            elif resolution.kind is ReconcileKind.NOT_EXECUTED:
                if row["contract_class"] == "BLIND":
                    raise InvalidState("BLIND effects cannot be automatically retried")
                if row["settle_until"] is None or now < row["settle_until"]:
                    raise InvalidState(
                        "NOT_EXECUTED cannot be trusted before the settle window expires"
                    )
                target = EffectState.INTENDED
            elif (
                resolution.kind is ReconcileKind.NEEDS_HUMAN
                or int(row["reconcile_attempts"]) >= self.max_attempts
            ):
                target = EffectState.NEEDS_HUMAN
            else:
                target = EffectState.UNKNOWN

            if target is not EffectState.UNKNOWN:
                assert_transition_allowed(EffectState.UNKNOWN, target)
            result_json = self._json_dumps(resolution.result)
            result_fingerprint = (
                hashlib.sha256(result_json.encode("utf-8")).hexdigest()
                if result_json is not None
                else None
            )
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = COALESCE(?, result),
                       result_fingerprint = COALESCE(?, result_fingerprint),
                       provider_ref = COALESCE(?, provider_ref),
                       error_detail = ?, not_before = NULL,
                       settle_until = CASE WHEN ? = 'UNKNOWN' THEN settle_until ELSE NULL END,
                       reconcile_owner = NULL, reconcile_lease_expires_at = NULL,
                       terminal_at = ?, updated_at = ?, version = version + 1
                   WHERE effect_id = ? AND state = 'UNKNOWN' AND fence = ?""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    resolution.provider_ref,
                    resolution.reason,
                    target.value,
                    now if target in {EffectState.COMMITTED, EffectState.FAILED} else None,
                    now,
                    effect_id,
                    reconcile_fence,
                ),
            )
            if cursor.rowcount != 1:
                return ClaimDenial("reconcile_resolution_race_lost")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type=f"RECONCILE_{resolution.kind.value}",
                from_state=(EffectState.UNKNOWN if target is not EffectState.UNKNOWN else None),
                to_state=(target if target is not EffectState.UNKNOWN else None),
                fence=reconcile_fence,
                worker_id=row["reconcile_owner"],
                payload={"reason": resolution.reason, "provider_ref": resolution.provider_ref},
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            updated = self._effect_row(connection, effect_id)
            return self._effect_record(updated)

    def operator_resolve(
        self,
        effect_id: str,
        *,
        resolution: ReconcileResolution,
        who: str,
        reason: str,
    ) -> EffectRecord:
        self._require_text(who, "who")
        self._require_text(reason, "reason")
        now = self.clock.now()
        targets = {
            ReconcileKind.COMMITTED: EffectState.COMMITTED,
            ReconcileKind.NOT_EXECUTED: EffectState.INTENDED,
            ReconcileKind.FAILED: EffectState.FAILED,
        }
        if resolution.kind not in targets:
            raise ValueError("Operator resolution must choose COMMITTED, NOT_EXECUTED, or FAILED")
        target = targets[resolution.kind]
        with self.transaction() as connection:
            row = self._effect_row(connection, effect_id)
            if EffectState(row["state"]) is not EffectState.NEEDS_HUMAN:
                raise InvalidState("Only NEEDS_HUMAN effects can be operator-resolved")
            if resolution.kind is ReconcileKind.STILL_UNKNOWN:
                raise ValueError("STILL_UNKNOWN is not an operator terminal resolution")
            if resolution.kind is ReconcileKind.NEEDS_HUMAN:
                raise ValueError("A NEEDS_HUMAN resolution does not resolve the effect")
            assert_transition_allowed(EffectState.NEEDS_HUMAN, target)
            result_json = self._json_dumps(resolution.result)
            result_fingerprint = (
                hashlib.sha256(result_json.encode("utf-8")).hexdigest()
                if result_json is not None
                else None
            )
            cursor = connection.execute(
                """UPDATE pp_effects
                   SET state = ?, result = COALESCE(?, result),
                       result_fingerprint = COALESCE(?, result_fingerprint),
                       provider_ref = COALESCE(?, provider_ref), error_detail = ?,
                       not_before = NULL, settle_until = NULL,
                       terminal_at = ?, updated_at = ?,
                       version = version + 1
                   WHERE effect_id = ? AND state = 'NEEDS_HUMAN'""",
                (
                    target.value,
                    result_json,
                    result_fingerprint,
                    resolution.provider_ref,
                    reason,
                    now if target in {EffectState.COMMITTED, EffectState.FAILED} else None,
                    now,
                    effect_id,
                ),
            )
            if cursor.rowcount != 1:
                raise InvalidState("Effect changed while applying operator resolution")
            self._event(
                connection,
                run_id=row["run_id"],
                effect_id=effect_id,
                event_type="OPERATOR_RESOLVED",
                from_state=EffectState.NEEDS_HUMAN,
                to_state=target,
                worker_id=who,
                payload={"reason": reason, "resolution": resolution.kind.value},
            )
            if target is EffectState.COMMITTED:
                self._finalize_budget_rows(connection, effect_id, "CONSUMED")
            elif target is EffectState.FAILED:
                self._finalize_budget_rows(connection, effect_id, "RELEASED")
            return self._effect_record(self._effect_row(connection, effect_id))

    def due_work(self, *, limit: int) -> Sequence[EffectRecord]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        now = self.clock.now()
        with self.connection() as connection:
            rows = connection.execute(
                """SELECT * FROM pp_effects
                   WHERE (state = 'INTENDED' AND (not_before IS NULL OR not_before <= ?))
                      OR (state = 'EXECUTING' AND lease_expires_at <= ?)
                      OR (state = 'UNKNOWN'
                          AND (reconcile_lease_expires_at IS NULL
                               OR reconcile_lease_expires_at <= ?))
                   ORDER BY updated_at, effect_id LIMIT ?""",
                (now, now, now, limit),
            ).fetchall()
            return tuple(self._effect_record(row) for row in rows)

    def finalize_budget(self, effect_id: str, outcome: OutcomeKind) -> None:
        """Finalize budget holds idempotently after a terminal provider outcome."""

        if outcome is OutcomeKind.COMMITTED:
            target_status = "CONSUMED"
        elif outcome is OutcomeKind.FAILED:
            target_status = "RELEASED"
        else:
            return
        with self.transaction() as connection:
            effect = self._effect_row(connection, effect_id)
            expected_state = (
                EffectState.COMMITTED if outcome is OutcomeKind.COMMITTED else EffectState.FAILED
            )
            if EffectState(effect["state"]) is not expected_state:
                raise InvalidState(
                    f"Budget outcome {outcome.value} does not match effect state {effect['state']}"
                )
            self._finalize_budget_rows(connection, effect_id, target_status)

    def verify_integrity(self) -> IntegrityReport:
        violations: list[str] = []
        with self.connection() as connection:
            foreign_key_errors = connection.execute("PRAGMA foreign_key_check").fetchall()
            for error in foreign_key_errors:
                violations.append(f"foreign_key:{tuple(error)}")

            orphan_holds = connection.execute(
                """SELECT h.effect_id, h.budget_key FROM pp_budget_holds h
                   LEFT JOIN pp_effects e ON e.effect_id = h.effect_id
                   LEFT JOIN pp_budgets b
                     ON b.budget_key = h.budget_key AND b.window_start = h.window_start
                   WHERE e.effect_id IS NULL OR b.budget_key IS NULL"""
            ).fetchall()
            violations.extend(
                f"orphan_budget_hold:{row['effect_id']}:{row['budget_key']}" for row in orphan_holds
            )

            invalid_budgets = connection.execute(
                """SELECT budget_key, window_start, held, consumed, limit_amount
                   FROM pp_budgets
                   WHERE held < -1e-9 OR consumed < -1e-9
                      OR held + consumed > limit_amount + 1e-9"""
            ).fetchall()
            violations.extend(
                f"invalid_budget_totals:{row['budget_key']}:{row['window_start']}"
                for row in invalid_budgets
            )

            orphan_events = connection.execute(
                """SELECT e.event_id FROM pp_events e
                   LEFT JOIN pp_runs r ON r.run_id = e.run_id
                   LEFT JOIN pp_effects f ON f.effect_id = e.effect_id
                   WHERE r.run_id IS NULL OR (e.effect_id IS NOT NULL AND f.effect_id IS NULL)"""
            ).fetchall()
            violations.extend(f"orphan_event:{row['event_id']}" for row in orphan_events)

            effects = connection.execute("SELECT * FROM pp_effects ORDER BY effect_id").fetchall()
            for effect in effects:
                expected_effect_id = str(uuid5(PLUGPULL_NAMESPACE, effect["effect_key"]))
                if effect["effect_id"] != expected_effect_id:
                    violations.append(f"effect_id_key_mismatch:{effect['effect_id']}")
                events = connection.execute(
                    """SELECT * FROM pp_events WHERE effect_id = ?
                       AND to_state IS NOT NULL
                       ORDER BY event_id""",
                    (effect["effect_id"],),
                ).fetchall()
                previous: EffectState | None = None
                for event in events:
                    try:
                        source = (
                            EffectState(event["from_state"])
                            if event["from_state"] is not None
                            else None
                        )
                        target = EffectState(event["to_state"])
                    except ValueError:
                        violations.append(
                            f"invalid_event_state:{effect['effect_id']}:{event['event_id']}"
                        )
                        continue
                    if source is not previous:
                        violations.append(
                            f"event_path_discontinuity:{effect['effect_id']}:{event['event_id']}"
                        )
                    try:
                        assert_transition_allowed(source, target)
                    except ValueError:
                        violations.append(
                            f"illegal_transition:{effect['effect_id']}:{source}->{target}"
                        )
                    previous = target
                try:
                    current = EffectState(effect["state"])
                except ValueError:
                    violations.append(
                        f"invalid_effect_state:{effect['effect_id']}:{effect['state']}"
                    )
                    continue
                if previous is None:
                    violations.append(f"missing_state_events:{effect['effect_id']}")
                elif previous is not current:
                    violations.append(
                        f"state_event_mismatch:{effect['effect_id']}:{previous}->{current}"
                    )

            invalid_hold_states = connection.execute(
                """SELECT effect_id, budget_key, status FROM pp_budget_holds
                   WHERE status NOT IN ('HELD', 'CONSUMED', 'RELEASED')"""
            ).fetchall()
            violations.extend(
                f"invalid_budget_hold_status:{row['effect_id']}:{row['budget_key']}:{row['status']}"
                for row in invalid_hold_states
            )

            budget_rows = connection.execute(
                """SELECT b.budget_key, b.window_start, b.held, b.consumed,
                          COALESCE(SUM(CASE WHEN h.status = 'HELD' THEN h.amount ELSE 0 END), 0)
                              AS expected_held,
                          COALESCE(SUM(CASE WHEN h.status = 'CONSUMED' THEN h.amount ELSE 0 END), 0)
                              AS expected_consumed
                   FROM pp_budgets b
                   LEFT JOIN pp_budget_holds h
                     ON h.budget_key = b.budget_key AND h.window_start = b.window_start
                   GROUP BY b.budget_key, b.window_start"""
            ).fetchall()
            for row in budget_rows:
                if not math.isclose(row["held"], row["expected_held"], abs_tol=1e-9):
                    violations.append(
                        f"budget_held_mismatch:{row['budget_key']}:{row['window_start']}"
                    )
                if not math.isclose(row["consumed"], row["expected_consumed"], abs_tol=1e-9):
                    violations.append(
                        f"budget_consumed_mismatch:{row['budget_key']}:{row['window_start']}"
                    )

            bad_attempt_counts = connection.execute(
                """SELECT f.effect_id, f.attempt_count, COUNT(a.attempt_id) AS attempts
                   FROM pp_effects f LEFT JOIN pp_attempts a ON a.effect_id = f.effect_id
                   GROUP BY f.effect_id HAVING f.attempt_count != attempts"""
            ).fetchall()
            violations.extend(
                (
                    f"attempt_count_mismatch:{row['effect_id']}:"
                    f"{row['attempt_count']}:{row['attempts']}"
                )
                for row in bad_attempt_counts
            )

            bad_attempt_sequences = connection.execute(
                """SELECT effect_id, COUNT(*) AS attempts,
                          MIN(attempt_no) AS min_attempt, MAX(attempt_no) AS max_attempt
                   FROM pp_attempts GROUP BY effect_id
                   HAVING min_attempt != 1 OR max_attempt != attempts"""
            ).fetchall()
            violations.extend(
                f"attempt_sequence_gap:{row['effect_id']}:{row['attempts']}"
                for row in bad_attempt_sequences
            )

            stale_open_attempts = connection.execute(
                """SELECT a.effect_id, a.fence, e.state, e.fence AS current_fence
                   FROM pp_attempts a JOIN pp_effects e ON e.effect_id = a.effect_id
                   WHERE a.ended_at IS NULL
                     AND (e.state != 'EXECUTING' OR e.fence != a.fence)"""
            ).fetchall()
            violations.extend(
                f"stale_open_attempt:{row['effect_id']}:{row['fence']}"
                for row in stale_open_attempts
            )

            non_monotonic_fences = connection.execute(
                """SELECT newer.effect_id, newer.attempt_no
                   FROM pp_attempts newer
                   JOIN pp_attempts older
                     ON older.effect_id = newer.effect_id
                    AND older.attempt_no < newer.attempt_no
                   WHERE newer.fence <= older.fence"""
            ).fetchall()
            violations.extend(
                f"non_monotonic_attempt_fence:{row['effect_id']}:{row['attempt_no']}"
                for row in non_monotonic_fences
            )

        return IntegrityReport(ok=not violations, violations=tuple(violations))

    @staticmethod
    def _run_record(row: sqlite3.Row) -> RunRecord:
        return RunRecord(
            run_id=row["run_id"],
            status=RunStatus(row["status"]),
            input_fingerprint=row["input_fingerprint"],
        )

    @staticmethod
    def _effect_record(row: sqlite3.Row) -> EffectRecord:
        return EffectRecord(
            effect_id=row["effect_id"],
            effect_key=row["effect_key"],
            run_id=row["run_id"],
            state=EffectState(row["state"]),
            version=int(row["version"]),
            fence=int(row["fence"]),
            attempt_count=int(row["attempt_count"]),
        )

    @staticmethod
    def _approval_record(row: sqlite3.Row) -> ApprovalRecord:
        return ApprovalRecord(
            approval_id=row["approval_id"],
            effect_id=row["effect_id"],
            args_fingerprint=row["args_fingerprint"],
            policy_version=row["policy_version"],
            status=ApprovalStatus(row["status"]),
            expires_at=row["expires_at"],
        )

    @staticmethod
    def _effect_row(connection: sqlite3.Connection, effect_id: str) -> sqlite3.Row:
        row = cast(
            sqlite3.Row | None,
            connection.execute(
                "SELECT * FROM pp_effects WHERE effect_id = ?", (effect_id,)
            ).fetchone(),
        )
        if row is None:
            raise EffectNotFound(f"Effect {effect_id!r} does not exist")
        return row

    def _event(
        self,
        connection: sqlite3.Connection,
        *,
        run_id: str,
        event_type: str,
        effect_id: str | None = None,
        from_state: EffectState | None = None,
        to_state: EffectState | None = None,
        fence: int | None = None,
        worker_id: str | None = None,
        payload: Any = None,
    ) -> None:
        connection.execute(
            """INSERT INTO pp_events (
                   ts, run_id, effect_id, type, from_state, to_state,
                   fence, worker_id, payload
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                self.clock.now(),
                run_id,
                effect_id,
                event_type,
                from_state.value if from_state is not None else None,
                to_state.value if to_state is not None else None,
                fence,
                worker_id,
                self._json_dumps(payload),
            ),
        )

    def _transition(
        self,
        connection: sqlite3.Connection,
        row: sqlite3.Row,
        target: EffectState,
        *,
        event_type: str,
        payload: Any,
        now: float,
    ) -> None:
        source = EffectState(row["state"])
        assert_transition_allowed(source, target)
        cursor = connection.execute(
            """UPDATE pp_effects
               SET state = ?, updated_at = ?, version = version + 1,
                   terminal_at = CASE
                       WHEN ? IN ('COMMITTED', 'FAILED', 'DENIED', 'COMPENSATED', 'ABANDONED')
                       THEN ? ELSE NULL END
               WHERE effect_id = ? AND state = ? AND version = ?""",
            (target.value, now, target.value, now, row["effect_id"], source.value, row["version"]),
        )
        if cursor.rowcount != 1:
            raise InvalidState("Effect changed while applying transition")
        self._event(
            connection,
            run_id=row["run_id"],
            effect_id=row["effect_id"],
            event_type=event_type,
            from_state=source,
            to_state=target,
            fence=row["fence"],
            payload=payload,
        )

    def _reserve_budget(
        self,
        connection: sqlite3.Connection,
        effect_id: str,
        request: BudgetRequest,
    ) -> None:
        connection.execute(
            """INSERT INTO pp_budgets (budget_key, window_start, limit_amount)
               VALUES (?, ?, ?) ON CONFLICT(budget_key, window_start) DO NOTHING""",
            (request.budget_key, request.window_start, request.limit_amount),
        )
        budget = connection.execute(
            """SELECT * FROM pp_budgets
               WHERE budget_key = ? AND window_start = ?""",
            (request.budget_key, request.window_start),
        ).fetchone()
        assert budget is not None
        if not math.isclose(budget["limit_amount"], request.limit_amount, abs_tol=1e-9):
            raise ValueError("A budget window cannot be reused with a different limit")
        cursor = connection.execute(
            """UPDATE pp_budgets SET held = held + ?
               WHERE budget_key = ? AND window_start = ?
                 AND held + consumed + ? <= limit_amount + 1e-9""",
            (request.amount, request.budget_key, request.window_start, request.amount),
        )
        if cursor.rowcount != 1:
            raise BudgetExceeded(
                f"Budget {request.budget_key!r} would exceed limit {request.limit_amount}"
            )
        connection.execute(
            """INSERT INTO pp_budget_holds (
                   effect_id, budget_key, window_start, amount, status
               ) VALUES (?, ?, ?, ?, 'HELD')""",
            (effect_id, request.budget_key, request.window_start, request.amount),
        )

    def _finalize_budget_rows(
        self,
        connection: sqlite3.Connection,
        effect_id: str,
        target_status: str,
    ) -> None:
        if target_status not in {"CONSUMED", "RELEASED"}:
            raise ValueError("target_status must be CONSUMED or RELEASED")
        holds = connection.execute(
            "SELECT * FROM pp_budget_holds WHERE effect_id = ? AND status = 'HELD'",
            (effect_id,),
        ).fetchall()
        for hold in holds:
            if target_status == "CONSUMED":
                cursor = connection.execute(
                    """UPDATE pp_budgets
                       SET held = held - ?, consumed = consumed + ?
                       WHERE budget_key = ? AND window_start = ? AND held >= ?""",
                    (
                        hold["amount"],
                        hold["amount"],
                        hold["budget_key"],
                        hold["window_start"],
                        hold["amount"],
                    ),
                )
            else:
                cursor = connection.execute(
                    """UPDATE pp_budgets SET held = held - ?
                       WHERE budget_key = ? AND window_start = ? AND held >= ?""",
                    (
                        hold["amount"],
                        hold["budget_key"],
                        hold["window_start"],
                        hold["amount"],
                    ),
                )
            if cursor.rowcount != 1:
                raise InvalidState("Budget row disappeared while finalizing a hold")
            connection.execute(
                """UPDATE pp_budget_holds SET status = ?
                   WHERE effect_id = ? AND budget_key = ? AND status = 'HELD'""",
                (target_status, effect_id, hold["budget_key"]),
            )
        if holds:
            effect = self._effect_row(connection, effect_id)
            self._event(
                connection,
                run_id=effect["run_id"],
                effect_id=effect_id,
                event_type=f"BUDGET_{target_status}",
                payload={"hold_count": len(holds)},
            )

    @staticmethod
    def _json_dumps(value: Any) -> str | None:
        if value is None:
            return None
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )

    @staticmethod
    def _new_id() -> str:
        # Attempt IDs are physical-attempt identifiers, not idempotency keys.
        return str(uuid4())

    @staticmethod
    def _require_text(value: str, label: str) -> None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{label} must be a non-empty string")

    @classmethod
    def _validate_effect_spec(cls, effect: EffectSpec) -> None:
        for value, label in (
            (effect.effect_key, "effect_key"),
            (effect.run_id, "run_id"),
            (effect.scope_path, "scope_path"),
            (effect.tool, "tool"),
            (effect.tool_version, "tool_version"),
            (effect.key_material_hash, "key_material_hash"),
            (effect.args_fingerprint, "args_fingerprint"),
        ):
            cls._require_text(value, label)

    @classmethod
    def _validate_budget_requests(cls, requests: Sequence[BudgetRequest]) -> None:
        seen: set[str] = set()
        for request in requests:
            cls._require_text(request.budget_key, "budget_key")
            if request.budget_key in seen:
                raise ValueError("Only one budget request per budget_key is allowed per effect")
            seen.add(request.budget_key)
            numeric = (request.amount, request.window_start, request.limit_amount)
            if not all(math.isfinite(value) for value in numeric):
                raise ValueError("Budget values must be finite")
            if request.amount < 0 or request.limit_amount < 0:
                raise ValueError("Budget amount and limit must be non-negative")
            if request.amount > request.limit_amount:
                raise BudgetExceeded("A single budget request exceeds its limit")

    @staticmethod
    def _validate_ttl(ttl: float) -> None:
        if not math.isfinite(ttl) or ttl <= 0:
            raise ValueError("ttl must be finite and greater than zero")
