"""SQLite schema bootstrap and transaction primitives.

SQLite is the single-host backend. WAL plus synchronous=FULL is the default
runtime durability configuration. This initial module establishes the schema
and safe transaction boundary; domain operations are added against Storage's
conformance suite in subsequent milestones.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

SCHEMA_VERSION = "1"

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


class SQLiteStorage:
    """SQLite database bootstrap and explicit transaction provider."""

    def __init__(self, database: str | Path, *, busy_timeout_ms: int = 5_000) -> None:
        if busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be non-negative")
        self.database = str(database)
        if self.database == ":memory:":
            raise ValueError("PlugPull's initial SQLite backend requires a file-backed database")
        self.busy_timeout_ms = busy_timeout_ms
        Path(self.database).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        """Yield a configured connection and always close it afterwards."""

        connection = sqlite3.connect(
            self.database,
            timeout=self.busy_timeout_ms / 1_000,
            isolation_level=None,
        )
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
            connection.execute("PRAGMA synchronous = FULL")
            yield connection
        finally:
            connection.close()

    def initialize(self) -> None:
        """Create the current schema idempotently and persist backend metadata."""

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

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run one explicit BEGIN IMMEDIATE transaction, rolling back on error."""

        with self.connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.rollback()
                raise
            else:
                connection.commit()
