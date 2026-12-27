from __future__ import annotations

import sqlite3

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
