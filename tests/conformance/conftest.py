from __future__ import annotations

import os
from collections.abc import Iterator
from uuid import uuid4

import pytest

from plugpull.core.clock import Clock
from plugpull.core.storage import Storage
from plugpull.storage.sqlite import SQLiteStorage


class DeterministicClock(Clock):
    def __init__(self) -> None:
        self.value = 1_000.0

    def now(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


@pytest.fixture
def storage_and_clock(tmp_path) -> Iterator[tuple[Storage, DeterministicClock]]:
    """Backend fixture: replace this factory when running against another backend."""

    clock = DeterministicClock()
    postgres_dsn = os.environ.get("PLUGPULL_TEST_POSTGRES_DSN")
    if postgres_dsn:
        from plugpull.storage.postgres import PostgresStorage

        backend = PostgresStorage(
            postgres_dsn,
            clock=clock,
            settle_window_seconds=10.0,
            max_attempts=3,
            schema=f"plugpull_test_{uuid4().hex}",
        )
    else:
        backend = SQLiteStorage(
            tmp_path / "contract.db",
            clock=clock,
            settle_window_seconds=10.0,
            max_attempts=3,
        )
    backend.initialize()
    try:
        yield backend, clock
    finally:
        if postgres_dsn:
            backend.drop_schema()
        backend.close()
