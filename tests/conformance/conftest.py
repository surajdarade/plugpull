from __future__ import annotations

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
def storage_and_clock(tmp_path) -> tuple[Storage, DeterministicClock]:
    """Backend fixture: replace this factory when running against another backend."""

    clock = DeterministicClock()
    backend = SQLiteStorage(
        tmp_path / "contract.db",
        clock=clock,
        settle_window_seconds=10.0,
        max_attempts=3,
    )
    backend.initialize()
    return backend, clock
