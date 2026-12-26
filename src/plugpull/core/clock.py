"""Clock abstractions used by durable storage operations."""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    """Single source of time for leases, expiry, and event timestamps."""

    def now(self) -> float:
        """Return current Unix time in seconds."""
        ...


class SystemClock:
    """Production wall clock implementation."""

    def now(self) -> float:
        return time.time()
