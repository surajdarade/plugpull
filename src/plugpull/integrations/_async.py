"""Cancellation-safe execution helpers for synchronous integration paths."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, TypeVar

_T = TypeVar("_T")


async def run_sync_cancellation_safe(
    function: Callable[..., _T],
    *args: Any,
    **kwargs: Any,
) -> _T:
    """Run synchronous work in a thread and defer cancellation until it finishes.

    Cancelling the caller must not abandon a durable managed execution that
    continues running in the worker thread.
    """
    worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))

    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                # A further cancellation request must not abandon the worker.
                continue
            except Exception:
                # The worker has finished with an error. Retrieve it below,
                # but preserve the caller's cancellation as the public result.
                break

        if worker.done() and not worker.cancelled():
            worker.exception()  # Retrieve any worker exception.

        raise
