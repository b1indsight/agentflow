"""Bounded concurrent batch draining for background control-plane sweeps."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence


async def drain_bounded[T](
    items: Sequence[T],
    concurrency: int,
    worker: Callable[[T], Awaitable[object]],
    *,
    on_error: Callable[[T], object],
) -> None:
    """Process `items` with at most `concurrency` tasks, isolating per-item failures."""
    pending = iter(items)

    async def drain() -> None:
        # next() does not yield: each item belongs to exactly one pool task.
        for item in pending:
            try:
                await worker(item)
            except Exception:  # noqa: BLE001 -- isolate one item from the remaining bounded batch
                on_error(item)

    async with asyncio.TaskGroup() as group:
        for _ in range(min(concurrency, len(items))):
            group.create_task(drain())
