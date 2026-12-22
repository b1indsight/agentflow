"""Timing and bounded concurrency for background control-plane sweeps."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import suppress


async def periodic(
    interval: float, *, immediate: bool = True, subscribe: Callable[[], asyncio.Event] | None = None,
) -> AsyncIterator[None]:
    """Wait between completed rounds, optionally waking early on a change during or after a round."""
    if not immediate:
        await asyncio.sleep(interval)
    while True:
        # Subscribe before the caller reads its snapshot so a racing commit wakes the next round.
        changed = subscribe() if subscribe is not None else None
        yield
        if changed is None:
            await asyncio.sleep(interval)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(changed.wait(), timeout=interval)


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


async def database_work[**P, T](operation: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """Join in-flight database work before cancellation can close the pool."""
    work = asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs))
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        await asyncio.gather(work, return_exceptions=True)
        raise
