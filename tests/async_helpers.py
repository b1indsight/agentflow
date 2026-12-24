"""Coordinate background tasks and bounded signal waits in async tests."""

import asyncio
from collections.abc import AsyncIterator, Coroutine
from contextlib import asynccontextmanager
from typing import Any


class ManagedTasks(list[asyncio.Task[Any]]):
    """Task list owned by managed_tasks(); supports unpacking and dynamic spawning."""

    def spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self.append(task)
        return task


@asynccontextmanager
async def managed_tasks(*coros: Coroutine[Any, Any, Any]) -> AsyncIterator[ManagedTasks]:
    """Start background tasks and guarantee cancellation + await on exit."""
    tasks = ManagedTasks(asyncio.create_task(coro) for coro in coros)
    try:
        yield tasks
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


async def wait_signal(signal: asyncio.Event, *producers: asyncio.Task[Any], timeout: float = 5) -> None:
    """The caller owns the producers. Surface early failures before the stall deadline."""
    async with managed_tasks(signal.wait()) as (waiting,):
        done, _ = await asyncio.wait(
            [waiting, *producers], timeout=timeout, return_when=asyncio.FIRST_COMPLETED,
        )
        for task in producers:
            if task in done:
                task.result()
        if not signal.is_set():
            if done:
                raise AssertionError("producer finished without signalling")
            raise TimeoutError("timed out waiting for signal")
