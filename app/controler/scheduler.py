"""Fixed-delay tasks for a single Controller process."""

import asyncio
import math
from asyncio import sleep
from collections.abc import Awaitable, Callable
from datetime import timedelta

from loguru import logger

from app.controler.tasks import database_work
from app.domain.models import utcnow
from app.persistence.schedules import ScheduleStore

type Handler = Callable[[], Awaitable[None]]


class TaskScheduler:
    """Register async handlers before starting one serial loop per stable name."""

    def __init__(self, store: ScheduleStore) -> None:
        self._store = store
        self._tasks: dict[str, tuple[timedelta, Handler]] = {}
        self._started = False

    def register(self, name: str, *, interval: float, handler: Handler) -> None:
        """Use seconds between attempts. Handlers must tolerate replay after a crash."""
        if self._started:
            raise RuntimeError("Scheduler already started")
        if not name.strip() or name in self._tasks:
            raise ValueError(f"Invalid or duplicate task name: {name!r}")
        if not math.isfinite(interval) or interval < 1e-6:
            raise ValueError("Interval must be finite and at least one microsecond")
        self._tasks[name] = timedelta(seconds=interval), handler

    async def run(self) -> None:
        """Cancel this coroutine to stop all handlers and join pending database work."""
        if self._started:
            raise RuntimeError("Scheduler already started")
        self._started = True
        async with asyncio.TaskGroup() as group:
            for name, (delay, handler) in self._tasks.items():
                group.create_task(self._run(name, delay, handler), name=name)

    async def _run(self, name: str, delay: timedelta, handler: Handler) -> None:
        seconds = delay.total_seconds()
        while True:
            try:
                deadline = await database_work(self._store.load, name, utcnow() + delay)
                break
            except Exception:  # noqa: BLE001 -- never dispatch without the persisted deadline
                logger.exception("Cannot load schedule for {}", name)
                await sleep(seconds)

        while True:
            while (remaining := (deadline - utcnow()).total_seconds()) > 0:
                await sleep(remaining)
            try:
                await handler()
            except Exception:  # noqa: BLE001 -- keep other handlers and the next attempt alive
                logger.exception("Scheduled task {} failed", name)

            # Coalesce missed ticks. Retry only the checkpoint after a write failure.
            deadline = utcnow() + delay
            while True:
                try:
                    await database_work(self._store.save, name, deadline)
                    break
                except Exception:  # noqa: BLE001 -- preserve the original completion time
                    logger.exception("Cannot save schedule for {}", name)
                    await sleep(seconds)
