"""Register durable work and dispatch individual GitHub checks as capacity opens."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Literal, cast, overload

from loguru import logger

from app.controler.tasks import database_work
from app.persistence.database import Database
from app.persistence.reconciliation import (
    PR_SOURCE,
    FeedbackCheck,
    ReconcileSource,
    ReconcileState,
    ReconcileStore,
    SourceGroup,
    SyncKey,
    SyncSource,
)


class GitHubSync:
    def __init__(self, database: Database, *, capacity: int, batch_size: int) -> None:
        self.database = database
        self.store = ReconcileStore(database)
        self.capacity = capacity
        self.batch_size = batch_size
        self.wakeups: dict[SourceGroup, asyncio.Event] = {}
        self.by_source: dict[SyncSource, asyncio.Event] = {}
        self.handlers: dict[SourceGroup, Callable[[ReconcileState], Awaitable[None]]] = {}
        self.discovery: list[Callable[[], Awaitable[None]]] = []
        self.registration = asyncio.Lock()
        self.stopped = False

    @overload
    def register(
        self, sources: Literal["pull_request"], handler: Callable[[ReconcileState], Awaitable[None]],
    ) -> None: ...

    @overload
    def register(
        self, sources: tuple[ReconcileSource, ...], handler: Callable[[FeedbackCheck], Awaitable[None]],
    ) -> None: ...

    def register[T: ReconcileState](
        self, sources: SourceGroup, handler: Callable[[T], Awaitable[None]],
    ) -> None:
        wakeup = asyncio.Event()
        for source in ((PR_SOURCE,) if sources == PR_SOURCE else sources):
            if source in self.by_source:
                raise ValueError(f"Duplicate GitHub source {source}")
            self.by_source[source] = wakeup
        self.wakeups[sources] = wakeup
        self.handlers[sources] = cast(Callable[[ReconcileState], Awaitable[None]], handler)

    def notify(self, source: SyncSource) -> None:
        self.by_source[source].set()

    def stop(self) -> None:
        self.stopped = True
        for wakeup in self.wakeups.values():
            wakeup.set()

    async def register_due(self, *, startup: bool = False) -> None:
        """Discover missing targets at startup without resetting future deadlines."""
        async with self.registration:
            size = self.batch_size
            for sources, wakeup in self.wakeups.items():
                if not startup:
                    await database_work(self.store.start_cycle, sources)
                while await database_work(self.store.discover, sources, size) == size:
                    wakeup.set()
                wakeup.set()
            for discover in self.discovery:
                await discover()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as group:
            for sources, wakeup in self.wakeups.items():
                group.create_task(self._run_sources(sources, wakeup))
            try:
                await self.register_due(startup=True)
            except Exception:  # noqa: BLE001 -- periodic registration retries discovery
                logger.exception("GitHub startup discovery failed")

    async def _run_sources(self, sources: SourceGroup, wakeup: asyncio.Event) -> None:
        active: set[SyncKey] = set()
        capacity = self.capacity
        handle = self.handlers[sources]

        async def execute(key: SyncKey, check: ReconcileState) -> None:
            try:
                await handle(check)
            except Exception:  # noqa: BLE001 -- retry if even failure persistence was unavailable
                logger.exception("Cannot checkpoint GitHub check {}", key)
                await asyncio.sleep(5)
            finally:
                active.remove(key)
                wakeup.set()

        async with asyncio.TaskGroup() as group:
            while not self.stopped:
                wakeup.clear()
                delay = None
                if len(active) < capacity:
                    try:
                        checks = await database_work(self.store.upcoming, sources, capacity - len(active), list(active))
                        for check in checks:
                            remaining = (check.next_at - self.database.now()).total_seconds()
                            if remaining > 0:
                                delay = remaining
                                break
                            key = (check.flow_id, check.source)
                            active.add(key)
                            group.create_task(execute(key, check))
                    except Exception:  # noqa: BLE001 -- preserve due rows during outages
                        logger.exception("GitHub synchronization unavailable for {}", sources)
                        delay = 5.0
                if not self.stopped:
                    with suppress(TimeoutError):
                        await asyncio.wait_for(wakeup.wait(), delay)
