"""Register durable work and dispatch individual GitHub checks as capacity opens."""

import asyncio
from contextlib import suppress

from loguru import logger

from app.controler.reconciliation.pull_requests import Reconciler
from app.controler.reconciliation.resources import ResourceSync
from app.controler.tasks import database_work
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.reconciliation import (
    CI,
    DISCUSSIONS,
    PR_SOURCE,
    FeedbackCheck,
    ReconcileState,
    SourceGroup,
    SyncKey,
    SyncSource,
)


class GitHubSync:
    def __init__(self, pulls: Reconciler, resources: ResourceSync) -> None:
        self.pulls = pulls
        self.resources = resources
        self.store = resources.reconcile_store
        self.console = ConsoleSyncStore(resources.database)
        self.wakeups: dict[SourceGroup, asyncio.Event] = {
            PR_SOURCE: asyncio.Event(), CI: asyncio.Event(), DISCUSSIONS: asyncio.Event(),
        }
        self.registration = asyncio.Lock()
        self.stopped = False

    def notify(self, source: SyncSource) -> None:
        """Only the committed database row determines which target to read."""
        self.wakeups[PR_SOURCE if source == PR_SOURCE else CI if source == "ci" else DISCUSSIONS].set()

    def stop(self) -> None:
        self.stopped = True
        for wakeup in self.wakeups.values():
            wakeup.set()

    async def register_due(self, *, startup: bool = False) -> None:
        """Discover missing targets at startup without resetting future deadlines."""
        async with self.registration:
            size = self.resources.batch_size
            for sources, wakeup in self.wakeups.items():
                if not startup:
                    await database_work(self.store.start_cycle, sources)
                while await database_work(self.store.discover, sources, size) == size:
                    wakeup.set()
                wakeup.set()
            await database_work(self.console.refresh_issues)
            await self.pulls.recover_merges()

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
        capacity = self.pulls.concurrency if sources == PR_SOURCE else self.resources.concurrency

        async def execute(key: SyncKey, check: ReconcileState) -> None:
            try:
                if isinstance(check, FeedbackCheck):
                    await self.resources.check(check)
                else:
                    await self.pulls.check(check)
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
                            remaining = (check.next_at - self.resources.database.now()).total_seconds()
                            if remaining > 0:
                                delay = remaining
                                break
                            key = (check.flow_id, check.source if isinstance(check, FeedbackCheck) else PR_SOURCE)
                            active.add(key)
                            group.create_task(execute(key, check))
                    except Exception:  # noqa: BLE001 -- preserve due rows during outages
                        logger.exception("GitHub synchronization unavailable for {}", sources)
                        delay = 5.0
                if not self.stopped:
                    with suppress(TimeoutError):
                        await asyncio.wait_for(wakeup.wait(), delay)
