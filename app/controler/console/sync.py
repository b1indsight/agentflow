"""Process durable GitHub source work."""

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial

from loguru import logger
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.github import GitHubApp, GitHubError, Repository, retry_delay
from app.github.console import read_source, sources
from app.persistence.console_sync import ConsoleSyncStore, SyncClaim
from app.persistence.database import Database


async def drain[T](future: asyncio.Future[T]) -> T:
    """Settle owned work before delivering cancellation, even after repeated requests."""
    cancelled = False
    try:
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                cancelled = True
        return future.result()
    finally:
        # Shutdown must still propagate if the work itself fails while being drained.
        if cancelled:
            raise asyncio.CancelledError


class ConsoleSynchronizer:
    """Bound source/network concurrency; only pending work is retried after restart.

    There is no periodic full-Flow discovery. Business triggers and webhook receipts
    enqueue identities transactionally; the one-second wakeup only drains that outbox.
    """

    def __init__(
        self, github: GitHubApp, *, database: Database
    ) -> None:
        self.github = github
        self.store = ConsoleSyncStore(database)
        self._slots = asyncio.Semaphore(4)

    async def db[T](self, call: Callable[[], T]) -> T:
        """Drain short DB-only threads before releasing capacity or closing the pool."""
        async with self._slots:
            task = asyncio.create_task(asyncio.to_thread(call))
            return await drain(task)

    async def run(self) -> None:
        while True:
            try:
                claims = []
                for _ in range(4):
                    claim = await self.db(self.store.claim)
                    if claim is None:
                        break
                    claims.append(claim)
                if claims:
                    tasks = [asyncio.create_task(self.sync(claim)) for claim in claims]
                    try:
                        await asyncio.gather(*tasks)
                    finally:
                        # gather propagates the first failure before siblings finish.
                        # Do not cancel twice while db() is draining a shielded thread.
                        for task in tasks:
                            if not task.done() and not task.cancelling():
                                task.cancel()
                        await drain(asyncio.gather(*tasks, return_exceptions=True))
                    continue
            except (DatabaseError, PoolTimeout):
                logger.warning(
                    "console synchronization database unavailable; durable work retained"
                )
            await asyncio.sleep(1)

    async def sync(self, claim: SyncClaim) -> None:
        """A source failure never discards other sources or already archived contents."""
        try:
            async with asyncio.timeout(30):
                if claim.source == "github":
                    if claim.installation_id is None:
                        await self.db(lambda: self.store.fail(claim, "no_installation", delay=None))
                        return
                    await self.db(
                        lambda: self.store.finish(
                            claim,
                            [],
                            cursor=None,
                            more=False,
                            children=sources(claim.issue_number, claim.pr_number),
                            limitations=["remote_deleted_or_pre_ingestion_versions_unrecoverable"],
                        )
                    )
                elif claim.source.startswith(("commit.check_runs:", "commit.statuses:")):
                    await self.db(lambda: self.store.retire_commit_ci(claim))
                else:
                    assert claim.installation_id is not None
                    if not await self.db(lambda: self.store.remote_read_allowed(claim)):
                        return
                    repo = Repository(self.github.installation(claim.installation_id), claim.repo)
                    page_remote = await read_source(
                        repo, claim.issue_number, claim.pr_number, claim.source, claim.cursor, 20
                    )
                    await self.db(
                        lambda: self.store.finish(
                            claim,
                            page_remote.items,
                            cursor=page_remote.next_cursor,
                            more=page_remote.next_cursor is not None,
                            limitations=page_remote.limitations,
                            children=page_remote.child_sources,
                        )
                    )
        except GitHubError as error:
            await self.db(
                partial(
                    self.store.fail,
                    claim,
                    error.kind.value,
                    delay=retry_delay(claim.failures + 1, datetime.now(UTC), error)
                    if error.retryable
                    else None,
                )
            )
        except TimeoutError:
            await self.db(lambda: self.store.fail(claim, "sync_timeout", delay=30))
        except ValueError:
            await self.db(
                lambda: self.store.fail(claim, "source_cursor_invalid", delay=30, reset_cursor=True)
            )
