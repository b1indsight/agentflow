"""Process durable source work, actively querying bounded Worker history pages."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial
from pathlib import Path

from loguru import logger
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.contracts.conversation import ConversationFailure, HistoryItem, SessionHistory
from app.controler.github_sync.issues import IssueService, IssueTarget
from app.controler.workers.conversation import ConversationService
from app.github import GitHubApp, GitHubError, Repository, retry_delay
from app.github.console import Observation, read_source, sources
from app.persistence.console_sync import ConsoleSyncStore, SyncClaim
from app.persistence.database import Database
from app.persistence.history_archive import HistoryWriteError

_HISTORY_CURSOR = "jsonl-v1:"


async def _drain[T](future: asyncio.Future[T]) -> T:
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
        self, github: GitHubApp, conversations: ConversationService, *, database: Database, history_root: Path | None = None
    ) -> None:
        self.history_root = history_root
        self.github = github
        self.conversations = conversations
        self.store = ConsoleSyncStore(database)
        self._slots = asyncio.Semaphore(4)

    async def db[T](self, call: Callable[[], T]) -> T:
        """Drain short DB-only threads before releasing capacity or closing the pool."""
        async with self._slots:
            task = asyncio.create_task(asyncio.to_thread(call))
            return await _drain(task)

    async def run(self) -> None:
        # Move at most one old Attempt between batches. Existing snapshots remain readable meanwhile.
        legacy: list[tuple[int, int]] | None = None
        while True:
            try:
                if self.history_root is not None:
                    if legacy is None:
                        legacy = await self.db(self.store.legacy_attempts)
                    if legacy:
                        flow_id, attempt_id = legacy[-1]
                        try:
                            await self.db(partial(self.store.migrate_attempt, self.history_root, flow_id, attempt_id))
                        except (HistoryWriteError, ValueError):
                            logger.warning("Retaining inline history for Flow {} Attempt {}", flow_id, attempt_id)
                        legacy.pop()
                claims = []
                for _ in range(4):
                    claim = await self.db(self.store.claim)
                    if claim is None:
                        break
                    claims.append(claim)
                if claims:
                    tasks = [asyncio.create_task(self.handle(claim)) for claim in claims]
                    try:
                        await asyncio.gather(*tasks)
                    finally:
                        # gather propagates the first failure before siblings finish.
                        # Do not cancel twice while db() is draining a shielded thread.
                        for task in tasks:
                            if not task.done() and not task.cancelling():
                                task.cancel()
                        await _drain(asyncio.gather(*tasks, return_exceptions=True))
                    continue
                if legacy:
                    continue
            except (DatabaseError, PoolTimeout):
                logger.warning(
                    "console synchronization database unavailable; durable work retained"
                )
            await asyncio.sleep(1)

    async def sync_history(
        self, flow_id: int, recheck: Callable[[], Awaitable[None]] | None,
    ) -> None:
        """Drain only this Flow's Worker pages. No transcript crosses this boundary."""
        async with asyncio.timeout(32):
            pages = 0
            while pages < 64:
                claim = await self.db(lambda: self.store.claim(flow_id))
                if claim is None:
                    state = await self.db(lambda: self.store.sync_status(flow_id))
                    if not state:
                        raise ConversationFailure("history_unavailable")
                    if not state["pending"]:
                        return
                    await asyncio.sleep(0.05)
                    continue
                pages += 1
                await self.handle(claim, demand=True)
                if recheck is not None:
                    await recheck()
                state = await self.db(lambda: self.store.sync_status(flow_id))
                if not state or state["status"] == "unavailable":
                    reason = state["reason"] if state else None
                    if reason in ("cursor_invalid", "worker_unavailable", "query_busy", "query_timeout"):
                        raise ConversationFailure(reason)
                    raise ConversationFailure("history_unavailable")
                if not state["pending"]:
                    return
            raise ConversationFailure("history_limit")

    async def handle(self, claim: SyncClaim, *, demand: bool = False) -> None:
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
                elif claim.source == "worker":
                    cursor = claim.cursor
                    if self.history_root is not None and cursor:
                        # Old checkpoints do not cover JSONL files. Replay from the first page once.
                        cursor = cursor.removeprefix(_HISTORY_CURSOR) if cursor.startswith(_HISTORY_CURSOR) else None
                    if demand:
                        page = await self.conversations.read(claim.flow_id, cursor, 50, include_observed=True)
                    else:
                        page = await self.conversations.read(claim.flow_id, cursor, 50)
                    if page.flow_id != claim.flow_id:
                        raise ConversationFailure("invalid_response")
                    checkpoint = page.next_cursor
                    if self.history_root is not None and checkpoint:
                        checkpoint = _HISTORY_CURSOR + checkpoint
                    limitations: list[str] = []
                    items = [self._worker(item, page.sessions[0], claim) for item in page.items]
                    if any(item.truncated for item in page.items):
                        limitations.append("worker_source_truncated")
                    await self.db(
                        lambda: self.store.finish(
                            claim,
                            items,
                            cursor=checkpoint,
                            history_root=self.history_root, records=page.items,
                            more=page.has_more,
                            limitations=limitations,
                            unavailable_reason=page.unavailable_reason,
                            sessions=page.sessions,
                        )
                    )
                elif claim.source.startswith(("commit.check_runs:", "commit.statuses:")):
                    await self.db(lambda: self.store.retire_commit_ci(claim))
                else:
                    assert claim.installation_id is not None
                    if not await self.db(lambda: self.store.remote_read_allowed(claim)):
                        return
                    repo = Repository(self.github.installation(claim.installation_id), claim.repo)
                    if claim.source == "issue.description" and claim.issue_number is not None:
                        page_remote = await IssueService().handle(IssueTarget(repo, claim.issue_number))
                    else:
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
        except HistoryWriteError:
            logger.warning("Failed to save local history for Flow {}, retrying", claim.flow_id)
            await self.db(lambda: self.store.fail(claim, "history_write_failed", delay=30))
        except ConversationFailure as error:
            reset = error.code == "cursor_invalid"
            await self.db(
                partial(
                    self.store.fail,
                    claim,
                    error.code,
                    delay=retry_delay(claim.failures + 1, datetime.now(UTC)),
                    reset_cursor=reset,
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

    @staticmethod
    def _worker(item: HistoryItem, session: SessionHistory, claim: SyncClaim) -> Observation:
        timestamp = item.timestamp
        timestamp_unknown = timestamp is None
        try:
            occurred = datetime.fromisoformat(timestamp) if timestamp else claim.created_at
            if occurred.tzinfo is None:
                raise ValueError("unknown timezone")
        except ValueError:
            occurred = claim.created_at
            timestamp_unknown = True
        # The source identity/generation, not the current job, owns these historic records.
        metadata: dict[str, str | int | bool | None] = {
            "attempt_id": session.attempt_id,
            "session_id": session.session_id,
            "session_generation": session.session_generation,
            "record_id": item.id,
            "role": item.role,
            "source_truncated": item.truncated,
            "timestamp_unknown": timestamp_unknown,
            "call_id": item.call_id,
        }
        body = item.content.text
        title = item.content.name or item.kind
        if item.kind != "message":
            body = body or item.content.arguments or ""
            original_size = len(body)
            metadata.update(
                summary=True,
                displayed_characters=original_size,
                summary_truncated=False,
                arguments_available=item.content.arguments is not None,
            )
        return Observation(
            key=session.archive_key(item.id),
            attempt_id=session.attempt_id,
            source="worker",
            kind=item.kind,
            occurred_at=occurred,
            updated_at=occurred,
            author=item.role,
            title=title,
            body=body,
            metadata=metadata,
        )
