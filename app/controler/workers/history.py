"""Read committed Attempt snapshots for MCP and Fork."""

from __future__ import annotations

import asyncio
import secrets
import time
from collections import OrderedDict, defaultdict, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple, Self

from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage
from app.contracts.protocol.tools import (
    FlowHistoryPage,
    FlowHistoryQuery,
    HistoryMessage,
    ToolStatus,
)
from app.domain.models import FlowExecution
from app.persistence.database import Database
from app.persistence.flows import AttemptStore
from app.persistence.history_archive import ArchivedHistory
from app.persistence.jobs import JobStore

if TYPE_CHECKING:
    from app.controler.workers.conversation import ConversationService


class PendingTools[T](defaultdict[str, deque[T]]):
    """Match parallel calls FIFO per key, independently of page boundaries."""

    def __init__(self) -> None:
        super().__init__(deque)

    def start(self, item: HistoryItem, value: T) -> None:
        if item.call_id:
            self[item.call_id].append(value)

    def finish(self, item: HistoryItem) -> T | None:
        if item.kind != "tool_result" or not item.call_id or not (queue := self.get(item.call_id)):
            return None
        value = queue.popleft()
        if not queue:
            del self[item.call_id]
        return value


class AttemptIdentity(NamedTuple):
    """The field order is part of the existing console checkpoint fingerprint."""

    attempt_id: int
    session_id: str | None
    session_generation: int


@dataclass(frozen=True)
class HistorySource:
    caller_job: int
    execution: FlowExecution
    identity: AttemptIdentity

    @classmethod
    def for_flow(
        cls, tx: Database, attempt_id: int, execution: FlowExecution, caller_job: int,
    ) -> Self | None:
        """Pin the effective identity inside the caller's authorization snapshot."""
        attempts = AttemptStore(tx)
        attempt = attempts.get_attempt(attempt_id)
        if not attempt or attempt.flow_id != execution.flow_id:
            return None
        session_id = attempt.codex_session_id
        if session_id:
            if attempts.session_worker(attempt_id) != execution.worker_id:
                return None
        else:
            session_id = JobStore(tx).observed_session(attempt_id, execution)
        return cls(caller_job, execution, AttemptIdentity(attempt.id, session_id, attempt.session_generation))


@dataclass
class Position:
    archive_cursor: str
    count: int
    pending: tuple[tuple[str, str], ...] = ()
    older: bool = False
    archive_version: int = 0


def visible_item(
    item: HistoryItem, pending: PendingTools[str], index: int, text_limit: int,
) -> HistoryMessage | ToolStatus | None:
    if item.kind == "tool_call":
        ref = f"t{index}"
        pending.start(item, ref)
        return ToolStatus(ref=ref, status="not_complete")
    if (finished := pending.finish(item)) is not None:
        return ToolStatus(ref=finished, status="completed")
    if (role := item.public_role) and (text := item.content.text).strip():
        return HistoryMessage(role=role, text=text[:text_limit], truncated=item.truncated or len(text) > text_limit)
    return None


class HistoryCursors:
    """Only cursor positions and anonymous pairings survive a read. Never cache a transcript."""

    def __init__(self) -> None:
        self._positions: OrderedDict[str, tuple[float, HistorySource, Position]] = OrderedDict()

    def save(self, source: HistorySource, position: Position) -> str:
        now = time.monotonic()
        while self._positions and (len(self._positions) >= 1024 or next(iter(self._positions.values()))[0] <= now):
            self._positions.popitem(last=False)
        key = secrets.token_urlsafe(24)
        self._positions[key] = (now + 900, source, position)
        return key

    def load(self, source: HistorySource, key: str) -> Position:
        saved = self._positions.get(key)
        if not saved or saved[0] <= time.monotonic() or saved[1] != source:
            raise ConversationFailure("cursor_invalid")
        return saved[2]


class HistoryWindows:
    """MCP and Fork only consume committed controller snapshots."""

    def __init__(self, archive: ArchivedHistory) -> None:
        self.archive = archive

    @classmethod
    async def open(
        cls, service: ConversationService, flow_id: int, identity: AttemptIdentity, position: Position | None = None,
        recheck: Callable[[], Awaitable[None]] | None = None,
    ) -> Self:
        session_id = identity.session_id
        if not session_id:
            raise ConversationFailure("no_session")
        previous = position.archive_version if position else 0
        args = (flow_id, identity.attempt_id, session_id, identity.session_generation, previous)
        archive = await asyncio.to_thread(service.activity.archived_history, *args)
        if archive is None and service.sync_history is not None:
            await service.sync_history(flow_id, recheck)
            archive = await asyncio.to_thread(service.activity.archived_history, *args, synced=True)
        if archive is None or archive.version < previous:
            raise ConversationFailure("cursor_invalid" if position else "history_unavailable")
        return cls(archive)

    async def iter_items(self) -> AsyncIterator[HistoryItem]:
        cursor = None
        while True:
            page = await asyncio.to_thread(self.archive.page, cursor, 100)
            for item in page.items:
                yield item
            if not page.has_more:
                return
            cursor = page.next_cursor

    @classmethod
    async def read_history(
        cls, service: ConversationService, query: FlowHistoryQuery, cursors: HistoryCursors,
        resolve: Callable[[], HistorySource],
    ) -> FlowHistoryPage:
        source = await asyncio.to_thread(resolve)
        position = cursors.load(source, query.cursor) if query.cursor else None
        if not source.identity.session_id:
            return FlowHistoryPage(status="no_session", attempt_id=source.identity.attempt_id)

        async def recheck() -> None:
            if await asyncio.to_thread(resolve) != source:
                raise ConversationFailure("cursor_invalid")

        try:
            window = await cls.open(service, source.execution.flow_id, source.identity, position, recheck)
            return await window._scan(query, cursors, source, position, recheck)
        except ConversationFailure as exc:
            if exc.code not in ("worker_unavailable", "history_unavailable"):
                raise
            await recheck()
            return FlowHistoryPage(status=exc.code, attempt_id=source.identity.attempt_id)

    async def _scan(
        self, query: FlowHistoryQuery, cursors: HistoryCursors, source: HistorySource,
        position: Position | None, recheck: Callable[[], Awaitable[None]],
    ) -> FlowHistoryPage:
        async def read_page(cursor: str | None, limit: int) -> HistoryPage:
            page = await asyncio.to_thread(self.archive.page, cursor, limit)
            if page.status != "available":
                raise ConversationFailure("history_unavailable")
            await recheck()
            if not page.next_cursor or (page.items and page.next_cursor == cursor):
                raise ConversationFailure("invalid_response")
            return page

        # Backward reads rescan this snapshot to an exclusive visible boundary.
        before = position.count if position and position.older else None
        if position and position.older:
            position = None
        count = position.count if position else 0
        archive_cursor = position.archive_cursor if position else None
        pending = PendingTools[str]()
        if position:
            for key, ref in position.pending:
                pending[key].append(ref)
        items: deque[HistoryMessage | ToolStatus] = deque(maxlen=query.limit)
        # Even an escaped control character costs at most six bytes in JSON.
        text_limit = min(16000, 110000 // (6 * query.limit))
        for _ in range(64):
            limit = query.limit - len(items) if position else 500
            page = await read_page(archive_cursor, limit)
            archive_cursor = page.next_cursor
            assert archive_cursor is not None
            for item in page.items:
                if visible := visible_item(item, pending, count + 1, text_limit):
                    items.append(visible)
                    count += 1
                    if count == before:
                        break
            if count == before or not page.has_more or (position and len(items) == query.limit):
                break
        else:
            raise ConversationFailure("history_limit")
        if before is not None and count != before:
            raise ConversationFailure("cursor_invalid")
        if sum(map(len, pending.values())) > 512:
            raise ConversationFailure("history_limit")
        result = FlowHistoryPage(
            attempt_id=self.archive.attempt_id, items=list(items), status="ok" if items else "no_updates",
        )
        version = self.archive.version
        if not position and count > len(items):
            result.older_cursor = cursors.save(source, Position(archive_cursor, count - len(items), older=True, archive_version=version))
        if before is None:
            result.has_more = page.has_more
            if position and archive_cursor == position.archive_cursor:
                result.next_cursor = query.cursor
            else:
                pairs = tuple((key, ref) for key, refs in pending.items() for ref in refs)
                result.next_cursor = cursors.save(source, Position(archive_cursor, count, pairs, archive_version=version))
        return result
