"""Read one Attempt at a time for console sync, fork snapshots and live Flow history."""

from __future__ import annotations

import asyncio
import secrets
import time
from collections import OrderedDict, defaultdict, deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple, Self

from pydantic import ValidationError

from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage, HistoryQuery
from app.contracts.protocol.tools import (
    FlowHistoryPage,
    FlowHistoryQuery,
    HistoryMessage,
    ToolStatus,
)
from app.domain.models import Attempt, FlowExecution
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
    native: str
    count: int
    pending: tuple[tuple[str, str], ...] = ()
    older: bool = False
    archive_version: int | None = None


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
    """Pin all pages to the same Attempt and original worker for the duration of a read."""

    def __init__(self, service: ConversationService, target: Attempt | HistorySource) -> None:
        self._service = service
        self._archive: ArchivedHistory | None = None
        if isinstance(target, HistorySource):
            self.identity = target.identity
            self._worker_id: str | None = target.execution.worker_id
            self._read_only = True
        else:
            self.identity = AttemptIdentity(target.id, target.codex_session_id, target.session_generation)
            self._worker_id = None
            self._read_only = False

    async def select_history(self, flow_id: int, position: Position | None = None) -> None:
        # Background ingestion never calls this method. A continuation cannot change sources.
        if not self.identity.session_id or (position and position.archive_version is None):
            return
        previous = position.archive_version if position else None
        self._archive = await asyncio.to_thread(
            self._service.activity.archived_history, flow_id, self.identity.attempt_id,
            self.identity.session_id, self.identity.session_generation, previous or 0,
        )
        if previous is not None and (not self._archive or self._archive.version < previous):
            raise ConversationFailure("cursor_invalid")

    @property
    def archive_key(self) -> str | None:
        """Codex stores each attempt independently. Native backends share session files."""
        if not self.identity.session_id:
            return None
        query = self._query()
        if query.session_id.startswith(("T-", "agy-")):
            return query.session_id
        return f"attempt:{query.attempt_id}"

    def _query(self, cursor: str | None = None, limit: int = 100) -> HistoryQuery:
        if not self.identity.session_id:
            raise ConversationFailure("no_session")
        try:
            return HistoryQuery(
                session_id=self.identity.session_id, attempt_id=self.identity.attempt_id,
                cursor=cursor, limit=limit, read_only=self._read_only,
            )
        except ValidationError as exc:
            raise ConversationFailure("cursor_invalid" if cursor is not None else "history_unreadable") from exc

    async def read(self, cursor: str | None = None, limit: int = 100) -> HistoryPage:
        """Read from the pinned snapshot or the original Worker."""
        if self._archive is not None:
            return await asyncio.to_thread(self._archive.page, cursor, limit)
        query = self._query(cursor, limit)
        if self._worker_id is None:
            self._worker_id = await asyncio.to_thread(self._service.attempts.session_worker, self.identity.attempt_id)
            if self._worker_id is None:
                raise ConversationFailure("worker_unavailable")
        page = await self._service.broker.query(self._worker_id, query)
        if page.has_more and (not page.next_cursor or page.next_cursor == cursor):
            raise ConversationFailure("cursor_invalid")
        return page

    async def iter_items(self) -> AsyncIterator[HistoryItem]:
        cursor = None
        while True:
            page = await self.read(cursor)
            # Old Amp checkpoints can retain unsupported=True after a Worker upgrade.
            # Forks can still use the saved items. An empty unsupported page must fail.
            if page.status != "available" and not (page.status == "unsupported" and page.items):
                raise ConversationFailure("history_unavailable")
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

        window = cls(service, source)
        await window.select_history(source.execution.flow_id, position)
        try:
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
            page = await self.read(cursor, limit)
            if page.status != "available":
                raise ConversationFailure("history_unavailable")
            await recheck()
            if not page.next_cursor or (page.items and page.next_cursor == cursor):
                raise ConversationFailure("invalid_response")
            return page

        # Backward reads rescan to an exclusive visible boundary. Validate the original
        # file first, even if an unrelated replacement has the same number of records.
        before = position.count if position and position.older else None
        if position and position.older:
            await read_page(position.native, 1)
            position = None
        count = position.count if position else 0
        native = position.native if position else None
        pending = PendingTools[str]()
        if position:
            for key, ref in position.pending:
                pending[key].append(ref)
        items: deque[HistoryMessage | ToolStatus] = deque(maxlen=query.limit)
        # Even an escaped control character costs at most six bytes in JSON.
        text_limit = min(16000, 110000 // (6 * query.limit))
        for _ in range(64):
            limit = query.limit - len(items) if position else 500
            page = await read_page(native, limit)
            native = page.next_cursor
            assert native is not None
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
            attempt_id=self.identity.attempt_id, items=list(items), status="ok" if items else "no_updates",
        )
        version = self._archive.version if self._archive else None
        if not position and count > len(items):
            result.older_cursor = cursors.save(source, Position(native, count - len(items), older=True, archive_version=version))
        if before is None:
            result.has_more = page.has_more
            if position and native == position.native:
                result.next_cursor = query.cursor
            else:
                pairs = tuple((key, ref) for key, refs in pending.items() for ref in refs)
                result.next_cursor = cursors.save(source, Position(native, count, pairs, archive_version=version))
        return result
