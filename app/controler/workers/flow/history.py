"""Bounded public history windows for an authorized, single-Attempt MCP read."""

import secrets
import time
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from app.contracts.conversation import ConversationFailure, HistoryItem
from app.contracts.protocol.tools import (
    FlowHistoryPage,
    FlowHistoryQuery,
    HistoryMessage,
    ToolStatus,
)
from app.controler.workers.conversation import ConversationService
from app.controler.workers.flow.fork_history import PendingTools, public_message
from app.domain.models import FlowExecution


@dataclass(frozen=True)
class HistorySource:
    caller_job: int
    attempt_id: int
    execution: FlowExecution
    generation: int
    session_id: str | None


@dataclass
class Position:
    native: str
    count: int
    pending: tuple[tuple[str, str], ...] = ()
    older: bool = False


def visible_item(
    item: HistoryItem, pending: PendingTools[str], index: int, text_limit: int,
) -> HistoryMessage | ToolStatus | None:
    if item.kind == "tool_call":
        ref = f"t{index}"
        if item.call_id:
            pending[item.call_id].append(ref)
        return ToolStatus(ref=ref, status="not_complete")
    if (finished := pending.finish(item)) is not None:
        return ToolStatus(ref=finished, status="completed")
    text = public_message(item)
    if text.strip() and item.role in ("user", "assistant"):
        return HistoryMessage(role=item.role, text=text[:text_limit], truncated=item.truncated or len(text) > text_limit)
    return None


class HistoryWindows:
    """Only cursor positions and anonymous pairings survive a read. Never cache a transcript."""

    def __init__(self) -> None:
        self._positions: OrderedDict[str, tuple[float, HistorySource, Position]] = OrderedDict()

    def _save(self, source: HistorySource, position: Position) -> str:
        now = time.monotonic()
        while self._positions and (len(self._positions) >= 1024 or next(iter(self._positions.values()))[0] <= now):
            self._positions.popitem(last=False)
        key = secrets.token_urlsafe(24)
        self._positions[key] = (now + 900, source, position)
        return key

    async def read(
        self, service: ConversationService, query: FlowHistoryQuery, source: HistorySource,
        recheck: Callable[[], Awaitable[None]],
    ) -> FlowHistoryPage:
        position = None
        if query.cursor:
            saved = self._positions.get(query.cursor)
            if not saved or saved[0] <= time.monotonic() or saved[1] != source:
                raise ConversationFailure("cursor_invalid")
            position = saved[2]
        if not source.session_id:
            return FlowHistoryPage(status="no_session", attempt_id=source.attempt_id)
        owner = source.execution.worker_id
        sid = source.session_id
        # Backward reads rescan to an exclusive visible boundary. Validate the original
        # file first, even if an unrelated replacement has the same number of records.
        before = position.count if position and position.older else None
        if position and position.older:
            await service.session_page(owner, sid, position.native, limit=1, read_only=True)
            await recheck()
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
            page = await service.session_page(owner, sid, native, limit=limit, read_only=True)
            await recheck()
            if not page.next_cursor or (page.items and page.next_cursor == native):
                raise ConversationFailure("invalid_response")
            native = page.next_cursor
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
        result = FlowHistoryPage(attempt_id=source.attempt_id, items=list(items), status="ok" if items else "no_updates")
        if not position and count > len(items):
            result.older_cursor = self._save(source, Position(native, count - len(items), older=True))
        if before is None:
            result.has_more = page.has_more
            if position and native == position.native:
                result.next_cursor = query.cursor
            else:
                pairs = tuple((key, ref) for key, refs in pending.items() for ref in refs)
                result.next_cursor = self._save(source, Position(native, count, pairs))
        return result
