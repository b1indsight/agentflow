"""Bounded pagination and no-follow file access for conversation history."""

import os
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO

from pydantic import Field

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
)
from app.worker.workspace.prompts import history_text

MAX_LINE = 256 * 1024
MAX_SCAN = 8 * 1024 * 1024
MAX_PAGE = 256 * 1024
MAX_LOCAL_FILES = 16
MASKED = "[masked]"


def check_boundary(offset: int, preceding: bytes) -> None:
    """Check the byte before a resume position, including an already-read anchor prefix."""
    if offset and not preceding.endswith(b"\n"):
        raise ConversationFailure("cursor_invalid")


class HistoryPageBuilder:
    """Count projected items or stored rows without consuming a rejected candidate."""

    def __init__(self, query: HistoryQuery, max_page: int) -> None:
        self._query = query
        self._remaining = max_page
        self._items: list[HistoryItem] = []

    @property
    def at_limit(self) -> bool:
        return len(self._items) >= self._query.limit

    def try_append(self, item: HistoryItem | bytes) -> bool:
        """Charge a fitted item or an entire cached HistoryItem row, including its newline."""
        size = len(item) if isinstance(item, bytes) else fit_history_item(item)
        if self.at_limit or size > self._remaining:
            return False
        # Do not validate a cached row that belongs to the next page.
        self._items.append(HistoryItem.model_validate_json(item) if isinstance(item, bytes) else item)
        self._remaining -= size
        return True

    def finish(self, offset: int, identity: str, *, has_more: bool) -> HistoryPage:
        return HistoryPage(session_id=self._query.session_id, items=self._items, has_more=has_more,
                           next_cursor=self._query.cursor_at(offset, identity))


def complete_offset(file: BinaryIO) -> int:
    """Find the last complete record without decoding the history prefix."""
    size = os.fstat(file.fileno()).st_size
    if size == 0:
        return 0
    file.seek(size - 1)
    if file.read(1) == b"\n":
        return size
    start = max(0, size - MAX_SCAN - 1)
    file.seek(start)
    data = file.read(size - start)
    if len(data) != size - start:
        raise ConversationFailure("history_unreadable")
    boundary = data.rfind(b"\n") + 1
    if not boundary and start:
        raise ConversationFailure("history_limit")
    return start + boundary


class LiveScan:
    """Iterate over complete rows, keeping the cursor on a row until the caller resumes."""

    def __init__(self, file: BinaryIO, max_scan: int, end: int | None = None) -> None:
        self._file = file
        self.offset = file.tell()
        self._end = end
        if end is not None and self.offset > end:
            raise ConversationFailure("cursor_invalid")
        self._stop = self.offset + max_scan if end is None else min(end, self.offset + max_scan)
        self.has_more = False

    def rows(self, limit: int, *, limit_by_remaining: bool = False) -> Iterator[bytes]:
        """Use a fixed per-row bound or deduct consumed bytes from a shared read budget."""
        start = self.offset
        while self.offset < self._stop:
            bound = limit - (self.offset - start) if limit_by_remaining else limit
            raw = self._file.readline(bound + 1)
            if self._end is not None and (self.offset + len(raw) > self._end or not raw):
                raise ConversationFailure("cursor_invalid")
            if len(raw) > bound:
                if limit_by_remaining and self.offset > start:
                    # Retry this row with a fresh budget on the next page.
                    self.has_more = True
                    return
                raise ConversationFailure("history_limit")
            if not raw.endswith(b"\n"):
                if self._end is not None:
                    raise ConversationFailure("cursor_invalid")
                return
            yield raw
            self.offset += len(raw)

        if self._end is not None:
            self.has_more = self.offset < self._end
            return
        # A row beyond the full shared budget must surface as an error on the next page.
        preview = self._file.readline(limit + 1)
        self.has_more = preview.endswith(b"\n") or (limit_by_remaining and len(preview) > limit)


def masked_message(item_id: str, timestamp: str | None = None) -> HistoryItem:
    """Preserve a record's position without attributing unknown content to a participant."""
    if not isinstance(timestamp, str) or len(timestamp) > 64:
        timestamp = None
    return HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                       content=ConversationContent(text=MASKED))


class LocalFileItem(HistoryItem):
    """Only worker-generated spans may register files from non-Markdown content."""

    file_spans: dict[tuple[int, int], Path] = Field(exclude=True)


def fit_history_item(item: HistoryItem, budget: int = MAX_PAGE) -> int:
    """Fit one item on an empty page, counting UTF-8, JSON escaping and metadata."""
    def size() -> int:
        return len(item.model_dump_json().encode())

    original_size = size()
    if original_size <= budget:
        return original_size
    item.truncated = True
    arguments = item.content.arguments is not None
    value = (item.content.arguments or "") if arguments else item.content.text

    def shorten(limit: int) -> None:
        preview = history_text(value, limit, user_message=item.role == "user")
        if arguments:
            item.content.arguments = preview
        else:
            item.content.text = preview

    low, high = 0, min(len(value), budget)
    while low < high:
        mid = (low + high + 1) // 2
        shorten(mid)
        if size() <= budget:
            low = mid
        else:
            high = mid - 1
    shorten(low)
    return size()


def open_history_file(root: Path, path: Path) -> BinaryIO:
    # Resolve each component with no-follow opens: checking resolve() alone has a
    # race if a writable directory is replaced by a symlink between check and open.
    parts = path.relative_to(root).parts
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        descriptor = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    finally:
        os.close(directory)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise ConversationFailure("history_unreadable")
    return os.fdopen(descriptor, "rb")
