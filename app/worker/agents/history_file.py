"""Bounded pagination and no-follow file access for conversation history."""

import os
import stat
from dataclasses import dataclass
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
        self.query = query
        self.remaining = max_page
        self.items: list[HistoryItem] = []

    @property
    def at_limit(self) -> bool:
        return len(self.items) >= self.query.limit

    def fits(self, size: int) -> bool:
        return not self.at_limit and size <= self.remaining

    def append(self, item: HistoryItem, size: int) -> None:
        """Commit a candidate after fits(), so cached rows can be checked before decoding."""
        self.items.append(item)
        self.remaining -= size

    def finish(self, offset: int, identity: str, *, has_more: bool) -> HistoryPage:
        return HistoryPage(session_id=self.query.session_id, items=self.items, has_more=has_more,
                           next_cursor=self.query.cursor_at(offset, identity))


class LineTooLong(ConversationFailure):
    """A live row exceeded the current read bound, possibly just this scan's remainder."""

    def __init__(self) -> None:
        super().__init__("history_limit")


@dataclass
class LiveScan:
    """Track complete JSONL rows separately from the next unconsumed cursor position."""

    offset: int
    scanned: int = 0

    def exhausted(self, max_scan: int) -> bool:
        return self.scanned >= max_scan

    @staticmethod
    def preview(file: BinaryIO, bound: int) -> bytes:
        """Read one byte beyond the bound without advancing the logical cursor."""
        return file.readline(bound + 1)

    def read_complete(self, file: BinaryIO, bound: int) -> bytes | None:
        """Leave the cursor at the row start until all its public items have been accepted."""
        raw = self.preview(file, bound)
        if len(raw) > bound:
            raise LineTooLong()
        if not raw.endswith(b"\n"):
            return None
        self.scanned += len(raw)
        return raw

    def advance(self, raw: bytes) -> None:
        self.offset += len(raw)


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
