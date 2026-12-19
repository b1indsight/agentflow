"""Limits and no-follow file access for native JSONL conversation logs."""

import os
import stat
from pathlib import Path
from typing import BinaryIO

from pydantic import Field

from app.contracts.conversation import ConversationContent, ConversationFailure, HistoryItem
from app.worker.workspace.prompts import history_text

MAX_LINE = 256 * 1024
MAX_SCAN = 8 * 1024 * 1024
MAX_PAGE = 256 * 1024
MAX_LOCAL_FILES = 16
MASKED = "[masked]"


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
