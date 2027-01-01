"""Bounded pagination and no-follow file access for conversation history."""

import os
import re
import stat
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO
from urllib.parse import unquote, urlsplit

from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, field_validator

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
)
from app.contracts.turn_content import history_text
from app.domain.models import CodingOutput
from app.worker.history_redaction import FILE_URL
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.transfer import InlineMedia
from app.worker.workspace.filesystem import open_directory

MAX_LINE = 256 * 1024
MAX_SCAN = 8 * 1024 * 1024
MAX_PAGE = 256 * 1024
MAX_LOCAL_FILES = 16
MASKED = "[masked]"


def assistant_text(text: str) -> str:
    """Unwrap the public reply before redaction, clipping and Markdown file registration."""
    if not text.lstrip().startswith("{"):
        return text
    try:
        result = CodingOutput.model_validate_json(text, strict=True)
    except ValidationError:
        return text
    body = result.summary
    if result.finish and result.finish.message != body:
        body = f"{result.finish.message}\n\n{body}"
    if result.input_request:
        body += f"\n\n{result.input_request}"
    return body


def read_only_item(item: HistoryItem, *, codex: bool) -> HistoryItem:
    """Return only visible fields, using the stored pairing key for recorded tool calls."""
    content = item.content if item.public_role else ConversationContent()
    if codex and item.public_role:
        content = ConversationContent(text=FILE_URL.sub(lambda m: "*" * len(m.group()), content.text))
    visible = HistoryItem(id=item.id, role=item.role, kind=item.kind, timestamp=item.timestamp,
                          truncated=item.truncated, call_id=item.anonymous_id, content=content)
    # Codex sizes this view before the history reader applies the same policy at the output boundary.
    visible._anonymous_id = visible.call_id
    return visible


class AmpAttachmentURL(BaseModel):
    """A remote file identity; media-source fragments never grant local file access."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    url: str

    @field_validator("url")
    @classmethod
    def canonical_url(cls, value: str) -> str:
        url = value.split("#", 1)[0]
        match = re.fullmatch(
            r"https://ampcode\.com/user-content/(?:attachments|temporary-files)/[0-9a-f]{64}-"
            r"((?:[A-Za-z0-9._~-]|%[0-9A-Fa-f]{2})+)", url,
        )
        if len(url) > 1024 or match is None:
            raise ValueError("invalid Amp attachment URL")
        name = unquote(match[1], errors="strict")
        if name in {".", ".."} or re.search(r"[/\\\x00-\x1f\x7f\u202a-\u202e\u2066-\u2069]", name):
            raise ValueError("invalid Amp attachment name")
        return url

    @property
    def name(self) -> str:
        return unquote(urlsplit(self.url).path.rsplit("/", 1)[1][65:])


class HistoryReaders:
    """Hold each permit in the I/O thread even when the caller cancels to_thread."""

    def __init__(self) -> None:
        self._slots = threading.BoundedSemaphore(2)

    @contextmanager
    def reader(self) -> Iterator[None]:
        if not self._slots.acquire(blocking=False):
            raise ConversationFailure("query_busy")
        try:
            yield
        finally:
            self._slots.release()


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


def masked_message(item_id: str, timestamp: str | None = None) -> HistoryItem:
    """Preserve a record's position without attributing unknown content to a participant."""
    if not isinstance(timestamp, str) or len(timestamp) > 64:
        timestamp = None
    return HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                       content=ConversationContent(text=MASKED))


class LocalFileItem(HistoryItem):
    """Only worker-generated spans may register files from non-Markdown content."""

    file_spans: dict[tuple[int, int], InlineMedia] = Field(exclude=True)
    # URL decoding during registration can expose a credential absent from the Markdown.
    file_secrets: tuple[SecretStr, ...] = Field(default=(), exclude=True, repr=False)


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
    with open_directory(root, path.parent) as directory:
        descriptor = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise ConversationFailure("history_unreadable")
    return os.fdopen(descriptor, "rb")
