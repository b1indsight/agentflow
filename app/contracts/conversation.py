"""Bounded, read-only conversation contracts shared by control and workers."""

import base64
import hashlib
import json
from dataclasses import dataclass
from typing import Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    model_validator,
)

MAX_HISTORY_CONTENT = 8 * 1024 * 1024
MAX_HISTORY_TIMESTAMP = 64
MAX_HISTORY_TOOL_FIELD = 256


class ConversationModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class HistoryPosition(ConversationModel):
    """A bounded cursor scoped to its source."""

    model_config = ConfigDict(frozen=True)

    @property
    def scope(self) -> int | str:
        raise NotImplementedError

    cursor: str | None = Field(default=None, min_length=1, max_length=1024)
    read_only: bool = False
    limit: int = Field(default=100, ge=1, le=500)
    _position: tuple[int, str | None] = PrivateAttr(default=(0, None))

    @model_validator(mode="after")
    def _decode_cursor(self) -> Self:
        if self.cursor is not None:
            try:
                data = json.loads(base64.b64decode(self.cursor, altchars=b"-_", validate=True))
                if not isinstance(data, list) or len(data) != 3:
                    raise ValueError("invalid cursor shape")
                scope, offset, identity = data
                # Bind the source position to its source before accessing history.
                if (type(scope) is not type(self.scope) or scope != self.scope or type(offset) is not int or offset < 0
                        or not isinstance(identity, str) or not 1 <= len(identity) <= 256):
                    raise ValueError("invalid cursor position")
                self._position = offset, identity
            except (ValueError, TypeError) as exc:
                raise ConversationFailure("cursor_invalid") from exc
        return self

    @property
    def position(self) -> tuple[int, str | None]:
        return self._position

    def cursor_at(self, offset: int, identity: str) -> str:
        return base64.urlsafe_b64encode(json.dumps([self.scope, offset, identity]).encode()).decode()


class HistoryQuery(HistoryPosition):
    attempt_id: int = Field(strict=True, gt=0, le=2**63 - 1)

    @property
    def scope(self) -> int:
        return self.attempt_id


class AttemptHistory(ConversationModel):
    """Coverage for one page of an Attempt."""

    attempt_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    status: Literal["available", "not_found", "unsupported", "worker_unavailable", "history_unavailable"]
    starts_at_beginning: bool
    reached_end: bool

    def archive_key(self, record_id: str) -> str:
        """Preserve existing observations and order equal timestamps by numeric SQLite sequence."""
        record_id = record_id.removeprefix(f"{self.attempt_id}:")
        seq = record_id.removeprefix("recorded:")
        if record_id.startswith("recorded:") and seq.isdecimal():
            record_id = f"recorded:{seq.zfill(19)}"
        return f"worker:{self.attempt_id}:{record_id}"


class ConversationContent(ConversationModel):
    text: str = ""
    name: str | None = Field(default=None, max_length=MAX_HISTORY_TOOL_FIELD)
    arguments: str | None = None

    def byte_size(self) -> int:
        """UTF-8 content size before wire escaping."""
        return sum(len(value.encode()) for value in (self.text, self.name, self.arguments) if value)

    def check_history_limit(self) -> None:
        """Check one complete public record after redaction, independently of the wire page."""
        if self.byte_size() > MAX_HISTORY_CONTENT:
            raise ConversationFailure("history_limit")


class HistoryItem(ConversationModel):
    id: str = Field(max_length=100)
    timestamp: str | None = Field(default=None, max_length=MAX_HISTORY_TIMESTAMP)
    role: Literal["user", "assistant", "tool", "system", "developer"]
    kind: Literal["message", "tool_call", "tool_result"]
    call_id: str | None = Field(default=None, max_length=MAX_HISTORY_TOOL_FIELD)
    content: ConversationContent
    truncated: bool = False
    _anonymous_id: str | None = PrivateAttr(default=None)
    _attachments: list["Attachment"] = PrivateAttr(default_factory=list)

    @property
    def anonymous_id(self) -> str | None:
        """Use the persisted tool pairing key, deriving one only for an unpaired source ID."""
        if not self.call_id:
            return None
        return self._anonymous_id or hashlib.sha256(self.call_id.encode()).hexdigest()

    @property
    def public_role(self) -> Literal["user", "assistant"] | None:
        """Only these message bodies can cross a Flow boundary."""
        if self.kind == "message" and self.role in ("user", "assistant"):
            return self.role
        return None


@dataclass(frozen=True)
class Attachment:
    handle: str
    name: str
    media_type: str
    link: str


class HistoryRecords(ConversationModel):
    items: list[HistoryItem] = Field(default_factory=list, max_length=500)
    status: Literal["available", "not_found", "unsupported"] = "available"
    next_cursor: str | None = Field(default=None, max_length=1024)
    has_more: bool = False


class HistoryPage(HistoryRecords):
    attempt_id: int = Field(strict=True, gt=0, le=2**63 - 1)


class ConversationPage(ConversationModel):
    flow_id: int = Field(gt=0)
    items: list[HistoryItem] = Field(default_factory=list, max_length=500)
    attempts: list[AttemptHistory] = Field(default_factory=list, max_length=128)
    next_cursor: str | None = Field(default=None, max_length=2048)
    has_more: bool = False
    unavailable_reason: Literal["no_worker", "no_attempt"] | None = None

    @model_validator(mode="after")
    def _check_attempt(self) -> Self:
        if self.items and len(self.attempts) != 1:
            raise ValueError("Records must belong to a single Attempt")
        return self

ConversationError = Literal[
    "flow_not_found", "worker_unavailable", "query_timeout", "query_busy", "cursor_invalid",
    "no_attempt", "history_unavailable", "history_unreadable", "history_limit", "invalid_response",
]


class ConversationFailure(Exception):
    """Expected query failure; codes contain no filesystem paths or transcript content."""

    def __init__(self, code: ConversationError) -> None:
        super().__init__(code)
        self.code = code
