"""Bounded, read-only conversation contracts shared by control and workers."""

import base64
import hashlib
import json
from dataclasses import dataclass
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetJsonSchemaHandler,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    field_serializer,
    model_validator,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema

MAX_HISTORY_CONTENT = 8 * 1024 * 1024
MAX_HISTORY_TIMESTAMP = 64
MAX_HISTORY_TOOL_FIELD = 256
CODEX_THREAD_ID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
AMP_THREAD_PATTERN = rf"^T-{CODEX_THREAD_ID}$"
SessionId = Annotated[
    str,
    Field(pattern=rf"^(?:T-|agy-)?{CODEX_THREAD_ID}$"),
]


class ConversationModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class HistoryQuery(ConversationModel):
    """A validated single-session query; decoded source position stays local."""

    model_config = ConfigDict(frozen=True)

    session_id: SessionId
    attempt_id: int | None = Field(default=None, gt=0)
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
                session_id, offset, identity = data
                # Bind the source position to its session before accessing history.
                if (session_id != self.session_id or type(offset) is not int or offset < 0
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
        return base64.urlsafe_b64encode(json.dumps([self.session_id, offset, identity]).encode()).decode()


class SessionHistory(ConversationModel):
    """Coverage for one page, with boundaries of the underlying session scan."""

    attempt_id: int = Field(gt=0)
    session_id: SessionId
    session_generation: int = Field(ge=0)
    status: Literal["available", "not_found", "unsupported", "worker_unavailable", "history_unavailable"]
    starts_at_beginning: bool
    reached_end: bool

    def archive_key(self, record_id: str) -> str:
        """Preserve existing observations and order equal timestamps by numeric SQLite sequence."""
        prefix, separator, seq = record_id.rpartition(":recorded:")
        if separator and prefix == self.session_id and seq.isdecimal():
            record_id = f"{prefix}:recorded:{seq.zfill(19)}"
        return f"worker:{self.attempt_id}:{self.session_generation}:{record_id}"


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


class HistoryPage(ConversationModel):
    """Worker response for one session; control adds Flow/Attempt attribution."""

    session_id: SessionId
    items: list[HistoryItem] = Field(default_factory=list, max_length=500)
    status: Literal["available", "not_found", "unsupported"] = "available"
    next_cursor: str | None = Field(default=None, max_length=1024)
    has_more: bool = False


_ATTRIBUTION = ("attempt_id", "session_id", "session_generation")


class ConversationPage(ConversationModel):
    flow_id: int = Field(gt=0)
    items: list[HistoryItem] = Field(default_factory=list, max_length=500)
    sessions: list[SessionHistory] = Field(default_factory=list, max_length=128)
    next_cursor: str | None = Field(default=None, max_length=2048)
    has_more: bool = False
    unavailable_reason: Literal["no_worker", "no_session"] | None = None

    @model_validator(mode="after")
    def _check_session(self) -> Self:
        if self.items and len(self.sessions) != 1:
            raise ValueError("Records must belong to a single session")
        return self

    @field_serializer("items", mode="wrap", when_used="json")
    def _serialize_items(self, items: list[HistoryItem], handler: SerializerFunctionWrapHandler):
        """Keep attribution on each HTTP record without copying it into worker history."""
        if not items:
            return []
        attribution = self.sessions[0].model_dump(include=set(_ATTRIBUTION))
        return [row | attribution for row in handler(items)]

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: CoreSchema, handler: GetJsonSchemaHandler) -> JsonSchemaValue:
        """Describe the extra HTTP fields without changing the worker's HistoryItem schema."""
        page = handler(schema)
        if handler.mode == "serialization":
            fields = page["properties"]
            item = handler.resolve_ref_schema(fields["items"]["items"])
            session = handler.resolve_ref_schema(fields["sessions"]["items"])
            attribution = {key: session["properties"][key] for key in _ATTRIBUTION}
            fields["items"]["items"] = {
                **item, "properties": item["properties"] | attribution,
                "required": [*item["required"], *_ATTRIBUTION],
            }
        return page


ConversationError = Literal[
    "flow_not_found", "worker_unavailable", "query_timeout", "query_busy", "cursor_invalid",
    "no_session", "history_unavailable", "history_unreadable", "history_limit", "invalid_response",
]


class ConversationFailure(Exception):
    """Expected query failure; codes contain no filesystem paths or transcript content."""

    def __init__(self, code: ConversationError) -> None:
        super().__init__(code)
        self.code = code
