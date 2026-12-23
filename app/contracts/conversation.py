"""Bounded, read-only conversation contracts shared by control and workers."""

import base64
import json
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

CODEX_THREAD_ID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
AMP_THREAD_PATTERN = rf"^T-{CODEX_THREAD_ID}$"
SessionId = Annotated[
    str,
    Field(pattern=rf"^(?:T-|agy-)?{CODEX_THREAD_ID}$"),
]


def session_backend(session_id: str) -> Literal["amp", "agy", "codex"]:
    """Resolve the namespace of a validated native session ID."""
    if session_id.startswith("T-"):
        return "amp"
    return "agy" if session_id.startswith("agy-") else "codex"


class ConversationModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class JobHistoryRange(ConversationModel):
    """Native interval. Only a newly created session can start without a cursor."""

    session_id: SessionId
    start: str | None = Field(default=None, min_length=1, max_length=1024)
    end: str | None = Field(default=None, min_length=1, max_length=1024)


class HistoryQuery(ConversationModel):
    """A validated single-session query; decoded source position stays local."""

    model_config = ConfigDict(frozen=True)

    session_id: SessionId
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)
    end_cursor: str | None = Field(default=None, min_length=1, max_length=1024, exclude_if=lambda v: v is None)
    live_job_id: int | None = Field(default=None, gt=0, exclude_if=lambda v: v is None)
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

    @property
    def end_position(self) -> tuple[int, str] | None:
        """Decode the exclusive boundary using the same session binding as continuation."""
        if self.end_cursor is None:
            return None
        end, identity = HistoryQuery(session_id=self.session_id, cursor=self.end_cursor).position
        if identity is None or end < self.position[0]:
            raise ConversationFailure("cursor_invalid")
        return end, identity

    def cursor_at(self, offset: int, identity: str) -> str:
        return base64.urlsafe_b64encode(json.dumps([self.session_id, offset, identity]).encode()).decode()


class SessionHistory(ConversationModel):
    """Coverage for one page, with boundaries of the underlying session scan."""

    attempt_id: int = Field(gt=0)
    session_id: SessionId
    session_generation: int = Field(ge=0)
    status: Literal["available", "not_found", "unsupported", "worker_unavailable"]
    starts_at_beginning: bool
    reached_end: bool


class ConversationContent(ConversationModel):
    text: str = ""
    name: str | None = Field(default=None, max_length=256)
    arguments: str | None = None


class HistoryItem(ConversationModel):
    id: str = Field(max_length=100)
    timestamp: str | None = Field(default=None, max_length=64)
    role: Literal["user", "assistant", "tool", "system", "developer"]
    kind: Literal["message", "tool_call", "tool_result"]
    call_id: str | None = Field(default=None, max_length=256)
    content: ConversationContent
    truncated: bool = False

    @property
    def public_role(self) -> Literal["user", "assistant"] | None:
        """Only these message bodies can cross a Flow boundary."""
        if self.kind == "message" and self.role in ("user", "assistant"):
            return self.role
        return None


class HistoryPage(ConversationModel):
    """Worker response for one session; control adds Flow/Attempt attribution."""

    session_id: SessionId
    snapshot_end: str | None = Field(default=None, max_length=1024, exclude_if=lambda v: v is None)
    items: list[HistoryItem] = Field(default_factory=list, max_length=500)
    status: Literal["available", "not_found", "unsupported"] = "available"
    next_cursor: str | None = Field(default=None, max_length=1024)
    has_more: bool = False


class ConversationItem(HistoryItem):
    attempt_id: int = Field(gt=0)
    session_id: SessionId
    session_generation: int = Field(ge=0)


class ConversationPage(ConversationModel):
    flow_id: int = Field(gt=0)
    items: list[ConversationItem] = Field(default_factory=list, max_length=500)
    sessions: list[SessionHistory] = Field(default_factory=list, max_length=128)
    next_cursor: str | None = Field(default=None, max_length=2048)
    has_more: bool = False
    unavailable_reason: Literal["no_worker", "no_session"] | None = None


ConversationError = Literal[
    "flow_not_found", "worker_unavailable", "query_timeout", "query_busy", "cursor_invalid",
    "no_session", "history_unavailable", "history_unreadable", "history_limit", "invalid_response",
]


class ConversationFailure(Exception):
    """Expected query failure; codes contain no filesystem paths or transcript content."""

    def __init__(self, code: ConversationError) -> None:
        super().__init__(code)
        self.code = code
