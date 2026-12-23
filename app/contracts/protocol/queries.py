"""Out-of-band worker query sub-protocol: conversation history, model catalog and local files."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field, field_validator

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import ConversationError, HistoryPage, SessionId
from app.contracts.files import MAX_FILE_BASE64, FileError, FileId
from app.contracts.protocol.common import ProtocolModel, ToolCall, ToolResult
from app.domain.models import CodingBackend, WorkspaceBinding


class HistoryArguments(ProtocolModel):
    # Cursor semantics stay in HistoryQuery, yielding a query error, not a disconnect.
    session_id: SessionId
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)
    end_cursor: str | None = Field(default=None, min_length=1, max_length=1024, exclude_if=lambda v: v is None)
    live_job_id: int | None = Field(default=None, gt=0, exclude_if=lambda v: v is None)
    read_only: bool = False
    limit: int = Field(default=100, ge=1, le=500)


class ConversationQuery(ToolCall):
    method: Literal["worker.history"]
    arguments: HistoryArguments


class ConversationResult(ToolResult):
    _outcome_spec = ("page", "error", "conversation result requires exactly one of page or error")

    method: Literal["worker.history"]
    page: HistoryPage | None = None
    error: ConversationError | None = None


class CatalogQuery(ToolCall):
    method: Literal["worker.model_catalog"]


class CatalogResult(ToolResult):
    method: Literal["worker.model_catalog"]
    # Missing or null means unavailable; an empty list is a successful discovery.
    catalogs: dict[CodingBackend, Annotated[list[CatalogModel], Field(max_length=1024)] | None]

    @field_validator("catalogs", mode="before")
    @classmethod
    def _fold_legacy_app_server(cls, value: object) -> object:
        if not isinstance(value, dict) or "codex-app-server" not in value:
            return value
        folded = dict(value)
        legacy = folded.pop("codex-app-server")
        if folded.get("codex") is None:
            folded["codex"] = legacy
        return folded


class FileRegister(ToolCall):
    method: Literal["server.file_register"]
    file_id: FileId


class FileQuery(ToolCall):
    method: Literal["worker.file_read"]
    binding: WorkspaceBinding | None = None
    file_id: FileId


class FileRegistered(ToolResult):
    _outcome_spec = ("link", "error", "file registration requires exactly one outcome")

    method: Literal["server.file_register"]
    link: str | None = Field(default=None, pattern=r"^/api/files/[0-9a-f]{32}$")
    error: FileError | None = None


class FileResult(ToolResult):
    _outcome_spec = ("content_base64", "error", "file result requires exactly one outcome")

    method: Literal["worker.file_read"]
    content_base64: str | None = Field(default=None, max_length=MAX_FILE_BASE64)
    error: FileError | None = None
