"""Assignment-scoped MCP tool call and Flow search sub-protocol."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import Field, model_validator

from app.contracts.console import Phase
from app.contracts.protocol.common import (
    ExecutionIdentity,
    ProtocolModel,
    ToolResult,
    _ExecutionCall,
)
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import VcsKind


class FlowToolArguments(ExecutionIdentity):
    flow_id: int
    attempt_id: int
    call_id: str
    arguments: dict[str, object]
    vcs_backend: VcsKind
    branch: str
    commit_sha: str
    remote_sha: str


class FlowSearchQuery(ProtocolModel):
    q: str = Field(max_length=2000, pattern=r"^[^\x00]*$")
    limit: int = Field(default=50, strict=True, ge=1, le=50)
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)


class FlowSearchCall(_ExecutionCall):
    method: Literal["server.search_flows"]
    arguments: ExecutionIdentity
    query: FlowSearchQuery


class FlowSearchItem(ProtocolModel):
    id: int
    title: str | None
    phase: Phase
    repo: str
    issue_number: int | None
    pr_number: int | None


class FlowSearchPage(ProtocolModel):
    items: list[FlowSearchItem] = Field(max_length=50)
    counts: dict[Phase, int]
    next_cursor: str | None
    has_more: bool


class FlowSearchResult(ToolResult):
    _outcome_spec = ("page", "error", "flow search requires exactly one outcome")

    method: Literal["server.search_flows"]
    page: FlowSearchPage | None = None
    error: str | None = None


class FlowToolRequest(_ExecutionCall):
    arguments: FlowToolArguments


class FlowToolErrorKind(StrEnum):
    """Stable error classes that tell a worker whether and how to retry a tool call."""

    INVALID_REQUEST = "invalid_request"
    STALE_ASSIGNMENT = "stale_assignment"
    CONFLICT = "conflict"
    AUTHORIZATION = "authorization"
    NOT_FOUND = "not_found"
    RATE_LIMITED = "rate_limited"
    TRANSIENT = "transient"
    UPSTREAM = "upstream"


class FlowToolResponse(ToolResult):
    call_id: str
    result: DeliveryReceipt | None = None
    error: str | None = None
    error_kind: FlowToolErrorKind | None = None
    retryable: bool = False
    retry_after: str | None = None

    @model_validator(mode="after")
    def _validate_outcome(self) -> FlowToolResponse:
        if (self.result is None) == (self.error is None):
            raise ValueError("Flow tool response must contain exactly one of result or error")
        if self.error is not None and self.error_kind is None:
            raise ValueError("Flow tool error requires an error kind")
        if self.error is None and (
            self.error_kind is not None or self.retryable or self.retry_after is not None
        ):
            raise ValueError("successful Flow tool response cannot contain error metadata")
        if self.retry_after is not None and not self.retryable:
            raise ValueError("Flow tool retry_after requires a retryable error")
        return self
