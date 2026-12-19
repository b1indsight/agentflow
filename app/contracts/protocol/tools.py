"""Assignment-scoped MCP tool call and Flow search sub-protocol."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import Field, field_validator, model_validator

from app.contracts.catalog import ModelId
from app.contracts.console import Phase
from app.contracts.conversation import HistoryItem
from app.contracts.protocol.common import (
    ExecutionIdentity,
    ProtocolModel,
    ToolResult,
    _ExecutionCall,
    call_header,
)
from app.domain.branches import validate_base_branch
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import VcsKind
from app.domain.vcs import CommitSha


class FlowToolArguments(ExecutionIdentity):
    flow_id: int
    attempt_id: int
    call_id: str
    arguments: dict[str, object]
    vcs_backend: VcsKind
    branch: str
    commit_sha: str
    remote_sha: str


class CreateFlow(ProtocolModel):
    base_branch: str | None = Field(
        default=None, description="Defaults to the source Flow's working branch. Push it first or specify a remote branch.",
    )
    model: ModelId | None = Field(default=None, description="Exact model ID from a single online coding backend.")
    task_content: str = Field(min_length=1, max_length=32768, pattern=r"^[^\x00]*$")

    @field_validator("base_branch")
    @classmethod
    def _base_branch(cls, value: str | None) -> str | None:
        return validate_base_branch(value.strip()) if value is not None else None

    @model_validator(mode="after")
    def _validate_task(self) -> CreateFlow:
        if not self.task_content.strip() or len(self.task_content.encode()) > 32768:
            raise ValueError("provide a nonblank task of at most 32 KiB")
        return self

    def to_call(self, identity: ExecutionIdentity) -> CreateFlowCall:
        return CreateFlowCall(**call_header(), method="flow.create_flow", arguments=identity, command=self)


class SendCodingCommand(ProtocolModel):
    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    instruction: str = Field(min_length=1, max_length=16000, pattern=r"^[^\x00]*$")

    @field_validator("instruction")
    @classmethod
    def _validate_instruction(cls, value: str) -> str:
        if not (instruction := value.strip()):
            raise ValueError("provide a nonblank instruction")
        return instruction

    def to_call(self, identity: ExecutionIdentity) -> SendCodingCommandCall:
        return SendCodingCommandCall(**call_header(), method="flow.send_coding_command", arguments=identity, command=self)


class ForkFlow(ProtocolModel):
    """Select an inclusive cutoff, defaulting to the latest visible message."""

    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    through: str | None = Field(default=None, min_length=1, max_length=2000, pattern=r"[^\s]")
    through_item_id: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"[^\s]")

    @model_validator(mode="after")
    def _one_selector(self) -> ForkFlow:
        if self.through is not None and self.through_item_id is not None:
            raise ValueError("choose either through or through_item_id")
        return self

    def to_call(self, identity: ExecutionIdentity) -> ForkFlowCall:
        return ForkFlowCall(**call_header(), method="flow.fork_flow", arguments=identity, command=self)


# History selection, the 60s inference budget, and settlement.
FORK_TIMEOUT_SECONDS = 110


class ForkFlowCall(_ExecutionCall):
    method: Literal["flow.fork_flow"]
    arguments: ExecutionIdentity
    command: ForkFlow


type FlowCommandOutcome = int | list[HistoryItem]
type FlowCommand = CreateFlow | SendCodingCommand | ForkFlow


class CreateFlowCall(_ExecutionCall):
    method: Literal["flow.create_flow"]
    arguments: ExecutionIdentity
    command: CreateFlow


class SendCodingCommandCall(_ExecutionCall):
    method: Literal["flow.send_coding_command"]
    arguments: ExecutionIdentity
    command: SendCodingCommand


type FlowCommandCall = CreateFlowCall | SendCodingCommandCall | ForkFlowCall


class FlowCommandResult(ToolResult):
    method: Literal["flow.create_flow", "flow.send_coding_command", "flow.fork_flow"]
    flow_id: int | None = None
    candidates: list[HistoryItem] | None = Field(
        default=None, min_length=2, max_length=100, exclude_if=lambda value: value is None,
    )
    error: str | None = None

    @model_validator(mode="after")
    def _check_result(self) -> FlowCommandResult:
        if sum(value is not None for value in (self.flow_id, self.candidates, self.error)) != 1:
            raise ValueError("flow command requires exactly one of flow_id, candidates or error")
        if self.candidates is not None and self.method != "flow.fork_flow":
            raise ValueError("only fork can return conversation matches")
        return self


class FlowSearchQuery(ProtocolModel):
    q: str = Field(max_length=2000, pattern=r"^[^\x00]*$")
    limit: int = Field(default=50, strict=True, ge=1, le=50)
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)


class FlowSearchCall(_ExecutionCall):
    method: Literal["flow.search_flows"]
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

    method: Literal["flow.search_flows"]
    page: FlowSearchPage | None = None
    error: str | None = None


class GetFlowInfo(ProtocolModel):
    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)


class FlowInfoCall(_ExecutionCall):
    method: Literal["flow.get_flow_info"]
    arguments: ExecutionIdentity
    query: GetFlowInfo


class FlowInfo(ProtocolModel):
    """The caller's current ability to merge this Flow's PR, never a grant."""
    flow_id: int
    repo: str
    branch: str | None
    base_branch: str | None
    pr_number: int | None
    head_sha: CommitSha | None = None
    base_sha: CommitSha | None = None
    checks: str | None = None
    can_merge: bool = False
    reason: str | None = None


class FlowInfoResult(ToolResult):
    _outcome_spec = ("info", "error", "flow lookup requires exactly one outcome")

    method: Literal["flow.get_flow_info"]
    info: FlowInfo | None = None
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


class MergePR(ProtocolModel):
    pr_number: int = Field(strict=True, gt=0, le=2**31-1)
    expected_head_sha: CommitSha


class MergeCall(_ExecutionCall):
    method: Literal["flow.merge_pr"]
    arguments: ExecutionIdentity
    query: MergePR


type MergeState = Literal["merged", "already_merged", "unknown", "stale", "blocked"]


class MergeOutcome(ProtocolModel):
    state: MergeState
    pr_number: int
    base_ref: str
    observed_base_ref: str | None = None
    base_sha: CommitSha | None
    head_sha: CommitSha
    merge_sha: str | None = None
    target_sha: str | None = None
    reason: str | None = None


class MergeResult(ToolResult):
    _outcome_spec = ("result", "error", "merge tool requires exactly one outcome")
    method: Literal["flow.merge_pr"]
    result: MergeOutcome | None = None
    error: str | None = None
