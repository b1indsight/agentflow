"""Assignment-scoped MCP tool call and Flow search sub-protocol."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator

from app.contracts.catalog import ModelId
from app.contracts.console import Phase, Scheduling, StartWait
from app.contracts.conversation import HistoryItem
from app.contracts.files import MAX_FILE_BASE64, FileError, FileId
from app.contracts.protocol.common import (
    ExecutionIdentity,
    ProtocolModel,
    ToolCall,
    ToolResult,
    _ExecutionCall,
    call_header,
)
from app.contracts.turn import IdentityRef
from app.domain.branches import validate_base_branch
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import VcsKind
from app.domain.vcs import CommitSha


class OpenPR(ProtocolModel):
    title: str
    body: str
    review_recipients: list[IdentityRef] | None = Field(
        default=None, description="Omit for configured reviewers and the target branch Flow. "
        "A list replaces both defaults. [] disables requests. Review grants no merge rights.",
    )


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
    notify: list[IdentityRef] = Field(default_factory=list, exclude_if=lambda refs: not refs)
    depends_on: list[Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]] = Field(
        default_factory=list, exclude_if=lambda ids: not ids,
        description="Existing Flow IDs in this repository. Wait for all before first start. "
        "Choose a base_branch containing all merged changes.",
    )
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
        if len(self.depends_on) != len(set(self.depends_on)):
            raise ValueError("duplicate dependency")
        if not self.task_content.strip() or len(self.task_content.encode()) > 32768:
            raise ValueError("provide a nonblank task of at most 32 KiB")
        return self

    def to_call(self, identity: ExecutionIdentity, *, message_id: str | None = None) -> CreateFlowCall:
        return CreateFlowCall(**call_header(message_id), method="flow.create_flow", arguments=identity, command=self)


class SendCodingCommand(ProtocolModel):
    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    notify: list[IdentityRef] = Field(default_factory=list, exclude_if=lambda refs: not refs)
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
    notify: list[IdentityRef] = Field(default_factory=list, exclude_if=lambda refs: not refs)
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


class ConfirmCompletion(ProtocolModel):
    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)

    def to_call(self, identity: ExecutionIdentity) -> ConfirmCompletionCall:
        return ConfirmCompletionCall(**call_header(), method="flow.confirm_completion", arguments=identity, command=self)


class ConfirmCompletionCall(_ExecutionCall):
    method: Literal["flow.confirm_completion"]
    arguments: ExecutionIdentity
    command: ConfirmCompletion


class CompletionReceipt(ProtocolModel):
    flow_id: int
    status: Literal["waiting", "archived"]
    remaining: int = Field(ge=0)


type FlowCommandOutcome = int | list[HistoryItem] | CompletionReceipt
type FlowCommand = CreateFlow | SendCodingCommand | ConfirmCompletion | ForkFlow


FLOW_COMMANDS: dict[str, tuple[type[FlowCommand], str]] = {
    "create_flow": (CreateFlow, "Create a child Flow. Returns flow_id immediately even when waiting for depends_on."),
    "fork_flow": (
        ForkFlow,
        (
            "Summarize requirements and start a child of the calling Flow on the source's original base branch. "
            "The child starts without waiting for either Flow to finish. "
            "Use the recorded starting commit when available. "
            "Only the source Flow's current Attempt is available. Defaults to its latest message. "
            "Use through for an inclusive literal excerpt. If ambiguous, ask the user "
            "to choose, then replace through with through_item_id. A unique selection waits for creation and returns flow_id."
        ),
    ),
    "confirm_completion": (
        ConfirmCompletion,
        ("Accept all no-PR results activated for this creator from a direct child. "
         "Only archived means complete. waiting preserves outstanding results and work."),
    ),
    "send_coding_command": (
        SendCodingCommand,
        "Queue a coding instruction by Flow ID, including across repositories and installations. Returns flow_id.",
    ),
}


def flow_tool_names(*, allow_open_pr: bool = True, allow_commands: bool = True) -> list[str]:
    """List the MCP capabilities shared by the coding client and assignment server."""
    names: list[str] = []
    if allow_open_pr:
        names.extend(("open_pr", "search_flows"))
    if allow_commands:
        names.extend(("register_file", "read_file", "share_file", "read_flow_history", "get_flow_info", "merge_pr", *FLOW_COMMANDS))
    return names


class CreateFlowCall(_ExecutionCall):
    method: Literal["flow.create_flow"]
    arguments: ExecutionIdentity
    command: CreateFlow


class SendCodingCommandCall(_ExecutionCall):
    method: Literal["flow.send_coding_command"]
    arguments: ExecutionIdentity
    command: SendCodingCommand


type FlowCommandCall = CreateFlowCall | SendCodingCommandCall | ConfirmCompletionCall | ForkFlowCall


class RegisterFile(ProtocolModel):
    path: str = Field(min_length=1, max_length=4096)


class ReadFile(ProtocolModel):
    file_ref: FileId


class ShareFile(ProtocolModel):
    file_ref: FileId
    target_flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    revoke: bool = Field(default=False, strict=True)


class ShareFileCall(ToolCall):
    method: Literal["flow.share_file"]
    arguments: ExecutionIdentity
    query: ShareFile


class ShareOutcome(ProtocolModel):
    target_flow_id: int
    target_attempt_id: int | None = None
    granted: bool


class ShareFileResult(ToolResult):
    _outcome_spec = ("outcome", "error", "expected grant outcome or error")
    method: Literal["flow.share_file"]
    outcome: ShareOutcome | None = None
    error: FileError | None = None


class RegisterFileCall(ToolCall):
    method: Literal["flow.register_file"]
    arguments: ExecutionIdentity
    file_id: FileId


class ReadFileCall(ToolCall):
    method: Literal["flow.read_file"]
    arguments: ExecutionIdentity
    file_ref: FileId


class RegisterFileResult(ToolResult):
    _outcome_spec = ("file_ref", "error", "expected file reference or error")
    method: Literal["flow.register_file"]
    file_ref: FileId | None = None
    error: FileError | None = None


class ReadFileResult(ToolResult):
    _outcome_spec = ("content_base64", "error", "expected content or error")
    method: Literal["flow.read_file"]
    content_base64: str | None = Field(default=None, max_length=MAX_FILE_BASE64)
    error: FileError | None = None


type FlowCall = ShareFileCall | RegisterFileCall | ReadFileCall | FlowCommandCall | FlowSearchCall | FlowHistoryCall | FlowInfoCall | MergeCall


class FlowCommandResult(ToolResult):
    method: Literal["flow.create_flow", "flow.send_coding_command", "flow.fork_flow", "flow.confirm_completion"]
    completion: CompletionReceipt | None = Field(default=None, exclude_if=lambda value: value is None)
    flow_id: int | None = None
    candidates: list[HistoryItem] | None = Field(
        default=None, min_length=2, max_length=100, exclude_if=lambda value: value is None,
    )
    error: str | None = None

    @model_validator(mode="after")
    def _check_result(self) -> FlowCommandResult:
        if sum(value is not None for value in (self.flow_id, self.candidates, self.completion, self.error)) != 1:
            raise ValueError("flow command requires exactly one outcome")
        if self.error is None and (self.completion is not None) != (self.method == "flow.confirm_completion"):
            raise ValueError("completion receipt requires a confirmation call")
        if self.candidates is not None and self.method != "flow.fork_flow":
            raise ValueError("only fork can return conversation matches")
        return self


class FlowHistoryQuery(ProtocolModel):
    flow_id: int = Field(strict=True, gt=0, le=2**63 - 1)
    limit: int = Field(default=20, strict=True, ge=1, le=100)
    cursor: str | None = Field(default=None, min_length=1, max_length=128)


class FlowHistoryCall(ToolCall):
    """Separately scheduled read. The service fences the caller before and after worker I/O."""

    method: Literal["flow.read_flow_history"]
    arguments: ExecutionIdentity
    query: FlowHistoryQuery


class HistoryMessage(ProtocolModel):
    kind: Literal["message"] = "message"
    role: Literal["user", "assistant"]
    text: str
    truncated: bool


class ToolStatus(ProtocolModel):
    kind: Literal["tool"] = "tool"
    ref: str
    status: Literal["not_complete", "completed"]


class FlowHistoryPage(ProtocolModel):
    status: Literal["ok", "no_updates", "no_session", "worker_unavailable", "history_unavailable"]
    attempt_id: int
    items: list[HistoryMessage | ToolStatus] = Field(default_factory=list, max_length=100)
    older_cursor: str | None = None
    next_cursor: str | None = None
    has_more: bool = False


class FlowHistoryResult(ToolResult):
    _outcome_spec = ("page", "error", "flow history requires exactly one outcome")

    method: Literal["flow.read_flow_history"]
    page: FlowHistoryPage | None = None
    error: str | None = None


class FlowSearchQuery(ProtocolModel):
    q: str = Field(max_length=2000, pattern=r"^[^\x00]*$")
    limit: int = Field(default=50, strict=True, ge=1, le=50)
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)


class FlowSearchCall(_ExecutionCall):
    method: Literal["flow.search_flows"]
    arguments: ExecutionIdentity
    query: FlowSearchQuery


class FlowSearchItem(ProtocolModel):
    child_flow_ids: list[int] = Field(default_factory=list)
    depends_on: list[int] = Field(default_factory=list)
    start_wait: StartWait | None = None
    scheduling: Scheduling | None = None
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
