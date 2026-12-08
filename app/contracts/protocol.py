"""Versioned messages exchanged by the control plane and remote workers."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, Self, TypedDict, get_args
from uuid import UUID, uuid4, uuid5

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    SecretStr,
    StrictBool,
    Tag,
    TypeAdapter,
    field_serializer,
    field_validator,
    model_validator,
)

from app.contracts.catalog import CatalogModel
from app.contracts.console import Phase
from app.contracts.conversation import ConversationError, HistoryPage, SessionId
from app.contracts.files import MAX_FILE_BASE64, FileError, FileId
from app.contracts.input_images import InputImage
from app.domain.delivery_models import DeliveryReceipt
from app.domain.inference_models import (
    InferenceCapability,
    InferenceFailure,
    InferenceOutput,
    InferenceTask,
    SkillCommit,
    SkillName,
)
from app.domain.jobs import CodingPurpose
from app.domain.models import (
    MAX_WORKSPACE_DIFF_BYTES,
    CodingBackend,
    CodingOutput,
    Job,
    JobState,
    VcsKind,
    WorkspaceBinding,
    WorkspaceDiff,
    WorkspaceInventory,
)

PROTOCOL_VERSION: Literal[46] = 46
MAX_PAYLOAD_ITEMS = 32
MessageId = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]
ConnectionEpoch = Annotated[str, Field(strict=True, min_length=1, max_length=64)]
_ID_NAMESPACE = UUID("46ebd500-2f34-463f-b746-f5c03b53b0ac")


class ProtocolModel(BaseModel):
    """Strict protocol base so malformed remote input fails at the trust boundary."""

    model_config = ConfigDict(extra="forbid")


class WorkspaceInitTask(ProtocolModel):
    kind: Literal["workspace_init"] = "workspace_init"
    flow_id: int = Field(gt=0)
    attempt_id: int
    repo: str
    base_branch: str


InstalledSkillName = Annotated[str, Field(strict=True, min_length=1, max_length=64)]


class SkillCandidate(ProtocolModel):
    """Optional shared skill metadata reported by workspace initialization for selection."""

    name: SkillName
    description: str = Field(min_length=1, max_length=1024)
    allowed_tools: str = Field(default="", max_length=512, exclude_if=lambda value: not value)


class WorkspaceSkillCatalog(ProtocolModel):
    """Worker-discovered optional skills and workspace context pinned to one snapshot."""

    snapshot_sha: SkillCommit
    candidates: list[SkillCandidate] = Field(default_factory=list, max_length=128)
    installed_skills: list[InstalledSkillName] = Field(
        default_factory=list, max_length=128, exclude_if=lambda value: not value,
    )
    vcs: VcsKind | None = Field(default=None, exclude_if=lambda value: value is None)


class SkillSelection(ProtocolModel):
    """Controller-validated optional skill choices to link locally before initial coding."""

    snapshot_sha: SkillCommit
    skills: list[SkillName] = Field(default_factory=list, max_length=128)


class WorkspaceInitResult(ProtocolModel):
    kind: Literal["workspace_init"] = "workspace_init"
    skills: WorkspaceSkillCatalog | None = Field(default=None, exclude_if=lambda value: value is None)


class CodingTask(ProtocolModel):
    purpose: CodingPurpose = "code"
    pr_number: int | None = Field(default=None, gt=0)

    kind: Literal["coding"] = "coding"
    coding_agent: CodingBackend | None = Field(default=None, exclude_if=lambda value: value is None)
    flow_id: int = Field(gt=0)
    attempt_id: int
    repo: str
    issue_number: int | None
    task_content: str
    images: list[InputImage] = Field(default_factory=list, exclude_if=lambda value: not value)
    branch: str
    base_branch: str = "main"
    remote: str = "origin"
    resume_session_id: str | None = Field(default=None, exclude_if=lambda v: v is None)
    previous_head_sha: str | None = Field(default=None, exclude_if=lambda v: v is None)
    skill_selection: SkillSelection | None = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="after")
    def _answer_requires_pr(self) -> Self:
        if self.purpose == "answer" and self.pr_number is None:
            raise ValueError("answer turns require an existing PR")
        return self


class PushSecret(ProtocolModel):
    """Wire-only Git credential whose normal repr remains redacted."""

    token: SecretStr = Field(min_length=1)
    repository: str
    expires_at: datetime
    bot_login: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9-]*\[bot\]$")
    bot_user_id: int = Field(gt=0)

    @field_serializer("token", when_used="json")
    def _serialize_token(self, token: SecretStr) -> str:
        return token.get_secret_value()


class AssignmentSecret(ProtocolModel):
    push: PushSecret


class ArchiveIdentity(ProtocolModel):
    """Frozen ownership and delivery facts shared by cleanup commands and receipts."""

    flow_id: int = Field(gt=0)
    attempt_id: int = Field(gt=0)
    repo: str
    worker_id: str
    delivery_version: int = Field(ge=0)


class ArchiveTask(ArchiveIdentity):
    kind: Literal["archive"] = "archive"


ExecutionTask = Annotated[
    WorkspaceInitTask | CodingTask | ArchiveTask,
    Field(discriminator="kind"),
]


class CodingTaskResult(ProtocolModel):
    # Omit absent counts to preserve the digest of historical receipts.
    workspace_diff: WorkspaceDiff | None = Field(default=None, exclude_if=lambda value: value is None)


class InitialTaskResult(CodingTaskResult):
    """Original combined-job receipt, including its historical digest."""

    session_id: str | None
    last_message: str
    exit_code: int
    failure_stage: str | None = None
    failure_detail: str | None = None
    vcs_backend: VcsKind | None = None
    branch: str | None = None
    commit_sha: str | None = None
    remote_sha: str | None = None
    pushed: bool = False
    open_pr_call_id: str | None = None
    delivery_receipt: DeliveryReceipt | None = None
    input_request: str | None = Field(default=None, min_length=1, max_length=4000, exclude_if=lambda v: v is None)
    kind: Literal["initial"] = "initial"


class CodingResult(CodingTaskResult):
    """One worker-verified coding turn, identified by the enclosing assignment."""
    session_id: str | None
    last_message: str
    exit_code: int
    output: CodingOutput | None = None
    failure_stage: str | None = None
    failure_detail: str | None = None
    branch: str | None = None
    commit_sha: str | None = None
    remote_sha: str | None = None
    baseline_sha: str | None = None
    delivery_receipt: DeliveryReceipt | None = None
    input_request: str | None = Field(default=None, min_length=1, max_length=4000)


class ArchiveResult(ArchiveIdentity):
    kind: Literal["archive"] = "archive"
    cleanup: Literal["released", "removed", "already_absent"]


def execution_result_kind(value: object) -> str | None:
    if isinstance(value, CodingResult):
        return "coding"
    return value.get("kind", "coding") if isinstance(value, dict) else getattr(value, "kind", None)


ExecutionResult = Annotated[
    Annotated[WorkspaceInitResult, Tag("workspace_init")] | Annotated[CodingResult, Tag("coding")]
    | Annotated[ArchiveResult, Tag("archive")],
    Discriminator(execution_result_kind),
]


class HistoricalArchiveResult(ArchiveResult):
    """Preserve the original digest when replaying archive receipts written before v41."""

    repo_identity: str


class RecoveryDescriptor(ProtocolModel):
    job_id: int
    assignment_token: str
    state: Literal["received", "started", "succeeded", "failed"]
    result_digest: str | None = None
    stop_request_id: str | None = None
    executor_active: bool = False
    archive_resume: bool = False


class ExecutionIdentity(ProtocolModel):
    """Identity of one Job claim across messages and reconnections."""

    job_id: int
    assignment_token: str


class RecoveryDecision(ExecutionIdentity):
    action: Literal["resume", "replay"]


class Succeeded(ExecutionIdentity):
    """Durable terminal data; never a standalone wire message."""

    type: Literal["succeeded"] = "succeeded"
    result: ExecutionResult | InitialTaskResult | HistoricalArchiveResult


class Failed(ExecutionIdentity):
    type: Literal["failed"] = "failed"
    error: str


class StopFence(ProtocolModel):
    request_id: str
    flow_id: int
    job_id: int
    assignment_token: str


class ExecutionStopped(StopFence):
    """Durable evidence of stopped execution, without delivery metadata."""

    execution_nonce: str = Field(min_length=1, max_length=128)


class MissingExecution(StopFence):
    """Stop result for an assignment the worker has not received."""

    outcome: Literal["not_received"]


TerminalPayload = Annotated[Succeeded | Failed, Field(discriminator="type")]


def _terminal_content(message: TerminalPayload | Mapping[str, object]) -> bytes:
    receipt = message.model_dump(mode="json") if isinstance(message, (Succeeded, Failed)) else message
    content = {k: v for k, v in receipt.items() if k not in {"job_id", "assignment_token"}}
    return json.dumps(content, sort_keys=True, separators=(",", ":")).encode()


def terminal_digest(message: TerminalPayload | Mapping[str, object]) -> str:
    """Checksum the durable outcome independently of its assignment identity."""
    return hashlib.md5(_terminal_content(message), usedforsecurity=False).hexdigest()


def matches_terminal_digest(message: TerminalPayload | Mapping[str, object], stored: str | None) -> bool:
    """Validate persisted receipts, including SHA-256 checksums from older releases."""
    if stored is not None and len(stored) == 64:
        if isinstance(message, Succeeded) and isinstance(message.result, CodingResult):
            return False  # Unified coding results first ship with the MD5 checksum.
        return hashlib.sha256(_terminal_content(message)).hexdigest() == stored
    return terminal_digest(message) == stored


class AssignmentArguments(ExecutionIdentity):
    flow_id: int
    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    generation: int = Field(strict=True, gt=0)
    task: ExecutionTask
    secret: AssignmentSecret | None = None
    model: str | None = None
    effort: str | None = None

    @model_validator(mode="after")
    def _flow_identity(self) -> Self:
        if self.task.flow_id != self.flow_id:
            raise ValueError("assignment and task belong to different Flows")
        return self


class HistoryArguments(ProtocolModel):
    # Cursor semantics stay in HistoryQuery, yielding a query error, not a disconnect.
    session_id: SessionId
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)
    limit: int = Field(default=100, ge=1, le=500)


class RecoveryRejectedArguments(ProtocolModel):
    job_id: int
    reason: str
    register_message_id: MessageId


class AcceptResultArguments(ExecutionIdentity):
    result_id: MessageId


class AcceptStopArguments(StopFence):
    receipt_id: MessageId


class ResultAcceptance(ExecutionIdentity):
    state: Literal["done", "failed"]


class FlowToolArguments(ExecutionIdentity):
    flow_id: int
    attempt_id: int
    call_id: str
    arguments: dict[str, object]
    vcs_backend: VcsKind
    branch: str
    commit_sha: str
    remote_sha: str


class ToolCall(ProtocolModel):
    """One typed invocation; its identity survives transport repackaging when replayed."""

    type: Literal["tool_call"]
    message_id: MessageId
    reply_to: None
    method: str

    def execution(self) -> tuple[int, str] | None:
        """The coding assignment this item reports on; None for independent queries."""
        return None


class ToolResult(ProtocolModel):
    """A method-specific result correlated to one invocation, not its containing message."""

    type: Literal["tool_result"]
    message_id: MessageId
    reply_to: MessageId
    method: str

    @model_validator(mode="after")
    def _reply_identity(self) -> Self:
        if self.reply_to == self.message_id:
            raise ValueError("a result cannot reply to itself")
        return self

    def execution(self) -> tuple[int, str] | None:
        """The coding assignment this item reports on; None for independent queries."""
        return None


class PayloadValidationError(ProtocolModel):
    """Fixed public failure; never carry input, field names or validator diagnostics."""

    code: Literal["validation_error"]
    message: Literal["message payload failed validation"]


class ValidationErrorResult(ToolResult):
    """Reject one item by its original ID, without claiming any business acceptance."""

    error: PayloadValidationError


class ExecuteRequest(ToolCall):
    """Wire call to execute a claimed Job."""

    method: Literal["worker.execute"]
    arguments: AssignmentArguments

    @classmethod
    def from_job(
        cls, job: Job, task: ExecutionTask, *, secret: AssignmentSecret | None = None,
        model: str | None = None, effort: str | None = None,
    ) -> Self:
        """Build the wire call from a claimed Job and its prepared execution inputs."""
        token = job.assignment_token
        if (job.state is not JobState.RUNNING or job.assigned_worker_id is None or token is None
                or job.workspace is None or job.generation is None):
            raise ValueError("worker.execute requires a claimed job with a workspace")
        if task.attempt_id != job.attempt_id:
            raise ValueError("execution task belongs to a different Attempt")
        arguments = AssignmentArguments(
            job_id=job.id, flow_id=job.required_flow_id, assignment_token=token,
            workspace=job.workspace, generation=job.generation, task=task, secret=secret,
            model=model, effort=effort,
        )
        return cls(**call_header(execution_call_id(job.id, token)), method="worker.execute", arguments=arguments)


# Keep the original Python import compatible with the existing wire contract.
Assignment = ExecuteRequest


class StopExecution(ToolCall):
    method: Literal["worker.stop"]
    arguments: StopFence


class ConversationQuery(ToolCall):
    method: Literal["worker.history"]
    arguments: HistoryArguments


class CatalogQuery(ToolCall):
    method: Literal["worker.model_catalog"]


class CatalogResult(ToolResult):
    method: Literal["worker.model_catalog"]
    # Missing or null means unavailable; an empty list is a successful discovery.
    catalogs: dict[CodingBackend, Annotated[list[CatalogModel], Field(max_length=1024)] | None]


class FileRegister(ToolCall):
    method: Literal["server.file_register"]
    file_id: FileId


class FlowSearchQuery(ProtocolModel):
    q: str = Field(max_length=2000, pattern=r"^[^\x00]*$")
    limit: int = Field(default=50, strict=True, ge=1, le=50)
    cursor: str | None = Field(default=None, min_length=1, max_length=1024)


class FlowSearchCall(ToolCall):
    method: Literal["server.search_flows"]
    arguments: ExecutionIdentity
    query: FlowSearchQuery

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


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
    method: Literal["server.search_flows"]
    page: FlowSearchPage | None = None
    error: str | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.page is None) == (self.error is None):
            raise ValueError("flow search requires exactly one outcome")
        return self


class RenewPushCredential(ToolCall):
    """Worker-only request; installation, repository and permissions are server-owned."""

    method: Literal["worker.renew_push_credential"]
    arguments: ExecutionIdentity

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class RenewPushCredentialResult(ToolResult):
    method: Literal["worker.renew_push_credential"]
    secret: PushSecret | None = None
    error: str | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.secret is None) == (self.error is None):
            raise ValueError("credential renewal requires exactly one outcome")
        return self


class WorkspaceDiffQuery(ToolCall):
    method: Literal["worker.workspace_diff"]
    binding: WorkspaceBinding
    previous: bool = Field(default=False, exclude_if=lambda value: not value)


class WorkspaceDiffResult(ToolResult):
    """Return the existing line counts and bounded Git bytes for a live read."""

    model_config = ConfigDict(ser_json_bytes="base64", val_json_bytes="base64")

    method: Literal["worker.workspace_diff"]
    counts: WorkspaceDiff | None = None
    patch: bytes | None = Field(default=None, max_length=MAX_WORKSPACE_DIFF_BYTES)
    error: Literal["workspace_unavailable", "query_busy"] | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if self.error is None:
            if self.counts is None or self.patch is None:
                raise ValueError("workspace diff requires counts and patch")
        elif self.counts is not None or self.patch is not None:
            raise ValueError("failed workspace diff cannot contain counts or patch")
        return self


class FileQuery(ToolCall):
    method: Literal["worker.file_read"]
    file_id: FileId


class FileRegistered(ToolResult):
    method: Literal["server.file_register"]
    link: str | None = Field(default=None, pattern=r"^/api/files/[0-9a-f]{32}$")
    error: FileError | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.link is None) == (self.error is None):
            raise ValueError("file registration requires exactly one outcome")
        return self


class FileResult(ToolResult):
    method: Literal["worker.file_read"]
    content_base64: str | None = Field(default=None, max_length=MAX_FILE_BASE64)
    error: FileError | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.content_base64 is None) == (self.error is None):
            raise ValueError("file result requires exactly one outcome")
        return self


class InferenceRequest(ToolCall):
    method: Literal["worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    arguments: InferenceTask
    coding_agent: CodingBackend | None = None
    model: str | None = None
    effort: str | None = None

    @model_validator(mode="after")
    def _request_identity(self) -> Self:
        if self.message_id != self.arguments.request_id:
            raise ValueError("inference request identity mismatch")
        return self


class RecoveryRejected(ToolCall):
    method: Literal["worker.reject_recovery"]
    arguments: RecoveryRejectedArguments


class SkillRepositorySource(ProtocolModel):
    """The inference workspace has no assignment token; clone with a skill-repo-only read grant."""

    repository: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$")
    # A configured but inaccessible source must not be mistaken for a cleared setting.
    token: SecretStr | None

    @field_serializer("token", when_used="json")
    def _serialize_token(self, token: SecretStr | None) -> str | None:
        return token.get_secret_value() if token else None


class SyncSkills(ToolCall):
    method: Literal["worker.sync_skills"]
    source: SkillRepositorySource | None


class FlowArchived(ToolCall):
    """An attempt has been archived. Upgraded pending notices may only identify its session."""

    method: Literal["worker.flow_archived"]
    flow_id: int | None = Field(gt=0)
    attempt_id: int | None = Field(gt=0)
    session_id: str | None

    @model_validator(mode="after")
    def _identity(self) -> Self:
        if (self.flow_id is None) != (self.attempt_id is None):
            raise ValueError("flow and attempt IDs must appear together")
        if self.flow_id is None and not self.session_id:
            raise ValueError("a legacy archive notification must identify its session")
        return self


class SessionArchiveResult(ToolResult):
    method: Literal["worker.flow_archived"]
    error_message: str | None = None


class RepositoryDemand(ToolCall):
    """Level-triggered capacity request; it grants no job or Flow ownership."""

    method: Literal["worker.provision"]
    repository: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$")


class ProvisionError(StrEnum):
    """Public repository-local failures; only filesystem errors retry automatically."""

    INVALID_REPOSITORY = "invalid_repository"
    WORKSPACE_CONFLICT = "workspace_conflict"
    FILESYSTEM_ERROR = "filesystem_error"


class ProvisionResult(ToolResult):
    """Finish one capacity request; only separately reported inventory grants capacity."""

    method: Literal["worker.provision"]
    repository: str
    error: ProvisionError | None


class Started(ToolCall):
    method: Literal["server.execution_started"]
    arguments: ExecutionIdentity

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class AcceptResultRequest(ToolCall):
    method: Literal["server.accept_result"]
    arguments: AcceptResultArguments

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class AcceptStop(ToolCall):
    method: Literal["server.accept_stop"]
    arguments: AcceptStopArguments

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class FlowToolRequest(ToolCall):
    arguments: FlowToolArguments

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class ExecuteResult(ToolResult):
    method: Literal["worker.execute"]
    job_id: int
    assignment_token: str
    result: ExecutionResult | None = None
    error: str | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.result is None) == (self.error is None):
            raise ValueError("execution result requires exactly one of result or error")
        return self

    def execution(self) -> tuple[int, str]:
        return self.job_id, self.assignment_token

    def terminal(self) -> TerminalPayload:
        """Project only durable fields; message and invocation metadata never enter the journal."""
        if self.result is not None:
            return Succeeded(
                job_id=self.job_id, assignment_token=self.assignment_token, result=self.result
            )
        assert self.error is not None
        return Failed(job_id=self.job_id, assignment_token=self.assignment_token, error=self.error)


class StopResult(ToolResult):
    method: Literal["worker.stop"]
    result: ExecutionStopped | MissingExecution

    def execution(self) -> tuple[int, str]:
        return self.result.job_id, self.result.assignment_token


class ConversationResult(ToolResult):
    method: Literal["worker.history"]
    page: HistoryPage | None = None
    error: ConversationError | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.page is None) == (self.error is None):
            raise ValueError("conversation result requires exactly one of page or error")
        return self


class InferenceResult(ToolResult):
    method: Literal["worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.output is None) == (self.failure is None):
            raise ValueError("inference result requires exactly one outcome")
        return self


class AcceptResultResponse(ToolResult):
    method: Literal["server.accept_result"]
    result: ResultAcceptance

    def execution(self) -> tuple[int, str]:
        return self.result.job_id, self.result.assignment_token


class StopAccepted(ToolResult):
    method: Literal["server.accept_stop"]
    result: StopFence

    def execution(self) -> tuple[int, str]:
        return self.result.job_id, self.result.assignment_token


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


# The two fixed packages, grouped by receiving endpoint. Each alias is
# the only list of its members; directional parsing and _FIXED_METHODS derive from them.
type WorkerCalls = (
    ExecuteRequest | StopExecution | ConversationQuery | WorkspaceDiffQuery | FileQuery | InferenceRequest
    | RecoveryRejected | RepositoryDemand | CatalogQuery | SyncSkills | FlowArchived
)
type WorkerResults = (
    ExecuteResult | StopResult | ConversationResult | WorkspaceDiffResult | FileResult | InferenceResult | ProvisionResult
    | CatalogResult | SessionArchiveResult
)
type ServerCalls = Started | AcceptResultRequest | AcceptStop | FileRegister | FlowSearchCall | RenewPushCredential
type ServerResults = AcceptResultResponse | StopAccepted | FileRegistered | FlowSearchResult | RenewPushCredentialResult

_FIXED_METHODS = frozenset(
    get_args(model.model_fields["method"].annotation)[0]
    for package in (WorkerCalls, ServerCalls)
    for model in get_args(package.__value__)
)


def _call_tag(value: object) -> str | None:
    """Unknown names retain the existing typed Flow INVALID_REQUEST path.

    Known methods never fall back after malformed arguments, including a known method sent
    in the wrong direction. This selects a schema only; it never invokes code named by input.
    """
    if isinstance(value, (ToolCall, ToolResult)):
        method: object = value.method
    elif isinstance(value, dict):
        method = value.get("method")
    else:
        return None
    if not isinstance(method, str):
        return None
    return "fixed" if method in _FIXED_METHODS else "flow_tool"


def _result_tag(value: object) -> str | None:
    if isinstance(value, ValidationErrorResult):
        return "validation_error"
    if isinstance(value, dict) and isinstance(value.get("error"), dict):
        # An error object is never retried as a success/domain-error schema.
        return "validation_error"
    return _call_tag(value)


type WorkerPayload = Annotated[
    Annotated[
        Annotated[ServerCalls, Field(discriminator="method"), Tag("fixed")]
        | Annotated[FlowToolRequest, Tag("flow_tool")],
        Discriminator(_call_tag),
    ]
    | Annotated[
        Annotated[WorkerResults, Field(discriminator="method"), Tag("fixed")]
        | Annotated[ValidationErrorResult, Tag("validation_error")],
        Discriminator(_result_tag),
    ],
    Field(discriminator="type"),
]
type ServerPayload = Annotated[
    Annotated[WorkerCalls, Field(discriminator="method")]
    | Annotated[
        Annotated[ServerResults, Field(discriminator="method"), Tag("fixed")]
        | Annotated[FlowToolResponse, Tag("flow_tool")]
        | Annotated[ValidationErrorResult, Tag("validation_error")],
        Discriminator(_result_tag),
    ],
    Field(discriminator="type"),
]


def reaction_job(item: ToolCall | ToolResult) -> int | None:
    """Identify job-local ordering, including server commands that carry no worker liveness."""
    if identity := item.execution():
        return identity[0]
    if isinstance(item, (ExecuteRequest, StopExecution, RecoveryRejected)):
        return item.arguments.job_id
    if isinstance(item, (InferenceRequest, InferenceResult)):
        return item.job_id
    return None


class Message[Payload: ToolCall | ToolResult](ProtocolModel):
    """Common message fields. Every field is required, including explicit nulls and [].

    Use a concrete control or directional message and its directional parser. This model
    performs static checks only; receipt ACKs confer no business completion or authority.
    """

    protocol_version: Literal[46]
    message_id: MessageId
    connection_epoch: ConnectionEpoch | None
    ack: StrictBool
    ack_id: MessageId | None
    control: Literal["register", "registered", "inventory", "heartbeat", "cancel_job", "error"] | None
    payload: list[Payload] = Field(max_length=MAX_PAYLOAD_ITEMS)

    @field_validator("protocol_version", mode="before")
    @classmethod
    def _version_type(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("protocol_version must be an integer")
        return value

    @model_validator(mode="after")
    def _message_contract(self) -> Self:
        if self.ack != (self.ack_id is not None):
            raise ValueError("ack and ack_id must occur together")
        ids = [item.message_id for item in self.payload]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate payload message_id")
        if self.control is None and not self.payload:
            if not self.ack or self.connection_epoch is not None:
                raise ValueError("empty payload without control requires a null-epoch ACK")
        elif self.control == "register":
            if self.connection_epoch is not None or self.ack:
                raise ValueError("Register has no epoch or prior control to acknowledge")
        elif self.control != "error" and self.connection_epoch is None:
            raise ValueError("established-connection messages require an epoch")
        return self


class WorkerMessage(Message[WorkerPayload]):
    """Worker message with control=None; empty payload is allowed only for a receipt ACK."""

    control: Literal[None]  # noqa: PYI061 - Pydantic's discriminator requires Literal for null.


class ServerMessage(Message[ServerPayload]):
    """Server message with control=None; empty payload is allowed only for a receipt ACK."""

    control: Literal[None]  # noqa: PYI061 - Pydantic's discriminator requires Literal for null.


class InventoryPage(ProtocolModel):
    """A bounded snapshot page. The receiver explicitly requests each subsequent page."""

    inventory: list[WorkspaceInventory] = Field(max_length=MAX_PAYLOAD_ITEMS)
    recoveries: list[RecoveryDescriptor] = Field(max_length=MAX_PAYLOAD_ITEMS)
    inventory_complete: StrictBool


class Register(Message[WorkerPayload], InventoryPage):
    control: Literal["register"]
    worker_id: str
    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    repo_workspace_limit: int = Field(strict=True, gt=0)
    execute: StrictBool = True
    coding_agent: CodingBackend | None
    # Absence identifies a legacy worker: dispatch only its default, without a task field.
    allowed_coding_agents: list[CodingBackend] | None = Field(default=None, exclude_if=lambda v: v is None)
    inference: InferenceCapability | None

    @model_validator(mode="after")
    def _recovery_payload(self) -> Self:
        if self.execute and self.coding_agent is None:
            raise ValueError("coding workers must declare their agent type")
        if self.allowed_coding_agents is not None:
            if self.coding_agent is None:
                raise ValueError("allowed coding agents require a default agent")
            if self.coding_agent not in self.allowed_coding_agents:
                raise ValueError("allowed coding agents must include the default")
        if not self.execute and self.recoveries:
            raise ValueError("infer-only workers cannot recover coding execution")
        if self.payload:
            raise ValueError("registration acceptances follow recovery decisions")
        return self


class Inventory(Message[WorkerPayload], InventoryPage):
    control: Literal["inventory"]

    @model_validator(mode="after")
    def _no_payload(self) -> Self:
        if self.payload:
            raise ValueError("inventory cannot carry business payload")
        return self


class Registered(Message[ServerPayload]):
    control: Literal["registered"]
    heartbeat_interval: float
    recoveries: list[RecoveryDecision] = Field(max_length=MAX_PAYLOAD_ITEMS)
    ready: StrictBool

    @model_validator(mode="after")
    def _recovery_payload(self) -> Self:
        if self.payload:
            raise ValueError("registration decisions cannot carry business payload")
        return self


class Heartbeat(Message[WorkerPayload]):
    control: Literal["heartbeat"]
    job_id: int
    assignment_token: str

    @model_validator(mode="after")
    def _execution_payload(self) -> Self:
        if any(isinstance(item, RenewPushCredential) for item in self.payload):
            raise ValueError("credential renewal must not refresh the assignment lease")
        for item in self.payload:
            identity = item.execution()
            if identity is not None and identity != (self.job_id, self.assignment_token):
                raise ValueError("heartbeat and payload belong to different executions")
        return self


class CancelJob(Message[ServerPayload]):
    """Cancel only the inference assignment identified by this connection and token."""

    control: Literal["cancel_job"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)

    @model_validator(mode="after")
    def _no_payload(self) -> Self:
        if self.payload:
            raise ValueError("CancelJob cannot carry business payload")
        return self


class ProtocolError(Message[ServerPayload]):
    control: Literal["error"]
    code: str
    detail: str

    @model_validator(mode="after")
    def _no_payload(self) -> Self:
        if self.payload:
            raise ValueError("ProtocolError cannot carry business payload")
        return self


WorkerMessageUnion = Annotated[Register | Inventory | Heartbeat | WorkerMessage, Field(discriminator="control")]
ServerMessageUnion = Annotated[
    Registered | CancelJob | ProtocolError | ServerMessage, Field(discriminator="control")
]

_WORKER_MESSAGES: TypeAdapter[WorkerMessageUnion] = TypeAdapter(WorkerMessageUnion)
_SERVER_MESSAGES: TypeAdapter[ServerMessageUnion] = TypeAdapter(ServerMessageUnion)


def parse_worker_message(raw: str) -> WorkerMessageUnion:
    """Validate the complete worker message before any control or payload has effects."""

    return _WORKER_MESSAGES.validate_json(raw)


def parse_server_message(raw: str) -> ServerMessageUnion:
    """Validate the complete server message; historical records use durable decoders instead."""

    return _SERVER_MESSAGES.validate_json(raw)


def _stable_id(parts: list[str | int]) -> MessageId:
    return uuid5(_ID_NAMESPACE, json.dumps(parts, ensure_ascii=False, separators=(",", ":"))).hex


def execution_call_id(job_id: int, assignment_token: str) -> MessageId:
    """E: stable assignment invocation, without a connection epoch."""
    return _stable_id(["worker.execute", job_id, assignment_token])


def _terminal_id(job_id: int, assignment_token: str, digest: str) -> MessageId:
    return _stable_id(["terminal", job_id, assignment_token, digest])


def terminal_id(terminal: TerminalPayload) -> MessageId:
    """T: identity of the already-redacted durable execution outcome."""
    return _terminal_id(terminal.job_id, terminal.assignment_token, terminal_digest(terminal))


def accept_result_id(result_id: MessageId) -> MessageId:
    """A: request to acknowledge business application of one terminal result."""
    return _stable_id(["server.accept_result", result_id])


def stop_call_id(fence: StopFence) -> MessageId:
    """C: the same stop invocation across reconnects."""
    return _stable_id(
        ["stop_execution", fence.request_id, fence.flow_id, fence.job_id, fence.assignment_token]
    )


def stop_receipt_id(receipt: ExecutionStopped | MissingExecution) -> MessageId:
    """R: evidence from one actual execution, including its nonce."""
    if isinstance(receipt, MissingExecution):
        return _stable_id(["missing_execution", stop_call_id(receipt), receipt.outcome])
    return _stable_id(
        [
            "execution_stopped",
            receipt.request_id,
            receipt.flow_id,
            receipt.job_id,
            receipt.assignment_token,
            receipt.execution_nonce,
        ]
    )


def accept_stop_id(receipt_id: MessageId) -> MessageId:
    """B: request to acknowledge one fenced stop receipt."""
    return _stable_id(["server.accept_stop", receipt_id])


class MessageHeader(TypedDict):
    protocol_version: Literal[46]
    message_id: MessageId
    connection_epoch: str | None
    ack: bool
    ack_id: MessageId | None


def message_header(connection_epoch: str | None) -> MessageHeader:
    """Construct fresh delivery metadata without supplying defaults to the wire parser."""
    return {
        "protocol_version": PROTOCOL_VERSION,
        "message_id": uuid4().hex,
        "connection_epoch": connection_epoch,
        "ack": False,
        "ack_id": None,
    }


class CallHeader(TypedDict):
    type: Literal["tool_call"]
    message_id: MessageId
    reply_to: None


def call_header(message_id: MessageId | None = None) -> CallHeader:
    """Construct an invocation header, retaining a stable identity when replaying."""
    return {"type": "tool_call", "message_id": message_id or uuid4().hex, "reply_to": None}


class ResultHeader(TypedDict):
    type: Literal["tool_result"]
    message_id: MessageId
    reply_to: MessageId


def result_header(reply_to: MessageId, message_id: MessageId | None = None) -> ResultHeader:
    """Correlate a result to its invocation rather than the containing message."""
    return {
        "type": "tool_result",
        "message_id": message_id or uuid4().hex,
        "reply_to": reply_to,
    }
