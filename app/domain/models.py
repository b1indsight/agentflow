"""领域模型：枚举、Pydantic 持久化/JSON 契约、内部 dataclass。

见 docs/plan/m0.md §4、docs/architecture/components.md §4.7 与 review-loop.md。
"""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    SecretStr,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticUseDefault

from app.domain.delivery_models import DeliveryReceipt
from app.domain.inference_models import FailureCode, InferenceCapability, InferenceJob


def utcnow() -> datetime:
    return datetime.now(UTC)


# --------------------------------------------------------------------------- 枚举


class FlowState(StrEnum):
    """Authoritative business stage; finalizing shares running's board group."""

    QUEUED = "queued"
    RUNNING = "running"
    REVIEW = "review"
    BLOCKED = "blocked"
    FINALIZING = "finalizing"
    ARCHIVED = "archived"


TERMINAL_STATES = frozenset({FlowState.ARCHIVED})
WORKING_STATES = frozenset({FlowState.QUEUED, FlowState.RUNNING, FlowState.REVIEW})


class ArchiveReason(StrEnum):
    SUCCEEDED = "succeeded"
    ABANDONED = "abandoned"


class DeliveryState(StrEnum):
    NONE = "none"
    WAITING = "waiting"
    OPENING = "opening"
    OPEN = "open"
    CLOSED = "closed"
    MERGED = "merged"


class JobKind(StrEnum):
    INITIAL = "initial"  # 首轮编码
    REVISION = "revision"  # 修订
    ARCHIVE = "archive"  # 收尾归档
    INFERENCE = "inference"


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"


class WorkerStatus(StrEnum):
    ONLINE = "online"
    BUSY = "busy"
    RECOVERING = "recovering"
    OFFLINE = "offline"
    FAILED = "failed"


class Verdict(StrEnum):
    REVISE = "revise"
    WAIT = "wait"
    ANSWER = "answer"
    IGNORE = "ignore"


class ReviewItemKind(StrEnum):
    REVIEW_BODY = "review_body"  # pull_request_review 正文
    INLINE = "inline"  # pull_request_review_comment
    CONVERSATION = "conversation"  # issue_comment（PR 上）


class VcsKind(StrEnum):
    GIT = "git"
    JJ = "jj"


# --------------------------------------------------------------------- 持久化模型


class AgentModelSettings(BaseModel):
    """Model overrides for one coding backend, including its optional utility model."""

    model_config = ConfigDict(extra="forbid")
    model: str | None = Field(max_length=256, pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$")
    effort: str | None = Field(max_length=64, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    utility_model: str | None = Field(default=None, max_length=256, pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$")
    utility_effort: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

    @field_validator("model", "utility_model", mode="before")
    @classmethod
    def _normalize_model(cls, value: object) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str) or any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in value):
            raise ValueError("model must be text without control characters")
        return value.strip() or None


class CodingModelSettings(BaseModel):
    """Global defaults applied to new coding sessions and utility inference calls."""

    models: dict[str, AgentModelSettings]
    revision: int


class Flow(BaseModel):
    """Stable task lifecycle with either live Issue input or persisted direct content."""

    id: int
    child_flow_id: int = Field(default_factory=lambda data: data["id"])
    repo: str  # "owner/name"
    issue_number: int | None
    task_content: str | None = None
    title: str | None = None
    title_job_id: int | None = None
    history_only: bool = False
    state: FlowState
    installation_id: int | None = None
    current_attempt_id: int | None = None
    archive_reason: ArchiveReason | None = None
    archive_summary: str | None = None
    archived_at: datetime | None = None
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)

    @field_validator("child_flow_id", mode="before")
    @classmethod
    def _default_child(cls, value: object) -> object:
        # NULL represents a self-link, including for Flows created before this field existed.
        if value is None:
            raise PydanticUseDefault()
        return value

    @model_validator(mode="after")
    def _one_input(self) -> Flow:
        if (self.issue_number is None) == (self.task_content is None):
            raise ValueError("provide exactly one of issue_number and task_content")
        return self

    @property
    def required_attempt_id(self) -> int:
        """The pointer is empty only inside the transaction selecting an Attempt."""
        if self.current_attempt_id is None:
            raise ValueError("Flow has no selected Attempt")
        return self.current_attempt_id

    @property
    def initial_branch(self) -> str:
        """Legacy default; prepared deliveries own their actual worker-generated branch."""
        return f"flow/{self.id}"

    def accepts(self, kind: JobKind) -> bool:
        """Finalization never authorizes more coding, even if its PR is reopened."""
        if self.history_only:
            return False
        if kind is JobKind.ARCHIVE:
            return self.state is FlowState.FINALIZING
        return self.state in WORKING_STATES and self.archive_reason is None

    def retires(self, job: Job, delivery: FlowDelivery | None) -> bool:
        """Check superseded intent; callers retain stage, attempt and dispatch fences."""
        return (
            job.attempt_id != self.required_attempt_id
            or (self.archive_reason is not None and job.kind is not JobKind.ARCHIVE)
            or (delivery is not None and delivery.supersedes(job.kind))
        )


type CodingBackend = Literal["codex", "amp", "agy"]


class Attempt(BaseModel):
    """One start of a Flow; recovery and retry keep this identity."""

    id: int
    flow_id: int
    coding_agent: CodingBackend | None = None
    codex_session_id: str | None = None
    session_generation: int = 0
    last_revision_summary: str = ""
    revision_cycles: int = 0
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class FlowExecution(BaseModel):
    """Stable ownership of one worker slot and repo for the lifetime of a Flow."""

    flow_id: int
    worker_id: str
    workspace: str
    generation: int = Field(gt=0)
    repo_identity: str
    bound_at: datetime = Field(default_factory=utcnow)
    recovery_deadline: datetime | None = None
    released_at: datetime | None = None


class FlowDelivery(BaseModel):
    """The branch and pull request belonging to a specific Attempt."""

    flow_id: int
    attempt_id: int
    branch: str
    base_branch: str | None = None
    state: DeliveryState = DeliveryState.NONE
    pr_number: int | None = None
    url: str | None = None
    head_sha: str | None = None
    merged_at: datetime | None = None
    merge_commit_sha: str | None = None
    title: str | None = None
    body: str | None = None
    version: int = 0
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)

    def supersedes(self, kind: JobKind) -> bool:
        """Closed PRs retire coding/review intent; merged deliveries still require archive."""
        return self.state in {DeliveryState.CLOSED, DeliveryState.MERGED} and kind is not JobKind.ARCHIVE


class FlowToolCall(BaseModel):
    """Durable idempotency ledger for a fenced Flow tool invocation."""

    call_id: str
    flow_id: int
    attempt_id: int
    job_id: int
    name: str
    arguments: dict[str, object]
    response: DeliveryReceipt | None = None
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)


class Job(BaseModel):
    id: int
    flow_id: int | None
    attempt_id: int | None = Field(frozen=True)
    kind: JobKind
    state: JobState
    inference: InferenceJob | None = None
    attempt: int = 0
    heartbeat_at: datetime | None = None
    assigned_worker_id: str | None = None
    workspace: str | None = None
    generation: int | None = None
    assignment_token: str | None = None
    started_at: datetime | None = None
    dispatch_authorized_at: datetime | None = None
    lease_expires_at: datetime | None = None
    recovery_deadline: datetime | None = None
    result_payload: dict[str, JsonValue] | None = None
    result_digest: str | None = None
    result_received_at: datetime | None = None
    result_applied_at: datetime | None = None
    verify_failures: int = 0
    verify_next_at: datetime | None = None
    verify_last_error: str | None = None
    source_job_id: int | None = None
    source_key: str | None = None
    prepare_failures: int = 0
    prepare_next_at: datetime | None = None
    prepare_first_failed_at: datetime | None = None
    prepare_last_error: str | None = None
    last_error: str | None = None
    payload: dict | None = None
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)

    @model_validator(mode="after")
    def _kind_fields(self) -> Job:
        if (self.flow_id is None) != (self.attempt_id is None):
            raise ValueError("Flow and Attempt provenance must be present together")
        if self.kind is JobKind.INFERENCE:
            if self.inference is None:
                raise ValueError("inference jobs require a frozen inference call")
        elif self.flow_id is None or self.inference is not None:
            raise ValueError("coding jobs require a Flow and cannot contain inference")
        return self

    @property
    def required_flow_id(self) -> int:
        """Narrow the coding-only boundary; inference provenance grants no Flow authority."""
        if self.kind is JobKind.INFERENCE or self.flow_id is None:
            raise ValueError("inference jobs have no coding Flow authority")
        return self.flow_id


class WorkspaceBinding(BaseModel):
    """Non-secret allocation fence carried by the assignment journal."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    repository: str
    slot_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    flow_id: int = Field(gt=0)
    generation: int = Field(gt=0)


class WorkspaceDiff(BaseModel):
    """Disjoint text-line counts relative to the workspace's allocation baseline."""

    model_config = ConfigDict(extra="forbid")
    added: int = Field(ge=0, strict=True)
    deleted: int = Field(ge=0, strict=True)
    modified: int = Field(ge=0, strict=True)


class WorkspaceDiffSnapshot(WorkspaceDiff):
    """Bounded wire payload for a live diff, also accepted in historical terminal receipts."""

    patch_base64: str | None = Field(default=None, max_length=4 * ((8 * 1024 * 1024 + 2) // 3),
                                     exclude_if=lambda value: value is None)

    @field_validator("patch_base64")
    @classmethod
    def _valid_patch(cls, value: str | None) -> str | None:
        if value is not None:
            base64.b64decode(value, validate=True)
        return value


class WorkspacePatch(BaseModel):
    counts: WorkspaceDiff
    patch: str = Field(max_length=8 * 1024 * 1024)


class WorkspaceInventory(BaseModel):
    """Concrete identity and freshness, never authority to release a controller claim."""

    model_config = ConfigDict(extra="forbid")

    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    repository: str | None
    generation: int = Field(gt=0, strict=True)
    flow_id: int | None


class WorkerRecord(BaseModel):
    draining: bool = False
    worker_id: str
    workspace: str
    repository: str | None = None
    generation: int = 1
    inventory_epoch: str | None = None
    repo_workspace_limit: int = 2
    protocol_version: int
    status: WorkerStatus
    execute: bool = True
    coding_agent: CodingBackend | None = None
    allowed_coding_agents: list[CodingBackend] | None = None
    default_coding_agent: CodingBackend | None = None
    inference: InferenceCapability | None = None
    current_inference_job_id: int | None = None
    last_inference_assigned_at: datetime | None = None
    connection_epoch: str | None = None
    current_job_id: int | None = None
    first_connected_at: datetime
    last_connected_at: datetime
    last_seen_at: datetime
    last_assigned_at: datetime | None = None
    last_error: str | None = None
    last_disconnect_reason: str | None = None


class WorkerView(BaseModel):
    draining: bool = False
    worker_id: str
    status: WorkerStatus
    workspaces: list[WorkerRecord] = Field(default_factory=list)
    executions: list[FlowExecution] = Field(default_factory=list)
    current_job_id: int | None = None
    current_flow_id: int | None = None
    last_seen_at: datetime
    last_error: str | None = None
    connection_epoch: str | None = None
    lease_expires_at: datetime | None = None
    recovery_deadline: datetime | None = None
    last_disconnect_reason: str | None = None


# ---------------------------------------------------------------- 非持久化 dataclass


@dataclass
class CodingExecutionResult:
    """One CodingAgent execution, shared by coding and answer-only callers."""

    session_id: str | None
    last_message: str
    exit_code: int
    failure_detail: str | None = None
    failure_kind: Literal["timeout"] | FailureCode | None = None
    backend: str | None = None
    model: str | None = None
    retry_after_seconds: float | None = None


class SessionUnavailable(RuntimeError):
    """Adapter proved resume was rejected before any model or tool execution."""


@dataclass(frozen=True)
class GitHubCapability:
    """One assignment's repository-scoped installation credential, held only in memory."""

    token: SecretStr = field(repr=False)
    repository: str
    expires_at: datetime
    bot_login: str
    bot_user_id: int


@dataclass(frozen=True)
class CodingExecutionContext:
    """Ephemeral per-run capabilities; never persist or log this value."""

    github: GitHubCapability | None = None
    mcp_url: str | None = None
    mcp_token: SecretStr | None = None
    images: tuple[str, ...] = ()
    skill_dirs: tuple[Path, ...] = ()


# ------------------------------------------------------------ 跨模型 JSON 契约（pydantic）


class TriageVerdict(BaseModel):
    """Judge（bub）的语义判定产出。见 docs/architecture/review-loop.md §B.2。"""

    model_config = ConfigDict(extra="forbid")

    verdict: Verdict
    confidence: float = Field(default=0.0, strict=True, ge=0, le=1, allow_inf_nan=False)
    reason: str = Field(default="", strict=True, max_length=2000)
    instruction: str = Field(default="", strict=True, max_length=8000)
    answer: str = Field(default="", strict=True, max_length=12000)

    @model_validator(mode="after")
    def _action_fields(self, info: ValidationInfo) -> TriageVerdict:
        if info.context and info.context.get("judge_response") and self.answer:
            raise ValueError("Judge responses describe tasks, not final answers")
        if self.verdict is Verdict.REVISE:
            if not self.instruction.strip() or self.answer:
                raise ValueError("revise requires an instruction and forbids an answer")
        elif self.verdict is Verdict.ANSWER:
            # Saved pre-wire22 decisions contain the final answer, not a worker instruction.
            if bool(self.answer.strip()) == bool(self.instruction.strip()):
                raise ValueError("answer requires an instruction or historical answer")
        elif self.instruction or self.answer:
            raise ValueError("wait/ignore cannot contain an instruction or answer")
        return self


class FeedbackRef(BaseModel):
    """Identity of one immutable review version, independent of GitHub's ID namespaces."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    item_id: int = Field(gt=0)
    version: int = Field(gt=0)


class AddressedComment(FeedbackRef):
    comment_id: int
    note: str


class DeferredComment(FeedbackRef):
    comment_id: int
    reason: str


class RevisionCodingOutput(BaseModel):
    """codex 修订 run 的结构化产出。见 docs/architecture/review-loop.md §B.4。"""

    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1)
    vcs_backend_used: VcsKind
    addressed: list[AddressedComment]
    deferred: list[DeferredComment]
    needs_clarification: list[str]
