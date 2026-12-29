"""领域模型：枚举、Pydantic 持久化/JSON 契约、内部 dataclass。

见 docs/plan/m0.md §4、docs/architecture/components.md §4.7 与 review-loop.md。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal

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

from app.domain import utcnow
from app.domain.ask import (
    ExecutionBudget,
    FailureCode,
    InferenceCapability,
)
from app.domain.attempts import (  # noqa: F401 -- public model imports
    CODING_BACKENDS,
    Attempt,
    CodingBackend,
    DeliveryState,
    FlowDelivery,
    normalize_coding_backend,
)
from app.domain.delivery_models import DeliveryReceipt
from app.domain.identity import IdentityRef
from app.domain.jobs import CodingPurpose, JobKind, JobState
from app.github.apps import PushCapability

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


def shared_model_settings(models: dict[str, AgentModelSettings]) -> dict[str, AgentModelSettings]:
    """Older settings may have a separate App Server row. Prefer the CLI row when both exist."""
    if "codex-app-server" not in models:
        return models
    shared = models.copy()
    shared.setdefault("codex", shared.pop("codex-app-server"))
    return shared


class CodingModelSettings(BaseModel):
    """Global defaults applied to new coding sessions and utility inference calls."""

    models: dict[str, AgentModelSettings]
    revision: int

    _share_codex = field_validator("models")(shared_model_settings)

    def for_backend(self, backend: CodingBackend) -> AgentModelSettings | None:
        return self.models.get("codex" if backend == "codex-app-server" else backend)


class FlowPriority(StrEnum):
    """Base scheduling classes, ordered from highest to lowest priority."""

    DEPLOY = "deploy"
    FIX = "fix"
    FEAT = "feat"
    REFACTOR = "refactor"
    DOCS = "docs"
    RESEARCH = "research"


class Flow(BaseModel):
    """Stable task lifecycle with either live Issue input or persisted direct content."""

    id: int
    child_flow_ids: list[int] = Field(default_factory=lambda data: [data["id"]])
    # PostgreSQL stores decimal strings. Flow IDs are integers throughout the domain.
    depends_on: list[int] = Field(default_factory=list)
    repo: str  # "owner/name"
    base_branch: str = "main"
    issue_number: int | None
    task_content: str | None = None
    title: str | None = None
    title_job_id: int | None = None
    priority: FlowPriority | None = None
    history_only: bool = False
    state: FlowState
    installation_id: int | None = None
    current_attempt_id: int | None = None
    archive_reason: ArchiveReason | None = None
    archive_summary: str | None = None
    archived_at: datetime | None = None
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)

    @field_validator("child_flow_ids", mode="before")
    @classmethod
    def _default_children(cls, value: object) -> object:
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
        if self.history_only or kind is JobKind.ARCHIVE:
            return False
        return self.state in WORKING_STATES and self.archive_reason is None

    def retires(self, kind: JobKind, attempt_id: int | None, delivery: FlowDelivery | None) -> bool:
        """Check superseded intent; callers retain stage, attempt and dispatch fences."""
        return (
            attempt_id != self.required_attempt_id
            or (self.archive_reason is not None and kind is not JobKind.ARCHIVE)
            or (delivery is not None and delivery.supersedes(kind))
        )


class FlowExecution(BaseModel):
    """Stable ownership of one worker slot and repo for the lifetime of a Flow."""

    flow_id: int
    worker_id: str
    workspace: str
    generation: int = Field(gt=0)
    bound_at: datetime = Field(default_factory=utcnow)
    released_at: datetime | None = None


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


WORKSPACE_KINDS = (JobKind.INITIAL, JobKind.ASK, JobKind.CODING)


class PlacementSource(StrEnum):
    """Stable source keys for the two independent assessments of an INITIAL."""

    INITIAL = "placement"
    RESOURCES = "placement_resources"

    @property
    def retry_key(self) -> str:
        return f"{self.value}_retry"


PLACEMENT_KEYS = frozenset(key for stage in PlacementSource for key in (stage.value, stage.retry_key))


class Job(BaseModel):
    id: int
    flow_id: int | None
    attempt_id: int | None = Field(frozen=True)
    kind: JobKind
    state: JobState
    budget: ExecutionBudget | None = None
    failure_consumed: bool = False
    scheduling_misses: int = Field(default=0, ge=0)
    workspace_turn_id: int | None = None
    attempt: int = 0
    heartbeat_at: datetime | None = None
    target_worker_id: str | None = None
    assigned_worker_id: str | None = None
    workspace: str | None = None
    generation: int | None = None
    assignment_token: str | None = None
    started_at: datetime | None = None
    observed_session_id: str | None = None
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
        if self.kind is JobKind.SESSION_ARCHIVE:
            if self.target_worker_id is None or self.flow_id is not None or self.budget is not None:
                raise ValueError("session archive jobs require a target worker and independent lifecycle")
        elif self.budget is not None:
            if self.kind is not JobKind.ASK or not (self.payload or {}).get("ask") or self.target_worker_id is not None:
                raise ValueError("a frozen inference call requires a standalone Ask payload")
        elif self.flow_id is None:
            raise ValueError("coding jobs require a Flow and cannot contain inference")
        return self

    @property
    def placement_content(self) -> str | None:
        """Read the input frozen for this INITIAL and its derived tasks."""
        placement = (self.payload or {}).get("placement")
        return placement.get("content") if placement else None

    @property
    def placement_source(self) -> PlacementSource:
        """A completed classification may need a distinct resource Ask before binding."""
        placement = (self.payload or {}).get("placement", {})
        if placement.get("priority_only") and "demand" in placement:
            return PlacementSource.RESOURCES
        return PlacementSource.INITIAL

    @property
    def coding_purpose(self) -> CodingPurpose | None:
        """Use the frozen assignment after dispatch and the queued intent before it."""
        if self.kind is not JobKind.CODING:
            return None
        payload = self.payload or {}
        purpose = payload.get("coding", payload).get("purpose", "code")
        if purpose not in ("code", "answer"):
            raise ValueError(f"invalid coding purpose: {purpose!r}")
        return purpose

    @property
    def continues_pr(self) -> bool:
        return self.kind is JobKind.CODING and (self.payload or {}).get("pr_number") is not None

    @property
    def execution_kind(self) -> str:
        """Discriminator used in worker execution receipts."""
        return "workspace_init" if self.kind is JobKind.INITIAL else self.kind.value

    @property
    def uses_workspace(self) -> bool:
        return self.budget is None and self.kind in WORKSPACE_KINDS

    @property
    def required_flow_id(self) -> int:
        """Workspace jobs and local merge notices belong to a Flow."""
        if self.budget is not None or self.kind is JobKind.SESSION_ARCHIVE or self.flow_id is None:
            raise ValueError(f"{self.kind.value} jobs have no coding Flow authority")
        return self.flow_id


class WorkspaceInventory(BaseModel):
    """Concrete identity and freshness, never authority to release a controller claim."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    repository: str | None
    generation: int = Field(gt=0, strict=True)
    flow_id: int | None


class WorkspaceBinding(WorkspaceInventory):
    """Non-secret allocation fence carried by the assignment journal."""

    repository: str
    flow_id: int = Field(gt=0, strict=True)


class WorkspaceDiff(BaseModel):
    """Disjoint text-line counts relative to the selected workspace diff base."""

    model_config = ConfigDict(extra="forbid")
    added: int = Field(ge=0, strict=True)
    deleted: int = Field(ge=0, strict=True)
    modified: int = Field(ge=0, strict=True)


MAX_WORKSPACE_DIFF_BYTES = 8 * 1024 * 1024


class WorkspacePatch(BaseModel):
    counts: WorkspaceDiff
    patch: str = Field(max_length=MAX_WORKSPACE_DIFF_BYTES)


class WorkerRecord(BaseModel):
    draining: bool = False
    worker_id: str
    workspace: str
    repository: str | None = None
    generation: int = 1
    inventory_epoch: str | None = None
    repo_workspace_limit: int = 2
    execution_limit: int = 10
    protocol_version: int
    status: WorkerStatus
    execute: bool = True
    coding_agent: CodingBackend | None = None
    allowed_coding_agents: list[CodingBackend] | None = None
    default_coding_agent: CodingBackend | None = None
    inference: InferenceCapability | None = None
    connection_epoch: str | None = None
    current_job_id: int | None = None
    first_connected_at: datetime
    last_connected_at: datetime
    last_seen_at: datetime
    last_assigned_at: datetime | None = None
    last_error: str | None = None
    last_disconnect_reason: str | None = None


class WorkerView(BaseModel):
    name: str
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


class SessionBusy(RuntimeError):
    """The original session is occupied. No prompt was submitted."""


class SessionUnavailable(RuntimeError):
    """Adapter proved resume was rejected before any model or tool execution."""


@dataclass(frozen=True)
class CodingExecutionContext:
    """Ephemeral per-run capabilities; never persist or log this value."""

    github: PushCapability | None = None
    mcp_url: str | None = None
    mcp_token: SecretStr | None = None
    images: tuple[str, ...] = ()
    skill_dirs: tuple[Path, ...] = ()
    keep_session: bool = True
    read_only: bool = False
    on_session_started: Callable[[str], None] | None = None
    history_owner: tuple[WorkspaceBinding, int] | None = None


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


class TurnFinish(BaseModel):
    """End this turn without a PR. Null recipients inherit the task defaults."""

    wait_for: list[Annotated[int, Field(strict=True, gt=0, le=2**63-1)]] | None = Field(
        default=None, exclude_if=lambda value: value is None,
        description="Direct child Flow IDs whose results are all required to continue. Diagnostic only.",
    )

    model_config = ConfigDict(extra="forbid")
    message: str = Field(min_length=1, max_length=4000)
    notify: list[IdentityRef] | None = None

    @field_validator("message", mode="before")
    @classmethod
    def trim_message(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class CodingOutput(BaseModel):
    """Agent-authored outcome for one coding turn."""

    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1)
    addressed: list[AddressedComment]
    deferred: list[DeferredComment]
    input_request: str | None = Field(default=None, min_length=1, max_length=4000)
    finish: TurnFinish | None = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="after")
    def validate_finish(self) -> CodingOutput:
        if self.finish and self.input_request:
            raise ValueError("Put questions in finish.message when ending a turn")
        return self
