"""Console display DTOs; internal execution payloads never cross this boundary."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    field_validator,
    model_validator,
)

from app.contracts.input_images import InputImage
from app.contracts.turn import IdentityRef
from app.domain.ask import AdapterVersion, FailureCode, StopReason
from app.domain.branches import flow_base_branch
from app.domain.models import (
    AgentModelSettings,
    ArchiveReason,
    CodingBackend,
    FlowPriority,
    FlowState,
    WorkspaceDiff,
    shared_model_settings,
)
from app.domain.prerequisites import BlockReason
from app.domain.scheduling.models import Scheduling

Phase = Literal["queued", "running", "review", "blocked", "archived"]


class ConsoleModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class UpdateSettingsRequest(ConsoleModel):
    """Explicit replacement; a stale form cannot overwrite newer coding defaults."""

    models: dict[Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9._-]*$", max_length=128)], AgentModelSettings]
    expected_revision: int = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def _validate_model_settings(self) -> UpdateSettingsRequest:
        self.models = shared_model_settings(self.models)
        amp = self.models.get("amp")
        if amp is not None:
            identifier = r"[A-Za-z0-9][A-Za-z0-9._-]*"
            for model_value, effort_value in (
                (amp.model, amp.effort),
                (amp.utility_model, amp.utility_effort),
            ):
                if model_value is not None and not re.fullmatch(f"{identifier}/{identifier}", model_value):
                    raise ValueError("invalid Amp provider/model identifier")
                if effort_value is not None and model_value is None:
                    raise ValueError("Amp reasoning effort requires an explicit model")
        return self


class FlowTarget(ConsoleModel):
    """A repository and the installation granting access to it."""

    repo: str = Field(pattern=r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", max_length=256)
    installation_id: int = Field(strict=True, gt=0)


class CursorPage[T](ConsoleModel):
    items: list[T]
    next_cursor: str | None
    has_more: bool


class FlowTargetPage(CursorPage[FlowTarget]):
    pass


class UpdateSkillRepositoryRequest(ConsoleModel):
    target: FlowTarget | None
    expected_repository: str | None = Field(max_length=256)


class WorkerAgentSetting(ConsoleModel):
    name: str
    worker_id: str
    coding_agent: CodingBackend
    allowed_coding_agents: list[CodingBackend]
    default_coding_agent: CodingBackend | None


class WorkerAgentSettings(ConsoleModel):
    workers: list[WorkerAgentSetting]


class UpdateWorkerAgentRequest(ConsoleModel):
    worker_id: str
    default_coding_agent: CodingBackend | None
    expected_default_coding_agent: CodingBackend | None


class CreateFlowRequest(FlowTarget):
    """Manual intake accepts exactly one live Issue or bounded direct task."""

    notify: list[IdentityRef] = Field(default_factory=list, exclude_if=lambda refs: not refs)
    base_branch: str | None = None
    coding_agent: CodingBackend | None = None
    issue_number: int | None = Field(default=None, strict=True, gt=0)
    task_content: str | None = None
    images: list[InputImage] = Field(default_factory=list, max_length=4)

    _base_branch = field_validator("base_branch")(flow_base_branch)

    @model_validator(mode="after")
    def _input(self) -> CreateFlowRequest:
        if self.images and self.task_content is None:
            raise ValueError("images require direct task content")
        if (self.issue_number is None) == (self.task_content is None):
            raise ValueError("provide exactly one of issue_number and task_content")
        if self.task_content is not None:
            if not self.task_content.strip() and not self.images:
                raise ValueError("task content must not be blank")
            if len(self.task_content.encode("utf-8")) > 32768:
                raise ValueError("task content exceeds 32 KiB UTF-8")
            if "\0" in self.task_content:
                raise ValueError("task content must not contain NUL")
        return self


class ArchivePreviewRequest(ConsoleModel):
    expected_attempt_id: int = Field(strict=True, gt=0)


class ArchiveRequest(ArchivePreviewRequest):
    """Request Attempt completion, never a direct state override."""

    reason: ArchiveReason
    summary: str = Field(max_length=10000)
    include_descendants: bool = Field(default=False, strict=True)
    scope: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def validate_scope(self) -> ArchiveRequest:
        if self.include_descendants:
            if self.scope is None or self.reason is not ArchiveReason.ABANDONED:
                raise ValueError("Descendants require abandonment and a preview scope")
        elif "scope" in self.model_fields_set:
            raise ValueError("Unexpected scope for a single Flow")
        return self


class ResumeRequest(ConsoleModel):
    expected_attempt_id: int = Field(strict=True, gt=0)
    coding_agent: CodingBackend | None = None


class RetryRequest(ConsoleModel):
    """Retry the existing Flow without allowing clients to override its safety checks."""


class AppendAgentTaskRequest(ConsoleModel):
    """An idempotent Agent task instruction for an existing Flow."""

    notify: list[IdentityRef] = Field(default_factory=list, exclude_if=lambda refs: not refs)
    request_id: UUID
    images: list[InputImage] = Field(default_factory=list, max_length=4)
    instruction: Annotated[
        str,
        StringConstraints(
            strip_whitespace=True, max_length=16000, pattern=r"^[^\x00]*$"
        ),
    ]

    @model_validator(mode="after")
    def _nonempty(self) -> AppendAgentTaskRequest:
        if not self.instruction and not self.images:
            raise ValueError("provide text or an image")
        return self


class DependencyBlock(ConsoleModel):
    flow_id: int
    reason: BlockReason


class BaselineWait(ConsoleModel):
    reason: Literal["checking", "branch_missing", "missing_merge", "verification_unavailable"]
    missing_flow_ids: list[int] = Field(default_factory=list)


class StartWait(ConsoleModel):
    pending: list[int] = Field(default_factory=list)
    blocked: list[DependencyBlock] = Field(default_factory=list)
    baseline: BaselineWait | None = None


class BlockingSlot(ConsoleModel):
    holder: int
    target: int
    worker_id: str
    workspace: str
    generation: int
    repository: str
    occupied: int | None = None
    limit: int


class SchedulingAlert(ConsoleModel):
    since: datetime
    waiting_seconds: int
    slots: list[BlockingSlot]


class FlowSummary(ConsoleModel):
    # Missing on old cards. Explicit null means a new Flow awaits classification.
    priority: FlowPriority | None = FlowPriority.RESEARCH
    scheduling_blocked: bool = False
    child_flow_ids: list[int] = Field(default_factory=list)
    depends_on: list[int] = Field(default_factory=list)
    start_wait: StartWait | None = None
    scheduling: Scheduling | None = None
    id: int
    repo: str
    issue_number: int | None
    issue_url: str | None
    title: str | None
    pr_number: int | None
    pr_url: str | None
    lifecycle: FlowState
    history_only: bool
    current_attempt_id: int
    attempt_started_at: datetime
    archive_reason: ArchiveReason | None
    archive_summary: str | None
    phase: Phase
    action: str
    worker_id: str | None
    worker_historical: bool
    revision_cycles: int
    branch: str | None
    created_at: datetime
    updated_at: datetime
    archived_at: datetime | None
    state_version: int


class SourceStatus(ConsoleModel):
    source: str
    status: Literal["pending", "syncing", "available", "partial", "unavailable"]
    reason: str | None = None
    last_success_at: datetime | None = None
    limitations: list[str] = Field(default_factory=list)


class CancellationProgress(ConsoleModel):
    """Public settlement evidence for a single Attempt, without execution identities."""

    attempt_id: int
    outcome: Literal["cancelled", "merged", "closed", "finished"]
    stop: Literal["not_required", "not_received", "pending", "stopped", "confirmed", "unknown"]
    workspace: Literal["unassigned", "held", "reclaiming", "released", "unknown"]
    blockers: list[Literal["worker_offline", "ownership_unknown", "waiting_exit", "cleanup_failed",
                           "pending_result", "remote_effect", "execution_unsettled", "binding_unknown"]]
    observed_at: datetime | None
    retry_after_seconds: int | None
    last_cleanup_failed: bool


class FlowDetail(FlowSummary):
    cancellation: CancellationProgress | None = None
    scheduling_alert: SchedulingAlert | None = None
    current_attempt_coding_agent: CodingBackend | None = None
    reason: str
    next_condition: str
    sources: list[SourceStatus]
    task_content: str | None = None
    workspace_diff: WorkspaceDiff | None = None


class FlowPage(CursorPage[FlowSummary]):
    counts: dict[Phase, int]


class RepositoryPage(CursorPage[str]):
    pass


class JobSummary(ConsoleModel):
    id: int
    flow_id: int
    attempt_id: int
    coding_agent: CodingBackend | None = None
    attempt: int
    kind: str
    state: str
    worker_id: str | None
    started_at: datetime | None
    updated_at: datetime
    created_at: datetime
    finished_at: datetime | None
    error_code: Literal["preparation_error", "execution_error", "verification_error"] | None


class JobPage(CursorPage[JobSummary]):
    pass


class InferenceNotice(ConsoleModel):
    """Safe execution-record facts with a current, rather than historical, recovery explanation."""

    key: str
    batch_id: int = Field(gt=0)
    occurred_at: datetime
    updated_at: datetime
    attempts: int = Field(strict=True, ge=1)
    max_attempts: int = Field(ge=1)
    last_failure_code: FailureCode
    last_worker_id: str | None
    backend: AdapterVersion | None
    stop_reason: StopReason
    elapsed_ms: int = Field(strict=True, ge=0)
    historical: bool
    next_condition: str


class InferenceNoticePage(CursorPage[InferenceNotice]):
    snapshot: int = Field(ge=0)


class ActivityItem(ConsoleModel):
    key: str
    version: int
    source: str
    kind: str
    attempt_id: int | None = Field(strict=True, gt=0)
    occurred_at: datetime
    updated_at: datetime
    observed_at: datetime
    author: str
    title: str
    body: str
    body_length: int
    url: str | None
    parent_key: str | None
    deleted: bool
    prior: bool
    previous_version: int | None = None
    metadata: dict[str, JsonValue]


class ActivityPage(CursorPage[ActivityItem]):
    previous_cursor: str | None = None
    snapshot: int
    total: int
    sources: list[SourceStatus]
    changes: dict[str, int] = Field(default_factory=dict)


class ContentPage(ConsoleModel):
    key: str
    version: int
    text: str
    next_offset: int | None
    total: int
    previous_version: int | None = None


class ConsoleFailure(Exception):
    """Sanitized operational failures with explicit HTTP semantics."""

    def __init__(self, code: str, status: int = 409) -> None:
        super().__init__(code)
        self.code = code
        self.status = status


class ArchiveTarget(ConsoleModel):
    flow_id: int
    attempt_id: int
    title: str
    state: FlowState
    reasons: list[Literal["root", "descendant", "dependency", "merged"]]
    sources: list[int]
    pr_number: int | None


class ArchiveSkip(ConsoleModel):
    flow_id: int
    attempt_id: int
    reason: Literal["archived", "finalizing"]


class ExternalDependency(ConsoleModel):
    upstream_id: int
    downstream_id: int
    effect: Literal["cancelled", "unchanged"]


class ArchivePreview(ConsoleModel):
    scope: str
    targets: list[ArchiveTarget]
    skipped: list[ArchiveSkip]
    external_dependencies: list[ExternalDependency]


class ArchiveResult(ConsoleModel):
    flow_id: int
    attempt_id: int
    lifecycle: FlowState
    archive_reason: ArchiveReason | None


class ArchiveBatch(ConsoleModel):
    results: list[ArchiveResult]
