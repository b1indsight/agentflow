"""Frozen result applications and the finite set of recoverable GitHub operations."""

from collections.abc import Sequence
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.contracts.activity_files import ActivityFile
from app.contracts.protocol.execution import ArchiveResult, CodingResult
from app.contracts.receipts import MergeArchiveNotice
from app.domain.models import FeedbackRef, FlowDelivery, FlowState, JobState
from app.domain.review_models import BatchState, ReviewFeedback
from app.github import PullRequest, ReviewThread


class FrozenModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EffectSpec(FrozenModel):
    key: str
    installation_id: int
    repo: str


class CommentEffect(EffectSpec):
    kind: Literal["comment"] = "comment"
    number: int
    body: str


class PullRequestEffect(EffectSpec):
    kind: Literal["pull_request"] = "pull_request"
    branch: str
    base_branch: str
    head_sha: str
    title: str
    body: str


class ReviewersEffect(EffectSpec):
    kind: Literal["reviewers"] = "reviewers"
    number: int | Literal["created_pr"]
    reviewers: list[str]


class LabelEffect(EffectSpec):
    """Best-effort status display; failures never gate delivery or archive settlement."""

    kind: Literal["label"] = "label"
    number: int | Literal["created_pr"]
    label: str
    present: bool


class ResolveEffect(EffectSpec):
    kind: Literal["resolve"] = "resolve"
    thread_id: str
    number: int
    snapshot: ReviewThread
    covered: list[ReviewFeedback] = Field(default_factory=list)
    reply_key: str | None = None
    allow_resolve: bool = False

    @model_validator(mode="after")
    def _require_observed_thread(self) -> "ResolveEffect":
        required = {"thread_id", "repo", "pr_number", "path", "resolved", "outdated", "comments"}
        if not required.issubset(self.snapshot.model_fields_set):
            raise ValueError("resolution effect requires observed thread facts")
        return self


class ThreadReplyEffect(EffectSpec):
    kind: Literal["thread_reply"] = "thread_reply"
    number: int
    thread_id: str
    root_comment_id: int
    body: str
    feedback_refs: list[FeedbackRef]


Effect = Annotated[
    CommentEffect | PullRequestEffect | LabelEffect | ReviewersEffect
    | ResolveEffect | ThreadReplyEffect,
    Field(discriminator="kind"),
]


class RunUpdate(FrozenModel):
    exit_code: int


class ResultPlan(FrozenModel):
    """Only persisted data drives retries; new feedback/configuration cannot change an effect."""

    job_id: int
    flow_id: int
    digest: str
    attempt_id: int | None
    state: JobState
    flow_state: FlowState | None = None
    error: str | None = None
    run: RunUpdate | None = None
    delivery: FlowDelivery | None = None
    input_request: str | None = None
    finish_summary: str | None = None
    result_files: list[ActivityFile] = Field(default_factory=list, exclude_if=lambda v: not v)
    wait_for: list[int] | None = Field(default=None, exclude_if=lambda value: value is None)
    recipients: dict[str, int | None] = Field(default_factory=dict)
    review_summary: str | None = None
    review_targets: dict[str, int | None] = Field(default_factory=dict)
    unmapped_reviewers: list[str] = Field(default_factory=list)
    pr_turn: CodingResult | None = None
    addressed_sha: str | None = None
    archive: ArchiveResult | None = None  # Read-only pre-v53 result plans.
    archive_notice: MergeArchiveNotice | None = None
    batch_id: int | None = None
    batch_state: BatchState | None = None
    consumed: list[FeedbackRef] = Field(default_factory=list)
    effects: list[Effect] = Field(default_factory=list)


class EffectState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    RETRY = "retry"
    UNCERTAIN = "uncertain"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


class EffectReceipt(FrozenModel):
    comment_id: int | None = None
    pull_request: PullRequest | None = None
    thread_id: str | None = None
    remote_resolved: bool | None = None
    pending_reason: str | None = None


class EffectRecord(BaseModel):
    job_id: int
    effect_key: str
    position: int
    payload: Effect
    state: EffectState
    receipt: EffectReceipt | None = None
    claimed_by: str | None = None
    claim_expires_at: datetime | None = None
    dispatched_at: datetime | None = None
    attempts: int = 0
    next_attempt_at: datetime
    last_error: str | None = None


def unique_pull_request_receipt(records: Sequence[EffectRecord]) -> PullRequest:
    """Select the single persisted PR creation receipt from already-read effects."""
    receipts = [record.receipt.pull_request for record in records
                if record.receipt is not None and record.receipt.pull_request is not None]
    if len(receipts) != 1:
        raise ValueError("result requires exactly one persisted PR receipt")
    return receipts[0]


class ResultPending(RuntimeError):
    """An accepted result remains durable while its external outcome is pending reconciliation."""
