"""Versioned review inputs and durable batches shared by control and worker contracts."""

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.domain.context_models import ReviewContext
from app.domain.judge_models import JudgeDecision
from app.domain.models import FeedbackRef, ReviewItemKind
from app.github import ReviewThreads
from app.github.text import CodeText, MarkdownText


class FeedbackUpdate(BaseModel):
    """A GitHub object version; routing, never model output, supplies the authorized signal."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    kind: ReviewItemKind
    github_id: int = Field(gt=0)
    author: str
    body: MarkdownText
    updated_at: AwareDatetime
    deleted: bool = False
    # Persistence-only invalidation; an edited command can later become ordinary feedback.
    inert: bool = Field(default=False, exclude=True)
    signal: Literal["discussion", "request_changes"] = "discussion"
    submitted: bool = False
    path: str | None = None
    original_commit_id: str | None = None
    diff_hunk: CodeText | None = None


class ReviewFeedback(FeedbackUpdate, FeedbackRef):
    """Frozen content and identity of exactly one version sent to a worker."""


class BatchState(StrEnum):
    READY = "ready"
    PROCESSING = "processing"
    WAITING = "waiting"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class ReviewBatch(BaseModel):
    """Frozen feedback shared by every stage of a review batch."""

    id: int
    flow_id: int
    attempt_id: int
    state: BatchState
    trigger: Literal["discussion", "strong"]
    job_id: int | None
    inference_job_id: int | None = None
    feedback: list[ReviewFeedback]
    created_at: datetime
    context: ReviewContext | None = None
    threads: ReviewThreads | None = None
    decision: JudgeDecision | None = None
