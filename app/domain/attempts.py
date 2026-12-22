"""A Flow attempt, its coding session, and its optional delivery."""

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, Field

from app.domain import utcnow
from app.domain.identity import IdentityRef
from app.domain.jobs import JobKind


class DeliveryState(StrEnum):
    NONE = "none"
    OPENING = "opening"
    OPEN = "open"
    CLOSED = "closed"
    MERGED = "merged"


SUPERSEDING_DELIVERY_STATES = frozenset({DeliveryState.CLOSED, DeliveryState.MERGED})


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
    review_recipients: list[IdentityRef] | None = None
    version: int = 0
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)

    @property
    def required_pr_number(self) -> int:
        if self.pr_number is None:
            raise ValueError(f"flow {self.flow_id} has no pull request")
        return self.pr_number

    def supersedes(self, kind: JobKind) -> bool:
        """Closing a PR retires coding and review intent. Local merge notices survive."""
        return self.state in SUPERSEDING_DELIVERY_STATES and kind is not JobKind.ARCHIVE


CODING_BACKENDS: tuple[Literal["codex", "amp", "agy"], ...] = ("codex", "amp", "agy")


def normalize_coding_backend(value: object) -> object:
    """Fold the former opt-in codex-app-server transport into codex."""
    return "codex" if value == "codex-app-server" else value


type CodingBackend = Annotated[Literal["codex", "amp", "agy"], BeforeValidator(normalize_coding_backend)]


class Attempt(BaseModel):
    """One start of a Flow; recovery and retry keep this identity."""

    id: int
    flow_id: int
    coding_agent: CodingBackend | None = None
    coding_model: str | None = None
    delivery: FlowDelivery | None = None
    awaiting_input: bool = False
    codex_session_id: str | None = None
    session_generation: int = 0
    last_revision_summary: str = ""
    revision_cycles: int = 0
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)
