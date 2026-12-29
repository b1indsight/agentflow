"""Workspace capacity, placement observations and scheduling decisions."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.domain.models import FlowPriority
from app.domain.scheduling.resources import ResourceSnapshot, SchedulingDemand


class Scheduling(BaseModel):
    model_config = ConfigDict(extra="forbid")
    can_reassess: bool = Field(default=False, exclude_if=lambda v: not v)
    degraded: bool | None = Field(default=None, exclude_if=lambda v: v is None)
    tier: str | None = Field(default=None, exclude_if=lambda v: v is None)
    scores: list[float] | None = Field(default=None, exclude_if=lambda v: v is None)
    state: Literal["ready", "waiting", "unschedulable"]
    reason: str | None = None


@dataclass(frozen=True)
class WorkerCapacity:
    worker_id: str
    connection: str
    inventory_ready: bool
    repo_limit: int
    execution_limit: int
    execution_used: int
    bound: bool
    eligible: bool
    inventory: int
    charged: int
    bindings: int
    executing: int
    available: int
    binding_matches: bool
    resource_reason: str | None = None
    score: float | None = None

    @property
    def quota_bound(self) -> bool:
        return not self.bound and self.bindings >= self.repo_limit

    @property
    def reason(self) -> str | None:
        if not self.eligible:
            return "no_eligible_worker"
        if self.connection not in ("online", "busy"):
            return "worker_offline"
        if not self.inventory_ready:
            return "inventory_pending"
        if self.bound:
            if not self.binding_matches:
                return "binding_mismatch"
            if not self.available:
                return "workspace_busy"
        elif self.resource_reason:
            return self.resource_reason
        elif self.quota_bound:
            return "repo_full"
        elif not self.available:
            return "provisioning" if self.charged < self.repo_limit else "repo_full"
        return "worker_full" if self.execution_used >= self.execution_limit else None


@dataclass(frozen=True)
class WorkerObservation:
    snapshot: ResourceSnapshot
    received: datetime | None
    active: list[tuple[str | None, SchedulingDemand]]


@dataclass(frozen=True)
class FirstBinding:
    """One queued Flow, in INITIAL enqueue order before aging."""

    flow_id: int
    repo: str
    priority: FlowPriority
    misses: int

    @property
    def rank(self) -> tuple[int, int]:
        levels = list(FlowPriority)
        base = levels.index(self.priority)
        return -min(len(levels) - 1, base + self.misses // 3), -self.misses


@dataclass(frozen=True)
class Placement:
    flow_id: int
    job_id: int
    wait: str | None
    demand: SchedulingDemand | None
    degraded: bool
    assessing: bool
    capacity: WorkerCapacity | None


@dataclass(frozen=True)
class SchedulingSnapshot:
    now: datetime
    placements: list[Placement]
    workers: dict[str, WorkerObservation]
