"""Evaluate one consistent snapshot for diagnostics, dispatch or locked rechecks."""

from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import datetime

from app.domain.models import FlowPriority
from app.domain.scheduling.models import Scheduling, SchedulingSnapshot, WorkerCapacity
from app.domain.scheduling.resources import DEFAULT_DEMAND, reservation_total, resource_fit


def workspace_rank(priority: FlowPriority | None, misses: int) -> tuple[int, int]:
    """Lower ranks win. Stable ordering preserves FIFO when both terms tie."""
    base = list(FlowPriority).index(priority or FlowPriority.FEAT)
    return max(0, base - misses // 3), -misses


def select_slot[T, R: tuple](offers: Iterable[tuple[T, R | None]]) -> T | None:
    """Ignore ineligible slots and preserve the provider's fair order for equal ranks."""
    best = min(((rank, item) for item, rank in offers if rank is not None), key=lambda pair: pair[0], default=None)
    return best[1] if best else None


@dataclass(frozen=True)
class SchedulingStatus:
    flow_id: int
    job_id: int
    observed_at: datetime
    job_wait: str | None
    candidates: list[WorkerCapacity]
    tier: str | None = None
    degraded: bool = False
    can_reassess: bool = False

    def permits(self, worker_id: str) -> WorkerCapacity | None:
        if self.job_wait:
            return None
        winner = self.winner()
        if winner:
            return winner if winner.worker_id == worker_id else None
        return next((w for w in self.candidates if w.worker_id == worker_id and not w.reason), None)

    def winner(self) -> WorkerCapacity | None:
        ready = [w for w in self.candidates if w.reason is None]
        if not any(w.score is not None for w in ready):
            return None
        return select_slot(
            (w, (-(w.score or 0), w.execution_used / w.execution_limit, w.worker_id)) for w in ready
        )

    @property
    def summary(self) -> Scheduling:
        result = self._summary()
        if self.tier:
            scores = [w.score for w in self.candidates if w.score is not None and w.reason is None]
            return result.model_copy(
                update={
                    "tier": self.tier,
                    "degraded": self.degraded,
                    "can_reassess": self.can_reassess,
                    "scores": sorted(scores, reverse=True),
                }
            )
        return result

    def _summary(self) -> Scheduling:
        """Select the closest path to readiness without exposing worker identities."""
        if self.job_wait:
            return Scheduling(state="waiting", reason=self.job_wait)
        reasons = {worker.reason for worker in self.candidates}
        if None in reasons:
            return Scheduling(state="ready")
        for reason in (
            "worker_full",
            "workspace_busy",
            "provisioning",
            "repo_full",
            "inventory_pending",
            "worker_offline",
            "resources_pending",
            "resources_unknown",
            "gpu_unavailable",
            "platform_mismatch",
        ):
            if reason in reasons:
                return Scheduling(state="waiting", reason=reason)
        reason = "binding_mismatch" if "binding_mismatch" in reasons else "no_eligible_worker"
        return Scheduling(state="unschedulable", reason=reason)


def evaluate(snapshot: SchedulingSnapshot) -> dict[int, SchedulingStatus]:
    """Share one reservation calculation per worker, never across reads."""
    budgets = {
        worker: reservation_total(set(obs.snapshot.observed_executions), obs.active)
        for worker, obs in snapshot.workers.items()
    }
    statuses: dict[int, SchedulingStatus] = {}
    for item in snapshot.placements:
        worker = item.capacity
        bound = worker is not None and worker.bound
        observation = snapshot.workers.get(worker.worker_id) if worker else None
        wait = item.wait
        tier = None
        if not bound:
            if item.assessing:
                wait = wait or "assessing_resources"
            elif item.demand or observation:
                demand = item.demand or DEFAULT_DEMAND
                tier = demand.tier
                if worker:
                    score, reason = resource_fit(
                        demand,
                        observation.snapshot if observation else None,
                        observation.received if observation else None,
                        snapshot.now,
                        budgets.get(worker.worker_id),
                    )
                    worker = replace(
                        worker, score=score if observation else None, resource_reason=reason
                    )
        status = statuses.setdefault(
            item.flow_id,
            SchedulingStatus(
                item.flow_id,
                item.job_id,
                snapshot.now,
                wait,
                [],
                tier,
                item.degraded or item.demand is None,
                item.demand is not None and not bound,
            ),
        )
        if tier and status.tier is None:
            status = statuses[item.flow_id] = replace(status, tier=tier)
        if worker:
            status.candidates.append(worker)
    return statuses
