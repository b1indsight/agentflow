"""Match queued jobs to workspace and default slots under lock."""

from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime
from itertools import groupby

from app.contracts.protocol.execution import AskTask, execution_call_id
from app.domain.ask import AskInvocation, StandaloneAskInput
from app.domain.job_policy import (
    capability_rank,
    resolve_inference_backend,
)
from app.domain.models import Flow, Job, WorkerRecord
from app.domain.scheduling.policy import evaluate, first_binding_rank, select_slot
from app.persistence.assignments import AssignmentStore, JobCandidate, WorkspaceCandidate
from app.persistence.database import Database, required
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore


@dataclass(frozen=True)
class Placement:
    """A locked job and the exact worker slot selected for this claim."""

    job: Job
    workspace: str
    generation: int


@dataclass(frozen=True)
class WorkspaceOffer:
    flow: Flow
    job: Job
    slot: WorkspaceCandidate

    @property
    def rank(self) -> tuple[int, int, datetime, int]:
        return (*first_binding_rank(self.flow.priority, self.flow.scheduling_misses), self.job.created_at, self.job.id)


class JobSchedulingService:
    """Run one worker poll with worker → Flow → job lock ordering."""

    def __init__(self, database: Database) -> None:
        self.database = database

    def assign_job(
        self,
        worker_id: str,
        token: str,
        connection_epoch: str = "",
        *,
        execute: bool = True,
        blocked_flows: AbstractSet[tuple[str, str, int]] | None = None,
    ) -> Job | None:
        """Choose one Job from the resources offered by this poll."""
        with self.database.transaction() as tx:
            tx.lock_workers()
            assignments = AssignmentStore(tx)
            now = tx.now()
            candidates, workers = assignments.candidates(
                worker_id, connection_epoch, now, execute=execute, allow_default=blocked_flows is not None,
            )
            # Only consecutive first bindings may trade places. All other jobs keep their FIFO turns.
            for first_binding, group in groupby(candidates, key=lambda candidate: candidate.first_binding):
                if first_binding:
                    winner = self._bind_first(tx, group, worker_id, connection_epoch, now)
                    if winner is not None:
                        return assignments.claim_job(
                            winner.job, worker_id, token, connection_epoch, winner.slot.workspace,
                            winner.slot.generation, flow=winner.flow,
                        )
                    continue
                for candidate in group:
                    locked = assignments.lock_candidate(worker_id, connection_epoch, now, candidate)
                    if locked is None:
                        continue
                    flow, job, slot = locked
                    selected = self._place(
                        tx, job, flow, slot, workers, worker_id, connection_epoch, token, blocked_flows or frozenset(),
                    )
                    if selected is None:
                        continue
                    return assignments.claim_job(
                        selected.job, worker_id, token, connection_epoch, selected.workspace, selected.generation,
                        flow=flow,
                    )
        return None

    @staticmethod
    def _bind_first(
        tx: Database, candidates: Iterable[JobCandidate],
        worker: str, epoch: str, now: datetime,
    ) -> WorkspaceOffer | None:
        """Recheck one head per Flow before the winning binding consumes capacity."""
        assignments = AssignmentStore(tx)
        heads: dict[int, WorkspaceOffer] = {}
        for candidate in candidates:
            locked = assignments.lock_candidate(worker, epoch, now, candidate)
            if locked is None:
                continue
            flow, job, slot = locked
            assert flow is not None and slot is not None and slot.first_binding
            heads[flow.id] = WorkspaceOffer(flow, job, slot)
        if not heads:
            return None
        statuses = evaluate(assignments.scheduling_snapshot(list(heads)))
        eligible = {
            key: offer for key, offer in heads.items()
            if (status := statuses.get(key)) is not None and status.job_id == offer.job.id and status.permits(worker)
        }
        while eligible:
            winner = eligible.pop(min(eligible, key=lambda key: eligible[key].rank))
            if assignments.bind_workspace(winner.flow, winner.slot, worker, now):
                FlowStore(tx).record_first_binding(winner.flow, list(eligible))
                return winner
        return None

    @staticmethod
    def _place(
        tx: Database, job: Job, flow: Flow | None, row: WorkspaceCandidate | None,
        available: list[WorkerRecord], worker_id: str, connection_epoch: str, token: str,
        blocked_flows: AbstractSet[tuple[str, str, int]],
    ) -> Placement | None:
        """Recheck the locked candidate and return its concrete slot and frozen inputs."""
        if JobStore(tx).check_cancellation(job, flow=flow) is not None:
            return None
        if row is not None:
            assert flow is not None
            assignments = AssignmentStore(tx)
            if row.bound_flow is None:
                status = evaluate(assignments.scheduling_snapshot([flow.id])).get(flow.id)
                if status is None or status.job_id != job.id or not status.permits(worker_id):
                    return None
            if not assignments.bind_workspace(flow, row, worker_id, tx.now()):
                return None
            return Placement(job, row.workspace, row.generation)

        attempts = AttemptStore(tx)
        call = required(job.budget)
        task = AskTask.from_job(job)
        assert isinstance(task.input, StandaloneAskInput)
        request = task.input
        source_attempt = (
            attempts.get_attempt(job.attempt_id) if job.attempt_id is not None else None
        )
        flow_agent = source_attempt.coding_agent if source_attempt is not None else None
        candidates = (
            available
            if job.flow_id is None
            else [
                w
                for w in available
                if (w.worker_id, w.connection_epoch, job.flow_id) not in blocked_flows
            ]
        )
        chosen = select_slot(
            (w, capability_rank(request, w, preferred_agent=flow_agent)) for w in candidates
        )
        if chosen is not None and chosen.worker_id == worker_id:
            assert chosen.inference is not None
            agent = resolve_inference_backend(
                chosen.coding_agent, chosen.allowed_coding_agents, flow_agent
            )
            backend = (
                chosen.inference.adapter_version
                if agent is None or agent == chosen.coding_agent
                else f"{agent}/v1"
            )
            prepared = call.model_copy(
                update={
                    "invocation": AskInvocation(
                        request_id=execution_call_id(job.id, token), timeout_seconds=request.timeout_seconds,
                    ),
                    "assignment_epoch": connection_epoch,
                    "coding_agent": agent,
                    "backend": backend,
                }
            )
            return Placement(job.model_copy(update={"budget": prepared}),
                             chosen.workspace, chosen.generation)
        return None
