"""Match queued jobs to workspace and default slots under lock."""

from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime

from app.contracts.protocol.execution import AskTask, execution_call_id
from app.domain.ask import AskInvocation, StandaloneAskInput
from app.domain.job_policy import (
    capability_rank,
    resolve_inference_backend,
)
from app.domain.models import Flow, Job, WorkerRecord
from app.domain.scheduling.policy import evaluate, select_slot, workspace_rank
from app.persistence.assignments import AssignmentStore, JobCandidate, WorkspaceCandidate
from app.persistence.database import Database, required
from app.persistence.flows import AttemptStore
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
        # Turn transfers affect slot order only. Equal ranks still use original FIFO.
        return (*workspace_rank(self.flow.priority, self.job.scheduling_misses), self.job.created_at, self.job.id)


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
            offers = None
            for candidate in candidates:
                if candidate.workspace is not None:
                    # Compete at the first eligible workspace position. Independent
                    # Ask slots retain their place in the shared queue.
                    if offers is None:
                        offers = self._workspace_offers(assignments, candidates, worker_id, connection_epoch, now)
                    if candidate.id not in offers:
                        continue
                    while offers:
                        displaced = next(iter(offers))
                        best = min(offers, key=lambda key: offers[key].rank)
                        winner = offers.pop(best)
                        slot = winner.slot
                        if not assignments.bind_workspace(winner.flow, slot, worker_id, now):
                            continue
                        assignments.record_misses(list(offers), displaced=displaced, winner=winner.job)
                        return assignments.claim_job(
                            winner.job, worker_id, token, connection_epoch, slot.workspace, slot.generation,
                            flow=winner.flow,
                        )
                    continue
                locked = assignments.lock_candidate(worker_id, connection_epoch, now, candidate)
                if locked is None:
                    continue
                flow, job, _ = locked
                selected = self._place_ask(
                    tx, job, flow, workers, worker_id, connection_epoch, token, blocked_flows or frozenset(),
                )
                if selected is not None:
                    return assignments.claim_job(
                        selected.job, worker_id, token, connection_epoch, selected.workspace, selected.generation,
                        flow=flow,
                    )
        return None

    @staticmethod
    def _workspace_offers(
        assignments: AssignmentStore, candidates: list[JobCandidate], worker: str, epoch: str, now: datetime,
    ) -> dict[int, WorkspaceOffer]:
        """Collect one locked head per Flow before a binding consumes capacity."""
        heads: dict[int, WorkspaceOffer] = {}
        for candidate in candidates:
            if candidate.workspace is None:
                continue
            locked = assignments.lock_candidate(worker, epoch, now, candidate)
            if locked is None:
                continue
            flow, job, slot = locked
            assert flow is not None and slot is not None
            heads[flow.id] = WorkspaceOffer(flow, job, slot)
        unbound = [key for key, offer in heads.items() if offer.slot.bound_flow is None]
        statuses = evaluate(assignments.scheduling_snapshot(unbound)) if unbound else {}
        return {
            offer.job.id: offer for key, offer in heads.items()
            if offer.slot.bound_flow is not None or (
                (status := statuses.get(key)) is not None and status.job_id == offer.job.id and status.permits(worker)
            )
        }

    @staticmethod
    def _place_ask(
        tx: Database, job: Job, flow: Flow | None, available: list[WorkerRecord],
        worker_id: str, connection_epoch: str, token: str, blocked_flows: AbstractSet[tuple[str, str, int]],
    ) -> Placement | None:
        """Resolve a standalone Ask against the available default slots."""
        if JobStore(tx).check_cancellation(job, flow=flow) is not None:
            return None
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
