"""Orchestrate polling and locked rechecks for the execution and inference lanes."""

from collections.abc import Set as AbstractSet
from dataclasses import dataclass

from app.contracts.protocol.execution import AskTask, execution_call_id
from app.domain.inference_models import InferenceFailure, InferenceTask
from app.domain.inference_policy import (
    MAX_INFERENCE_ATTEMPTS,
    capability_rank,
    plan_inference_attempt,
    resolve_inference_backend,
)
from app.domain.models import Flow, Job, WorkerRecord
from app.domain.scheduling.policy import evaluate, select_slot
from app.persistence.assignments import AssignmentStore, WorkspaceCandidate
from app.persistence.database import Database, required
from app.persistence.flows import AttemptStore
from app.persistence.jobs import JobStore


@dataclass(frozen=True)
class Placement:
    """A locked job and the exact worker slot selected for this claim."""

    job: Job
    workspace: str
    generation: int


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
            unbound = {c.flow_id for c in candidates if c.workspace is not None and c.bound_flow is None
                       and c.flow_id is not None}
            eligible = {
                flow_id for flow_id, status in evaluate(assignments.scheduling_snapshot(list(unbound))).items()
                if status.permits(worker_id)
            } if unbound else set()
            for candidate in candidates:
                if (candidate.workspace is not None and candidate.bound_flow is None
                        and candidate.flow_id not in eligible):
                    continue
                locked = assignments.lock_candidate(worker_id, connection_epoch, now, candidate)
                if locked is None:
                    continue
                flow, job, row = locked
                selected = self._place(
                    tx, job, flow, row, workers, worker_id, connection_epoch, token, blocked_flows or frozenset(),
                )
                if selected is None:
                    continue
                claimed = assignments.claim_job(
                    selected.job, worker_id, token, connection_epoch, selected.workspace, selected.generation, flow=flow,
                )
                if claimed is None:
                    JobStore(tx).settle_locked(job, InferenceFailure(code="execution_timeout"), flow=flow)
                return claimed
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

        jobs = JobStore(tx)
        attempts = AttemptStore(tx)
        call = required(job.budget)
        task = AskTask.from_job(job)
        assert isinstance(task.input, InferenceTask)
        attempt = plan_inference_attempt(call, task.input, request_id=execution_call_id(job.id, token), now=tx.now())
        if attempt is None:
            return None
        if isinstance(attempt, InferenceFailure):
            jobs.settle_locked(job, attempt, flow=flow)
            return None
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
            (w, capability_rank(call, attempt, w, preferred_agent=flow_agent)) for w in candidates
        )
        if chosen is not None and chosen.worker_id == worker_id:
            assert job.attempt < MAX_INFERENCE_ATTEMPTS and chosen.inference is not None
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
                    "current_task": attempt,
                    "assignment_epoch": connection_epoch,
                    "coding_agent": agent,
                    "backend": backend,
                    "next_attempt_at": None,
                }
            )
            return Placement(job.model_copy(update={"budget": prepared}),
                             chosen.workspace, chosen.generation)
        return None
