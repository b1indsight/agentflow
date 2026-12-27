"""Orchestrate polling and locked rechecks for the execution and inference lanes."""

from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from uuid import uuid4

from app.domain.inference_models import InferenceFailure
from app.domain.inference_policy import (
    MAX_INFERENCE_ATTEMPTS,
    choose_inference_worker,
    plan_inference_attempt,
    resolve_inference_backend,
)
from app.domain.models import Flow, Job, JobState, WorkerRecord
from app.domain.scheduling.policy import evaluate
from app.persistence.assignments import AssignmentStore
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
                worker_id, connection_epoch, now, execute=execute, standalone=blocked_flows is not None,
            )
            unbound = {c.flow_id for c in candidates if c.workspace is not None and c.bound_flow is None
                       and c.flow_id is not None}
            eligible = {
                flow_id for flow_id, status in evaluate(assignments.scheduling_snapshot(list(unbound))).items()
                if status.permits(worker_id)
            } if unbound else set()
            for candidate in candidates:
                if candidate.workspace is None:
                    flow = tx.lock_workflow(candidate.flow_id) if candidate.flow_id is not None else None
                    job = tx.lock_job(candidate.id)
                    if job is None or job.state is not JobState.QUEUED:
                        continue
                    selection = self._match_capability(
                        tx, job, flow, workers, worker_id, connection_epoch, blocked_flows or frozenset(),
                    )
                    if selection is None:
                        continue
                    job, workspace, generation = selection.job, selection.workspace, selection.generation
                else:
                    if candidate.bound_flow is None and candidate.flow_id not in eligible:
                        continue
                    locked = assignments.lock_candidate(worker_id, connection_epoch, now, candidate)
                    if locked is None:
                        continue
                    flow, job, row = locked
                    if row.bound_flow is None:
                        status = evaluate(assignments.scheduling_snapshot([flow.id])).get(flow.id)
                        if (
                            status is None
                            or status.job_id != job.id
                            or not status.permits(worker_id)
                        ):
                            continue
                    if not assignments.bind_workspace(flow, row, worker_id, now):
                        continue
                    workspace, generation = row.workspace, row.generation
                claimed = assignments.claim_job(job, worker_id, token, connection_epoch, workspace, generation, flow=flow)
                if claimed is None:
                    JobStore(tx).settle_locked(job, InferenceFailure(code="execution_timeout"), flow=flow)
                return claimed
        return None

    @staticmethod
    def _match_capability(
        tx: Database, job: Job, flow: Flow | None, available: list[WorkerRecord], worker_id: str,
        connection_epoch: str, blocked_flows: AbstractSet[tuple[str, str, int]],
    ) -> Placement | None:
        """Match a frozen Ask to a backend without reserving a repository."""
        inference = JobStore(tx)
        attempts = AttemptStore(tx)
        if inference.cancel_locked_inference(job, flow=flow) is not None:
            return None
        call = required(job.inference)
        attempt = plan_inference_attempt(call, request_id=uuid4().hex, now=tx.now())
        if attempt is None:
            return None
        if isinstance(attempt, InferenceFailure):
            inference.settle_locked(job, attempt, flow=flow)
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
        chosen = choose_inference_worker(call, attempt, candidates, preferred_agent=flow_agent)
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
            return Placement(job.model_copy(update={"inference": prepared}),
                             chosen.workspace, chosen.generation)
        return None
