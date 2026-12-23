"""Orchestrate polling and locked rechecks for the execution and inference lanes."""

from collections.abc import Set as AbstractSet
from datetime import datetime
from typing import Literal
from uuid import uuid4

from app.domain.inference_models import InferenceFailure
from app.domain.inference_policy import (
    MAX_INFERENCE_ATTEMPTS,
    choose_inference_worker,
    plan_inference_attempt,
    resolve_inference_backend,
)
from app.domain.models import Job, JobState
from app.domain.scheduling.policy import evaluate
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database, required
from app.persistence.flows import AttemptStore
from app.persistence.inference import InferenceStore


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
        slot: Literal["execute", "infer"] = "execute",
        blocked_flows: AbstractSet[tuple[str, str, int]] = frozenset(),
    ) -> Job | None:
        """Claim a concrete workspace, retaining Flow affinity and the single inference lane.

        Execute retains Flow affinity; infer compares ready capabilities without claiming
        a repository. Worker-first locks make local preference independent of poll order.
        """
        if slot not in {"execute", "infer"}:
            raise ValueError("unknown worker slot")
        now = self.database.now()
        with self.database.transaction() as tx:
            # A Flow may also own an inference lane on another worker. Fence all
            # owners in deterministic order before locking any Flow or job.
            tx.lock_workers()
            assignments = AssignmentStore(tx)
            if slot == "infer":
                return self._assign_inference(
                    tx, assignments, worker_id, token, connection_epoch, blocked_flows
                )
            return self._assign_coding(assignments, worker_id, token, connection_epoch, now)

    @staticmethod
    def _assign_inference(
        tx: Database,
        assignments: AssignmentStore,
        worker_id: str,
        token: str,
        connection_epoch: str,
        blocked_flows: AbstractSet[tuple[str, str, int]],
    ) -> Job | None:
        """Offer each due call to its preferred ready worker; claim when that is the caller."""
        available = assignments.inference_workers()
        if not any(
            w.worker_id == worker_id and w.connection_epoch == connection_epoch for w in available
        ):
            return None
        pending = assignments.pending_inference()
        inference = InferenceStore(tx)
        attempts = AttemptStore(tx)
        for row in pending:
            # Lock Flow then job once in worker -> Flow -> job order before deciding.
            flow = tx.lock_workflow(row.flow_id) if row.flow_id is not None else None
            job = tx.lock_job(row.id)
            if job is None or job.state is not JobState.QUEUED:
                continue
            if inference.cancel_locked_inference(job, flow=flow) is not None:
                continue
            call = required(job.inference)
            attempt = plan_inference_attempt(call, request_id=uuid4().hex, now=tx.now())
            if attempt is None:
                continue
            if isinstance(attempt, InferenceFailure):
                inference.settle_inference(job, attempt, flow=flow)
                continue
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
                if call.deadline_at <= tx.now():
                    inference.settle_inference(
                        job, InferenceFailure(code="execution_timeout"), flow=flow
                    )
                    return None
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
                return assignments.claim_job(
                    job.model_copy(update={"inference": prepared}),
                    worker_id,
                    token,
                    connection_epoch,
                    chosen.workspace,
                    chosen.generation,
                    flow=flow,
                )
        return None

    @staticmethod
    def _assign_coding(
        assignments: AssignmentStore,
        worker_id: str,
        token: str,
        connection_epoch: str,
        now: datetime,
    ) -> Job | None:
        """Skip losing candidates before taking Flow locks, then verify the exact job."""
        candidates = assignments.coding_candidates(worker_id, connection_epoch, now)
        # A losing poll must not lock every Flow and every slot in the queue.
        unbound = {c.flow_id for c in candidates if c.bound_flow is None}
        eligible = {
            flow_id
            for flow_id, status in evaluate(assignments.scheduling_snapshot(list(unbound))).items()
            if status.permits(worker_id)
        }
        for candidate in candidates:
            if candidate.bound_flow is None and candidate.flow_id not in eligible:
                continue
            locked = assignments.lock_candidate(worker_id, connection_epoch, now, candidate)
            if locked is None:
                continue
            flow, job, row = locked
            score = None
            if row.bound_flow is None:
                status = evaluate(assignments.scheduling_snapshot([flow.id])).get(flow.id)
                if (
                    status is None
                    or status.job_id != job.id
                    or not (current := status.permits(worker_id))
                ):
                    continue
                score = current.score
            claimed = assignments.claim_workspace(
                flow, job, row, worker_id, token, connection_epoch, now, score
            )
            if claimed is not None:
                return claimed
        return None
