"""Pure inference-call decisions over locked facts; stores own locking, fencing and writes."""

from collections.abc import Sequence
from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.domain.inference_models import (
    LOCAL_BUB_WORKER_ID,
    ExecutionBudget,
    InferenceFailure,
    InferenceSummary,
    InferenceTask,
)
from app.domain.models import CodingBackend, Flow, Job, JobKind, JobState, WorkerRecord
from app.domain.review_models import ReviewBatch


class JobSettlement(BaseModel):
    """What to persist for one settled attempt; ``failure.code`` becomes the job's last error."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    state: JobState
    budget: ExecutionBudget | None
    last_error: str | None = None
    failure: InferenceFailure | None


def decide_inference_cancellation(
    job: Job, *, flow: Flow | None, batch: ReviewBatch | None, batch_current: bool, now: datetime,
) -> InferenceFailure | None:
    """Only source currentness and the assignment lease can retire an active call.

    ``flow`` is the row of ``job.flow_id`` and ``batch`` the row of the call's batch, each
    None when the call has no such source. ``batch_current`` is the review store's
    currentness check for that batch.
    """
    call = job.budget
    assert call is not None
    if call.cancel_failure is not None:
        return call.cancel_failure
    if job.flow_id is not None and (
        flow is None
        or not flow.accepts(JobKind.ASK)
        or flow.current_attempt_id != call.source_attempt_id
    ):
        return InferenceFailure(code="cancelled")
    if call.batch_id is not None:
        assert batch is not None
        if (batch.inference_job_id != job.id or not batch_current or batch.decision is not None
                or (call.context_digest is not None
                    and (batch.context is None or batch.context.digest != call.context_digest))):
            return InferenceFailure(code="cancelled")
    # An on-time durable answer stays valid when application resumes after restart.
    received = job.result_received_at if job.state is JobState.RUNNING and job.result_applied_at is None else None
    if job.state is JobState.RUNNING and job.lease_expires_at is not None and (received or now) >= job.lease_expires_at:
        return InferenceFailure(code="execution_timeout")
    return None


def decide_settlement(
    job: Job, failure: InferenceFailure | None, *, cancellation: InferenceFailure | None, now: datetime, state: JobState | None = None,
) -> JobSettlement:
    """Finish, fail or requeue one attempt; cancellation overrides the reported outcome.

    Only reservations lost before dispatch may return to the queue.
    """
    call = job.budget
    if call is None:
        if state is None or failure is not None or cancellation is not None:
            raise ValueError("workflow settlement requires a terminal state")
        error = job.last_error
        if state is JobState.DONE and error == job.verify_last_error:
            error = None
        return JobSettlement(state=state, budget=None, failure=None, last_error=error)
    dispatched = job.state is JobState.RUNNING and job.dispatch_authorized_at is not None
    failure = cancellation or failure
    if not dispatched and failure is not None and failure.code == "connection_closed":
        # The worker never saw the reservation and remains eligible after reconnect.
        return JobSettlement(state=JobState.QUEUED, budget=call, failure=None)
    if failure is None:
        return JobSettlement(state=JobState.DONE, budget=call, failure=None)
    summary = InferenceSummary(
        logical_call_id=call.logical_call_id, attempts=job.attempt,
        stop_reason="deadline" if failure.code == "execution_timeout" else "non_retryable",
        last_failure_code=failure.code, last_worker_id=job.assigned_worker_id if dispatched else None,
        backend=call.backend, finished_at=now,
        elapsed_ms=max(0, int((now - job.created_at).total_seconds() * 1000)),
    )
    call = call.model_copy(update={
        "failures": [*call.failures, failure] if dispatched else call.failures,
        "cancel_failure": cancellation, "summary": summary,
    })
    return JobSettlement(state=JobState.FAILED, budget=call, failure=failure, last_error=failure.code)


def resolve_inference_backend(
    worker_coding_agent: CodingBackend | None,
    allowed_coding_agents: Sequence[CodingBackend] | None,
    flow_coding_agent: CodingBackend | None,
) -> CodingBackend | None:
    """Follow the Flow's coding agent when the worker allows it; otherwise use its first-ranked backend.

    Returns ``None`` for non-agent providers (such as the controller-managed Bub worker).
    """
    if worker_coding_agent is None:
        return None
    allowed = allowed_coding_agents or (worker_coding_agent,)
    if flow_coding_agent is not None and flow_coding_agent in allowed:
        return flow_coding_agent
    return worker_coding_agent


def capability_rank(
    task: InferenceTask, worker: WorkerRecord, *, preferred_agent: CodingBackend | None = None,
) -> tuple[bool, bool] | None:
    """A compatible worker's preference within the least-recently-assigned order."""
    if worker.inference is None or not worker.inference.supports(task):
        return None
    allowed = worker.allowed_coding_agents or ([worker.coding_agent] if worker.coding_agent else ())
    misses_agent = preferred_agent is not None and preferred_agent not in allowed
    return (worker.worker_id != LOCAL_BUB_WORKER_ID, misses_agent)
