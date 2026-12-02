"""Schedule repairs for current pull-request checks under the workflow lock."""

from app.domain.models import Flow, FlowState, JobKind
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore


def queue_ci_revision(tx: Database, flow: Flow, head: str, failures: list[str]) -> bool:
    """Batch newly failed checks once per run and Attempt. Busy flows are polled again."""
    if not failures or flow.state is not FlowState.REVIEW:
        return False
    jobs, reviews = JobStore(tx), ReviewStore(tx)
    if reviews.has_active_batch(flow.id) or jobs.reopen_blocked(flow.id) or StopStore(tx).has_pending(flow.id):
        return False
    reported = jobs.reported_ci_failures(flow.required_attempt_id, head)
    new = [check_id for check_id in failures if check_id not in reported]
    if not new:
        return False
    batch = reviews.create_batch(flow, trigger="strong", feedback=[])
    job = jobs.enqueue_job(flow, JobKind.REVISION, {
        "batch_id": batch.id, "purpose": "revise", "ci_head_sha": head, "ci_failure_ids": new,
    })
    reviews.advance(batch.id, job)
    return True
