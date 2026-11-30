"""Schedule repairs for current pull-request checks under the workflow lock."""

from app.domain.models import Flow, FlowState, JobKind
from app.github.checks import FailedCheck
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore


def queue_ci_revision(tx: Database, flow: Flow, head: str, failures: list[FailedCheck]) -> None:
    """Batch newly failed checks once per run and Attempt. Busy flows are polled again."""
    if not failures or flow.state is not FlowState.REVIEW:
        return
    jobs, reviews = JobStore(tx), ReviewStore(tx)
    if reviews.has_active_batch(flow.id) or jobs.reopen_blocked(flow.id) or StopStore(tx).has_pending(flow.id):
        return
    reported = jobs.reported_ci_failures(flow.required_attempt_id, head)
    new = [item for item in failures if item.id not in reported]
    if not new:
        return
    instruction = [
        f"Check the CI results and logs for commit {head}.",
        "Fix the failures that still apply, run the affected checks and push the fix.",
    ]
    for item in new:
        line = f"- {item.name}: {item.result}"
        if item.url:
            line += f" ({item.url})"
        if item.detail:
            line += f"\n  {item.detail[:1000]}"
        instruction.append(line)
    batch = reviews.create_batch(flow, trigger="strong", feedback=[])
    job = jobs.enqueue_job(flow, JobKind.REVISION, {
        "batch_id": batch.id, "purpose": "revise", "instruction": "\n".join(instruction),
        "ci_head_sha": head, "ci_failure_ids": [item.id for item in new],
    })
    reviews.advance(batch.id, job)
