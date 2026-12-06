"""Schedule repairs for current pull-request checks under the workflow lock."""

from app.domain.models import Flow, FlowState, JobKind
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore


def queue_ci_revision(tx: Database, flow: Flow, head: str, failures: list[str]) -> None:
    """Batch newly failed checks once per run and Attempt. Busy flows are polled again."""
    attempt = AttemptStore(tx).get_current_attempt(flow)
    if not failures or flow.state is not FlowState.REVIEW or attempt.awaiting_input or attempt.delivery is None:
        return
    jobs, reviews = JobStore(tx), ReviewStore(tx)
    if reviews.has_active_batch(flow.id) or jobs.reopen_blocked(flow.id) or StopStore(tx).has_pending(flow.id):
        return
    reported = jobs.reported_ci_failures(flow.required_attempt_id, head)
    new = [check_id for check_id in failures if check_id not in reported]
    if not new:
        return
    jobs.enqueue_job(flow, JobKind.CODING, {
        "pr_number": attempt.delivery.required_pr_number, "purpose": "code", "ci_head_sha": head, "ci_failure_ids": new,
        "instruction": ("CI failed on this pull request. Run the repository's CI checks locally, "
                        "fix the failures, rerun the checks and push the fix."),
    })
