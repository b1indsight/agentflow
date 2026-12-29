"""Pure lease decisions over locked facts; stores own fencing and atomic updates."""

from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from app.domain.models import Job, JobState
from app.github import GitHubError, retry_delay

RECOVERY_BLOCKED = "Worker recovery timed out before executor status could be confirmed"


class RecoveryAction(StrEnum):
    KEEP = "keep"
    REQUEUE = "requeue"
    BLOCKED = "blocked"
    FENCE = "fence"
    LOST = "lost"
    CHECK_CANCEL = "check_cancel"
    START_PROVIDER_GRACE = "start_provider_grace"
    CLEAR_PROVIDER_GRACE = "clear_provider_grace"
    UNAVAILABLE = "unavailable"


def decide_job_recovery(
    job: Job, now: datetime, *, disconnected: bool, has_pending_stop: bool, provider_available: bool | None = None,
) -> RecoveryAction:
    """Choose one recovery action under the same receipt and ownership rules."""
    if job.result_received_at is not None and job.result_applied_at is None:
        return RecoveryAction.KEEP
    if not job.uses_workspace:
        # Only queued assessments have a provider observation. A compatible
        # provider resets the outage window even while its slot is occupied.
        if job.state is JobState.QUEUED and provider_available is not None:
            if provider_available:
                return RecoveryAction.CLEAR_PROVIDER_GRACE if job.recovery_deadline is not None else RecoveryAction.CHECK_CANCEL
            if job.recovery_deadline is None:
                return RecoveryAction.START_PROVIDER_GRACE
            if now >= job.recovery_deadline:
                return RecoveryAction.UNAVAILABLE
        return RecoveryAction.LOST if disconnected and job.state is JobState.RUNNING else RecoveryAction.CHECK_CANCEL
    may_have_executed = job.started_at is not None or job.dispatch_authorized_at is not None
    if disconnected:
        return RecoveryAction.FENCE if may_have_executed else RecoveryAction.KEEP
    if (not may_have_executed and not has_pending_stop
            and job.lease_expires_at is not None and job.lease_expires_at <= now):
        return RecoveryAction.REQUEUE
    if job.recovery_deadline is None or job.recovery_deadline > now:
        return RecoveryAction.KEEP
    return RecoveryAction.BLOCKED if may_have_executed else RecoveryAction.KEEP


class PreparationRetry(BaseModel):
    """Retry bookkeeping for one failed or expired preparation read."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    failures: int
    first_failed_at: datetime
    # None: the budget or window is spent and the job ends as a control failure.
    next_at: datetime | None
    cause: str
    reason: str


def decide_preparation_retry(
    job: Job, error: GitHubError | None, *, now: datetime, max_failures: int, window_seconds: float,
) -> PreparationRetry:
    """Retry a transient read within its failure count and time window, else stop.

    A missing error means the persisted window expired before another request was
    issued. The window starts at the first failure, and a retry that would only be
    allowed after it closes is not scheduled.
    """
    failures = job.prepare_failures + (error is not None)
    first = job.prepare_first_failed_at or now
    next_at = now + timedelta(seconds=retry_delay(failures, now, error))
    permanent = error is not None and not error.retryable
    exhausted = (permanent or error is None or failures >= max_failures
                 or next_at >= first + timedelta(seconds=window_seconds))
    cause = str(error) if error else job.prepare_last_error or "preparation window expired"
    return PreparationRetry(
        failures=failures, first_failed_at=first, next_at=None if exhausted else next_at, cause=cause,
        reason=f"preparation retry budget/window exhausted: {cause}" if exhausted and not permanent else cause,
    )
