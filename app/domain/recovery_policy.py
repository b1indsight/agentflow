"""Pure lease decisions over locked facts; stores own fencing and atomic updates."""

from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from app.domain.models import DeliveryState, FlowState, Job, JobKind
from app.github import GitHubError, retry_delay

RECOVERY_BLOCKED = "Flow blocked: original worker executor status is unknown"


class RecoveryAction(StrEnum):
    KEEP = "keep"
    REQUEUE = "requeue"
    BLOCKED = "blocked"


class JobRecoveryFacts(BaseModel):
    """A running job and its related facts read under the sweeper's worker locks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: int
    flow_id: int
    kind: JobKind
    flow_state: FlowState
    delivery_state: DeliveryState | None
    lease_expires_at: datetime | None
    recovery_deadline: datetime | None
    started_at: datetime | None = None
    dispatch_authorized_at: datetime | None = None
    result_received_at: datetime | None = None
    has_pending_stop: bool = False


def decide_job_recovery(job: JobRecoveryFacts, now: datetime) -> RecoveryAction:
    """Requeue only proven unstarted work; unknown execution retains ownership.

    A closed/merged active Flow keeps its diagnostic even with an outstanding
    stop. Neither that diagnostic nor timeout authorizes releasing its binding.
    """
    if job.result_received_at is not None:
        return RecoveryAction.KEEP
    # SQL dispatch/reconnect paths use persistence.jobs.MAY_HAVE_EXECUTED_SQL for the same proof.
    may_have_executed = job.started_at is not None or job.dispatch_authorized_at is not None
    if (not may_have_executed and not job.has_pending_stop
            and job.lease_expires_at is not None and job.lease_expires_at <= now):
        return RecoveryAction.REQUEUE
    # Repeated scans must not replace the reason for an existing block.
    if job.flow_state is FlowState.BLOCKED:
        return RecoveryAction.KEEP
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


def preparation_retry_delay(
    failures: int, error: GitHubError | None, *, now: datetime, until: datetime, max_failures: int,
) -> float | None:
    """Share the retry budget and GitHub backoff across reads and credential signing."""
    if error is None or not error.retryable or failures >= max_failures:
        return None
    delay = retry_delay(failures, now, error)
    return delay if delay < (until - now).total_seconds() else None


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
    delay = preparation_retry_delay(
        failures, error, now=now, until=first + timedelta(seconds=window_seconds), max_failures=max_failures,
    )
    permanent = error is not None and not error.retryable
    cause = str(error) if error else job.prepare_last_error or "preparation window expired"
    return PreparationRetry(
        failures=failures, first_failed_at=first, next_at=None if delay is None else now + timedelta(seconds=delay), cause=cause,
        reason=f"preparation retry budget/window exhausted: {cause}" if delay is None and not permanent else cause,
    )
