"""Reconcile worker execution reports during registration."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum, auto

from loguru import logger

from app.contracts.protocol.execution import RecoveryDecision, RecoveryDescriptor, TerminalPayload
from app.controler.workers.dispatch_queue import DispatchQueue
from app.domain.models import Job, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.telemetry.metrics import Metrics

_TERMINAL = (JobState.DONE, JobState.FAILED)


class RecoveryAction(Enum):
    """Next operation on a report. Store writes can still deny recovery."""

    REJECT_ASSIGNMENT = auto()
    REJECT_DIGEST = auto()
    REPLAY_APPLIED = auto()
    REQUEUE = auto()
    RETAIN = auto()
    RESUME = auto()
    REPLAY = auto()


def decide(worker_id: str, report: RecoveryDescriptor, job: Job | None) -> RecoveryAction:
    """Choose the next operation after ruling out a stop. Store writes remain authoritative."""
    if (job is None or not job.uses_workspace or job.assigned_worker_id != worker_id
            or job.assignment_token != report.assignment_token):
        return RecoveryAction.REJECT_ASSIGNMENT
    if job.result_digest is not None and report.result_digest is not None:
        if job.result_digest != report.result_digest:
            return RecoveryAction.REJECT_DIGEST
        if job.result_applied_at is not None and job.state in _TERMINAL:
            return RecoveryAction.REPLAY_APPLIED
    if report.state == "received":
        return RecoveryAction.REQUEUE
    if report.state == "started":
        return RecoveryAction.RESUME if report.executor_active else RecoveryAction.RETAIN
    return RecoveryAction.REPLAY


@dataclass(frozen=True)
class RecoveryTransport:
    """Connection operations available during recovery, without access to the session or routes."""

    begin_stop: Callable[[StopIntent], Awaitable[None]]
    reject: Callable[[int, str], Awaitable[None]]
    expect_result: Callable[[int, str], None]


@dataclass
class WorkerRecovery:
    """Coordinate one connection's recovery using its original assignment fences."""

    worker_id: str
    epoch: str
    jobs: JobStore
    stops: StopStore
    assignments: AssignmentStore
    dispatch: DispatchQueue
    metrics: Metrics | None
    verify_stored_result: Callable[[int, str], tuple[Job, TerminalPayload]]
    transport: RecoveryTransport

    async def reconcile(self, recoveries: list[RecoveryDescriptor]) -> list[RecoveryDecision]:
        """Process a page in order. Only resume and replay enter the registration reply."""
        if not recoveries:
            return []

        decisions: list[RecoveryDecision] = []
        pending = {intent.job_id: intent for intent in self.stops.pending_for_worker(self.worker_id)}
        for report in recoveries:
            stop = pending.get(report.job_id)
            if stop is None and report.stop_request_id is not None:
                stop = self.stops.receipt_request(self.worker_id, report.stop_request_id)
            if stop is not None:
                await self.transport.begin_stop(stop)
                continue
            decision = await self._recover(report)
            if decision is not None:
                decisions.append(decision)
        return decisions

    async def missing_journal(self, job_id: int) -> None:
        """Try a fenced requeue only when the final inventory lacks a journal and no start is recorded."""
        job = self.jobs.get_job(job_id)
        if job is None or job.assignment_token is None:
            return
        if job.started_at is None and self.assignments.requeue_assignment(
            job.id, self.worker_id, job.assignment_token, self.epoch
        ):
            return
        logger.warning("retaining workspace for job {}: original journal is missing", job.id)

    async def _recover(self, report: RecoveryDescriptor) -> RecoveryDecision | None:
        """Apply one decision after checking stop precedence for this report."""
        job_id, token = report.job_id, report.assignment_token
        job = self.jobs.get_job(job_id)
        action = decide(self.worker_id, report, job)
        if action is RecoveryAction.REJECT_ASSIGNMENT:
            await self.transport.reject(job_id, "assignment fence expired")
            return None
        if action is RecoveryAction.REJECT_DIGEST:
            await self.transport.reject(job_id, "recovery result conflicts with persisted digest")
            return None

        assert job is not None
        if action is RecoveryAction.REPLAY_APPLIED:
            return self._replay_applied_result(job, token)
        if action is RecoveryAction.REQUEUE:
            requeued = self.assignments.requeue_assignment(job_id, self.worker_id, token, self.epoch)
            retired_unstarted = (job.state in _TERMINAL and job.started_at is None
                                 and job.dispatch_authorized_at is None)
            if not requeued and not retired_unstarted:
                logger.warning("retaining dispatched job {} with incomplete start evidence", job_id)
                return None
            await self.transport.reject(job_id, "unstarted assignment abandoned")
            return None
        if action is RecoveryAction.RETAIN:
            logger.warning("retaining job {}: original executor exit cannot be confirmed", job_id)
            return None
        if not self.assignments.resume_assignment(job_id, self.worker_id, token, self.epoch):
            await self.transport.reject(job_id, "assignment can no longer be resumed")
            return None

        self.dispatch.add(job)
        self.transport.expect_result(job_id, token)
        return RecoveryDecision(
            job_id=job_id, assignment_token=token,
            action="replay" if action is RecoveryAction.REPLAY else "resume",
        )

    def _replay_applied_result(self, job: Job, token: str) -> RecoveryDecision:
        self.verify_stored_result(job.id, token)
        if self.metrics is not None:
            self.metrics.replays.inc()
        logger.bind(
            event="job_result",
            reason_code="ok",
            job_id=job.id,
            flow_id=job.flow_id,
            worker_id=self.worker_id,
            epoch=self.epoch,
        ).info("")
        self.dispatch.add(job)
        return RecoveryDecision(job_id=job.id, assignment_token=token, action="replay")
