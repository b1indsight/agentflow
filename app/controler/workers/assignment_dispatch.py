"""Assignment transitions on one authenticated worker connection."""

from dataclasses import dataclass

from app.communication.server_protocol import ProtocolViolation
from app.communication.session import Session
from app.contracts.protocol.execution import ExecuteRequest
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.result_models import ResultPending
from app.controler.workers.completion import WorkerCompletion
from app.controler.workers.dispatch_queue import DispatchQueue, Execution, stop_for
from app.controler.workers.recovery import RecoveryUpdate, WorkerRecovery
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.results import ResultApplication
from app.domain.models import JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore


@dataclass
class AssignmentDispatch:
    """Drive a selected execution through authorization and its first worker response."""

    worker_id: str
    epoch: str
    session: Session[WorkerMessageUnion, ServerMessageUnion]
    dispatch: DispatchQueue
    assignments: AssignmentStore
    jobs: JobStore
    stops: StopStore
    coordinator: JobCoordinator
    results: ResultApplication
    recovery: WorkerRecovery
    completion: WorkerCompletion

    def prepare_dispatch(self, entry: Execution) -> ExecuteRequest | None:
        """Authorize one ready queue head, then construct and mark its request."""
        assert entry.ready and entry.job is not None
        job = self.assignments.authorize_dispatch(entry.job_id, self.worker_id, entry.token, self.epoch)
        if job is None:
            if not self.coordinator.claim_retired(entry.job):
                raise ProtocolViolation("assignment changed before dispatch authorization")
            self.dispatch.remove(entry.flow_id, entry)
            return None

        inputs = entry.inputs
        assert inputs is not None
        request = ExecuteRequest.from_job(
            job, inputs.task, secret=inputs.secret, model=inputs.model, effort=inputs.effort,
        )
        entry.job = job
        entry.dispatched()
        self.dispatch.rotate(entry.flow_id, dispatched=True)
        return request

    def started(self, job_id: int, token: str) -> None:
        """Commit the start before notifying Workflow and updating local recovery."""
        entry = self.dispatch.active(job_id, token)
        if entry is None or not entry.awaiting_start or entry.job is None or entry.stop is not None:
            raise ProtocolViolation("unexpected Started")
        if entry.journaled:
            self.completion.validate_active(job_id, token)
        job = entry.job
        if not self.assignments.start_assignment(job_id, job.attempt_id, self.worker_id, token, self.epoch):
            raise ProtocolViolation("assignment is no longer active")
        entry.started()
        if entry.journaled:
            self.coordinator.mark_started(job, self.worker_id)
            self.recovery.update(RecoveryUpdate(self.epoch, job_id, token, "started"))

    async def rejected(self, entry: Execution) -> StopIntent | tuple[str, ...]:
        """Handle a correlated pre-start rejection, returning a stop to begin or routes to forget."""
        job_id, token = entry.job_id, entry.token
        # A validation error supplies no stop receipt, even if the worker never started.
        if stop_for(self.dispatch, job_id) is not None:
            return ()
        if not self.assignments.reject_assignment(job_id, self.worker_id, token, self.epoch):
            if not entry.journaled:
                return ()  # A late rejection must never release a replacement assignment.
            for intent in self.stops.pending_for_worker(self.worker_id):
                if intent.job_id == job_id:
                    return intent
            raise ProtocolViolation("assignment rejection fence expired; recovery required")

        try:
            await self.results.apply(job_id)
        except ResultPending:
            if entry.journaled:
                raise
            # No journal acceptance is required. Recovery owns the durable inbox.
            return self.completion.release_execution(entry)
        current = self.jobs.get_job(job_id)
        if current is None or current.result_applied_at is None or current.state is not JobState.FAILED:
            raise ResultPending("assignment rejection application has not committed")
        if (
            self.session.closed
            or current.assigned_worker_id != self.worker_id
            or current.assignment_token != token
        ):
            raise ProtocolViolation("assignment rejection lost its connection fence")
        return self.completion.release_execution(entry)
