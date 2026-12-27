"""Assignment transitions on one authenticated worker connection."""

from dataclasses import dataclass

from app.communication.server_protocol import ProtocolViolation
from app.communication.session import Session
from app.contracts.protocol.common import call_header
from app.contracts.protocol.execution import ExecuteRequest
from app.contracts.protocol.inference import InferenceDispatch, InferenceRequest
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.result_models import ResultPending
from app.controler.workers.completion import WorkerCompletion
from app.controler.workers.dispatch_queue import DispatchQueue, Execution, stop_for
from app.controler.workers.recovery import RecoveryUpdate, WorkerRecovery
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.results import ResultApplication
from app.domain.models import Job, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.persistence.workers import SettingsStore


@dataclass
class AssignmentDispatch:
    """Drive a selected execution through authorization and its first worker response."""

    worker_id: str
    epoch: str
    session: Session[WorkerMessageUnion, ServerMessageUnion]
    dispatch: DispatchQueue
    assignments: AssignmentStore
    settings: SettingsStore
    jobs: JobStore
    stops: StopStore
    coordinator: JobCoordinator
    results: ResultApplication
    recovery: WorkerRecovery
    completion: WorkerCompletion

    def prepare_dispatch(self, entry: Execution) -> ExecuteRequest | InferenceRequest | None:
        """Authorize one ready queue head, then construct and mark its request."""
        assert entry.ready and entry.job is not None
        job = self.assignments.authorize_dispatch(entry.job_id, self.worker_id, entry.token, self.epoch)
        if job is None:
            if not self.coordinator.claim_retired(entry.job):
                raise ProtocolViolation("assignment changed before dispatch authorization")
            self.dispatch.remove(entry.flow_id, entry)
            return None

        if entry.inference:
            request: ExecuteRequest | InferenceRequest = self._inference_request(job)
        else:
            inputs = entry.inputs
            assert inputs is not None
            request = ExecuteRequest.from_job(
                job, inputs.task, secret=inputs.secret, model=inputs.model, effort=inputs.effort,
            )
        entry.job = job
        entry.dispatched()
        self.dispatch.rotate(entry.flow_id)
        return request

    def _inference_request(self, job: Job) -> InferenceRequest:
        assert job.assignment_token is not None and job.inference is not None
        task = job.inference.current_task
        assert task is not None
        selected_agent = job.inference.coding_agent
        model, effort = None, None
        if selected_agent is not None:
            defaults = self.settings.get().for_backend(selected_agent)
            if defaults is not None:
                model, effort = defaults.utility_model, defaults.utility_effort
        return InferenceRequest(
            **call_header(task.request_id), method="worker.infer", arguments=InferenceDispatch(input=task),
            job_id=job.id, assignment_token=job.assignment_token, coding_agent=selected_agent,
            model=model, effort=effort,
        )

    def started(self, job_id: int, token: str) -> None:
        """Commit the start before notifying Workflow and updating local recovery."""
        entry = self.dispatch.get(job_id, token)
        if entry is None or not entry.awaiting_start or entry.job is None or entry.stop is not None:
            raise ProtocolViolation("unexpected Started")
        self.completion.validate_active(job_id, token)
        job = entry.job
        assert job.attempt_id is not None
        if not self.assignments.start_assignment(job_id, job.attempt_id, self.worker_id, token, self.epoch):
            raise ProtocolViolation("assignment is no longer active")
        self.coordinator.mark_started(job, self.worker_id)
        entry.started()
        self.recovery.update(RecoveryUpdate(self.epoch, job_id, token, "started"))

    async def rejected(self, entry: Execution) -> StopIntent | tuple[str, ...]:
        """Handle a correlated pre-start rejection, returning a stop to begin or routes to forget."""
        job_id, token = entry.job_id, entry.token
        # A validation error supplies no stop receipt, even if the worker never started.
        if stop_for(self.dispatch, job_id) is not None:
            return ()
        if not self.assignments.reject_assignment(job_id, self.worker_id, token, self.epoch):
            for intent in self.stops.pending_for_worker(self.worker_id):
                if intent.job_id == job_id:
                    return intent
            raise ProtocolViolation("assignment rejection fence expired; recovery required")

        await self.results.apply(job_id)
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
