"""Handle inference protocol messages for scheduled Jobs."""

from collections.abc import Awaitable, Callable
from contextlib import suppress
from functools import partial

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header, message_header, result_header
from app.contracts.protocol.inference import InferenceDispatch, InferenceRequest, InferenceResult
from app.contracts.protocol.messages import CancelJob, Heartbeat, Register, WorkerMessageUnion
from app.contracts.result_models import ResultPending
from app.contracts.validation import HeartbeatHeaders, RejectedMessage
from app.controler.workers.dispatch_queue import DispatchQueue, InferenceExecution
from app.controler.workflow.results import ResultApplication
from app.domain.inference_models import InferenceFailure
from app.domain.models import Job, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.inference import InferenceStore
from app.persistence.jobs import JobStore
from app.persistence.workers import SettingsStore


class WorkerInferenceSlot:
    """Track cancellation and settle the matching reply for one inference Job."""

    def __init__(
        self, register: Register, epoch: str, database: Database, results: ResultApplication,
        dispatch: DispatchQueue, routes: Dispatcher[WorkerMessageUnion],
        send_cancel: Callable[[CancelJob], Awaitable[bool]],
    ) -> None:
        self.register, self.epoch = register, epoch
        self.jobs, self.assignments = JobStore(database), AssignmentStore(database)
        self.inference, self.settings = InferenceStore(database), SettingsStore(database)
        self.results, self.routes = results, routes
        self.send_cancel = send_cancel
        self.dispatch = dispatch
        self.entry: InferenceExecution | None = None

    @property
    def current(self) -> Job | None:
        return self.entry.job if self.entry is not None else None

    def enqueue(self, job: Job) -> None:
        assert self.entry is None
        self.entry = InferenceExecution(job)
        self.dispatch.enqueue(job.flow_id, self.entry)

    async def poll(self) -> None:
        """Only sent Jobs need worker cleanup on cancellation."""
        entry = self.entry
        if entry is None or not entry.dispatched:
            return
        current = entry.job
        stored = self.jobs.get_job(current.id)
        if (stored is None or stored.state is not JobState.RUNNING
                or stored.assignment_token != current.assignment_token):
            assert current.inference is not None and current.inference.current_task is not None
            self.routes.forget_reply(current.inference.current_task.request_id)
            self._finish(current)
        elif not entry.cancelling and self.inference.inference_needs_cancel(current.id):
            assert current.assignment_token is not None
            entry.cancelling = True
            await self.send_cancel(CancelJob(
                **message_header(self.epoch), control="cancel_job", payload=[],
                job_id=current.id, assignment_token=current.assignment_token,
            ))

    def prepare_dispatch(self, entry: InferenceExecution) -> InferenceRequest | None:
        assert entry is self.entry and not entry.dispatched
        job = entry.job
        token = job.assignment_token
        assert token is not None
        task = self.inference.authorize_dispatch(job, self.epoch)
        if task is None:
            self._finish(job)
            return None
        assert job.inference is not None
        selected_agent = job.inference.coding_agent
        model, effort = None, None
        if selected_agent is not None:
            defaults = self.settings.get().for_backend(selected_agent)
            if defaults is not None:
                model, effort = defaults.utility_model, defaults.utility_effort
        request = InferenceRequest(
            **call_header(task.request_id), method="worker.infer", arguments=InferenceDispatch(input=task),
            job_id=job.id, assignment_token=token, coding_agent=selected_agent,
            model=model, effort=effort,
        )
        entry.dispatched = True
        self.dispatch.rotate(job.flow_id)
        self.routes.expect_reply(
            request, InferenceResult, self.on_inference_result,
            on_rejected=partial(self._inference_rejected, request),
        )
        return request

    def _finish(self, job: Job) -> None:
        assert self.entry is not None and self.entry.job is job
        self.dispatch.remove(job.flow_id, self.entry)
        self.entry = None

    def matches_heartbeat(self, message: WorkerMessageUnion | RejectedMessage) -> bool:
        current = self.current if self.entry and self.entry.dispatched else None
        return (isinstance(message, (Heartbeat, HeartbeatHeaders)) and current is not None
                and message.job_id == current.id
                and message.assignment_token == current.assignment_token)

    def matches_result(self, item: InferenceResult) -> bool:
        current = self.current if self.entry and self.entry.dispatched else None
        return (current is not None and current.id == item.job_id
                and current.assignment_token == item.assignment_token
                and current.inference is not None and current.inference.current_task is not None
                and current.inference.current_task.request_id == item.reply_to)

    async def on_inference_result(
        self, item: InferenceResult, message: WorkerMessageUnion | None = None
    ) -> None:
        current = self.current
        if current is None or not self.matches_result(item):
            return  # A late or foreign result cannot complete or release another slot.
        receipt = self.assignments.record_assignment_result(
            item.job_id, self.register.worker_id, item.assignment_token, self.epoch, item,
        )
        if receipt in {"conflict", "rejected"}:
            return
        # The recovery sweep will retry this persisted inference result.
        with suppress(ResultPending):
            await self.results.apply(item.job_id)
        self.routes.forget_reply(item.reply_to)
        if self.current is current:
            self._finish(current)

    async def _inference_rejected(self, request: InferenceRequest, reason: str) -> None:
        """A rejected request or malformed reply ends the slot as an invalid provider response."""
        await self.on_inference_result(InferenceResult(
            **result_header(request.message_id), method="worker.infer",
            job_id=request.job_id, assignment_token=request.assignment_token,
            failure=InferenceFailure(code="invalid_response"),
        ))
