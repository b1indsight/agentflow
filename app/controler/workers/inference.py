"""Drive the independent inference slot on one worker connection."""

from collections.abc import Awaitable, Callable
from contextlib import suppress
from functools import partial
from uuid import uuid4

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header, message_header, result_header
from app.contracts.protocol.inference import InferenceDispatch, InferenceRequest, InferenceResult
from app.contracts.protocol.messages import CancelJob, Heartbeat, Register, WorkerMessageUnion
from app.contracts.result_models import ResultPending
from app.contracts.validation import HeartbeatHeaders, RejectedMessage
from app.controler.workers.dispatch_queue import DispatchQueue
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.results import ResultApplication
from app.domain.inference_models import InferenceFailure
from app.domain.models import Job, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.inference import InferenceStore
from app.persistence.jobs import JobStore
from app.persistence.workers import SettingsStore


class WorkerInferenceSlot:
    """Claim one inference job, track cancellation, and settle its matching reply."""

    def __init__(
        self, register: Register, epoch: str, database: Database, results: ResultApplication,
        dispatch: DispatchQueue, routes: Dispatcher[WorkerMessageUnion], send: Callable[[InferenceRequest], Awaitable[bool]],
        send_cancel: Callable[[CancelJob], Awaitable[bool]],
        blocked_flows: Callable[[], set[tuple[str, str, int]]],
    ) -> None:
        self.register, self.epoch = register, epoch
        self.jobs, self.assignments = JobStore(database), AssignmentStore(database)
        self.scheduler = JobSchedulingService(database)
        self.inference, self.settings = InferenceStore(database), SettingsStore(database)
        self.results, self.routes = results, routes
        self.send, self.send_cancel = send, send_cancel
        self.blocked_flows = blocked_flows
        self.dispatch = dispatch
        self.request: InferenceRequest | None = None
        self.current: Job | None = None
        self.cancelling = False

    def bind(self, ready: Callable[[], bool]) -> None:
        async def supply() -> None:
            if ready():
                await self.poll()

        self.routes.before_wait(supply)

    async def poll(self) -> None:
        """Settle or cancel an in-flight inference, independently of the dispatch budget."""
        current = self.current
        if current is not None:
            stored = self.jobs.get_job(current.id)
            if stored is not None and stored.state is not JobState.RUNNING:
                assert current.inference is not None and current.inference.current_task is not None
                self.routes.forget_reply(current.inference.current_task.request_id)
                self._finish(current)
            elif not self.cancelling and self.inference.inference_needs_cancel(current.id):
                assert current.assignment_token is not None
                self.cancelling = True
                await self.send_cancel(CancelJob(
                    **message_header(self.epoch), control="cancel_job", payload=[],
                    job_id=current.id, assignment_token=current.assignment_token,
                ))

    async def try_dispatch(self) -> bool:
        """Claim only when the Flow head and this round's send budget are available."""
        if self.current is not None or self.register.inference is None:
            return False
        token = uuid4().hex
        job = self.scheduler.assign_job(
            self.register.worker_id, token, self.epoch, slot="infer", blocked_flows=self.blocked_flows(),
        )
        if job is None:
            return False
        assert job.inference is not None and job.inference.current_task is not None
        task = job.inference.current_task
        selected_agent = job.inference.coding_agent
        model, effort = None, None
        if selected_agent is not None:
            defaults = self.settings.get().for_backend(selected_agent)
            if defaults is not None:
                model, effort = defaults.utility_model, defaults.utility_effort
        self.current = job
        request = InferenceRequest(
            **call_header(task.request_id), method="worker.infer", arguments=InferenceDispatch(input=task),
            job_id=job.id, assignment_token=token, coding_agent=selected_agent,
            model=model, effort=effort,
        )
        self.request = request
        self.dispatch.enqueue(job.flow_id, request)
        self.routes.expect_reply(
            request, InferenceResult, self.on_inference_result,
            on_rejected=partial(self._inference_rejected, request),
        )
        await self.send(request)
        return True

    def _finish(self, job: Job) -> None:
        assert self.request is not None
        self.dispatch.remove(job.flow_id, self.request)
        self.current, self.request = None, None
        self.cancelling = False

    def matches_heartbeat(self, message: WorkerMessageUnion | RejectedMessage) -> bool:
        current = self.current
        return (isinstance(message, (Heartbeat, HeartbeatHeaders)) and current is not None
                and message.job_id == current.id
                and message.assignment_token == current.assignment_token)

    def matches_result(self, item: InferenceResult) -> bool:
        current = self.current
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
