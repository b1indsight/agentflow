"""Server business callbacks for one authenticated Session and its original epoch."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.server_protocol import ProtocolViolation, ServerProtocol
from app.communication.session import Session
from app.contracts.protocol.common import (
    ToolCall,
    ToolResult,
    ValidationErrorResult,
    call_header,
    message_header,
)
from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AcceptStop,
    ExecuteRequest,
    ExecuteResult,
    RecoveryRejected,
    RecoveryRejectedArguments,
    SessionStarted,
    Started,
    StopExecution,
    StopResult,
    execution_call_id,
    stop_call_id,
)
from app.contracts.protocol.inference import InferenceRequest, InferenceResult
from app.contracts.protocol.messages import (
    Heartbeat,
    Inventory,
    InventoryPage,
    Register,
    Registered,
    ServerMessage,
    ServerMessageUnion,
    ServerPayload,
    WorkerMessageUnion,
)
from app.contracts.protocol.workspace import RenewPushCredential, SyncSkills
from app.contracts.result_models import ResultPending
from app.contracts.validation import HeartbeatHeaders, RejectedMessage
from app.controler.workers.completion import PreparedResult, PreparedStop, WorkerCompletion
from app.controler.workers.dispatch_queue import (
    DispatchQueue,
    Execution,
    SessionArchiveCall,
    stop_for,
)
from app.controler.workers.inference import WorkerInferenceSlot
from app.controler.workers.provisioning import WorkspaceProvisioning
from app.controler.workers.recovery import (
    RecoveryResult,
    RecoveryTransport,
    RecoveryUpdate,
    WorkerRecovery,
)
from app.controler.workers.registration import WorkerRegistration
from app.controler.workers.replies import CriticalReplies
from app.controler.workers.session_archives import SessionArchives
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.preparation import ExecutionInputs, PreparationStale
from app.controler.workflow.results import ResultApplication
from app.domain.models import Job, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.session_archives import SessionArchiveStore
from app.persistence.stops import StopIntent, StopStore
from app.persistence.workers import WorkerStore
from app.telemetry.metrics import Metrics


class ServerCallbacks:
    """Connection-local scheduling and evidence checks; Gateway alone drives events."""

    def __init__(
        self,
        coordinator: JobCoordinator,
        *,
        worker_id: str,
        register: Register,
        session: Session[WorkerMessageUnion, ServerMessageUnion],
        database: Database,
        results: ResultApplication,
        heartbeat_interval: float = 15.0,
        heartbeat_timeout: float = 45.0,
        poll_interval: float = 2.0,
        metrics: Metrics | None = None,
        blocked_inference_flows: Callable[[], set[tuple[str, str, int]]] | None = None,
    ) -> None:
        self.worker_id, self.register, self.session = worker_id, register, session
        self.jobs = JobStore(database)
        self.stops = StopStore(database)
        self.assignments = AssignmentStore(database)
        self.database = database
        self.dispatch = DispatchQueue()
        self.blocked_inference_flows = blocked_inference_flows or self.occupied_flows
        self._last_dispatch_was_inference = False
        self.coordinator, self.results = coordinator, results
        self.metrics = metrics
        self.heartbeat_timeout = heartbeat_timeout
        self.session.drain_timeout = heartbeat_timeout
        self.poll_interval = poll_interval
        self.heartbeat_interval = heartbeat_interval
        workers = WorkerStore(database)
        self.recovery = WorkerRecovery(
            worker_id, self.epoch, self.jobs, self.stops, self.assignments, self.dispatch, metrics,
            workers=workers, now=database.now, interval=timedelta(seconds=poll_interval),
            transport=RecoveryTransport(
                begin_stop=self._begin_stop,
                reject=self._send_recovery_rejection,
                expect_result=self._expect_recovered_result,
            ),
        )
        self.registration = WorkerRegistration(worker_id, register, self.epoch, workers)
        self.completion = WorkerCompletion(
            worker_id, self.epoch, self.jobs, self.stops, self.assignments, self.dispatch,
            self.recovery, self.registration, results, coordinator.plugins,
        )
        self.protocol = ServerProtocol(session, worker_id, retryable=ResultPending)
        self.replies = CriticalReplies(session.send_payload)
        self._unmatched_error_logged = False
        self._recovery_required = False

    def occupied_flows(self) -> set[tuple[str, str, int]]:
        return {(self.worker_id, self.epoch, flow) for flow, _ in self.dispatch.heads() if flow is not None}

    @property
    def epoch(self) -> str:
        epoch = self.session.epoch
        if epoch is None:
            raise RuntimeError("server session requires a connection epoch")
        return epoch

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        self.routes = routes
        routes.register("server.session_started", SessionStarted, self.on_session_started)
        routes.register("server.execution_started", Started, self.on_started)
        routes.before_wait(self._claim_executions)
        self.provisioning = WorkspaceProvisioning(
            self.worker_id, self.epoch, self.assignments, routes, self._send, self.session.wake, self.heartbeat_timeout,
        )
        self.inference_slot = WorkerInferenceSlot(
            self.register, self.epoch, self.database, self.results, self.dispatch, routes, self._send,
            self.session.send, self.blocked_inference_flows,
        )
        self.session_archives = SessionArchives(
            SessionArchiveStore(self.database), self.worker_id, self.epoch, self.dispatch, routes,
            lambda: self.registered and self.register.execute, self._send,
        )
        self.inference_slot.bind(lambda: self.registered)
        routes.register("server.accept_result", AcceptResultRequest, self.on_accept_result)
        routes.register("server.accept_stop", AcceptStop, self.on_accept_stop)
        routes.configure(
            opened=self.on_opened,
            message_scope=self.message_scope,
            unmatched_reply=self.on_unmatched_reply,
            validation_error=self.on_error,
            published=self.on_published,
            poll=self.poll,
            before_item=self.before_item,
            failed=self.protocol.failed,
            disconnected=self.protocol.disconnected,
            closed=self.on_closed,
            rejected=self.on_rejected,
        )

    async def on_unmatched_reply(self, reply: ToolResult, message: WorkerMessageUnion) -> None:
        """Authorize durable replay when the original connection's receiver is gone."""
        if reply.execution() is None:
            return  # A timed-out query or capacity result is never replayed or execution progress.
        if isinstance(reply, StopResult):
            await self.on_stopped(reply, message)
            return
        # Old results can replay after another assignment starts. The payload's job_id
        # is only a lookup hint; the original call ID must match persisted credentials.
        if isinstance(reply, ExecuteResult):
            job = self.jobs.get_job(reply.job_id)
            if (
                job is not None
                and job.assigned_worker_id == self.worker_id
                and job.assignment_token is not None
                and reply.reply_to == execution_call_id(job.id, job.assignment_token)
            ):
                await self.on_result(reply, message)
                return
        raise ProtocolViolation("reply has no matching invocation")

    @property
    def registered(self) -> bool:
        return self.registration.ready

    def on_published(self) -> None:
        self.registration.publish()

    async def on_opened(self) -> None:
        # Gateway installs the disconnect hook after publication, before this first snapshot.
        self.recovery.build_ledger()
        await self._handle_inventory_page(self.register)

    async def _handle_inventory_page(self, page: InventoryPage) -> None:
        self.registration.record_page(page)
        if self.registered:
            return  # Live workspace updates do not reopen registration.

        await self.recovery.reconcile(page.recoveries, final=False)
        if page.inventory_complete:
            self.registration.validate_inventory()
            await self.recovery.reconcile([], final=True)
            self.registration.mark_ready()
            self.session.set_receive_timeout(None)

        await self.session.send(Registered(
            **message_header(self.epoch), control="registered", payload=[],
            recoveries=[], ready=self.registered, heartbeat_interval=self.heartbeat_interval,
        ))

    async def _claim_executions(self) -> None:
        if self.registered and self.register.execute:
            try:
                self.coordinator.claim_executions(
                    self.worker_id, self.epoch, self.heartbeat_interval, self.waiting_jobs, self.enqueue_job,
                    self.session.wake,
                )
            except PreparationStale as error:
                raise ProtocolViolation(str(error)) from error

    def waiting_jobs(self) -> tuple[Job, ...]:
        """Renew workspace reservations until the execution is dispatched."""
        return tuple(e.job for e in self.dispatch.executions() if e.job is not None and e.inputs is not None)

    def enqueue_job(self, job: Job, inputs: ExecutionInputs) -> None:
        assert job.assignment_token is not None
        entry = self.dispatch.ensure(job.required_flow_id, job.id, job.assignment_token)
        entry.bind(job, inputs)

    def matches_current(self, job_id: int, token: str) -> bool:
        return self.completion.matches_current(job_id, token)

    def is_stopping(self, job_id: int) -> bool:
        return stop_for(self.dispatch, job_id) is not None

    def validate_active(self, job_id: int, token: str) -> None:
        self.completion.validate_active(job_id, token)

    def _awaiting_start(self, job_id: int, token: str) -> bool:
        entry = self.dispatch.get(job_id, token)
        return entry is not None and entry.awaiting_start

    async def _begin_stop(self, intent: StopIntent) -> None:
        if self.is_stopping(intent.job_id):
            return
        for entry in self.dispatch.entries(intent.flow_id):
            if isinstance(entry, Execution) and entry.inputs is not None:
                self.dispatch.remove(entry.flow_id, entry)
                self.assignments.requeue_assignment(entry.job_id, self.worker_id, entry.token, self.epoch)
        current = self.dispatch.ensure(intent.flow_id, intent.job_id, intent.assignment_token)
        current.stopping(intent)
        self.recovery.update(RecoveryUpdate(
            self.epoch, intent.job_id, intent.assignment_token, "stopping", intent.request_id,
        ))
        await self.coordinator.close_claims(self.worker_id, self.epoch, flow_id=intent.flow_id)
        if self.dispatch.get(intent.job_id, intent.assignment_token) is not current or current.stop is not intent:
            return
        fence = intent.fence()
        stop = StopExecution(**call_header(stop_call_id(fence)), method="worker.stop", arguments=fence)
        self.routes.expect_reply(stop, StopResult, self.on_stopped)
        await self._send(stop)

    def enqueue_message(self, message: SyncSkills) -> None:
        """Queue a completed payload for delivery on this connection."""
        queue = self.dispatch.entries(None)
        # Skills pass a running worker-wide inference, preserving their arrival order.
        index = next((i for i, item in enumerate(queue) if not isinstance(item, SyncSkills)), len(queue))
        self.dispatch.enqueue(None, message, index=index)
        self.session.wake()

    async def poll(self) -> float | None:
        """Check each Flow head and dispatch at most one new execution before the next wake."""
        if not self.registered:
            self.session.set_receive_timeout(self.heartbeat_timeout)
            return None
        for entry in self.recovery.reconcile_due(self.database.now()).entries:
            if (entry.result in (RecoveryResult.REQUEUED, RecoveryResult.RETIRED)
                    and entry.report is not None and entry.report.state == "received"):
                await self._send_recovery_rejection(entry.job_id, "unstarted assignment abandoned")
        while (queue := self.dispatch.entries(None)) and isinstance(message := queue[0], SyncSkills):
            self.dispatch.remove(None, message)
            await self._send(message)

        await self._check_stops()
        if await self._dispatch_one():
            self.session.wake()

        if self.register.execute:
            await self.provisioning.poll()
        now = asyncio.get_running_loop().time()
        until = now + self.poll_interval
        if self.session_archives.reply_deadline is not None:
            until = min(until, self.session_archives.reply_deadline)
        active = self.inference_slot.current or any(e.inputs is None for e in self.dispatch.executions())
        self.session.set_receive_timeout(self.heartbeat_timeout if active else None)
        return until

    async def _dispatch_one(self) -> bool:
        if not self._last_dispatch_was_inference and await self.inference_slot.try_dispatch():
            self._last_dispatch_was_inference = True
            return True
        for flow_id, head in self.dispatch.heads():
            if isinstance(head, SessionArchiveCall):
                if await self.session_archives.dispatch(head):
                    self._last_dispatch_was_inference = False
                    return True
                continue
            if isinstance(head, (InferenceRequest, SyncSkills)):
                continue  # These have separate send paths.
            if head.inputs is None or head.stop is not None:
                continue
            assert head.job is not None
            inputs = head.inputs
            if not self.assignments.authorize_dispatch(head.job_id, self.worker_id, head.token, self.epoch):
                if not self.coordinator.claim_retired(head.job):
                    raise ProtocolViolation("assignment changed before dispatch authorization")
                self.dispatch.remove(flow_id, head)
                self.session.wake()
                continue
            self.dispatch.rotate(flow_id)
            request = ExecuteRequest.from_job(head.job, inputs.task, secret=inputs.secret,
                                              model=inputs.model, effort=inputs.effort)
            head.dispatched()
            self.routes.expect_reply(request, ExecuteResult, self.on_result)
            await self._send(request)
            self._last_dispatch_was_inference = False
            return True

        return self._last_dispatch_was_inference and await self.inference_slot.try_dispatch()

    async def aclose(self) -> None:
        await self.coordinator.close_claims(self.worker_id, self.epoch)

    def _validate_control(self, message: WorkerMessageUnion | RejectedMessage) -> bool:
        """Authorize control; True identifies a completed assignment needing no renewal."""
        if message.connection_epoch != self.epoch or isinstance(message, Register):
            raise ProtocolViolation("message does not match the connection epoch")
        if isinstance(message, (Heartbeat, HeartbeatHeaders)):
            if self.replies.confirmed_stop(message.job_id, message.assignment_token):
                return True  # An already-built heartbeat batch may outlive its confirmed stop.
            job = self.jobs.get_job(message.job_id)
            if (job is not None and job.state in {JobState.DONE, JobState.FAILED}
                    and job.result_applied_at is not None
                    and job.assigned_worker_id == self.worker_id
                    and job.assignment_token == message.assignment_token
                    and (job.inference is None or job.inference.assignment_epoch == self.epoch)):
                return True  # A queued heartbeat may arrive after its assignment's result.
            if self.inference_slot.matches_heartbeat(message):
                return False
            if self._awaiting_start(message.job_id, message.assignment_token):
                raise ProtocolViolation("assignment must be acknowledged with Started")
            self.validate_active(message.job_id, message.assignment_token)
        return False

    def should_refresh_deadline(self, message: WorkerMessageUnion) -> bool:
        """Decide liveness for an authorized, current message before handling its payload."""
        return message.control is not None or any(
            (item.execution() is not None and not isinstance(item, (RenewPushCredential, SessionStarted)))
            or (isinstance(item, InferenceResult) and self.inference_slot.matches_result(item))
            for item in message.payload
        )

    @asynccontextmanager
    async def message_scope(self, message: WorkerMessageUnion) -> AsyncIterator[bool]:
        """Capture liveness at entry and renew only after the whole envelope succeeds."""
        # Late validation errors still go to their correlation handler. A completed
        # assignment's heartbeat also keeps its payload, but has no control effects.
        stale_errors = (
            message.control is None
            and message.connection_epoch != self.epoch
            and all(isinstance(item, ValidationErrorResult) for item in message.payload)
        )
        refresh = False
        if (isinstance(message, Heartbeat) and message.connection_epoch == self.epoch and self.registered
                and not self.matches_current(message.job_id, message.assignment_token)
                and not self.inference_slot.matches_heartbeat(message)):
            await self._check_stops()
            self.recovery.synchronize(message.job_id, message.assignment_token)
        if not stale_errors and not self._validate_control(message):
            refresh = self.should_refresh_deadline(message)
            await self.on_message(message)
        yield refresh
        if self._recovery_required:
            raise ProtocolViolation("critical protocol payload rejected; recovery required")

    async def on_message(self, message: WorkerMessageUnion) -> None:
        if isinstance(message, Inventory):
            await self._handle_inventory_page(message)
        elif isinstance(message, Heartbeat) and not self.is_stopping(message.job_id):
            renewed = self.assignments.heartbeat_assignment(
                message.job_id, self.worker_id, message.assignment_token, self.epoch,
            )
            if renewed or self.inference_slot.matches_heartbeat(message):
                return
            applied, _ = self.recovery.verify_stored_result(message.job_id, message.assignment_token)
            if applied.result_applied_at is None or applied.state not in {
                JobState.DONE,
                JobState.FAILED,
            }:
                raise ProtocolViolation("heartbeat belongs to an inactive assignment")

    async def before_item(self, item: ToolCall | ToolResult, message: WorkerMessageUnion) -> None:
        if isinstance(item, ValidationErrorResult):
            return  # The error hook enforces correlation and the pre-start fence.
        if self._recovery_required:
            raise ProtocolViolation("critical protocol payload rejected; recovery required")
        execution = item.execution()
        if execution is None:
            return  # Independent queries need no Started and cannot initiate execution effects.
        if self._awaiting_start(*execution) and not isinstance(item, Started):
            raise ProtocolViolation("assignment must be acknowledged with Started")
        await self._check_stops()

    async def _check_stops(self) -> None:
        for stop in self.stops.pending_for_worker(self.worker_id):
            if not self._awaiting_start(stop.job_id, stop.assignment_token):
                await self._begin_stop(stop)

    async def on_session_started(self, item: SessionStarted, message: WorkerMessageUnion) -> None:
        args = item.arguments
        if self.registered:
            self.recovery.synchronize(args.job_id, args.assignment_token)
        if self.matches_current(args.job_id, args.assignment_token) and not self.is_stopping(args.job_id):
            self.assignments.observe_session(
                args.job_id, self.worker_id, args.assignment_token, self.epoch, args.session_id,
            )

    async def on_started(self, item: Started, message: WorkerMessageUnion) -> None:
        job_id = item.arguments.job_id
        entry = self.dispatch.get(job_id, item.arguments.assignment_token)
        if entry is None or not entry.awaiting_start or entry.job is None or entry.stop is not None:
            raise ProtocolViolation("unexpected Started")
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        job = entry.job
        assert job.attempt_id is not None
        if not self.assignments.start_assignment(
            job.id, job.attempt_id, self.worker_id, item.arguments.assignment_token, self.epoch
        ):
            raise ProtocolViolation("assignment is no longer active")
        self.coordinator.mark_started(job, self.worker_id)
        entry.started()
        self.recovery.update(RecoveryUpdate(self.epoch, job_id, item.arguments.assignment_token, "started"))

    async def on_result(self, item: ExecuteResult, message: WorkerMessageUnion) -> None:
        await self.completion.receive_result(item)

    async def on_accept_result(self, item: AcceptResultRequest, message: WorkerMessageUnion) -> None:
        args = item.arguments
        if (self.dispatch.get(args.job_id, args.assignment_token) is None
                and not self.is_stopping(args.job_id) and await self.replies.replay(item)):
            return
        pending = await self.completion.prepare_result(item)
        if pending is not None:
            await self._acknowledge(pending)

    async def on_stopped(self, item: StopResult, message: WorkerMessageUnion) -> None:
        for route in self.completion.receive_stop(item):
            self.routes.forget_reply(route)

    async def on_accept_stop(self, item: AcceptStop, message: WorkerMessageUnion) -> None:
        pending = self.completion.prepare_stop(item)
        if pending is not None:
            await self._acknowledge(pending)
        elif not await self.replies.replay(item):
            raise ProtocolViolation("stop acceptance requires an actual validated receipt")

    async def _acknowledge(self, pending: PreparedResult | PreparedStop) -> None:
        if self.session.closed or self.epoch != self.completion.epoch:
            return
        if await self._send(pending.reply) and not self.session.closed and self.epoch == self.completion.epoch:
            for route in self.completion.sent(pending):
                self.routes.forget_reply(route)

    async def on_error(self, error: ValidationErrorResult,
                       message: WorkerMessageUnion | RejectedMessage) -> None:
        if message.connection_epoch == self.epoch:
            for entry in self.dispatch.executions():
                job, token = entry.job, entry.token
                if job is None or not entry.awaiting_start:
                    continue
                if (
                    error.reply_to == execution_call_id(job.id, token)
                    and error.method == "worker.execute"
                ):
                    if self.is_stopping(job.id):
                        return  # No journal exists to supply R; preserve the safe blocked stop.
                    if not self.assignments.reject_assignment(
                        job.id, self.worker_id, token, self.epoch
                    ):
                        stop = next((intent for intent in self.stops.pending_for_worker(self.worker_id)
                                     if intent.job_id == job.id), None)
                        if stop is not None:
                            await self._begin_stop(stop)
                            return
                        raise ProtocolViolation(
                            "assignment rejection fence expired; recovery required"
                        )
                    await self.results.apply(job.id)
                    current = self.jobs.get_job(job.id)
                    if (
                        current is None
                        or current.result_applied_at is None
                        or current.state is not JobState.FAILED
                    ):
                        raise ResultPending("assignment rejection application has not committed")
                    if (
                        self.session.closed
                        or current.assigned_worker_id != self.worker_id
                        or current.assignment_token != token
                    ):
                        raise ProtocolViolation("assignment rejection lost its connection fence")
                    for route in self.completion.release_execution(entry):
                        self.routes.forget_reply(route)
                    return
            if self.replies.was_rejected(error) or (
                error.method == "worker.stop"
                and any(error.reply_to == stop_call_id(stop.fence()) for e in self.dispatch.executions() if (stop := e.stop) is not None)
            ):
                self._recovery_required = True
                return
            if await self.routes.reject_reply(error, "message payload failed validation"):
                return
        if not self._unmatched_error_logged:
            logger.warning("ignored unmatched validation error on server connection")
            self._unmatched_error_logged = True

    def on_rejected(self, message: RejectedMessage) -> Ready:
        if not self.registered:
            raise ProtocolViolation("invalid payload before registration")
        self._validate_control(message)

        async def respond() -> None:
            await self.session.send(await self.routes.validation_reply(message, ServerMessage))

        return respond

    def on_closed(self) -> None:
        self.recovery.clear()
        self.registration.close(self.protocol.disconnect_reason)

    async def _send(self, item: ServerPayload) -> bool:
        try:
            return await self.replies.send(item)
        except BaseException:
            if isinstance(item, ToolCall):
                self.routes.forget_reply(item.message_id)
            raise

    async def _send_recovery_rejection(self, job_id: int, reason: str) -> None:
        await self._send(RecoveryRejected(
            **call_header(), method="worker.reject_recovery",
            arguments=RecoveryRejectedArguments(
                job_id=job_id, reason=reason, register_message_id=self.register.message_id,
            ),
        ))

    def _expect_recovered_result(self, job_id: int, token: str) -> None:
        self.routes.expect_reply(
            ToolCall(**call_header(execution_call_id(job_id, token)), method="worker.execute"),
            ExecuteResult, self.on_result,
        )
