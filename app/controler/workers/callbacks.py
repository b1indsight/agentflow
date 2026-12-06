"""Server business callbacks for one authenticated Session and its original epoch."""

import asyncio
import hmac
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.server_protocol import ServerProtocol
from app.communication.session import Session
from app.contracts.protocol import (
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    ExecuteRequest,
    ExecuteResult,
    Failed,
    Heartbeat,
    InferenceRequest,
    InferenceResult,
    Inventory,
    InventoryPage,
    MissingExecution,
    RecoveryDecision,
    RecoveryDescriptor,
    RecoveryRejected,
    RecoveryRejectedArguments,
    Register,
    RenewPushCredential,
    ResultAcceptance,
    ServerMessage,
    ServerMessageUnion,
    ServerPayload,
    Started,
    StopAccepted,
    StopExecution,
    StopResult,
    Succeeded,
    SyncSkills,
    TerminalPayload,
    ToolCall,
    ToolResult,
    ValidationErrorResult,
    WorkerMessageUnion,
    accept_result_id,
    accept_stop_id,
    call_header,
    execution_call_id,
    result_header,
    stop_call_id,
    stop_receipt_id,
    terminal_id,
)
from app.contracts.receipts import decode_result_inbox
from app.contracts.result_models import ResultPending
from app.contracts.validation import HeartbeatHeaders, RejectedMessage
from app.controler.workers.credentials import PushCredentialRenewals
from app.controler.workers.dispatch_queue import DispatchQueue, Execution, WorkerJobCall
from app.controler.workers.errors import ProtocolViolation
from app.controler.workers.flow import ServerFlowCallbacks
from app.controler.workers.inference import WorkerInferenceSlot
from app.controler.workers.provisioning import WorkspaceProvisioning
from app.controler.workers.registration import WorkerRegistration
from app.controler.workers.replies import CriticalReplies
from app.controler.workers.worker_jobs import WorkerJobSource
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.preparation import PreparationStale
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.tools import FlowToolService
from app.domain.models import Job, JobKind, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.persistence.worker_jobs import WorkerJobStore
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
        tools: FlowToolService,
        results: ResultApplication,
        notify_jobs: Callable[[], None],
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
        self.notify_jobs, self.metrics = notify_jobs, metrics
        self.heartbeat_timeout = heartbeat_timeout
        self.session.drain_timeout = heartbeat_timeout
        self.poll_interval = poll_interval
        self.heartbeat_interval = heartbeat_interval
        self.registration = WorkerRegistration(
            database, worker_id, register, self.epoch, heartbeat_interval,
            self._reconcile_reported_executions, self._reject_missing_journal,
        )
        self.protocol = ServerProtocol(session, worker_id, retryable=ResultPending)
        self.replies = CriticalReplies(session.send_payload)
        self._unmatched_error_logged = False
        self._recovery_required = False
        self.renewals = PushCredentialRenewals(
            worker_id=worker_id, epoch=self.epoch, execute=register.execute, assignments=self.assignments,
            sign=coordinator.issue_push_secret, validate_active=self._validate_active,
            matches_current=self._matches_current, is_stopping=self._is_stopping,
            wake=session.wake, send=lambda reply, guard: session.send_payload(reply, is_current=guard),
        )
        self.flow = ServerFlowCallbacks(
            worker_id=worker_id,
            session=session,
            jobs=self.jobs,
            tools=tools,
            validate_active=self._validate_active,
            is_stopping=self._is_stopping,
        )

    def occupied_flows(self) -> set[tuple[str, str, int]]:
        return {(self.worker_id, self.epoch, flow) for flow in self.dispatch.flows if flow is not None}

    @property
    def epoch(self) -> str:
        epoch = self.session.epoch
        if epoch is None:
            raise RuntimeError("server session requires a connection epoch")
        return epoch

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        self.routes = routes
        routes.register("server.execution_started", Started, self.on_started)
        self.renewals.bind(routes)
        routes.before_wait(self._claim_executions)
        self.provisioning = WorkspaceProvisioning(
            self.worker_id, self.epoch, self.assignments, routes, self._send, self.session.wake, self.heartbeat_timeout,
        )
        self.inference_slot = WorkerInferenceSlot(
            self.register, self.epoch, self.database, self.results, self.dispatch, routes, self._send,
            lambda call: self.session.send(call), self.notify_jobs, self.blocked_inference_flows,
        )
        self.worker_jobs = WorkerJobSource(
            WorkerJobStore(self.database), self.worker_id, self.epoch, self.dispatch, routes,
            lambda: self.registered and self.register.execute, self._send,
        )
        self.inference_slot.bind(lambda: self.registered)
        self.flow.bind(routes)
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
            unrouted=self.flow.on_unrouted,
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
        await self._handle_inventory_page(self.register)

    async def _handle_inventory_page(self, page: InventoryPage) -> None:
        reply = await self.registration.handle_page(page)
        if reply is not None:
            if reply.ready:
                self.session.set_receive_timeout(None)
            await self.session.send(reply)

    async def _reconcile_reported_executions(self, recoveries: list[RecoveryDescriptor]) -> list[RecoveryDecision]:
        """Resume stop handshakes before considering a reported execution for recovery."""
        if not recoveries:
            return []

        decisions: list[RecoveryDecision] = []
        pending = {intent.job_id: intent for intent in self.stops.pending_for_worker(self.worker_id)}
        for recovery in recoveries:
            stop = pending.get(recovery.job_id)
            if stop is None and recovery.stop_request_id is not None:
                stop = self.stops.receipt_request(self.worker_id, recovery.stop_request_id)
            if stop is not None:
                await self._begin_stop(stop)
                continue

            decision = await self._recover(recovery)
            if decision is not None:
                decisions.append(decision)
        return decisions

    async def _claim_executions(self) -> None:
        if self.registered and self.register.execute:
            try:
                self.coordinator.claim_executions(
                    self.worker_id, self.epoch, self.heartbeat_interval, self.dispatch.waiting_jobs, self.dispatch.add,
                    self.session.wake, self.notify_jobs,
                )
            except PreparationStale as error:
                raise ProtocolViolation(str(error)) from error

    def _matches_current(self, job_id: int, token: str) -> bool:
        entry = self.dispatch.executions.get((job_id, token))
        return entry is not None and entry.job is not None and entry.inputs is None

    def _stop_for(self, job_id: int) -> StopIntent | None:
        return next((e.stop for e in self.dispatch.executions.values()
                     if e.job_id == job_id and e.stop is not None), None)

    def _is_stopping(self, job_id: int) -> bool:
        return self._stop_for(job_id) is not None

    def _awaiting_start(self, job_id: int, token: str) -> bool:
        entry = self.dispatch.executions.get((job_id, token))
        return entry is not None and entry.awaiting_start

    def _validate_active(self, job_id: int, token: str) -> None:
        stop = self._stop_for(job_id)
        if stop is not None:
            if not hmac.compare_digest(token, stop.assignment_token):
                raise ProtocolViolation("stop reply has stale assignment credentials")
        elif not self._matches_current(job_id, token):
            raise ProtocolViolation("message does not match the active assignment")

    async def _begin_stop(self, intent: StopIntent) -> None:
        if self._is_stopping(intent.job_id):
            return
        for entry in list(self.dispatch.flows.get(intent.flow_id, ())):
            if isinstance(entry, Execution) and entry.inputs is not None:
                self.dispatch.remove(entry)
                self.assignments.requeue_assignment(entry.job_id, self.worker_id, entry.token, self.epoch)
        self.dispatch.stopping(intent)
        await self.coordinator.close_claims(self.worker_id, self.epoch, flow_id=intent.flow_id)
        fence = intent.fence()
        stop = StopExecution(**call_header(stop_call_id(fence)), method="worker.stop", arguments=fence)
        self.routes.expect_reply(stop, StopResult, self.on_stopped)
        await self._send(stop)

    def enqueue_message(self, message: SyncSkills) -> None:
        """Queue a completed payload for delivery on this connection."""
        self.dispatch.skills(message)
        self.session.wake()

    async def poll(self) -> float | None:
        """Check each Flow head and dispatch at most one new execution before the next wake."""
        if not self.registered:
            self.session.set_receive_timeout(self.heartbeat_timeout)
            return None
        for message in self.dispatch.pending_skills():
            await self._send(message)

        for stop in self.stops.pending_for_worker(self.worker_id):
            if not self._awaiting_start(stop.job_id, stop.assignment_token):
                await self._begin_stop(stop)
        if await self._dispatch_one():
            self.session.wake()

        if self.register.execute:
            await self.provisioning.poll()
        now = asyncio.get_running_loop().time()
        until = now + self.poll_interval
        if self.worker_jobs.reply_deadline is not None:
            until = min(until, self.worker_jobs.reply_deadline)
        active = self.inference_slot.current or any(e.inputs is None for e in self.dispatch.executions.values())
        self.session.set_receive_timeout(self.heartbeat_timeout if active else None)
        return until

    async def _dispatch_one(self) -> bool:
        if not self._last_dispatch_was_inference and await self.inference_slot.try_dispatch():
            self._last_dispatch_was_inference = True
            return True
        for flow_id, head in self.dispatch.heads():
            if isinstance(head, WorkerJobCall):
                if await self.worker_jobs.dispatch(head):
                    self._last_dispatch_was_inference = False
                    return True
                continue
            if isinstance(head, InferenceRequest):
                continue  # Its running slot handles replies and cancellation.
            if head.inputs is None or head.stop is not None:
                continue
            assert head.job is not None
            inputs = head.inputs
            if not self.stops.authorize_dispatch(head.job_id, self.worker_id, head.token, self.epoch):
                stored = self.jobs.get_job(head.job_id)
                if stored is not None and stored.state is JobState.RUNNING and stored.assignment_token == head.token:
                    raise ProtocolViolation("assignment changed before dispatch authorization")
                self.dispatch.remove(head)
                self.session.wake()
                continue
            self.dispatch.rotate(flow_id)
            request = ExecuteRequest.from_job(head.job, inputs.task, secret=inputs.secret,
                                              model=inputs.model, effort=inputs.effort)
            head.inputs = None
            head.awaiting_start = True
            self.routes.expect_reply(request, ExecuteResult, self.on_result)
            await self._send(request)
            self._last_dispatch_was_inference = False
            return True

        return self._last_dispatch_was_inference and await self.inference_slot.try_dispatch()

    async def aclose(self) -> None:
        await asyncio.gather(self.coordinator.close_claims(self.worker_id, self.epoch), self.renewals.aclose())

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
            self._validate_active(message.job_id, message.assignment_token)
        return False

    def should_refresh_deadline(self, message: WorkerMessageUnion) -> bool:
        """Decide liveness for an authorized, current message before handling its payload."""
        return message.control is not None or any(
            (item.execution() is not None and not isinstance(item, RenewPushCredential))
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
        if not stale_errors and not self._validate_control(message):
            refresh = self.should_refresh_deadline(message)
            await self.on_message(message)
        yield refresh
        if self._recovery_required:
            raise ProtocolViolation("critical protocol payload rejected; recovery required")

    async def on_message(self, message: WorkerMessageUnion) -> None:
        if isinstance(message, Inventory):
            await self._handle_inventory_page(message)
        elif isinstance(message, Heartbeat) and not self._is_stopping(message.job_id):
            renewed = self.assignments.heartbeat_assignment(
                message.job_id, self.worker_id, message.assignment_token, self.epoch,
            )
            if renewed or self.inference_slot.matches_heartbeat(message):
                return
            applied, _ = self._verify_stored_result(message.job_id, message.assignment_token)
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
        for stop in self.stops.pending_for_worker(self.worker_id):
            if not self._awaiting_start(stop.job_id, stop.assignment_token):
                await self._begin_stop(stop)

    async def on_started(self, item: Started, message: WorkerMessageUnion) -> None:
        job_id = item.arguments.job_id
        entry = self.dispatch.executions.get((job_id, item.arguments.assignment_token))
        if entry is None or not entry.awaiting_start or entry.job is None or entry.stop is not None:
            raise ProtocolViolation("unexpected Started")
        self._validate_active(item.arguments.job_id, item.arguments.assignment_token)
        job = entry.job
        assert job.attempt_id is not None
        if not self.assignments.start_assignment(
            job.id, job.attempt_id, self.worker_id, item.arguments.assignment_token, self.epoch
        ):
            raise ProtocolViolation("assignment is no longer active")
        self.coordinator.mark_started(job, self.worker_id)
        entry.awaiting_start = False

    async def on_result(self, item: ExecuteResult, message: WorkerMessageUnion) -> None:
        if self._is_stopping(item.job_id):
            self._validate_active(item.job_id, item.assignment_token)
        terminal = item.terminal()
        if item.reply_to != execution_call_id(
            item.job_id, item.assignment_token
        ) or item.message_id != terminal_id(terminal):
            raise ProtocolViolation("terminal has invalid execution/result identity")
        job = self.jobs.get_job(item.job_id)
        if (
            job is None
            or job.assigned_worker_id != self.worker_id
            or job.assignment_token != item.assignment_token
            or (
                not self._is_stopping(job.id)
                and not self._matches_current(job.id, item.assignment_token)
                and job.result_payload is None
            )
        ):
            raise ProtocolViolation("result belongs to another assignment")
        receipt = self.assignments.record_assignment_result(
            job.id, self.worker_id, item.assignment_token, self.epoch, terminal
        )
        if receipt in {"conflict", "rejected"}:
            raise ProtocolViolation("result conflicts with persisted assignment facts")
        if receipt != "applied":
            await self.results.apply(job.id)

    async def on_accept_result(self, item: AcceptResultRequest, message: WorkerMessageUnion) -> None:
        if (item.execution() not in self.dispatch.executions and not self._is_stopping(item.arguments.job_id)
                and await self.replies.replay(item)):
            return
        job = self._validate_result_call(item)
        if self._is_stopping(job.id):
            self._validate_active(job.id, item.arguments.assignment_token)
            return
        if job.result_applied_at is None:
            if not self._matches_current(job.id, item.arguments.assignment_token):
                raise ProtocolViolation("unapplied result is not the current assignment")
            await self.results.apply(job.id)
            if self._is_stopping(job.id):
                return
        if await self._accept_result(item):
            if self._matches_current(job.id, item.arguments.assignment_token):
                self.routes.forget_reply(execution_call_id(job.id, item.arguments.assignment_token))
                entry = self.dispatch.executions[job.id, item.arguments.assignment_token]
                if entry.stop is None:
                    self.dispatch.remove(entry)
                else:
                    entry.job = None  # A stop registered during the write still owns its receipt.
            self.notify_jobs()

    async def on_stopped(self, item: StopResult, message: WorkerMessageUnion) -> None:
        receipt = item.result
        stop = self._stop_for(receipt.job_id)
        if stop is None:
            stop = self.stops.receipt_request(self.worker_id, receipt.request_id)
            if stop is None or stop.state != "confirmed":
                raise ProtocolViolation("unexpected stop receipt")
        fence = stop.fence()
        if (
            item.reply_to != stop_call_id(fence)
            or item.message_id != stop_receipt_id(receipt)
            or (receipt.request_id, receipt.flow_id, receipt.job_id, receipt.assignment_token)
            != (fence.request_id, fence.flow_id, fence.job_id, fence.assignment_token)
            or (isinstance(receipt, MissingExecution) and not self.registration.reported_at_registration(stop.workspace)
                and not self._matches_current(receipt.job_id, receipt.assignment_token))
            or not self.stops.confirm(self.worker_id, receipt, self.epoch)
        ):
            raise ProtocolViolation("stop blocked: receipt or external effects not converged")
        if isinstance(receipt, MissingExecution):
            # No writer journal exists to acknowledge in a second exchange.
            self.routes.forget_reply(item.reply_to)
            if self._matches_current(receipt.job_id, receipt.assignment_token):
                self.routes.forget_reply(execution_call_id(receipt.job_id, receipt.assignment_token))
            entry = self.dispatch.executions.get((receipt.job_id, receipt.assignment_token))
            if entry is not None:
                self.dispatch.remove(entry)
            self.notify_jobs()
            return
        self.dispatch.stopping(stop).receipt = item

    async def on_accept_stop(self, item: AcceptStop, message: WorkerMessageUnion) -> None:
        args = item.arguments
        entry = self.dispatch.executions.get((args.job_id, args.assignment_token))
        if entry is None or entry.stop is None or entry.receipt is None:
            if await self.replies.replay(item):
                return
            raise ProtocolViolation("stop acceptance requires an actual validated receipt")
        stop, stopped = entry.stop, entry.receipt
        fence = stop.fence()
        if (
            args.receipt_id != stopped.message_id
            or item.message_id != accept_stop_id(stopped.message_id)
            or (args.request_id, args.flow_id, args.job_id, args.assignment_token)
            != (fence.request_id, fence.flow_id, fence.job_id, fence.assignment_token)
            or not self.stops.confirm(self.worker_id, stopped.result, self.epoch)
        ):
            raise ProtocolViolation("stop acceptance conflicts with persisted facts")
        if await self._send(
            StopAccepted(
                **result_header(item.message_id), method="server.accept_stop", result=fence
            )
        ):
            if self._matches_current(fence.job_id, fence.assignment_token):
                self.routes.forget_reply(execution_call_id(fence.job_id, fence.assignment_token))
            self.routes.forget_reply(stop_call_id(fence))
            self.dispatch.remove(entry)
            self.notify_jobs()

    async def on_error(self, error: ValidationErrorResult,
                       message: WorkerMessageUnion | RejectedMessage) -> None:
        if message.connection_epoch == self.epoch:
            for entry in list(self.dispatch.executions.values()):
                job, token = entry.job, entry.token
                if job is None or not entry.awaiting_start:
                    continue
                if (
                    error.reply_to == execution_call_id(job.id, token)
                    and error.method == "worker.execute"
                ):
                    if self._is_stopping(job.id):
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
                    self.routes.forget_reply(execution_call_id(job.id, token))
                    if entry.stop is None:
                        self.dispatch.remove(entry)
                    else:
                        entry.job = None
                        entry.awaiting_start = False
                    self.notify_jobs()
                    return
            if self.replies.was_rejected(error) or (
                error.method == "worker.stop"
                and any(error.reply_to == stop_call_id(stop.fence()) for e in self.dispatch.executions.values() if (stop := e.stop) is not None)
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
        self.registration.close(self.protocol.disconnect_reason)

    async def _send(self, item: ServerPayload) -> bool:
        try:
            return await self.replies.send(item)
        except BaseException:
            if isinstance(item, ToolCall):
                self.routes.forget_reply(item.message_id)
            raise

    def _verify_stored_result(self, job_id: int, token: str) -> tuple[Job, TerminalPayload]:
        job = self.jobs.get_job(job_id)
        if (
            job is None
            or job.assigned_worker_id != self.worker_id
            or job.assignment_token != token
            or job.result_payload is None
            or job.result_digest is None
        ):
            raise ProtocolViolation("result acceptance has no matching durable result")
        try:
            inbox = decode_result_inbox(
                job.result_payload,
                job_id=job.id,
                assignment_token=token,
                result_digest=job.result_digest,
            )
        except ValueError as error:
            raise ProtocolViolation("result acceptance conflicts with durable inbox") from error
        if inbox.source != "worker" or not isinstance(inbox.terminal, (Succeeded, Failed)):
            raise ProtocolViolation("result acceptance requires a remote execution result")
        if self.assignments.record_assignment_result(
            job.id,
            self.worker_id,
            token,
            self.epoch,
            inbox.terminal,
        ) in {"conflict", "rejected"}:
            raise ProtocolViolation("result acceptance has invalid assignment/result identity")
        return job, inbox.terminal

    def _validate_result_call(self, call: AcceptResultRequest) -> Job:
        args = call.arguments
        job, terminal = self._verify_stored_result(args.job_id, args.assignment_token)
        identity = terminal_id(terminal)
        if args.result_id != identity or call.message_id != accept_result_id(identity):
            raise ProtocolViolation("result acceptance has invalid result identity")
        return job

    async def _accept_result(self, call: AcceptResultRequest) -> bool:
        job = self.jobs.get_job(call.arguments.job_id)
        if (
            job is None
            or job.result_applied_at is None
            or job.state not in {JobState.DONE, JobState.FAILED}
        ):
            raise ProtocolViolation("result application has not committed")
        return await self._send(
            AcceptResultResponse(
                **result_header(call.message_id),
                method="server.accept_result",
                result=ResultAcceptance(
                    job_id=job.id,
                    assignment_token=call.arguments.assignment_token,
                    state="done" if job.state is JobState.DONE else "failed",
                ),
            )
        )

    async def _send_recovery_rejection(self, job_id: int, reason: str) -> None:
        await self._send(RecoveryRejected(
            **call_header(), method="worker.reject_recovery",
            arguments=RecoveryRejectedArguments(
                job_id=job_id, reason=reason, register_message_id=self.register.message_id,
            ),
        ))

    def _replay_applied_result(self, job: Job, token: str) -> RecoveryDecision:
        self._verify_stored_result(job.id, token)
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

    async def _recover(self, recovery: RecoveryDescriptor) -> RecoveryDecision | None:
        """Reconcile one journal entry. Only resume and replay go in the registration reply."""
        job = self.jobs.get_job(recovery.job_id)
        if (
            job is None
            or not job.uses_workspace
            or job.assigned_worker_id != self.worker_id
            or job.assignment_token != recovery.assignment_token
        ):
            await self._send_recovery_rejection(recovery.job_id, "assignment fence expired")
            return None
        if (
            job.result_digest is not None
            and recovery.result_digest is not None
            and job.result_digest != recovery.result_digest
        ):
            await self._send_recovery_rejection(job.id, "recovery result conflicts with persisted digest")
            return None

        if (
            job.result_applied_at is not None
            and job.result_digest is not None
            and recovery.result_digest == job.result_digest
            and job.state in (JobState.DONE, JobState.FAILED)
        ):
            return self._replay_applied_result(job, recovery.assignment_token)

        if recovery.state == "received":
            requeued = self.assignments.requeue_assignment(
                job.id, self.worker_id, recovery.assignment_token, self.epoch
            )
            retired_unstarted = (job.state in {JobState.DONE, JobState.FAILED}
                                 and job.started_at is None and job.dispatch_authorized_at is None)
            if not requeued and not retired_unstarted:
                logger.warning("retaining dispatched job {} with incomplete start evidence", job.id)
                return None

            await self._send_recovery_rejection(job.id, "unstarted assignment abandoned")
            self.notify_jobs()
            return None

        if (
            recovery.state == "started"
            and not recovery.executor_active
            and not (job.kind is JobKind.ARCHIVE and recovery.archive_resume)
        ):
            logger.warning("retaining job {}: original executor exit cannot be confirmed", job.id)
            return None
        if not self.assignments.resume_assignment(
            job.id, self.worker_id, recovery.assignment_token, self.epoch
        ):
            await self._send_recovery_rejection(job.id, "assignment can no longer be resumed")
            return None

        self.dispatch.add(job)
        self.routes.expect_reply(
            ToolCall(**call_header(execution_call_id(job.id, recovery.assignment_token)), method="worker.execute"),
            ExecuteResult, self.on_result,
        )
        return RecoveryDecision(
            job_id=job.id, assignment_token=recovery.assignment_token,
            action="replay" if recovery.state in {"succeeded", "failed"} else "resume",
        )

    async def _reject_missing_journal(self, job_id: int) -> None:
        job = self.jobs.get_job(job_id)
        if job is None or job.assignment_token is None:
            return
        if job.started_at is None and self.assignments.requeue_assignment(
            job.id, self.worker_id, job.assignment_token, self.epoch
        ):
            return
        logger.warning("retaining workspace for job {}: original journal is missing", job.id)
