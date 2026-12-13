"""Server business callbacks for one authenticated Session and its original epoch."""

import asyncio
import hmac
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.server_protocol import ProtocolViolation, ServerProtocol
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
    Register,
    Registered,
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
    message_header,
    result_header,
    stop_call_id,
    stop_receipt_id,
    terminal_id,
)
from app.contracts.receipts import decode_result_inbox
from app.contracts.result_models import ResultPending
from app.contracts.validation import HeartbeatHeaders, RejectedMessage
from app.controler.workers.dispatch_queue import DispatchQueue, Execution, WorkerJobCall
from app.controler.workers.inference import WorkerInferenceSlot
from app.controler.workers.provisioning import WorkspaceProvisioning
from app.controler.workers.registration import WorkerRegistration
from app.controler.workers.replies import CriticalReplies
from app.controler.workers.worker_jobs import WorkerJobSource
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.preparation import PreparationStale
from app.controler.workflow.results import ResultApplication
from app.domain.models import Job, JobKind, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.persistence.worker_jobs import WorkerJobStore
from app.telemetry.metrics import Metrics


class ServerCallbacks:
    """Coordinate one worker connection under the Gateway event loop.

    Reconcile execution journals at registration, schedule work across Flow queues
    and the inference slot, and validate execution and stop receipts through final
    acceptance. Feature handlers bind their own routes to the same dispatcher.
    """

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
        self.registration = WorkerRegistration(database, worker_id, register, self.epoch)
        self.protocol = ServerProtocol(session, worker_id, retryable=ResultPending)
        self.replies = CriticalReplies(session.send_payload)
        self._unmatched_error_logged = False
        self._recovery_required = False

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
        routes.before_wait(self._claim_executions)
        self.provisioning = WorkspaceProvisioning(
            self.worker_id, self.epoch, self.assignments, routes, self._send, self.session.wake, self.heartbeat_timeout,
        )
        self.inference_slot = WorkerInferenceSlot(
            self.register, self.epoch, self.database, self.results, self.dispatch, routes, self._send,
            self.session.send, self.blocked_inference_flows,
        )
        self.worker_jobs = WorkerJobSource(
            WorkerJobStore(self.database), self.worker_id, self.epoch, self.dispatch, routes,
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

    def _restore_assignments(self) -> None:
        """Requeue unsent preparations and reserve each potentially running Flow."""
        for claim in self.assignments.reconnect_claims(self.worker_id):
            if not claim.may_have_executed and self.assignments.requeue_assignment(
                claim.job_id, self.worker_id, claim.token, self.epoch
            ):
                continue
            self.dispatch.reserve(claim)

    async def on_opened(self) -> None:
        if self.register.execute:
            self._restore_assignments()
        await self._handle_inventory_page(self.register)

    async def _handle_inventory_page(self, page: InventoryPage) -> None:
        """Fence pending stops before returning decisions or enabling normal dispatch."""
        self.registration.record_page(page)
        if self.registered:
            return
        # Wait for the last page before sending stops. A later page may still
        # report that the original executor is gone.
        pending = self.stops.pending_for_worker(self.worker_id) if self.register.execute else []
        if page.inventory_complete:
            for stop in pending:
                await self._begin_stop(stop)
        stopping = {stop.job_id for stop in pending}
        decisions = []
        for request in page.recoveries:
            if request.job_id not in stopping and (decision := self._recover(request)):
                decisions.append(decision)
        if page.inventory_complete:
            self.registration.finish()
        await self.session.send(Registered(
            **message_header(self.epoch), control="registered", payload=[],
            recoveries=decisions, ready=page.inventory_complete, heartbeat_interval=self.heartbeat_interval,
        ))
        if page.inventory_complete:
            self.registration.ready = True
            self.session.set_receive_timeout(None)
            for entry in list(self.dispatch.executions.values()):
                self._redeliver(entry)

    def _acknowledged(self, flow_id: int, job_id: int, token: str) -> None:
        """Only an ACK written for the reported journal may release its successor."""
        receipt = self.registration.receipts.get(flow_id)
        if receipt is None or (receipt.job_id, receipt.assignment_token) != (job_id, token):
            return
        del self.registration.receipts[flow_id]
        for entry in self.dispatch.flows.get(flow_id, ()):
            if isinstance(entry, Execution) and entry.job_id != job_id:
                self._redeliver(entry)
                break

    def _redeliver(self, entry: Execution, *, silent: bool = False) -> None:
        """Resend the original claim unless the Flow is waiting on a receipt or a lost executor."""
        if entry.stop is not None or self.registration.waiting_for_ack(entry.flow_id):
            return
        if not silent and (entry.job is not None or self.registration.lost_executor(entry.job_id, entry.token)):
            return
        received = not silent and self.registration.received(entry.job_id, entry.token)
        job = self.assignments.reopen_dispatch(
            entry.job_id, self.worker_id, entry.token, self.epoch, entry.flow_id, received=received,
        )
        if job is not None:
            entry.reconnecting = True
            self.coordinator.prepare_claim(
                job, self.worker_id, self.epoch, self.dispatch.add, self.session.wake,
                received=received,
            )

    async def _claim_executions(self) -> None:
        if self.registered and self.register.execute:
            try:
                self.coordinator.claim_executions(
                    self.worker_id, self.epoch, self.heartbeat_interval, self.dispatch.waiting_jobs, self.dispatch.add,
                    self.session.wake,
                )
            except PreparationStale as error:
                raise ProtocolViolation(str(error)) from error

    def matches_current(self, job_id: int, token: str) -> bool:
        entry = self.dispatch.executions.get((job_id, token))
        return entry is not None and entry.job is not None and entry.inputs is None

    def _stop_for(self, job_id: int) -> StopIntent | None:
        return next((e.stop for e in self.dispatch.executions.values()
                     if e.job_id == job_id and e.stop is not None), None)

    def is_stopping(self, job_id: int) -> bool:
        return self._stop_for(job_id) is not None

    def _awaiting_start(self, job_id: int, token: str) -> bool:
        entry = self.dispatch.executions.get((job_id, token))
        return entry is not None and entry.awaiting_start and not entry.reconnecting

    def validate_active(self, job_id: int, token: str) -> None:
        stop = self._stop_for(job_id)
        if stop is not None:
            if not hmac.compare_digest(token, stop.assignment_token):
                raise ProtocolViolation("stop reply has stale assignment credentials")
        elif not self.matches_current(job_id, token):
            raise ProtocolViolation("message does not match the active assignment")

    async def _begin_pending_stops(self, traffic: tuple[int, str] | None = None) -> None:
        """A live executor can acknowledge redelivery with ordinary traffic."""
        if not self.register.execute:
            return
        for stop in self.stops.pending_for_worker(self.worker_id):
            entry = self.dispatch.executions.get((stop.job_id, stop.assignment_token))
            if (entry is None or not entry.awaiting_start
                    or (entry.reconnecting and (
                        traffic == (entry.job_id, entry.token)
                        or (entry.job is not None and entry.job.started_at is not None)
                    ))):
                await self._begin_stop(stop)

    async def _begin_stop(self, intent: StopIntent) -> None:
        if self.is_stopping(intent.job_id):
            return
        # A restarted worker cannot attest that the previous process stopped.
        # Keep that Flow reserved without repeatedly disconnecting its siblings.
        if (self.registration.lost_executor(intent.job_id, intent.assignment_token)
                and not self.matches_current(intent.job_id, intent.assignment_token)):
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

        await self._begin_pending_stops()
        if self.dispatch.executions:
            for identity in self.assignments.silent_assignments(self.worker_id):
                entry = self.dispatch.executions.get(identity)
                if entry is not None and entry.job is not None and entry.inputs is None:
                    self._redeliver(entry, silent=True)
        if await self._dispatch_one():
            self.session.wake()

        if self.register.execute:
            await self.provisioning.poll()
        now = asyncio.get_running_loop().time()
        until = now + self.poll_interval
        if self.worker_jobs.reply_deadline is not None:
            until = min(until, self.worker_jobs.reply_deadline)
        active = self.inference_slot.current or any(
            e.stop is not None or (e.job is not None and e.inputs is None) for e in self.dispatch.executions.values()
        )
        self.session.set_receive_timeout(self.heartbeat_timeout if active else None)
        return until

    async def _dispatch_one(self) -> bool:
        """Give the other source first choice after a successful dispatch."""
        if not self._last_dispatch_was_inference and await self.inference_slot.try_dispatch():
            self._last_dispatch_was_inference = True
            return True
        if await self._dispatch_flow_head():
            self._last_dispatch_was_inference = False
            return True
        return self._last_dispatch_was_inference and await self.inference_slot.try_dispatch()

    async def _dispatch_flow_head(self) -> bool:
        """Send the first runnable queue head, skipping blocked or retired claims."""
        for flow_id, head in self.dispatch.heads():
            if isinstance(head, WorkerJobCall):
                if await self.worker_jobs.dispatch(head):
                    return True
                continue
            if isinstance(head, InferenceRequest):
                continue  # Its running slot handles replies and cancellation.
            if head.inputs is None or head.stop is not None or self.registration.waiting_for_ack(head.flow_id):
                continue
            assert head.job is not None
            inputs = head.inputs
            if not self.assignments.authorize_dispatch(head.job_id, self.worker_id, head.token, self.epoch):
                if self.coordinator.claim_retired(head.job):
                    self.dispatch.remove(head)
                    self.session.wake()
                elif head.reconnecting:
                    # Keep the reservation for a racing stop or normal worker traffic.
                    head.inputs = head.job = None
                else:
                    raise ProtocolViolation("assignment changed before dispatch authorization")
                continue
            self.dispatch.rotate(flow_id)
            request = ExecuteRequest.from_job(head.job, inputs.task, secret=inputs.secret,
                                              model=inputs.model, effort=inputs.effort)
            head.inputs = None
            head.awaiting_start = True
            if not self.routes.expects_reply(request.message_id):
                self.routes.expect_reply(request, ExecuteResult, self.on_result)
            await self._send(request)
            return True
        return False

    async def aclose(self) -> None:
        await self.coordinator.close_claims(self.worker_id, self.epoch)

    def _handle_control(self, message: WorkerMessageUnion | RejectedMessage) -> bool:
        """Validate the epoch and renew live heartbeats once. Return False for stale heartbeats."""
        if message.connection_epoch != self.epoch or isinstance(message, Register):
            raise ProtocolViolation("message does not match the connection epoch")
        if not isinstance(message, (Heartbeat, HeartbeatHeaders)):
            return True
        job_id, token = message.job_id, message.assignment_token
        if self.replies.confirmed_stop(job_id, token):
            return False
        job = self.jobs.get_job(job_id)
        if (job is not None and job.state in {JobState.DONE, JobState.FAILED}
                and job.result_applied_at is not None and job.assigned_worker_id == self.worker_id
                and job.assignment_token == token
                and (job.inference is None or job.inference.assignment_epoch == self.epoch)):
            return False  # A queued heartbeat may arrive after its assignment's result.
        inference = self.inference_slot.matches_heartbeat(message)
        if not inference:
            if self._awaiting_start(job_id, token):
                raise ProtocolViolation("assignment must be acknowledged with Started")
            if isinstance(message, Heartbeat) and self._continue_assignment(job_id, token, job):
                return True  # Resuming already updated the lease and heartbeat.
            self.validate_active(job_id, token)
        if isinstance(message, HeartbeatHeaders) or self.is_stopping(job_id):
            return True
        if not self.assignments.heartbeat_assignment(job_id, self.worker_id, token, self.epoch) and not inference:
            applied, _ = self._verify_stored_result(job_id, token)
            if applied.result_applied_at is None or applied.state not in {JobState.DONE, JobState.FAILED}:
                raise ProtocolViolation("heartbeat belongs to an inactive assignment")
        return True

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
        if self.registered and isinstance(message, Heartbeat) and message.connection_epoch == self.epoch:
            # A cancellation can commit between the resend and its first heartbeat.
            identity = message.job_id, message.assignment_token
            entry = self.dispatch.executions.get(identity)
            if entry is not None and entry.reconnecting:
                await self._begin_pending_stops(identity)
        if not stale_errors and self._handle_control(message):
            refresh = self.should_refresh_deadline(message)
            if isinstance(message, Inventory):
                await self._handle_inventory_page(message)
        yield refresh
        if self._recovery_required:
            raise ProtocolViolation("critical protocol payload rejected; recovery required")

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
        await self._begin_pending_stops(execution)
        if not isinstance(item, (Started, StopResult, AcceptStop)):
            self._continue_assignment(*execution, renewal=isinstance(item, RenewPushCredential))

    def _continue_assignment(
        self, job_id: int, token: str, job: Job | None = None, *, renewal: bool = False,
    ) -> bool:
        """Confirm a reserved Flow only on matching traffic under the new epoch."""
        entry = self.dispatch.executions.get((job_id, token))
        if entry is None or not entry.reconnecting or entry.stop is not None:
            return False
        if entry.job is None and self.registration.lost_executor(job_id, token):
            return False
        job = job or self.jobs.get_job(job_id)
        if job is None or job.assignment_token != token or job.assigned_worker_id != self.worker_id:
            raise ProtocolViolation("assignment changed during reconnect")
        if job.result_applied_at is not None:
            self.dispatch.remove(entry)
            return False
        if renewal:
            # Rebind a live signing scope without granting or extending a lease.
            if self.assignments.push_credential_scope(job_id, self.worker_id, token, self.epoch) is None:
                return False
        elif job.started_at is None and job.dispatch_authorized_at is not None and job.kind is not JobKind.ARCHIVE:
            # Started was lost. Count this invocation once, just like a normal Started.
            self._start_assignment(job, token)
        elif not self.assignments.resume_assignment(job_id, self.worker_id, token, self.epoch):
            raise ProtocolViolation("assignment can no longer be resumed")
        self.coordinator.cancel_redelivery(self.worker_id, self.epoch, token)
        # Signing alone cannot end recovery. The next heartbeat must still resume the lease.
        self.dispatch.add(job).reconnecting = renewal
        return True

    async def on_started(self, item: Started, message: WorkerMessageUnion) -> None:
        job_id = item.arguments.job_id
        entry = self.dispatch.executions.get((job_id, item.arguments.assignment_token))
        if entry is not None and entry.reconnecting and entry.awaiting_start and entry.stop is not None:
            entry.awaiting_start = False
            return  # The matching stop already owns this dispatch.
        if entry is None or not entry.awaiting_start or entry.job is None or entry.stop is not None:
            raise ProtocolViolation("unexpected Started")
        if entry.reconnecting:
            # A delayed original Started can preempt even a fully prepared resend.
            if not self._continue_assignment(entry.job_id, entry.token):
                raise ProtocolViolation("unexpected Started during recovery")
            return
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        self._start_assignment(entry.job, entry.token)
        entry.awaiting_start = entry.reconnecting = False

    def _start_assignment(self, job: Job, token: str) -> None:
        assert job.attempt_id is not None
        if not self.assignments.start_assignment(job.id, job.attempt_id, self.worker_id, token, self.epoch):
            raise ProtocolViolation("assignment is no longer active")
        self.coordinator.mark_started(job, self.worker_id)

    async def on_result(self, item: ExecuteResult, message: WorkerMessageUnion) -> None:
        if self.is_stopping(item.job_id):
            self.validate_active(item.job_id, item.assignment_token)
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
                not self.is_stopping(job.id)
                and not self.matches_current(job.id, item.assignment_token)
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
        elif self.metrics is not None:
            self.metrics.replays.inc()

    async def on_accept_result(self, item: AcceptResultRequest, message: WorkerMessageUnion) -> None:
        if (item.execution() not in self.dispatch.executions and not self.is_stopping(item.arguments.job_id)
                and await self.replies.replay(item)):
            return
        job = self._validate_result_call(item)
        if self.is_stopping(job.id):
            self.validate_active(job.id, item.arguments.assignment_token)
            return
        if job.result_applied_at is None:
            if not self.matches_current(job.id, item.arguments.assignment_token):
                raise ProtocolViolation("unapplied result is not the current assignment")
            await self.results.apply(job.id)
            if self.is_stopping(job.id):
                return
        if not await self._accept_result(item):
            return
        self._acknowledged(job.required_flow_id, job.id, item.arguments.assignment_token)
        if self.matches_current(job.id, item.arguments.assignment_token):
            self.routes.forget_reply(execution_call_id(job.id, item.arguments.assignment_token))
            entry = self.dispatch.executions[job.id, item.arguments.assignment_token]
            if entry.stop is None:
                self.dispatch.remove(entry)
            else:
                entry.job = None  # A stop registered during the write still owns its receipt.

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
                and not self.matches_current(receipt.job_id, receipt.assignment_token))
            or not self.stops.confirm(self.worker_id, receipt, self.epoch)
        ):
            raise ProtocolViolation("stop blocked: receipt or external effects not converged")
        if isinstance(receipt, MissingExecution):
            # No writer journal exists to acknowledge in a second exchange.
            self.routes.forget_reply(item.reply_to)
            if self.matches_current(receipt.job_id, receipt.assignment_token):
                self.routes.forget_reply(execution_call_id(receipt.job_id, receipt.assignment_token))
            entry = self.dispatch.executions.get((receipt.job_id, receipt.assignment_token))
            if entry is not None:
                self.dispatch.remove(entry)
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
            self._acknowledged(fence.flow_id, fence.job_id, fence.assignment_token)
            if self.matches_current(fence.job_id, fence.assignment_token):
                self.routes.forget_reply(execution_call_id(fence.job_id, fence.assignment_token))
            self.routes.forget_reply(stop_call_id(fence))
            self.dispatch.remove(entry)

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
                    self.routes.forget_reply(execution_call_id(job.id, token))
                    if entry.stop is None:
                        self.dispatch.remove(entry)
                    else:
                        entry.job = None
                        entry.awaiting_start = False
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
        self._handle_control(message)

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

    def _recover(self, recovery: RecoveryDescriptor) -> RecoveryDecision | None:
        """Only unstarted work can be discarded. Only a frozen archive can restart."""
        job_id, token = recovery.job_id, recovery.assignment_token
        job = self.jobs.get_job(job_id)
        if (job is None or not job.uses_workspace or job.assigned_worker_id != self.worker_id
                or job.assignment_token != token):
            return RecoveryDecision(job_id=job_id, assignment_token=token, action="reject")
        if recovery.state == "received":
            # Unsent claims were already requeued when the connection opened.
            if (job.state in {JobState.DONE, JobState.FAILED} and job.started_at is None
                    and (job.dispatch_authorized_at is None or (
                        job.result_applied_at is not None and (job.result_payload or {}).get("source") == "control"
                    ))):
                return RecoveryDecision(job_id=job_id, assignment_token=token, action="reject")
            # The final page reconciles unstarted dispatches after all stop fences are known.
            return None
        if (recovery.state == "started" and job.kind is not JobKind.ARCHIVE
                and (job_id, token) in self.dispatch.executions
                and job.result_received_at is None
                and (job.dispatch_authorized_at is not None or job.started_at is not None)
                and self.assignments.assignment_active(job_id, self.worker_id, token, self.epoch)):
            # The durable journal proves the original invocation even if Started was lost.
            if job.started_at is None:
                self._start_assignment(job, token)
            self.dispatch.add(job)
            return RecoveryDecision(job_id=job_id, assignment_token=token, action="fail")
        if recovery.state != "archive" or job.kind is not JobKind.ARCHIVE:
            logger.warning("retaining job {}: original executor exit cannot be confirmed", job_id)
            return None
        if not self.assignments.resume_assignment(job_id, self.worker_id, token, self.epoch):
            return RecoveryDecision(job_id=job_id, assignment_token=token, action="reject")
        self.dispatch.add(job)
        return RecoveryDecision(job_id=job_id, assignment_token=token, action="resume")
