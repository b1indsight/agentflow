"""Coordinate execution and stop receipts independently of message delivery."""

import hmac
from dataclasses import dataclass, field

from loguru import logger
from pluggy import PluginManager

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.common import result_header
from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    ExecuteResult,
    MissingExecution,
    ResultAcceptance,
    StopAccepted,
    StopResult,
    TerminalPayload,
    accept_result_id,
    accept_stop_id,
    execution_call_id,
    stop_call_id,
    stop_receipt_id,
    terminal_digest,
    terminal_id,
)
from app.contracts.result_models import ResultPending
from app.controler.workers.dispatch_queue import DispatchQueue, Execution, stop_for
from app.controler.workers.recovery import RecoveryUpdate, WorkerRecovery
from app.controler.workers.registration import WorkerRegistration
from app.controler.workflow.results import ResultApplication
from app.domain.models import Job, JobKind, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.plugins import emit_hook
from app.telemetry.logging import job_fields
from app.telemetry.metrics import Metrics
from app.telemetry.tracing import execution_span, remote_parent


@dataclass(frozen=True)
class PreparedResult:
    """Durable replays can be confirmed without a live entry."""

    reply: AcceptResultResponse
    entry: Execution | None


@dataclass(frozen=True)
class PreparedStop:
    """Pin the validated receipt and its owner across the write."""

    reply: StopAccepted
    entry: Execution | None
    receipt: StopResult


@dataclass
class WorkerCompletion:
    """Prepare acknowledgements, then retire only the execution that was acknowledged."""

    worker_id: str
    epoch: str
    jobs: JobStore
    stops: StopStore
    assignments: AssignmentStore
    dispatch: DispatchQueue
    recovery: WorkerRecovery
    registration: WorkerRegistration
    results: ResultApplication
    plugins: PluginManager
    metrics: Metrics | None
    # Historical handshakes have no live execution to own their validated receipt.
    _historical: dict[str, tuple[StopIntent, StopResult]] = field(default_factory=dict, init=False)

    def matches_current(self, job_id: int, token: str) -> bool:
        """Workspace-only authority for tools, credentials and journal receipts."""
        entry = self.dispatch.active(job_id, token)
        return entry is not None and entry.journaled

    def validate_active(self, job_id: int, token: str, *, heartbeat: bool = False) -> None:
        stop = stop_for(self.dispatch, job_id)
        if stop is not None:
            if not hmac.compare_digest(token, stop.assignment_token):
                raise ProtocolViolation("stop reply has stale assignment credentials")
            return
        entry = self.dispatch.active(job_id, token)
        if entry is None or (not entry.journaled and not heartbeat):
            raise ProtocolViolation("message does not match the active assignment")
        if heartbeat and entry.awaiting_start:
            raise ProtocolViolation("assignment must be acknowledged with Started")

    def result_owner(self, item: ExecuteResult) -> Execution | None:
        entry = self.dispatch.active(item.job_id, item.assignment_token)
        if entry is None or entry.journaled != item.requires_ack or entry.call_id != item.reply_to:
            return None
        return entry

    def _validate_result(self, item: ExecuteResult, terminal: TerminalPayload) -> Job | None:
        """Validate the active claim or a durable replay before recording either outcome."""
        stopping = stop_for(self.dispatch, item.job_id) is not None
        if stopping:
            self.validate_active(item.job_id, item.assignment_token)
        if item.reply_to != execution_call_id(
            item.job_id, item.assignment_token
        ) or item.message_id != terminal_id(terminal):
            raise ProtocolViolation("terminal has invalid execution/result identity")
        if item.requires_ack and self.registration.ready and not stopping:
            self.recovery.synchronize(
                item.job_id, item.assignment_token, digest=terminal_digest(terminal),
                traceparent=item.traceparent,
            )
        job = self.jobs.get_job(item.job_id)
        if (
            job is None
            or job.assigned_worker_id != self.worker_id
            or job.assignment_token != item.assignment_token
            or (
                not stopping
                and self.result_owner(item) is None
                and job.result_payload is None
            )
        ):
            if not item.requires_ack:
                return None
            raise ProtocolViolation("result belongs to another assignment")
        return job

    async def receive_result(self, item: ExecuteResult) -> bool:
        """Persist before applying effects. Only journaled results need an acceptance handshake."""
        owner = self.result_owner(item)
        if not item.requires_ack and owner is None:
            return False
        terminal = item.terminal()
        job = self._validate_result(item, terminal)
        if job is None:
            return False

        with execution_span(
            "result.receive", job=job, parent=remote_parent(item.traceparent),
            replay=job.result_received_at is not None,
        ) as span:
            receipt = self.assignments.record_assignment_result(
                job.id, self.worker_id, item.assignment_token, self.epoch, terminal,
            )
            span.set_attribute("agentflow.receipt", receipt)
            if receipt in {"conflict", "rejected"}:
                if not item.requires_ack:
                    return False  # A stale reply cannot release the default slot.
                raise ProtocolViolation("result conflicts with persisted assignment facts")
            if item.requires_ack:
                self.recovery.update(RecoveryUpdate(self.epoch, job.id, item.assignment_token, "result_received"))
                if receipt == "applied":
                    # The original recovery entry can be gone by the time a verified replay arrives.
                    if self.metrics is not None:
                        self.metrics.replays.inc()
                    logger.bind(**job_fields(job), event="job_result_replayed", reason_code="ok", epoch=self.epoch).info("")
                elif job.kind is JobKind.CODING and item.agent_usage and job.result_digest is None:
                    assert job.attempt_id is not None
                    emit_hook(self.plugins, "on_agent_usage",
                              worker_id=self.worker_id, attempt_id=job.attempt_id, usage=item.agent_usage)
            if receipt != "applied":
                try:
                    await self.results.apply(job.id)
                except ResultPending:
                    if item.requires_ack:
                        raise
                    # Recovery retries application of the persisted result.
            if not item.requires_ack:
                assert owner is not None
                self.release_execution(owner)
            return True

    def _validate_result_call(self, call: AcceptResultRequest) -> Job:
        args = call.arguments
        job, terminal = self.recovery.verify_stored_result(args.job_id, args.assignment_token)
        identity = terminal_id(terminal)
        if args.result_id != identity or call.message_id != accept_result_id(identity):
            raise ProtocolViolation("result acceptance has invalid result identity")
        return job

    async def prepare_result(self, item: AcceptResultRequest) -> PreparedResult | None:
        """Only a committed terminal can be acknowledged, including durable replays."""
        job = self._validate_result_call(item)
        with execution_span("result.accept", job=job, parent=remote_parent(item.traceparent)):
            token = item.arguments.assignment_token
            if stop_for(self.dispatch, job.id) is not None:
                self.validate_active(job.id, token)
                return None
            if job.result_applied_at is None and self.registration.ready:
                self.recovery.synchronize(job.id, token, digest=job.result_digest, traceparent=item.traceparent)
            entry = self.dispatch.get(job.id, token)
            if job.result_applied_at is None:
                if not self.matches_current(job.id, token):
                    raise ProtocolViolation("unapplied result is not the current assignment")
                await self.results.apply(job.id)
                if (self.dispatch.get(job.id, token) is not entry or not self.matches_current(job.id, token)
                        or stop_for(self.dispatch, job.id) is not None):
                    return None
                job = self._validate_result_call(item)
            if job.result_applied_at is None or job.state not in {JobState.DONE, JobState.FAILED}:
                raise ProtocolViolation("result application has not committed")
            reply = AcceptResultResponse(
                **result_header(item.message_id),
                method="server.accept_result",
                result=ResultAcceptance(
                    job_id=job.id, assignment_token=token,
                    state="done" if job.state is JobState.DONE else "failed",
                ),
            )
            return PreparedResult(reply, entry)

    def receive_stop(self, item: StopResult) -> tuple[str, ...]:
        """MissingExecution has no journal and therefore needs no second exchange."""
        receipt = item.result
        if receipt.flow_id is None:
            entry = self.dispatch.active(receipt.job_id, receipt.assignment_token)
            if isinstance(receipt, MissingExecution) and entry is None:
                # The terminal crossed the stop in flight and already retired this slot.
                job = self.jobs.get_job(receipt.job_id)
                if (job is not None and job.assignment_token == receipt.assignment_token
                        and job.assigned_worker_id == self.worker_id and job.budget is not None
                        and job.budget.assignment_epoch == self.epoch and job.result_received_at is not None
                        and item.reply_to == stop_call_id(receipt) and item.message_id == stop_receipt_id(receipt)):
                    return (item.reply_to,)
            if (entry is None or entry.local_stop is None or isinstance(receipt, MissingExecution)
                    or receipt.request_id != entry.local_stop.request_id
                    or item.reply_to != stop_call_id(entry.local_stop)
                    or item.message_id != stop_receipt_id(receipt)
                    or (entry.receipt is not None and entry.receipt != item)):
                raise ProtocolViolation("invalid local stop proof")
            entry.receipt = item
            return ()
        stop = stop_for(self.dispatch, receipt.job_id)
        historical = stop is None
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
        if historical:
            if not isinstance(receipt, MissingExecution):
                self._historical[receipt.request_id] = stop, item
            return ()
        if isinstance(receipt, MissingExecution):
            return self._finish_stop(stop)
        entry = self.dispatch.get(stop.job_id, stop.assignment_token)
        assert entry is not None and entry.stop is stop
        entry.stopped(item)
        return ()

    def prepare_stop(self, item: AcceptStop) -> PreparedStop | None:
        """Return None when only a cached communication reply could satisfy the call."""
        args = item.arguments
        if args.flow_id is None:
            entry = self.dispatch.active(args.job_id, args.assignment_token)
            if entry is None or entry.local_stop is None or entry.receipt is None:
                return None
            fence, stopped = entry.local_stop, entry.receipt
        else:
            entry = self.dispatch.get(args.job_id, args.assignment_token)
            if entry is not None and entry.stop is not None and entry.receipt is not None:
                stop, stopped = entry.stop, entry.receipt
            else:
                historical = self._historical.get(args.request_id)
                if historical is None:
                    return None
                stop, stopped = historical
                entry = None
            fence = stop.fence()
        if (
            args.receipt_id != stopped.message_id
            or item.message_id != accept_stop_id(stopped.message_id)
            or (args.request_id, args.flow_id, args.job_id, args.assignment_token)
            != (fence.request_id, fence.flow_id, fence.job_id, fence.assignment_token)
            or not (self.jobs.confirm_local_stop(args.job_id, args.assignment_token, self.worker_id, self.epoch)
                    if fence.flow_id is None else self.stops.confirm(self.worker_id, stopped.result, self.epoch))
        ):
            raise ProtocolViolation("stop acceptance conflicts with persisted facts")

        reply = StopAccepted(**result_header(item.message_id), method="server.accept_stop", result=fence)
        return PreparedStop(reply, entry, stopped)

    def sent(self, pending: PreparedResult | PreparedStop) -> tuple[str, ...]:
        """Return routes to forget after a successful write to this connection."""
        result = pending.reply.result
        job_id, token = result.job_id, result.assignment_token
        if isinstance(pending, PreparedStop) and pending.entry is None:
            self._historical.pop(pending.reply.result.request_id, None)
            return ()
        if isinstance(pending, PreparedStop) and pending.reply.result.flow_id is None:
            entry = self.dispatch.active(job_id, token)
            if entry is None or entry is not pending.entry or entry.receipt != pending.receipt:
                return ()
            return (*self.release_execution(entry), stop_call_id(pending.reply.result))
        entry = self.dispatch.get(job_id, token)
        if entry is not pending.entry:
            return ()
        if isinstance(pending, PreparedStop):
            if (entry is None or entry.stop is None or entry.stop.fence() != pending.reply.result
                    or entry.receipt != pending.receipt):
                return ()
            return self._finish_stop(entry.stop)

        self.recovery.update(RecoveryUpdate(self.epoch, job_id, token, "result_confirmed"))
        return self.release_execution(entry) if entry is not None else ()

    def release_execution(self, entry: Execution) -> tuple[str, ...]:
        """Release a committed rejection or acknowledged result, preserving a concurrent stop."""
        if self.dispatch.active(entry.job_id, entry.token) is not entry or entry.inputs is not None:
            return ()
        if entry.stop is None:
            self.dispatch.remove(entry.flow_id, entry)
        else:
            entry.release_job()
        return (entry.call_id,)

    def _finish_stop(self, stop: StopIntent) -> tuple[str, ...]:
        job_id, token = stop.job_id, stop.assignment_token
        self.recovery.update(RecoveryUpdate(self.epoch, job_id, token, "stop_confirmed", stop.request_id))
        routes = [stop_call_id(stop.fence())]
        entry = self.dispatch.get(job_id, token)
        if entry is not None:
            if self.matches_current(job_id, token):
                routes.append(execution_call_id(job_id, token))
            self.dispatch.remove(entry.flow_id, entry)
        return tuple(routes)
