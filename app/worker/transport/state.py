"""Worker connection and execution-state protocol, borrowing process-lifetime execution."""

from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.session import Session
from app.contracts.protocol.common import (
    MAX_PAYLOAD_ITEMS,
    ClaimIdentity,
    ExecutionIdentity,
    StopArguments,
    StopProgress,
    ToolCall,
    ToolResult,
    ValidationErrorResult,
    call_header,
    message_header,
    result_header,
)
from app.contracts.protocol.execution import (
    AcceptResultArguments,
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    AcceptStopArguments,
    AgentUsage,
    ArchiveResult,
    ExecuteRequest,
    ExecuteResult,
    ExecutionStopped,
    Failed,
    HistoricalRevisionResult,
    InitialTaskResult,
    RecoveryRejected,
    Started,
    StopAccepted,
    StopExecution,
    StopResult,
    Succeeded,
    TerminalPayload,
    WorkspaceInitResult,
    accept_result_id,
    accept_stop_id,
    execution_call_id,
    stop_call_id,
    stop_receipt_id,
    terminal_id,
)
from app.contracts.protocol.messages import (
    Heartbeat,
    Inventory,
    InventoryPage,
    ProtocolError,
    Register,
    Registered,
    ServerMessageUnion,
    WorkerMessage,
    WorkerMessageUnion,
    WorkerPayload,
)
from app.contracts.protocol.tools import FlowToolResponse
from app.contracts.protocol.workspace import FlowArchived
from app.contracts.validation import RejectedMessage
from app.domain.ask import (
    AskFailure,
    InferenceCapability,
)
from app.domain.models import WorkspaceInventory
from app.telemetry.tracing import current_traceparent, execution_span, remote_parent
from app.worker.async_utils import shield_join
from app.worker.errors import WorkerProtocolError
from app.worker.execution.lifecycle import WorkerExecution, execution_fields
from app.worker.transport.framing import (
    WorkerConnectionState,
    heartbeat_message,
    worker_payload,
)
from app.worker.transport.workspace import WorkerWorkspaceCallbacks

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime
    from app.worker.state.record import ExecutionRecord

RESOURCE_REPORT_INTERVAL = 15.0


def _accept_result(terminal: TerminalPayload) -> AcceptResultRequest:
    identity = terminal_id(terminal)
    return AcceptResultRequest(
        **call_header(accept_result_id(identity)),
        method="server.accept_result",
        traceparent=current_traceparent(),
        arguments=AcceptResultArguments(
            job_id=terminal.job_id,
            assignment_token=terminal.assignment_token,
            result_id=identity,
        ),
    )


@dataclass
class _Job:
    """Connection-local correlations. A stop can overlap an outstanding result."""

    execution: WorkerExecution | None = None
    reported_token: str | None = None
    reported_terminal: bool = False
    authorized: bool = False
    started: tuple[str, str] | None = None
    terminal: tuple[str, str] | None = None
    stopped: tuple[str, str] | None = None
    result_ack: AcceptResultRequest | None = None
    stop_ack: AcceptStop | None = None
    retry_delay: int | None = None
    stop: tuple[StopExecution, asyncio.Task[ExecutionStopped]] | None = None

    def lease(self) -> ClaimIdentity | None:
        if not self.authorized or self.stop is not None:
            return None
        return self.execution.lease() if self.execution is not None else None

    def take_terminal(self) -> ExecutionRecord | None:
        """Reserve one publication until journal acknowledgement or provider disposal."""
        if self.result_ack or self.stop is not None or self.execution is None or self.execution.lease() is not None:
            return None
        return self.execution.pending_result()

    def matches(self, error: ValidationErrorResult) -> bool:
        key = error.method, error.reply_to
        return key in (self.started, self.terminal, self.stopped) or any(
            request is not None and key == (request.method, request.message_id)
            for request in (self.result_ack, self.stop_ack)
        )


class WorkerStateCallbacks:
    """One connection's handshake and pending correlations; never owns the executor task."""

    def __init__(
        self,
        *,
        worker_id: str,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        runtime: WorkerRuntime,
        connection: WorkerConnectionState,
        inference: InferenceCapability | None,
        workspace: WorkerWorkspaceCallbacks | None = None,
    ) -> None:
        self.worker_id, self.session, self.runtime = worker_id, session, runtime
        self.connection = connection
        self.inference = inference
        self._workspace = workspace
        self._reporter: asyncio.Task[None] | None = None
        self.register: Register | None = None
        self._jobs: defaultdict[int, _Job] = defaultdict(_Job)
        self._accepted: dict[str, AcceptResultResponse | StopAccepted] = {}
        self._pages: deque[InventoryPage] = deque()
        self._observing = False
        self._heartbeat_started = False
        self._unmatched_error_logged = False
        self._recovery_required = False

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        self.routes = routes
        routes.register("worker.execute", ExecuteRequest, self.on_execute)
        routes.register("worker.stop", StopExecution, self.on_stop)
        if self._workspace is not None:
            routes.register("worker.reject_recovery", RecoveryRejected, self.on_reject)
        routes.configure(
            opened=self.on_opened,
            message_scope=self.message_scope,
            unmatched_reply=self.on_unmatched_reply,
            validation_error=self.on_error,
            item_scope=self.item_scope,
            closed=self.on_closed,
            unrouted=self.on_unrouted,
            rejected=self.on_rejected,
        )

    async def on_unmatched_reply(self, reply: ToolResult, message: ServerMessageUnion) -> None:
        if self._workspace is None:
            raise WorkerProtocolError("reply has no matching invocation")
        if reply.execution() is None and not isinstance(reply, FlowToolResponse):
            return  # A timed-out independent query, such as file registration, may still finish.
        previous = self._accepted.get(reply.reply_to)
        if isinstance(reply, (AcceptResultResponse, StopAccepted)) and (
            type(reply) is type(previous) and previous is not None and reply.result == previous.result
        ):
            return  # A duplicate ACK must never look up a retired/replaced Flow journal.
        raise WorkerProtocolError("reply has no matching invocation")

    async def on_unrouted(self, item: ToolCall, message: ServerMessageUnion) -> None:
        raise WorkerProtocolError("unregistered message route")

    @asynccontextmanager
    async def item_scope(self, item: ToolCall | ToolResult) -> AsyncIterator[None]:
        """Bind trace metadata only for the duration of this incoming operation."""
        if self._recovery_required and not isinstance(item, ValidationErrorResult):
            raise WorkerProtocolError("critical protocol payload rejected; recovery required")
        if isinstance(item, FlowArchived):
            with logger.contextualize(trace_id=item.trace_id, attempt_id=item.attempt_id,
                                      flow_id=item.flow_id, worker_id=self.worker_id):
                yield
        elif isinstance(item, ExecuteRequest):
            with logger.contextualize(**execution_fields(item.arguments, self.worker_id)):
                yield
        else:
            yield

    @asynccontextmanager
    async def message_scope(self, message: ServerMessageUnion) -> AsyncIterator[None]:
        await self.on_message(message)
        yield
        if self._recovery_required:
            raise WorkerProtocolError("critical protocol payload rejected; recovery required")

    async def on_opened(self) -> None:
        if self._workspace is None:
            # The protocol requires one stable default workspace even without a repository root.
            inventory: tuple[WorkspaceInventory, ...] = (
                WorkspaceInventory(workspace="0" * 32, repository=None, generation=1, flow_id=None),
            )
            repo_limit = 1
            resources = None
        else:
            inventory, repo_limit, resources = await self._workspace.registration_inventory()
        coding_agent = self.runtime.registered_coding_agent
        allowed_agents = self.runtime.registered_allowed_agents
        recoveries = []
        for execution in self.runtime.executions.values():
            recovery = execution.recovery()
            if recovery is not None:
                recoveries.append(recovery)
                job = self._jobs[recovery.job_id]
                job.execution = execution
                job.reported_token = recovery.assignment_token
                job.reported_terminal = recovery.result_digest is not None
        # All concrete targets must be registered before any recovery can authorize work.
        # Inventory and journal ordering are independent and may span several pages.
        for start in range(0, len(inventory), MAX_PAYLOAD_ITEMS):
            self._pages.append(InventoryPage(
                inventory=list(inventory[start:start + MAX_PAYLOAD_ITEMS]),
                recoveries=[], inventory_complete=False,
            ))
        # The receiver processes a page's inventory before its recovery descriptors.
        self._pages[-1].recoveries = recoveries[:MAX_PAYLOAD_ITEMS]
        for start in range(MAX_PAYLOAD_ITEMS, len(recoveries), MAX_PAYLOAD_ITEMS):
            self._pages.append(InventoryPage(
                inventory=[],
                recoveries=recoveries[start:start + MAX_PAYLOAD_ITEMS],
                inventory_complete=False,
            ))
        self._pages[-1].inventory_complete = True
        default = next(item for item in inventory if item.repository is None)
        self.register = Register(
            **message_header(None),
            control="register",
            resources=resources,
            worker_id=self.worker_id,
            workspace=default.workspace,
            repo_workspace_limit=repo_limit,
            execution_limit=self.runtime.settings.worker_execution_limit,
            execute=self._workspace is not None,
            coding_agent=coding_agent,
            allowed_coding_agents=list(allowed_agents) if allowed_agents is not None else None,
            inference=self.inference,
            payload=[],
            **self._pages.popleft().model_dump(),
        )
        await self.session.send(self.register)
        self.session.start()

    def _bind_epoch(self, epoch: str) -> None:
        try:
            self.session.bind_epoch(epoch)
        except ValueError as error:
            raise WorkerProtocolError(str(error)) from error

    async def on_message(self, message: ServerMessageUnion) -> None:
        if isinstance(message, ProtocolError):
            raise WorkerProtocolError(f"serve protocol error: {message.code}: {message.detail}")
        epoch = message.connection_epoch
        assert epoch is not None
        if self.session.epoch is not None and epoch != self.session.epoch:
            if message.control is None and all(
                isinstance(i, ValidationErrorResult) for i in message.payload
            ):
                return  # The error hook checks the epoch before using correlations.
            raise WorkerProtocolError("message belongs to another connection epoch")
        if self._workspace is None and not self.connection.connected and (
            not isinstance(message, Registered) or not message.ready or message.recoveries
        ):
            raise WorkerProtocolError("expected ready registration without coding recovery")
        if isinstance(message, Registered):
            if self.connection.connected:
                raise WorkerProtocolError("unexpected registration decision")
            self._bind_epoch(epoch)
            for recovery in message.recoveries:
                execution, record = self.runtime.execution_for(recovery.job_id, recovery.assignment_token)
                if recovery.action == "resume":
                    execution.resume(recovery, record)
                job = self._jobs[recovery.job_id]
                job.execution = execution
                job.authorized = True
            if not self._heartbeat_started:
                self.session.periodic(message.heartbeat_interval, self.heartbeat)
                self._heartbeat_started = True
                if self._workspace is not None:
                    self._observe_execution()
            if message.ready:
                if self._pages:
                    raise WorkerProtocolError("registration completed before all inventory pages")
                self._authorize_reported_executions()
                if any(job.authorized for job in self._jobs.values()):
                    # Yield between heartbeats so the peer can drain its bounded ACK queue.
                    for beat in self.heartbeat():
                        await self.session.send(beat)
                await self.flush_execution()
                # Executor requests must follow every reconnect heartbeat on this connection.
                self.connection.set_connected(True)
                if self._workspace is not None:
                    if self._reporter is None:
                        self._reporter = asyncio.create_task(self._report_resources(self._workspace))
                    await self._workspace.flush_dirty_inventory()
                logger.bind(event="worker_connected", reason_code="ok", worker_id=self.worker_id).info("")
            else:
                await self.flush_execution()
                if not self._pages:
                    raise WorkerProtocolError("unexpected inventory page request")
                await self.session.send(Inventory(
                    **message_header(epoch), control="inventory", payload=[],
                    **self._pages.popleft().model_dump(),
                ))

    def _authorize_reported_executions(self) -> None:
        # A running execution may have completed while inventory pages were in flight.
        for job_id, job in list(self._jobs.items()):
            if job.stop or job.authorized or job.reported_token is None or job.execution is None:
                continue
            execution = job.execution
            record = execution.state.load()
            if (
                record is None
                or record.acknowledged
                or (record.job_id, record.assignment_token) != (job_id, job.reported_token)
            ):
                continue
            if execution.lease() is not None:
                execution.resume_active(record)
            logger.bind(event="job_recovered", reason_code="ok", **execution_fields(record, self.worker_id)).info("")
            job.authorized = True

    def on_closed(self) -> None:
        self.connection.set_connected(False)

    def _observe_execution(self) -> None:
        if not self._observing:
            self.session.watch("executions", self.runtime.wait_changed, self.on_changed)
            self._observing = True

    async def on_changed(self, _: None) -> None:
        self._observing = False
        await self.flush_execution()
        self._observe_execution()

    async def _send_payload(self, *items: WorkerPayload) -> bool:
        return await self.session.send(worker_payload(self.session.epoch, *items))

    async def flush_execution(self) -> None:
        """Publish available sessions and completed work without waiting for a slow stop."""
        for stopping in list(self._jobs.values()):
            if stopping.stop is None:
                continue
            call, task = stopping.stop
            if task.done() and stopping.stop_ack is None:
                receipt = task.result()
                identity = stop_receipt_id(receipt)
                expected = AcceptStop(
                    **call_header(accept_stop_id(identity)), method="server.accept_stop",
                    arguments=AcceptStopArguments(**call.arguments.model_dump(), receipt_id=identity),
                )
                stopping.stop_ack = expected
                self.routes.expect_reply(expected, StopAccepted, self.on_accept_stop)
                stopped = StopResult(
                    **result_header(call.message_id, identity), method="worker.stop", result=receipt,
                )
                stopping.stopped = stopped.method, stopped.message_id
                await self._send_payload(stopped, expected)
        for job_id, job in list(self._jobs.items()):
            if not job.authorized or job.stop is not None:
                continue
            execution = job.execution
            if execution is None:
                continue
            current = execution.state.assignment
            if current is not None and current.job_id != job_id:
                continue
            record = job.take_terminal()
            if record is not None and record.job_id == job_id:
                terminal = record.terminal
                assert terminal is not None
                with execution_span(
                    "result.send", trace_id=record.trace_id, job_id=record.job_id,
                    flow_id=record.flow_id, attempt_id=record.attempt_id,
                    parent=remote_parent(execution.context.traceparent),
                    replay=job.reported_terminal,
                ):
                    await self.send_terminal(terminal, execution.context.agent_usage)
                if not execution.state.journaled and self._jobs.get(job_id) is job:
                    del self._jobs[job_id]

    def _active_execution_ids(self) -> list[str]:
        observed: list[str] = []
        for job_id, job in self._jobs.items():
            if not job.authorized or job.execution is None:
                continue
            lease = job.execution.lease()
            if lease is not None and lease.job_id == job_id:
                observed.append(execution_call_id(lease.job_id, lease.assignment_token))
        return observed

    async def _report_resources(self, workspace: WorkerWorkspaceCallbacks) -> None:
        while self.connection.connected:
            await asyncio.sleep(RESOURCE_REPORT_INTERVAL)
            # Capture before sampling so a concurrent dispatch cannot release its own budget.
            await workspace.report_resources(self._active_execution_ids())

    def _stop_heartbeat(self, job: _Job, fence: StopArguments) -> Heartbeat:
        beat = heartbeat_message(self.session.epoch, fence.job_id, fence.assignment_token)
        if fence.flow_id is not None and job.execution is not None:
            beat.stop_progress = StopProgress(
                request_id=fence.request_id, reason=job.execution.stop_reason, retry_after_seconds=job.retry_delay,
            )
        return beat

    def heartbeat(self) -> list[WorkerMessageUnion]:
        """Keep stopping connections live without extending the assignment lease."""
        beats: list[WorkerMessageUnion] = []
        for job in self._jobs.values():
            if job.stop is not None:
                call, task = job.stop
                if not task.done():
                    beats.append(self._stop_heartbeat(job, call.arguments))
        for job_id, job in self._jobs.items():
            assignment = job.lease()
            if assignment is not None and assignment.job_id == job_id:
                beats.append(heartbeat_message(self.session.epoch, assignment.job_id, assignment.assignment_token))
        return beats

    async def on_execute(self, call: ExecuteRequest, message: ServerMessageUnion) -> None:
        arguments = call.arguments
        if not self.connection.connected:
            raise WorkerProtocolError("assignment requires completed registration")
        if ((arguments.journaled and self._workspace is None)
                or call.message_id != execution_call_id(arguments.job_id, arguments.assignment_token)):
            raise WorkerProtocolError("assignment has no authorized execution identity")
        existing = self._jobs.get(arguments.job_id)
        # Redelivery must not produce a competing busy receipt while the original claim is active.
        if (existing is not None and existing.execution is not None
                and existing.execution.has_active_task and arguments.is_redelivery_of(existing.execution.state.assignment)):
            return
        if not arguments.journaled and (arguments.job_id in self._jobs or any(
                j.execution is not None and not j.execution.state.journaled for j in self._jobs.values())):
            with execution_span(
                "result.send", trace_id=arguments.trace_id, job_id=arguments.job_id,
                attempt_id=arguments.log_attempt_id, parent=remote_parent(call.traceparent),
            ):
                await self.send_terminal(Failed(
                    job_id=arguments.job_id, assignment_token=arguments.assignment_token,
                    error=AskFailure(code="busy"),
                ), None)
            return
        execution, record = self.runtime.receive(arguments)
        if record.state != "received":
            if not record.acknowledged:
                job = self._jobs[arguments.job_id]
                job.execution = execution
                job.authorized = True
                await self.flush_execution()
            return
        job = self._jobs[arguments.job_id]
        job.execution = execution
        if arguments.journaled:
            assert self._workspace is not None
            self._workspace.ensure_skills_known()
        started = Started(
            **call_header(),
            method="server.execution_started",
            arguments=ExecutionIdentity(
                job_id=arguments.job_id, assignment_token=arguments.assignment_token
            ),
        )
        job.started = started.method, started.message_id
        try:
            if not await self._send_payload(started):
                raise WorkerProtocolError("Started was not written")
        except BaseException:
            job.started = None
            raise
        job.authorized = True
        execution.context.traceparent = call.traceparent
        job.execution.start()
        self._observe_execution()

    async def on_reject(self, call: RecoveryRejected, message: ServerMessageUnion) -> None:
        assert self.register is not None
        if call.arguments.register_message_id != self.register.message_id:
            raise WorkerProtocolError("recovery rejection belongs to another registration")
        job = self._jobs.get(call.arguments.job_id)
        if job is None or job.reported_token is None:
            raise WorkerProtocolError("rejection has no matching registration report")
        execution, record = self.runtime.execution_for(call.arguments.job_id, job.reported_token)
        await execution.reject_recovery(call.arguments.job_id, record)
        job.authorized = False
        expected, job.result_ack = job.result_ack, None
        if expected is not None:
            self.routes.forget_reply(expected.message_id)

    async def on_accept_result(self, reply: AcceptResultResponse, message: ServerMessageUnion) -> None:
        job = self._jobs.get(reply.result.job_id)
        expected = job.result_ack if job else None
        if (
            expected is None
            or reply.reply_to != expected.message_id
            or (reply.result.job_id, reply.result.assignment_token)
            != (expected.arguments.job_id, expected.arguments.assignment_token)
        ):
            raise WorkerProtocolError("serve did not acknowledge the requested result")
        assert message.connection_epoch is not None
        self._bind_epoch(message.connection_epoch)
        execution, record = self.runtime.execution_for(reply.result.job_id, reply.result.assignment_token)
        if job is not None and job.stop is None:
            execution.on_result_accepted(reply.result, record)
        self._clear_accepted(reply)

    async def on_stop(self, call: StopExecution, message: ServerMessageUnion) -> None:
        fence = call.arguments
        if call.message_id != stop_call_id(fence):
            raise WorkerProtocolError("stop invocation identity does not match its fence")
        assert message.connection_epoch is not None
        self._bind_epoch(message.connection_epoch)
        active = self._jobs.get(fence.job_id)
        if fence.flow_id is None:
            if not self.connection.connected:
                raise WorkerProtocolError("job cancellation requires completed registration")
            execution = active.execution if active else None
            if execution is not None and execution.state.journaled:
                raise WorkerProtocolError("workspace stop requires a Flow")
        else:
            if self._workspace is None:
                raise WorkerProtocolError("workspace stop requires a workspace worker")
            execution = self.runtime.lookup_execution(fence.job_id, fence.assignment_token)
        if execution is None:
            receipt = self.runtime.missing_stop(fence)
            await self._send_payload(StopResult(
                **result_header(call.message_id, stop_receipt_id(receipt)), method="worker.stop", result=receipt,
            ))
            return
        job = self._jobs[call.arguments.job_id]
        job.execution = execution
        previous = job.stop
        if previous is not None:
            if previous[0].arguments != call.arguments:
                raise WorkerProtocolError("stop conflicts with existing operation")
            return

        async def wait_for_stop() -> ExecutionStopped:
            # Only the connection owns the retry delay. Closing it leaves no polling task behind.
            delay = 1
            while True:
                try:
                    receipt = await execution.stop(fence)
                except WorkerProtocolError:
                    if execution.stop_reason == "cleanup_failed" and fence.flow_id is not None:
                        await self.session.send(self._stop_heartbeat(job, fence))
                    raise
                if receipt is not None:
                    return receipt
                job.retry_delay = delay
                if delay == 1 and fence.flow_id is not None:
                    await self.session.send(self._stop_heartbeat(job, fence))
                await asyncio.sleep(delay)
                job.retry_delay = None
                delay = min(delay * 2, 30)

        task = asyncio.create_task(wait_for_stop())
        job.stop = call, task

        def completed(task: asyncio.Task[ExecutionStopped]) -> None:
            if not task.cancelled():
                task.exception()
            self.runtime.notify()

        task.add_done_callback(completed)
        self._observe_execution()

    async def on_accept_stop(self, reply: StopAccepted, message: ServerMessageUnion) -> None:
        job = self._jobs.get(reply.result.job_id)
        expected = job.stop_ack if job else None
        if (
            expected is None
            or reply.reply_to != expected.message_id
            or reply.result.model_dump() != expected.arguments.model_dump(exclude={"receipt_id"})
        ):
            raise WorkerProtocolError("stop was not acknowledged")
        if reply.result.flow_id is None:
            if job is None or job.execution is None or job.execution.state.journaled:
                raise WorkerProtocolError("missing local stop")
            execution = job.execution
            record = execution.state.load()
            assert record is not None
        else:
            execution, record = self.runtime.execution_for(reply.result.job_id, reply.result.assignment_token)
        execution.on_stop_accepted(reply.result, record)
        self._clear_accepted(reply)

    def _clear_accepted(self, reply: AcceptResultResponse | StopAccepted) -> None:
        job_id = reply.result.job_id
        job = self._jobs[job_id]
        if job.result_ack:
            self.routes.forget_reply(job.result_ack.message_id)
        if isinstance(reply, AcceptResultResponse) and job.stop:
            # flush_execution may already hold this job while sending another stop receipt.
            job.result_ack = None
            job.started = job.terminal = None
            job.authorized = False
            job.reported_token = None
            job.reported_terminal = False
        else:
            if job.stop_ack:
                self.routes.forget_reply(job.stop_ack.message_id)
            del self._jobs[job_id]
        self._remember_acceptance(reply)

    def _remember_acceptance(self, reply: AcceptResultResponse | StopAccepted) -> None:
        """Bound completed correlations independently of durable journals and workspace reuse."""
        self._accepted[reply.reply_to] = reply
        if len(self._accepted) > MAX_PAYLOAD_ITEMS * 2:
            self._accepted.pop(next(iter(self._accepted)))

    async def aclose(self) -> None:
        tasks: list[asyncio.Task[object]] = [job.stop[1] for job in self._jobs.values() if job.stop]
        if self._reporter is not None:
            tasks.append(self._reporter)
        for job in self._jobs.values():
            if job.execution is not None and (pending := job.execution.cancel_local()) is not None:
                tasks.append(pending)
        for task in tasks:
            if not task.cancelling():
                task.cancel()
        _, cancelled = await shield_join(asyncio.gather(*tasks, return_exceptions=True))
        if cancelled:
            raise asyncio.CancelledError

    async def send_terminal(self, terminal: TerminalPayload, agent_usage: AgentUsage | None) -> None:
        """Publish job results on this session. Only workspace journals require an acceptance call."""
        result_payload = terminal.result if isinstance(terminal, Succeeded) else None
        if isinstance(result_payload, (InitialTaskResult, HistoricalRevisionResult, ArchiveResult)):
            raise WorkerProtocolError("Historical execution receipts cannot be dispatched")
        if isinstance(result_payload, WorkspaceInitResult) and self._workspace is not None:
            # Publish any generation advance before a continuation can be dispatched.
            await self._workspace.report_inventory()
        result = ExecuteResult(
            **result_header(
                execution_call_id(terminal.job_id, terminal.assignment_token), terminal_id(terminal)
            ),
            method="worker.execute",
            traceparent=current_traceparent(),
            job_id=terminal.job_id,
            assignment_token=terminal.assignment_token,
            result=result_payload,
            agent_usage=agent_usage,
            error=None if isinstance(terminal, Succeeded) else terminal.error,
        )
        if not result.requires_ack:
            await self._send_payload(result)
            return
        job = self._jobs[terminal.job_id]
        previous = job.result_ack
        if previous is not None:
            self.routes.forget_reply(previous.message_id)
        expected = _accept_result(terminal)
        job.result_ack = expected
        self.routes.expect_reply(expected, AcceptResultResponse, self.on_accept_result)
        job.terminal = result.method, result.message_id
        try:
            await self._send_payload(result, expected)
        except BaseException:
            self.routes.forget_reply(expected.message_id)
            job.result_ack = None
            job.terminal = None
            raise

    async def on_error(self, error: ValidationErrorResult, message: ServerMessageUnion) -> None:
        if message.connection_epoch == self.session.epoch:
            if any(job.matches(error) for job in self._jobs.values()):
                # Finish ordinary failed calls in this same error batch before recovery.
                self._recovery_required = True
                return
            if await self.routes.reject_reply(error, "message payload failed validation"):
                return
        if not self._unmatched_error_logged:
            logger.warning("ignored unmatched validation error on worker connection")
            self._unmatched_error_logged = True

    def on_rejected(self, message: RejectedMessage) -> Ready:
        """Reject the whole message without recording ExecuteRequest or granting control effects."""
        if (
            not self.connection.connected
            or message.connection_epoch != self.session.epoch
            or message.control is not None
            or (self._workspace is None and any(
                not isinstance(item, ToolCall) or item.method not in {"worker.execute", "worker.stop"} for item in message.payload
            ))
        ):
            raise WorkerProtocolError("invalid payload has no established connection authority")

        async def respond() -> None:
            await self.session.send(await self.routes.validation_reply(
                message, WorkerMessage, reason="invalid tool response; remote effect outcome unknown",
            ))

        return respond
