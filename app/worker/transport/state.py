"""Worker connection and execution-state protocol, borrowing process-lifetime execution."""

from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.session import Session
from app.contracts.protocol.ask import StandaloneArguments, StandaloneResult
from app.contracts.protocol.common import (
    MAX_PAYLOAD_ITEMS,
    ClaimIdentity,
    ExecutionIdentity,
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
    InitialTaskResult,
    RecoveryRejected,
    SessionIdentity,
    SessionStarted,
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
from app.contracts.validation import RejectedMessage
from app.domain.inference_models import (
    InferenceCapability,
    InferenceError,
    InferenceFailure,
    InferenceOutput,
)
from app.domain.models import WorkspaceInventory
from app.worker.async_utils import shield_join
from app.worker.errors import WorkerProtocolError
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.transport.framing import (
    WorkerConnectionState,
    heartbeat_message,
    worker_payload,
)
from app.worker.transport.workspace import WorkerWorkspaceCallbacks

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime

RESOURCE_REPORT_INTERVAL = 15.0


def _accept_result(terminal: TerminalPayload) -> AcceptResultRequest:
    identity = terminal_id(terminal)
    return AcceptResultRequest(
        **call_header(accept_result_id(identity)),
        method="server.accept_result",
        arguments=AcceptResultArguments(
            job_id=terminal.job_id,
            assignment_token=terminal.assignment_token,
            result_id=identity,
        ),
    )


@dataclass
class _ModelRun:
    """A connection-owned execution without a workspace journal."""

    request: StandaloneArguments
    runtime: WorkerRuntime
    task: asyncio.Task[InferenceOutput] | None = None
    cancelling: bool = False
    published: bool = False

    def start(self) -> None:
        assert self.task is None
        args = self.request
        self.task = asyncio.create_task(self.runtime.asks.ask(
            args.task.input, coding_agent=args.coding_agent, model=args.model, effort=args.effort,
        ))
        self.task.add_done_callback(lambda _: self.runtime.notify())

    def lease(self) -> StandaloneArguments | None:
        return self.request if self.task is not None and not self.task.done() else None

    def cancel(self, fence: ClaimIdentity) -> None:
        if self.request.assignment_token != fence.assignment_token or self.cancelling or self.published:
            return
        self.cancelling = True
        if self.task is not None and not self.task.cancelling():
            self.task.cancel()

    def result_for_registration(self) -> ExecuteResult | None:
        if self.task is None or not self.task.done() or self.published:
            return None
        self.published = True
        request = self.request
        output = None
        failure = None
        try:
            output = self.task.result()
        except asyncio.CancelledError:
            failure = InferenceFailure(code="cancelled")
        except InferenceError as error:
            failure = error.failure
        except Exception as error:  # noqa: BLE001 — never send provider diagnostics.
            logger.warning("Ask failed: {}", type(error).__name__)
            failure = InferenceFailure(code="backend_error")
        if self.cancelling:
            failure = InferenceFailure(code="cancelled")
        return ExecuteResult(
            **result_header(request.task.input.request_id), method="worker.execute",
            job_id=request.job_id, assignment_token=request.assignment_token,
            result=StandaloneResult(output=output) if output is not None and failure is None else None,
            error=failure,
        )

@dataclass
class _Job:
    """Connection-local correlations. A stop can overlap an outstanding result."""

    execution: WorkerExecution | _ModelRun | None = None
    reported_token: str | None = None
    authorized: bool = False
    session_reported: bool = False
    started: tuple[str, str] | None = None
    terminal: tuple[str, str] | None = None
    stopped: tuple[str, str] | None = None
    result_ack: AcceptResultRequest | None = None
    stop_ack: AcceptStop | None = None
    stop: tuple[StopExecution, asyncio.Task[ExecutionStopped]] | None = None

    def lease(self) -> ClaimIdentity | None:
        if not self.authorized or self.stop is not None:
            return None
        return self.execution.lease() if self.execution is not None else None

    def take_terminal(self) -> TerminalPayload | ExecuteResult | None:
        """Reserve one publication until journal acknowledgement or provider disposal."""
        if self.result_ack or self.stop is not None or self.execution is None or self.execution.lease() is not None:
            return None
        return self.execution.result_for_registration()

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
            before_item=self.before_item,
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

    async def before_item(self, item: ToolCall | ToolResult, message: ServerMessageUnion) -> None:
        if self._recovery_required and not isinstance(item, ValidationErrorResult):
            raise WorkerProtocolError("critical protocol payload rejected; recovery required")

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
            if job.stop or job.authorized or job.reported_token is None or not isinstance(job.execution, WorkerExecution):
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
            execution = job.execution if isinstance(job.execution, WorkerExecution) else None
            assignment = job.lease()
            if execution is not None:
                current = execution.state.assignment
                if current is not None and current.job_id != job_id:
                    continue
                sid = execution.context.observed_session_id
                if assignment and assignment.job_id == job_id and sid and not job.session_reported:
                    job.session_reported = True
                    await self._send_payload(SessionStarted(
                        **call_header(), method="server.session_started",
                        arguments=SessionIdentity(
                            job_id=assignment.job_id, assignment_token=assignment.assignment_token, session_id=sid,
                        ),
                    ))
            terminal = job.take_terminal()
            if terminal is not None and terminal.job_id == job_id:
                await self.send_terminal(terminal, execution.context.agent_usage if execution else None)
                if execution is None and self._jobs.get(job_id) is job:
                    del self._jobs[job_id]

    def _active_execution_ids(self) -> list[str]:
        observed: list[str] = []
        for job_id, job in self._jobs.items():
            if not job.authorized or not isinstance(job.execution, WorkerExecution):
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

    def _heartbeat_assignments(self) -> Iterator[tuple[int, str]]:
        # Stops maintain connection liveness without extending the assignment lease.
        for stopping in self._jobs.values():
            if stopping.stop is not None:
                call, task = stopping.stop
                if not task.done():
                    yield call.arguments.job_id, call.arguments.assignment_token
        for job_id, job in self._jobs.items():
            assignment = job.lease()
            if assignment is not None and assignment.job_id == job_id:
                yield assignment.job_id, assignment.assignment_token

    def heartbeat(self) -> list[WorkerMessageUnion]:
        return [
            heartbeat_message(self.session.epoch, job_id, token)
            for job_id, token in self._heartbeat_assignments()
        ]

    async def on_execute(self, call: ExecuteRequest, message: ServerMessageUnion) -> None:
        arguments = call.arguments
        if not self.connection.connected:
            raise WorkerProtocolError("assignment requires completed registration")
        if isinstance(arguments, StandaloneArguments):
            if arguments.job_id in self._jobs or any(isinstance(j.execution, _ModelRun) for j in self._jobs.values()):
                await self.send_terminal(ExecuteResult(
                    **result_header(call.message_id), method="worker.execute",
                    job_id=arguments.job_id, assignment_token=arguments.assignment_token,
                    error=InferenceFailure(code="busy"),
                ), None)
                return
            job = self._jobs[arguments.job_id]
            job.execution = _ModelRun(arguments, self.runtime)
        else:
            if self._workspace is None or call.message_id != execution_call_id(
                arguments.job_id, arguments.assignment_token
            ):
                raise WorkerProtocolError("assignment has no authorized execution identity")
            execution, record = self.runtime.receive(arguments)
            if record.state != "received":
                if not record.acknowledged:
                    job = self._jobs[arguments.job_id]
                    job.execution = execution
                    job.authorized = True
                    await self.flush_execution()
                return  # Duplicate delivery never starts a second agent or rewrites the journal.
            job = self._jobs[arguments.job_id]
            job.execution = execution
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
        if isinstance(fence, ClaimIdentity):
            if not self.connection.connected:
                raise WorkerProtocolError("job cancellation requires completed registration")
            active = self._jobs.get(fence.job_id)
            if active is not None and isinstance(active.execution, _ModelRun):
                active.execution.cancel(fence)
            return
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
            while (receipt := await execution.stop(fence)) is None:
                if delay == 1:
                    logger.bind(job_id=call.arguments.job_id).warning("Stop verification pending, will retry")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            return receipt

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
            job.authorized = job.session_reported = False
            job.reported_token = None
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
            if isinstance(job.execution, _ModelRun) and job.execution.task is not None:
                tasks.append(job.execution.task)
        for task in tasks:
            if not task.cancelling():
                task.cancel()
        _, cancelled = await shield_join(asyncio.gather(*tasks, return_exceptions=True))
        if cancelled:
            raise asyncio.CancelledError

    async def send_terminal(self, terminal: TerminalPayload | ExecuteResult, agent_usage: AgentUsage | None) -> None:
        """Publish job results on this session. Only workspace journals require an acceptance call."""
        if isinstance(terminal, ExecuteResult):
            await self._send_payload(terminal)
            return
        result_payload = terminal.result if isinstance(terminal, Succeeded) else None
        if isinstance(result_payload, (InitialTaskResult, ArchiveResult)):
            raise WorkerProtocolError("Historical execution receipts cannot be dispatched")
        if isinstance(result_payload, WorkspaceInitResult) and self._workspace is not None:
            # Publish any generation advance before a continuation can be dispatched.
            await self._workspace.report_inventory()
        job = self._jobs[terminal.job_id]
        previous = job.result_ack
        if previous is not None:
            self.routes.forget_reply(previous.message_id)
        expected = _accept_result(terminal)
        job.result_ack = expected
        self.routes.expect_reply(expected, AcceptResultResponse, self.on_accept_result)
        result = ExecuteResult(
            **result_header(
                execution_call_id(terminal.job_id, terminal.assignment_token), terminal_id(terminal)
            ),
            method="worker.execute",
            job_id=terminal.job_id,
            assignment_token=terminal.assignment_token,
            result=result_payload,
            agent_usage=agent_usage,
            error=None if isinstance(terminal, Succeeded) else terminal.error,
        )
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
