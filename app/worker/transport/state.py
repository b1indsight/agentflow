"""Worker connection and execution-state protocol, borrowing process-lifetime execution."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from time import monotonic
from typing import TYPE_CHECKING

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.reactions import Ready
from app.communication.session import Session
from app.contracts.protocol.common import (
    MAX_PAYLOAD_ITEMS,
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
    CancelJob,
    Heartbeat,
    Inventory,
    InventoryPage,
    ProtocolError,
    Register,
    Registered,
    ReleasedWorkspaces,
    ServerMessageUnion,
    WorkerMessage,
    WorkerMessageUnion,
    WorkerPayload,
)
from app.contracts.protocol.tools import FlowToolResponse
from app.contracts.protocol.workspace import ProvisionResult, RepositoryDemand, SyncSkills
from app.contracts.validation import RejectedMessage
from app.domain.inference_models import InferenceCapability
from app.domain.models import WorkspaceBinding, WorkspaceInventory
from app.domain.scheduling.resources import MAX_OBSERVED_EXECUTIONS
from app.worker.errors import VcsVerificationError, WorkerProtocolError
from app.worker.resources import sample
from app.worker.transport.inference import WorkerInferenceCallbacks
from app.worker.workspace.workspaces import RepositoryProvisionError

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime


RESOURCE_REPORT_INTERVAL = 15.0
CLEANUP_INTERVAL = 300.0


def control_ack(ack_id: str) -> WorkerMessageUnion:
    return WorkerMessage(
        **(message_header(None) | {"ack": True, "ack_id": ack_id}),
        control=None,
        payload=[],
    )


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


class WorkerStateCallbacks:
    """One connection's handshake and pending correlations; never owns the executor task."""

    def __init__(
        self,
        *,
        worker_id: str,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        runtime: WorkerRuntime,
        on_ready: Callable[[bool], None],
        inference: InferenceCapability | None,
        inference_callbacks: WorkerInferenceCallbacks,
    ) -> None:
        self.worker_id, self.session, self.runtime = worker_id, session, runtime
        self.on_ready = on_ready
        self.inference = inference
        self.inference_callbacks = inference_callbacks
        self._released: list[WorkspaceBinding] = []
        self._cleaned: list[WorkspaceBinding] = []
        self._last_cleanup = 0.0
        self._cleanup: asyncio.Task[None] | None = None
        self._reporter: asyncio.Task[None] | None = None
        self.register: Register | None = None
        self.ready = False
        self.expected_result: dict[int, AcceptResultRequest] = {}
        self.expected_stop: dict[int, AcceptStop] = {}
        self._accepted: dict[str, AcceptResultResponse | StopAccepted] = {}
        self._reported_sessions: set[int] = set()
        self._started: dict[int, Started] = {}
        self._terminal: dict[int, ExecuteResult] = {}
        self._stopped: dict[int, StopResult] = {}
        self._stops: dict[int, tuple[StopExecution, asyncio.Task[ExecutionStopped]]] = {}
        self._pages: deque[InventoryPage] = deque()
        self._reported_tokens: dict[int, str] = {}
        self._authorized: set[int] = set()
        self._observing = False
        self._heartbeat_started = False
        self._inventory_dirty = False
        self._unmatched_error_logged = False
        self._recovery_required = False
        self._skills_known = False
        self._skill_clones: set[asyncio.Task[None]] = set()

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        self.routes = routes
        if self.runtime.settings.execute:
            routes.register("worker.execute", ExecuteRequest, self.on_execute)
            routes.register("worker.stop", StopExecution, self.on_stop)
            routes.register("worker.reject_recovery", RecoveryRejected, self.on_reject)
            routes.register("worker.provision", RepositoryDemand, self.on_provision)
            routes.register("worker.sync_skills", SyncSkills, self.on_sync_skills)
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
        if not self.runtime.settings.execute:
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
        inventory: tuple[WorkspaceInventory, ...]
        if not self.runtime.settings.execute:
            # The protocol requires one stable default workspace even without a repository root.
            inventory = (WorkspaceInventory(workspace="0" * 32, repository=None, generation=1, flow_id=None),)
            repo_limit = 1
        else:
            inventory = self.runtime.workspaces.inventory()
            repo_limit = self.runtime.workspaces.limit
        coding_agent = self.runtime.registered_coding_agent
        allowed_agents = self.runtime.registered_allowed_agents
        recoveries = []
        for execution in self.runtime.executions.values():
            recovery = execution.recovery()
            record = execution.state.load()
            if recovery is not None and record is not None and not record.acknowledged:
                recoveries.append(recovery)
                self._reported_tokens[recovery.job_id] = recovery.assignment_token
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
            resources=(
                await asyncio.to_thread(sample, self.runtime.settings.worker_root)
                if self.runtime.settings.execute else None
            ),
            worker_id=self.worker_id,
            workspace=default.workspace,
            repo_workspace_limit=repo_limit,
            execution_limit=self.runtime.settings.worker_execution_limit,
            execute=self.runtime.settings.execute,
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
        if not self.runtime.settings.execute and not self.ready and (
            not isinstance(message, Registered) or not message.ready or message.recoveries
        ):
            raise WorkerProtocolError("expected ready registration without coding recovery")
        if isinstance(message, ReleasedWorkspaces):
            if not self.ready or not self.runtime.settings.execute:
                raise WorkerProtocolError("workspace release outside registered session")
            self._released.extend(message.bindings)
            if message.complete:
                due = self._released != self._cleaned or monotonic() - self._last_cleanup >= CLEANUP_INTERVAL
                if due and (self._cleanup is None or self._cleanup.done()):
                    self._cleanup = asyncio.create_task(self._reclaim(self._released))
                self._released = []
        if isinstance(message, CancelJob):
            if not self.ready:
                raise WorkerProtocolError("job cancellation requires completed registration")
            self.inference_callbacks.cancel_job(message)
        if isinstance(message, Registered):
            if self.ready:
                raise WorkerProtocolError("unexpected registration decision")
            self._bind_epoch(epoch)
            for recovery in message.recoveries:
                execution = self.runtime.execution_for(recovery.job_id, recovery.assignment_token)
                execution.state.validate_recovery(recovery.job_id, recovery.assignment_token)
                if recovery.action == "resume":
                    execution.resume(recovery)
                self._authorized.add(recovery.job_id)
            if not self._heartbeat_started:
                self.session.periodic(message.heartbeat_interval, self.heartbeat)
                self._heartbeat_started = True
                if self.runtime.settings.execute:
                    self._observe_execution()
            if message.ready:
                if self._pages:
                    raise WorkerProtocolError("registration completed before all inventory pages")
                self._authorize_reported_executions()
                if self._authorized:
                    # Yield between heartbeats so the peer can drain its bounded ACK queue.
                    for beat in self.heartbeat():
                        await self.session.send(beat)
                await self.flush_execution()
                # Executor requests must follow every reconnect heartbeat on this connection.
                self.ready = True
                self.on_ready(True)
                if self.runtime.settings.execute and self._reporter is None:
                    self._reporter = asyncio.create_task(self._report_resources())
                if self._inventory_dirty:
                    await self.report_inventory()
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
        for execution in self.runtime.executions.values():
            record = execution.state.load()
            if (record is None or record.acknowledged or record.job_id in self._stops
                    or self._reported_tokens.get(record.job_id) != record.assignment_token):
                continue
            if execution.lease() is not None:
                execution.state.resume(executor_active=True)
            self._authorized.add(record.job_id)

    def on_closed(self) -> None:
        self.ready = False
        self.on_ready(False)

    def _observe_execution(self) -> None:
        if not self._observing:
            self.session.watch("executions", self.runtime.wait_changed, self.on_changed)
            self._observing = True

    async def on_changed(self, _: None) -> None:
        await self.session.unwatch("executions")
        self._observing = False
        await self.flush_execution()
        self._observe_execution()

    async def _send_payload(self, *items: WorkerPayload) -> bool:
        return await self.session.send(
            WorkerMessage(**message_header(self.session.epoch), control=None, payload=list(items))
        )

    async def flush_execution(self) -> None:
        """Publish available sessions and completed work without waiting for a slow stop."""
        for job_id, (call, task) in list(self._stops.items()):
            if task.done() and job_id not in self.expected_stop:
                receipt = task.result()
                identity = stop_receipt_id(receipt)
                expected = AcceptStop(
                    **call_header(accept_stop_id(identity)), method="server.accept_stop",
                    arguments=AcceptStopArguments(**call.arguments.model_dump(), receipt_id=identity),
                )
                self.expected_stop[job_id] = expected
                self.routes.expect_reply(expected, StopAccepted, self.on_accept_stop)
                stopped = StopResult(
                    **result_header(call.message_id, identity), method="worker.stop", result=receipt,
                )
                self._stopped[job_id] = stopped
                await self._send_payload(stopped, expected)
        for execution in list(self.runtime.executions.values()):
            assignment = execution.lease()
            sid = execution.state.observed_session_id
            if (assignment and sid and assignment.job_id in self._authorized
                    and assignment.job_id not in self._reported_sessions and assignment.job_id not in self._stops):
                # This set belongs to one connection. Only a resumed live lease can re-announce.
                self._reported_sessions.add(assignment.job_id)
                await self._send_payload(SessionStarted(
                    **call_header(), method="server.session_started",
                    arguments=SessionIdentity(job_id=assignment.job_id,
                                              assignment_token=assignment.assignment_token, session_id=sid),
                ))
            terminal = execution.result_for_registration()
            if (terminal is not None and terminal.job_id in self._authorized
                    and terminal.job_id not in self.expected_result
                    and terminal.job_id not in self._stops):
                await self.send_terminal(terminal, execution.state.agent_usage)

    def heartbeat(self) -> list[WorkerMessageUnion]:
        messages: list[WorkerMessageUnion] = []
        # The controller tracks connection liveness during stops without renewing the job lease.
        for call, task in self._stops.values():
            if not task.done():
                messages.append(Heartbeat(
                    **message_header(self.session.epoch), control="heartbeat", payload=[],
                    job_id=call.arguments.job_id, assignment_token=call.arguments.assignment_token,
                ))
        for execution in self.runtime.executions.values():
            assignment = execution.lease()
            if assignment is not None and assignment.job_id in self._authorized and assignment.job_id not in self._stops:
                messages.append(Heartbeat(
                    **message_header(self.session.epoch), control="heartbeat", payload=[],
                    job_id=assignment.job_id, assignment_token=assignment.assignment_token,
                ))
        inference = self.inference_callbacks.heartbeat()
        if inference is not None:
            messages.append(inference)
        return messages

    async def on_execute(self, call: ExecuteRequest, message: ServerMessageUnion) -> None:
        arguments = call.arguments
        if not self.ready or call.message_id != execution_call_id(
            arguments.job_id, arguments.assignment_token
        ):
            raise WorkerProtocolError("assignment has no authorized execution identity")
        execution = self.runtime.receive(arguments)
        record = execution.state.load()
        assert record is not None
        if record.state != "received":
            if not record.acknowledged:
                self._authorized.add(arguments.job_id)
                await self.flush_execution()
            return  # Duplicate delivery never starts a second agent or rewrites the journal.
        if not self._skills_known:
            # The controller sends a configured source before dispatch. Only a fresh assignment
            # without that message implies no source; registration alone also resumes existing jobs.
            self.runtime.skills.reset()
            self._skills_known = True
        started = Started(
            **call_header(),
            method="server.execution_started",
            arguments=ExecutionIdentity(
                job_id=arguments.job_id, assignment_token=arguments.assignment_token
            ),
        )
        self._started[arguments.job_id] = started
        try:
            if not await self._send_payload(started):
                raise WorkerProtocolError("Started was not written")
        except BaseException:
            self._started.pop(arguments.job_id, None)
            raise
        self._authorized.add(arguments.job_id)
        execution.start()
        self._observe_execution()

    async def on_reject(self, call: RecoveryRejected, message: ServerMessageUnion) -> None:
        assert self.register is not None
        if call.arguments.register_message_id != self.register.message_id:
            raise WorkerProtocolError("recovery rejection belongs to another registration")
        token = self._reported_tokens.get(call.arguments.job_id)
        if token is None:
            raise WorkerProtocolError("rejection has no matching registration report")
        execution = self.runtime.execution_for(call.arguments.job_id, token)
        await execution.reject_recovery(call.arguments.job_id)
        self._authorized.discard(call.arguments.job_id)
        expected = self.expected_result.pop(call.arguments.job_id, None)
        if expected is not None:
            self.routes.forget_reply(expected.message_id)

    async def on_accept_result(self, reply: AcceptResultResponse, message: ServerMessageUnion) -> None:
        expected = self.expected_result.get(reply.result.job_id)
        if (
            expected is None
            or reply.reply_to != expected.message_id
            or (reply.result.job_id, reply.result.assignment_token)
            != (expected.arguments.job_id, expected.arguments.assignment_token)
        ):
            raise WorkerProtocolError("serve did not acknowledge the requested result")
        assert message.connection_epoch is not None
        self._bind_epoch(message.connection_epoch)
        execution = self.runtime.execution_for(reply.result.job_id, reply.result.assignment_token)
        record = execution.state.load()
        assert record is not None
        if reply.result.job_id not in self._stops:
            execution.on_result_accepted(reply.result)
        self._clear_accepted(record.job_id, reply)

    async def on_stop(self, call: StopExecution, message: ServerMessageUnion) -> None:
        if call.message_id != stop_call_id(call.arguments):
            raise WorkerProtocolError("stop invocation identity does not match its fence")
        assert message.connection_epoch is not None
        self._bind_epoch(message.connection_epoch)
        execution = self.runtime.lookup_execution(call.arguments.job_id, call.arguments.assignment_token)
        if execution is None:
            receipt = self.runtime.missing_stop(call.arguments)
            await self._send_payload(StopResult(
                **result_header(call.message_id, stop_receipt_id(receipt)), method="worker.stop", result=receipt,
            ))
            return
        previous = self._stops.get(call.arguments.job_id)
        if previous is not None:
            if previous[0].arguments != call.arguments:
                raise WorkerProtocolError("stop conflicts with existing operation")
            return

        async def wait_for_stop() -> ExecutionStopped:
            # Only the connection owns the retry delay. Closing it leaves no polling task behind.
            delay = 1
            while (receipt := await execution.stop(call.arguments)) is None:
                if delay == 1:
                    logger.bind(job_id=call.arguments.job_id).warning("Stop verification pending, will retry")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            return receipt

        task = asyncio.create_task(wait_for_stop())
        self._stops[call.arguments.job_id] = call, task

        def completed(task: asyncio.Task[ExecutionStopped]) -> None:
            if not task.cancelled():
                task.exception()
            self.runtime.notify()

        task.add_done_callback(completed)
        self._observe_execution()

    async def on_accept_stop(self, reply: StopAccepted, message: ServerMessageUnion) -> None:
        expected = self.expected_stop.get(reply.result.job_id)
        if (
            expected is None
            or reply.reply_to != expected.message_id
            or reply.result.model_dump() != expected.arguments.model_dump(exclude={"receipt_id"})
        ):
            raise WorkerProtocolError("stop was not acknowledged")
        execution = self.runtime.execution_for(reply.result.job_id, reply.result.assignment_token)
        record = execution.state.load()
        assert record is not None
        execution.on_stop_accepted(reply.result)
        self._clear_accepted(record.job_id, reply, include_stop=True)

    def _clear_accepted(
        self, job_id: int, reply: AcceptResultResponse | StopAccepted, *, include_stop: bool = False,
    ) -> None:
        if (result := self.expected_result.pop(job_id, None)) is not None:
            self.routes.forget_reply(result.message_id)
        if include_stop:
            if (stop := self.expected_stop.pop(job_id, None)) is not None:
                self.routes.forget_reply(stop.message_id)
            self._stopped.pop(job_id, None)
            self._stops.pop(job_id, None)
        self._started.pop(job_id, None)
        self._terminal.pop(job_id, None)
        self._reported_sessions.discard(job_id)
        self._authorized.discard(job_id)
        self._reported_tokens.pop(job_id, None)
        self._remember_acceptance(reply)

    def _remember_acceptance(self, reply: AcceptResultResponse | StopAccepted) -> None:
        """Bound completed correlations independently of durable journals and workspace reuse."""
        self._accepted[reply.reply_to] = reply
        if len(self._accepted) > MAX_PAYLOAD_ITEMS * 2:
            self._accepted.pop(next(iter(self._accepted)))

    async def on_sync_skills(self, call: SyncSkills, message: ServerMessageUnion) -> None:
        if not self.ready:
            raise WorkerProtocolError("skill synchronization requires completed registration")
        clone = self.runtime.skills.sync(call.source)
        self._skills_known = True
        self._skill_clones.add(clone)
        clone.add_done_callback(self._clone_finished)

    def _clone_finished(self, clone: asyncio.Task[None]) -> None:
        self._skill_clones.discard(clone)
        if not clone.cancelled() and clone.exception() is not None:
            logger.warning("skill repository sync failed; no new snapshot published")

    async def on_provision(self, call: RepositoryDemand, message: ServerMessageUnion) -> None:
        if not self.ready:
            raise WorkerProtocolError("inventory demand requires completed registration")
        error = None
        try:
            await self.runtime.workspaces.provision(call.repository, target_count=call.target_count)
        except RepositoryProvisionError as failure:
            error = failure.code
        # Publish partial progress before completing the request. The result grants no
        # capacity, and must not trigger another demand before inventory is applied.
        await self.report_inventory(ProvisionResult(
            **result_header(call.message_id), method=call.method,
            repository=call.repository, error=error,
        ))

    async def report_inventory(self, result: ProvisionResult | None = None) -> None:
        if not self.ready:
            self._inventory_dirty = True
            return
        self._inventory_dirty = False
        inventory = self.runtime.workspaces.inventory()
        messages: list[WorkerMessageUnion] = [
            Inventory(
                **message_header(self.session.epoch), control="inventory", payload=[],
                inventory=list(inventory[start:start + MAX_PAYLOAD_ITEMS]), recoveries=[], inventory_complete=True,
            )
            for start in range(0, len(inventory), MAX_PAYLOAD_ITEMS)
        ]
        if result is not None:
            messages.append(WorkerMessage(**message_header(self.session.epoch), control=None, payload=[result]))
        if messages:
            await self.session.send(*messages)

    async def _reclaim(self, bindings: list[WorkspaceBinding]) -> None:
        try:
            excess = await self.runtime.workspaces.reclaim(
                bindings, self.runtime.settings.worker_workspace_budget_bytes, self.runtime.workspace_idle,
            )
            if all(self.runtime.workspace_idle(binding.workspace) for binding in bindings):
                self._cleaned = bindings
                self._last_cleanup = monotonic()
            if excess:
                logger.warning("Workspace budget exceeded by {} bytes after artifact cleanup", excess)
        except (OSError, VcsVerificationError):
            logger.warning("Workspace cleanup skipped after storage verification failure")

    async def _report_resources(self) -> None:
        while self.ready:
            await asyncio.sleep(RESOURCE_REPORT_INTERVAL)
            # Capture before sampling so a concurrent dispatch cannot release its own budget.
            observed = [
                execution_call_id(lease.job_id, lease.assignment_token)
                for execution in self.runtime.executions.values()
                if (lease := execution.lease()) is not None and lease.job_id in self._authorized
            ]
            resources = await asyncio.to_thread(sample, self.runtime.settings.worker_root)
            if not self.ready:
                continue
            await self.session.send(Inventory(
                **message_header(self.session.epoch), control="inventory", payload=[],
                inventory=[], recoveries=[], inventory_complete=True,
                resources=resources.model_copy(update={"observed_executions": observed[:MAX_OBSERVED_EXECUTIONS]})
                if resources else None,
            ))

    async def aclose(self) -> None:
        if self._cleanup:
            self._cleanup.cancel()
            await asyncio.gather(self._cleanup, return_exceptions=True)
        if self._reporter:
            self._reporter.cancel()
            await asyncio.gather(self._reporter, return_exceptions=True)
        observers = [task for _, task in self._stops.values()]
        for task in observers:
            task.cancel()
        await asyncio.gather(*observers, return_exceptions=True)
        await asyncio.gather(*self._skill_clones, return_exceptions=True)

    async def send_terminal(self, terminal: TerminalPayload, agent_usage: AgentUsage | None) -> None:
        result_payload = terminal.result if isinstance(terminal, Succeeded) else None
        if isinstance(result_payload, (InitialTaskResult, ArchiveResult)):
            raise WorkerProtocolError("Historical execution receipts cannot be dispatched")
        if isinstance(result_payload, WorkspaceInitResult):
            # Publish any generation advance before a continuation can be dispatched.
            await self.report_inventory()
        previous = self.expected_result.get(terminal.job_id)
        if previous is not None:
            self.routes.forget_reply(previous.message_id)
        expected = _accept_result(terminal)
        self.expected_result[terminal.job_id] = expected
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
        self._terminal[terminal.job_id] = result
        try:
            await self._send_payload(result, expected)
        except BaseException:
            self.routes.forget_reply(expected.message_id)
            self.expected_result.pop(terminal.job_id, None)
            self._terminal.pop(terminal.job_id, None)
            raise

    async def on_error(self, error: ValidationErrorResult, message: ServerMessageUnion) -> None:
        if message.connection_epoch == self.session.epoch:
            sent_items: list[ToolCall | ToolResult] = [
                *self._started.values(),
                *self._terminal.values(),
                *self._stopped.values(),
                *self.expected_result.values(),
                *self.expected_stop.values(),
            ]
            for sent in sent_items:
                if (error.method, error.reply_to) == (
                    sent.method,
                    sent.message_id,
                ):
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
            not self.ready
            or message.connection_epoch != self.session.epoch
            or message.control is not None
            or (not self.runtime.settings.execute and any(
                not isinstance(item, ToolCall) or item.method != "worker.infer" for item in message.payload
            ))
        ):
            raise WorkerProtocolError("invalid payload has no established connection authority")

        async def respond() -> None:
            await self.session.send(await self.routes.validation_reply(
                message, WorkerMessage, reason="invalid tool response; remote effect outcome unknown",
            ))

        return respond
