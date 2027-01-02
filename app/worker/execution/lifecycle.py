"""Own a worker's execution and tool waiters independently of replaceable connections."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import uuid4

from loguru import logger

from app.contracts.protocol.common import StopArguments, StopReasonCode, result_header
from app.contracts.protocol.execution import (
    AssignmentArguments,
    CodingTask,
    ExecutionResult,
    ExecutionStopped,
    RecoveryDecision,
    RecoveryDescriptor,
    ResultAcceptance,
    TerminalPayload,
)
from app.contracts.protocol.tools import (
    FlowSearchQuery,
    FlowToolArguments,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
    LiveOutcome,
    LiveQuery,
)
from app.domain.ask import AskError, AskFailure
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import JobState
from app.telemetry.tracing import current_traceparent, execution_span, remote_parent
from app.worker.agents.process_identity import agent_exited, current_process, process_key
from app.worker.async_utils import shield_join
from app.worker.errors import WorkerProtocolError
from app.worker.execution.executor import ExecutionContext, WorkerExecutor
from app.worker.state.execution import ExecutionState, ExecutionStateError, PendingStopError
from app.worker.state.record import ExecutionRecord
from app.worker.workspace.vcs import VcsOutcome


def execution_fields(
    work: AssignmentArguments | ExecutionRecord, worker_id: str,
) -> dict[str, str | int | None]:
    """Keep the same log identity when only the durable execution record survives."""
    return {
        "trace_id": work.trace_id, "flow_id": work.flow_id, "job_id": work.job_id, "worker_id": worker_id,
        "attempt_id": work.log_attempt_id if isinstance(work, AssignmentArguments) else work.attempt_id,
    }


class FlowToolCallError(WorkerProtocolError):
    """A classified control-plane tool rejection surfaced to the local MCP caller."""

    def __init__(self, response: FlowToolResponse) -> None:
        assert response.error is not None and response.error_kind is not None
        self.kind: FlowToolErrorKind = response.error_kind
        self.retryable = response.retryable
        self.retry_after = response.retry_after
        detail = f"{self.kind.value}: {response.error}"
        if self.retryable:
            detail += "; retryable=true"
        if self.retry_after is not None:
            detail += f"; retry_after={self.retry_after}"
        super().__init__(detail)


@dataclass
class PendingToolCall:
    """A fixed request and its original caller, retained until response or execution cleanup."""

    request: FlowToolRequest
    future: asyncio.Future[DeliveryReceipt]


@dataclass
class _ActiveRun:
    """One launched executor task and its run-scoped cancellation fence."""

    task: asyncio.Task[ExecutionResult]
    cancel_requested: bool = False


class WorkerExecution:
    """Supervise one execution slot for the worker process.

    A single communication consumer may borrow this owner. Join the previous consumer before
    replacing it; cancelling its observers never cancels the execution or an authorized stop.
    """

    def __init__(
        self,
        *,
        worker_id: str,
        executor: WorkerExecutor,
        state: ExecutionState,
        on_change: Callable[[], None] | None = None,
        dispatch_live: Callable[
            [WorkerExecution, AssignmentArguments, LiveQuery], Awaitable[LiveOutcome]
        ] | None = None,
    ) -> None:
        self.worker_id = worker_id
        self.executor = executor
        self.state = state
        self._on_change = on_change
        self._dispatch_live = dispatch_live
        self._run: _ActiveRun | None = None
        self._tool_calls: deque[PendingToolCall] = deque()
        self.context = ExecutionContext(state)
        self.stop_reason: StopReasonCode = "stopping"
        self._stop: tuple[StopArguments, asyncio.Task[ExecutionStopped | None]] | None = None
        self._shutdown_task: asyncio.Task[None] | None = None

    @property
    def _fenced(self) -> bool:
        return (
            (self._run is not None and self._run.cancel_requested)
            or self._stop is not None
            or self._shutdown_task is not None
        )

    @property
    def _busy(self) -> bool:
        return (
            self.state.assignment is not None
            or self._run is not None
            or self._stop is not None
            or self._shutdown_task is not None
        )

    @property
    def has_active_task(self) -> bool:
        """Whether any run, stop, or shutdown task owned by this execution is still in flight."""
        return any(
            task is not None and not task.done()
            for task in (
                self._run.task if self._run is not None else None,
                self._stop[1] if self._stop is not None else None,
                self._shutdown_task,
            )
        )

    def _retire_execution(self) -> None:
        self._run = None
        self._discard_tool_calls()

    def receive(
        self, assignment: AssignmentArguments, record: ExecutionRecord | None = None,
    ) -> ExecutionRecord:
        """Persist received before the connection sends Started; do not start any work."""
        if self._busy:
            raise WorkerProtocolError("received a second assignment while busy")
        try:
            record = self.state.record_received(assignment, record)
        except PendingStopError as error:
            raise WorkerProtocolError("received a second assignment while busy") from error
        self.context = ExecutionContext(self.state)
        return record

    def start(self) -> None:
        """After Started was sent, persist started and launch without an intervening await."""
        assignment = self.state.assignment
        if (
            assignment is None
            or self._run is not None
            or self._stop is not None
            or self._shutdown_task is not None
        ):
            raise WorkerProtocolError("active assignment is missing or already executing")
        record = self.state.record_started()
        key = process_key(self.state.worker_root, record.execution_nonce) if self.state.journaled and record.execution_nonce else None
        token = current_process.set(key)
        try:
            self._launch(assignment)
        finally:
            current_process.reset(token)

    def _launch(self, assignment: AssignmentArguments) -> None:
        with logger.contextualize(**execution_fields(assignment, self.worker_id)):
            task = asyncio.create_task(self._execute(assignment))
            self._run = _ActiveRun(task)
            task.add_done_callback(self._execution_finished)

    async def _execute(self, assignment: AssignmentArguments) -> ExecutionResult:
        with execution_span(
            "execute", trace_id=assignment.trace_id, flow_id=assignment.flow_id, attempt_id=assignment.log_attempt_id,
            job_id=assignment.job_id, parent=remote_parent(self.context.traceparent),
        ):
            self.context.traceparent = current_traceparent()
            logger.bind(event="job_started", reason_code="ok").info("")
            try:
                return await self.executor.execute(
                    assignment.task, assignment.secret, context=self.context, tool_caller=self,
                )
            except Exception:
                # The completion callback runs outside this task's active span.
                if self.state.journaled and self._run is not None and not self._run.cancel_requested:
                    logger.bind(event="job_failed", reason_code="execution_failed").exception("")
                raise

    def _execution_finished(self, task: asyncio.Task[ExecutionResult]) -> None:
        # Retrieve every exception, including when the connection disappeared before completion.
        if not task.cancelled():
            task.exception()
        run = self._run
        if run is None or run.task is not task:
            return
        if run.cancel_requested:
            # Recovery rejection removes the assignment before joining. Its observer may have
            # disconnected, so retire the rejected task here, but retain stop/shutdown evidence.
            if (
                self.state.assignment is None
                and self._stop is None
                and self._shutdown_task is None
            ):
                self._retire_execution()
            return
        try:
            self._collect_finished()
        except Exception:  # noqa: BLE001
            logger.exception(
                "worker execution result could not be persisted; retaining it for recovery"
            )
        finally:
            if self._on_change is not None:
                self._on_change()

    def _collect_finished(self, record: ExecutionRecord | None = None) -> ExecutionRecord | None:
        run = self._run
        if run is None or not run.task.done() or run.cancel_requested:
            return record
        assignment = self.state.assignment
        if assignment is None or (run.task.cancelled() and self.state.journaled):
            raise WorkerProtocolError("cannot record an unfinished or missing executor")
        try:
            if run.task.cancelled() or (not self.state.journaled and run.task.cancelling()):
                raise AskError(AskFailure(code="cancelled"))
            outcome: ExecutionResult | Exception = run.task.result()
        except Exception as exc:  # noqa: BLE001
            if not self.state.journaled:
                outcome = exc if isinstance(exc, AskError) else AskError(AskFailure(code="backend_error"))
            else:
                outcome = exc
        record = self.state.complete(outcome, record)
        self._retire_execution()
        return record

    def recovery(self) -> RecoveryDescriptor | None:
        """Report durable evidence only after retrying any unpersisted completed result."""
        record = self._collect_finished() or self.state.load()
        if record is None or record.acknowledged:
            return None
        return record.recovery(executor_active=self.lease() is not None)

    def result_for_registration(self) -> TerminalPayload | None:
        """Expose only the payload to registration callers."""
        record = self.pending_result()
        return record.terminal if record is not None else None

    def pending_result(self) -> ExecutionRecord | None:
        """Read the terminal and its original ownership together, including after restart."""
        if self._fenced:
            return None
        record = self._collect_finished() or self.state.load()
        if record is None or record.acknowledged or record.stopped is not None:
            return None
        return record if record.terminal is not None else None

    def resume(self, message: RecoveryDecision, record: ExecutionRecord | None = None) -> None:
        """Rebind the original work without launching another execution."""
        if message.action != "resume":
            raise WorkerProtocolError("expected a resume recovery decision")
        record = self.state.validate_recovery(message.job_id, message.assignment_token, record)
        record = self._collect_finished(record)
        assert record is not None
        if self._fenced or record.stopped is not None or record.acknowledged:
            raise WorkerProtocolError("serve resumed an assignment without a live executor")
        self.state.resume(executor_active=self.lease() is not None, record=record)

    def resume_active(self, record: ExecutionRecord | None = None) -> None:
        """Rebind a still-running in-memory execution when registration completes directly."""
        if self._fenced or self.lease() is None:
            raise WorkerProtocolError("serve resumed an assignment without a live executor")
        self.state.resume(executor_active=True, record=record)

    async def reject_recovery(self, job_id: int, record: ExecutionRecord | None = None) -> None:
        """Cancel rejected work without letting observer cancellation interrupt its cleanup."""
        self.state.clear_rejected(job_id, record)
        execution = self._request_cancel()
        self._discard_tool_calls()
        if execution is not None:
            try:
                await asyncio.shield(execution)
            except asyncio.CancelledError:
                if not execution.cancelled():
                    raise
            finally:
                if execution.done():
                    self._execution_finished(execution)

    def lease(self) -> AssignmentArguments | None:
        """Return the assignment only while an uncancelled execution is still running."""
        if self._run is None or self._run.task.done() or self._fenced:
            return None
        return self.state.assignment

    @property
    def stopping(self) -> bool:
        """Distinguish fenced stop from normal completion while retiring borrowed calls."""
        return self._stop is not None

    def on_result_accepted(self, accepted: ResultAcceptance, record: ExecutionRecord | None = None) -> None:
        """Apply the server's result acceptance without retiring an active execution or stop."""
        record = self.state.validate_recovery(accepted.job_id, accepted.assignment_token, record)
        record = self._collect_finished(record)
        assert record is not None
        if (
            self._run is not None
            or self._stop is not None
            or (record.stopped is not None and not record.acknowledged)
        ):
            raise WorkerProtocolError("result acknowledgement does not match terminal journal")
        self.state.acknowledge(accepted.job_id, JobState(accepted.state), record)

    def verify_live_lease(self, assignment: AssignmentArguments) -> None:
        """Fail closed before dispatching side effects if root or durable journal evidence is gone."""
        if self.lease() is not assignment:
            raise WorkerProtocolError("execution assignment is no longer active")
        try:
            self.state.verify_active(assignment)
        except ExecutionStateError as error:
            raise WorkerProtocolError(str(error)) from error

    async def live_call(self, query: LiveQuery) -> LiveOutcome:
        """Never replay repository calls across assignments or connections."""
        assignment = self.lease()
        if assignment is None or not isinstance(assignment.task, CodingTask) or assignment.task.purpose != "code":
            raise WorkerProtocolError("Flow tool requires an active coding assignment")
        if isinstance(query, FlowSearchQuery) and assignment.task.pr_number is not None:
            raise WorkerProtocolError("Flow search requires an active initial assignment")
        handler = self._dispatch_live
        if handler is None:
            raise WorkerProtocolError("Flow tool unavailable")
        self.verify_live_lease(assignment)
        result = await handler(self, assignment, query)
        if self.lease() is not assignment:
            raise WorkerProtocolError("Flow tool assignment ended")
        return result

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, object],
        *,
        call_id: str | None = None,
        vcs_outcome: VcsOutcome,
    ) -> DeliveryReceipt:
        """Queue one execution-local call and await its original future across connections."""
        assignment = self.lease()
        if assignment is None or assignment.flow_id is None or assignment.task.attempt_id is None:
            raise WorkerProtocolError("Flow tool call has no active assignment")
        future: asyncio.Future[DeliveryReceipt] = asyncio.get_running_loop().create_future()
        request = FlowToolRequest(
            type="tool_call",
            message_id=uuid4().hex,
            reply_to=None,
            method=name,
            arguments=FlowToolArguments(
                job_id=assignment.job_id,
                flow_id=assignment.flow_id,
                attempt_id=assignment.task.attempt_id,
                assignment_token=assignment.assignment_token,
                call_id=call_id or uuid4().hex,
                arguments=arguments,
                vcs_backend=vcs_outcome.backend,
                branch=vcs_outcome.branch,
                commit_sha=vcs_outcome.commit_sha,
                remote_sha=vcs_outcome.remote_sha,
            ),
        )
        self._tool_calls.append(PendingToolCall(request, future))
        if self._on_change is not None:
            self._on_change()
        return await future

    def pending_tool_call(self) -> PendingToolCall | None:
        """Borrow ready work for the runtime's single aggregated observer."""
        while self._tool_calls and self._tool_calls[0].future.done():
            self._tool_calls.popleft()
        return self._tool_calls[0] if self._tool_calls else None

    def finish_tool_call(self, call: PendingToolCall, response: FlowToolResponse) -> None:
        """Consume a matching reply, including a late reply to an already discarded call."""
        if (response.method, response.reply_to, response.call_id) != (
            call.request.method,
            call.request.message_id,
            call.request.arguments.call_id,
        ):
            raise WorkerProtocolError("Flow tool response does not match its request")
        if self._tool_calls and self._tool_calls[0] is call:
            self._tool_calls.popleft()
        elif not call.future.done():
            raise WorkerProtocolError("Flow tool response does not match its request")
        if call.future.done():
            return
        if response.error is not None:
            call.future.set_exception(FlowToolCallError(response))
        elif response.result is None:
            call.future.set_exception(WorkerProtocolError("Flow tool returned no result"))
        else:
            call.future.set_result(response.result)

    def reject_tool_call(self, call: PendingToolCall, reason: str) -> None:
        """Retire exactly the borrowed call; invalid responses never authorize automatic retry."""
        self.finish_tool_call(
            call,
            FlowToolResponse(
                **result_header(call.request.message_id),
                method=call.request.method,
                call_id=call.request.arguments.call_id,
                error=reason,
                error_kind=FlowToolErrorKind.INVALID_REQUEST,
            ),
        )

    def _discard_tool_calls(self) -> None:
        while self._tool_calls:
            call = self._tool_calls.popleft()
            if not call.future.done():
                call.future.set_exception(WorkerProtocolError("assignment was cancelled"))

    def cancel_local(self) -> asyncio.Task[ExecutionResult] | None:
        """Join connection-local work on disconnect without publishing a terminal."""
        if self.state.journaled or self.state.assignment is None:
            return None
        return self._request_cancel()

    def _request_cancel(self) -> asyncio.Task[ExecutionResult] | None:
        run = self._run
        if run is None:
            return None
        if not run.cancel_requested and not run.task.cancelling():
            run.cancel_requested = True
            if not run.task.done():
                run.task.cancel()
        return run.task

    async def stop(self, request: StopArguments) -> ExecutionStopped | None:
        """Join the owned stop attempt. None leaves the assignment fenced for another probe."""
        record = self.state.load()
        if record is None or (record.job_id, record.flow_id, record.assignment_token) != (
            request.job_id,
            request.flow_id,
            request.assignment_token,
        ):
            raise WorkerProtocolError("stop blocked: original session is missing")
        if (record.stopped is not None and record.stopped.request_id != request.request_id) or (
            self._stop is not None and self._stop[0] != request
        ):
            raise WorkerProtocolError("stop request conflicts with durable receipt")
        if self._shutdown_task is not None:
            raise WorkerProtocolError("stop blocked: worker is shutting down")
        if self._stop is None or (
            self._stop[1].done()
            and (self._stop[1].exception() is not None or self._stop[1].result() is None)
        ):
            with logger.contextualize(**execution_fields(record, self.worker_id)):
                task = asyncio.create_task(self._stop_execution(request))
                task.add_done_callback(self._stop_finished)
            self._stop = request, task
        return await asyncio.shield(self._stop[1])

    async def _stop_execution(self, request: StopArguments) -> ExecutionStopped | None:
        record = self._collect_finished() or self.state.load()
        assert record is not None
        receipt = record.stopped
        if receipt is None:
            nonce = record.execution_nonce
            if nonce is None:
                self.stop_reason = "ownership_unknown"
                return None
            if (
                record.state == "started"
                and self._run is None
                and self.state.journaled
                and not await asyncio.to_thread(agent_exited, self.state.worker_root, nonce)
            ):
                self.stop_reason = "ownership_unknown"
                return None
            execution = self._request_cancel()
            if execution is not None:
                self.stop_reason = "waiting_exit"
                try:
                    await asyncio.wait_for(asyncio.shield(execution), timeout=15)
                except asyncio.CancelledError:
                    if not execution.cancelled():
                        raise
                except Exception as exc:
                    self.stop_reason = "cleanup_failed"
                    raise WorkerProtocolError(
                        "stop blocked: executor cleanup was not confirmed"
                    ) from exc
            receipt = ExecutionStopped(
                request_id=request.request_id,
                flow_id=request.flow_id,
                job_id=request.job_id,
                assignment_token=request.assignment_token,
                execution_nonce=nonce,
            )
            self.state.record_stopped(receipt)
        self._retire_execution()
        return receipt

    def _stop_finished(self, task: asyncio.Task[ExecutionStopped | None]) -> None:
        if not task.cancelled() and task.exception() is not None:
            logger.error("worker stop remains blocked ({})", self.stop_reason)

    def on_stop_accepted(self, accepted: StopArguments, record: ExecutionRecord | None = None) -> None:
        """Retire stop state only after the server accepts the durable receipt."""
        self.state.acknowledge_stop(accepted, record)
        self._stop = None
        self.stop_reason = "stopping"

    async def shutdown(self) -> None:
        """Finish owned cleanup before returning, even if the caller is repeatedly cancelled."""
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.create_task(self._shutdown())
        _, cancelled = await shield_join(self._shutdown_task)
        if cancelled:
            raise asyncio.CancelledError

    async def _shutdown(self) -> None:
        failure: Exception | None = None
        try:
            if self._stop is not None:
                await asyncio.shield(self._stop[1])
            self._collect_finished()
        except Exception as exc:  # noqa: BLE001
            failure = exc
        execution = self._request_cancel()
        if execution is not None:
            try:
                await execution
            except asyncio.CancelledError:
                if not execution.cancelled():
                    raise
            except Exception as exc:  # noqa: BLE001
                if failure is None:
                    failure = exc
        self._discard_tool_calls()
        if failure is not None:
            raise failure
        self._run = None
