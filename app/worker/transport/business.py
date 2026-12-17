"""Flow tools and history on one connection; execution owns the original Futures."""

from __future__ import annotations

import asyncio
import base64
import subprocess
from collections.abc import Callable, Coroutine
from functools import partial
from typing import TYPE_CHECKING, Any

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.contracts.files import FileFailure
from app.contracts.protocol.common import message_header, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessage, WorkerMessageUnion
from app.contracts.protocol.queries import (
    CatalogQuery,
    CatalogResult,
    ConversationQuery,
    ConversationResult,
    FileQuery,
    FileResult,
)
from app.contracts.protocol.tools import FlowToolResponse
from app.contracts.protocol.workspace import (
    WorkspaceBaselineQuery,
    WorkspaceBaselineResult,
    WorkspaceDiffQuery,
    WorkspaceDiffResult,
)
from app.worker.errors import VcsVerificationError, WorkerProtocolError
from app.worker.execution.lifecycle import PendingToolCall, WorkerExecution

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime

type _QueryResult = ConversationResult | CatalogResult | WorkspaceBaselineResult | WorkspaceDiffResult | FileResult


class _QueryPool[T: _QueryResult]:
    """Run bounded background queries and publish completed replies from the session driver."""

    def __init__(
        self,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        *,
        limit: int,
        use_session_epoch: bool = False,
    ) -> None:
        self._session = session
        self._limit = limit
        self._use_session_epoch = use_session_epoch
        self._pending: dict[asyncio.Task[T], str | None] = {}

    async def start(
        self,
        work: Callable[[], Coroutine[Any, Any, T]],
        *,
        busy: T,
        epoch: str | None = None,
        allow: bool = True,
    ) -> None:
        if not allow or len(self._pending) >= self._limit:
            await self._send(busy, self._session.epoch if self._use_session_epoch else epoch)
            return
        task: asyncio.Task[T] = asyncio.create_task(work())
        self._pending[task] = epoch
        task.add_done_callback(self._completed)

    def _completed(self, task: asyncio.Task[T]) -> None:
        if not task.cancelled():
            task.exception()
        self._session.wake()

    async def flush(self) -> None:
        for task in tuple(self._pending):
            if task.done():
                epoch = self._pending.pop(task)
                await self._send(task.result(), self._session.epoch if self._use_session_epoch else epoch)

    async def _send(self, result: T, epoch: str | None) -> None:
        await self._session.send(WorkerMessage(**message_header(epoch), control=None, payload=[result]))

    async def aclose(self) -> None:
        for task in self._pending:
            task.cancel()
        await asyncio.gather(*self._pending, return_exceptions=True)
        self._pending.clear()


class WorkerBusinessCallbacks:
    """Mount history, catalog, diff, file reads, and borrowed tool calls without owning execution."""

    def __init__(
        self,
        *,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        runtime: WorkerRuntime,
        ready: Callable[[], bool],
    ) -> None:
        self.session, self.runtime = session, runtime
        self.ready = ready
        self.pending: dict[int, PendingToolCall] = {}
        self._queries: _QueryPool[ConversationResult | CatalogResult | WorkspaceBaselineResult | WorkspaceDiffResult] = _QueryPool(
            session, limit=2,
        )
        self._file_reads: _QueryPool[FileResult] = _QueryPool(session, limit=4, use_session_epoch=True)

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        self.routes = routes
        routes.register("worker.history", ConversationQuery, self.on_history)
        routes.register("worker.model_catalog", CatalogQuery, self.on_catalog)
        routes.register("worker.workspace_baseline", WorkspaceBaselineQuery, self.on_baseline)
        routes.register("worker.workspace_diff", WorkspaceDiffQuery, self.on_workspace_diff)
        routes.register("worker.file_read", FileQuery, self.on_file_read)
        routes.before_wait(self.prepare)

    async def on_history(self, call: ConversationQuery, message: ServerMessageUnion) -> None:
        """Keep the driver free to receive registration replies while history is prepared."""
        await self._queries.start(
            partial(self._read_history, call),
            busy=ConversationResult(**result_header(call.message_id), method=call.method, error="query_busy"),
            epoch=message.connection_epoch,
        )

    async def on_baseline(self, call: WorkspaceBaselineQuery, message: ServerMessageUnion) -> None:
        """Return the saved allocation revision only for the exact live workspace binding."""
        header = result_header(call.message_id)

        async def read() -> WorkspaceBaselineResult:
            try:
                workspace = await self.runtime.workspaces.get(call.binding)
                return WorkspaceBaselineResult(**header, method=call.method, base_sha=workspace.baseline)
            except (OSError, VcsVerificationError):
                return WorkspaceBaselineResult(**header, method=call.method, error="workspace_unavailable")

        await self._queries.start(
            read, busy=WorkspaceBaselineResult(**header, method=call.method, error="query_busy"),
            epoch=message.connection_epoch, allow=self.ready(),
        )

    async def on_workspace_diff(self, call: WorkspaceDiffQuery, message: ServerMessageUnion) -> None:
        await self._queries.start(
            partial(self._read_workspace_diff, call),
            busy=WorkspaceDiffResult(**result_header(call.message_id), method=call.method, error="query_busy"),
            epoch=message.connection_epoch,
            allow=self.ready(),
        )

    async def _read_workspace_diff(self, call: WorkspaceDiffQuery) -> WorkspaceDiffResult:
        try:
            workspace = await self.runtime.workspaces.get(call.binding)
            counts, patch = await workspace.diff(previous=call.previous)
            return WorkspaceDiffResult(**result_header(call.message_id), method=call.method,
                                       counts=counts, patch=bytes(patch))
        except (OSError, VcsVerificationError, subprocess.CalledProcessError):
            # Ownership and filesystem failures are local to this read.
            pass
        return WorkspaceDiffResult(**result_header(call.message_id), method=call.method, error="workspace_unavailable")

    async def on_catalog(self, call: CatalogQuery, message: ServerMessageUnion) -> None:
        await self._queries.start(
            partial(self._read_catalog, call),
            busy=CatalogResult(**result_header(call.message_id), method=call.method, catalogs={}),
            epoch=message.connection_epoch,
            allow=self.ready(),
        )

    async def _read_catalog(self, call: CatalogQuery) -> CatalogResult:
        return CatalogResult(**result_header(call.message_id), method=call.method,
                             catalogs=await self.runtime.discover_catalogs())

    async def on_file_read(self, call: FileQuery, message: ServerMessageUnion) -> None:
        await self._file_reads.start(
            partial(self._read_file, call),
            busy=FileResult(**result_header(call.message_id), method=call.method, error="query_busy"),
        )

    async def _read_file(self, call: FileQuery) -> FileResult:
        try:
            agent, source = await self.runtime.resolve_file(call.file_id)
            content = await agent.read_file(source, root=self.runtime.settings.worker_root)
            return FileResult(**result_header(call.message_id), method=call.method,
                              content_base64=base64.b64encode(content).decode())
        except FileFailure as error:
            return FileResult(**result_header(call.message_id), method=call.method, error=error.code)

    async def _read_history(self, call: ConversationQuery) -> ConversationResult:
        try:
            query = HistoryQuery(**call.arguments.model_dump())
            page = await self.runtime.read_history(query)
            return ConversationResult(
                **result_header(call.message_id), method="worker.history", page=page
            )
        except ConversationFailure as error:
            return ConversationResult(
                **result_header(call.message_id), method="worker.history", error=error.code
            )

    async def aclose(self) -> None:
        await self._queries.aclose()
        await self._file_reads.aclose()

    async def prepare(self) -> None:
        """Reconcile borrowed work between events, without another callback's lifecycle calls.

        Normal completion retains the sent call until its late reply or assignment retirement.
        A fenced stop withdraws it. Neither path takes ownership of the execution's Future.
        """
        if self.session.closed:
            return
        await self._queries.flush()
        await self._file_reads.flush()
        if not self.ready():
            return
        active_jobs = set()
        for execution in list(self.runtime.executions.values()):
            assignment = execution.state.assignment
            record = execution.state.load()
            if record is None:
                continue
            active_jobs.add(record.job_id)
            pending = self.pending.get(record.job_id)
            if pending is not None and (
                execution.stopping or assignment is None
                or (assignment.job_id, assignment.assignment_token)
                != (pending.request.arguments.job_id, pending.request.arguments.assignment_token)
            ):
                self._release(pending)
            if (self.session.epoch is not None and execution.lease() is not None
                    and record.job_id not in self.pending):
                call = execution.pending_tool_call()
                if call is not None:
                    await self.send_tool(execution, call)
        for job_id in self.pending.keys() - active_jobs:
            self._release(self.pending[job_id])

    async def send_tool(self, execution: WorkerExecution, call: PendingToolCall) -> None:
        if execution.lease() is None:
            return
        self.pending[call.request.arguments.job_id] = call

        async def deliver(reply: FlowToolResponse, message: ServerMessageUnion) -> None:
            execution.finish_tool_call(call, reply)
            self._release(call)

        self.routes.expect_reply(
            call.request,
            FlowToolResponse,
            deliver,
            on_reply=partial(self.on_reply, call),
            on_rejected=partial(self.on_rejected, execution, call),
        )
        try:
            written = await self.session.send(
                WorkerMessage(
                    **message_header(self.session.epoch), control=None, payload=[call.request]
                ),
                is_current=lambda: not call.future.done() and execution.lease() is not None,
            )
        except BaseException:
            self._release(call)
            raise
        if not written:
            self._release(call)

    async def on_reply(
        self, call: PendingToolCall, reply: FlowToolResponse, message: ServerMessageUnion
    ) -> None:
        """Check business identity after routing, before completing the caller's Future."""
        if reply.call_id != call.request.arguments.call_id:
            raise WorkerProtocolError("Flow tool response does not match its request")

    async def on_rejected(
        self, execution: WorkerExecution, call: PendingToolCall, reason: str
    ) -> None:
        """Fail the matched call only after the connection owner has authorized rejection."""
        execution.reject_tool_call(call, reason)
        self._release(call)

    def _release(self, call: PendingToolCall) -> None:
        self.routes.forget_reply(call.request.message_id)
        if self.pending.get(call.request.arguments.job_id) is call:
            self.pending.pop(call.request.arguments.job_id)
