"""Flow tools and history on one connection; execution owns the original Futures."""

from __future__ import annotations

import asyncio
import base64
import re
from collections.abc import Callable, Coroutine
from functools import partial
from typing import TYPE_CHECKING, Any

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.communication.tasks import ConnectionTaskPool
from app.contracts.conversation import AMP_THREAD_PATTERN, ConversationFailure, HistoryQuery
from app.contracts.files import FileFailure
from app.contracts.protocol.common import result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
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
    FlowArchived,
    SessionArchiveResult,
    WorkspaceDiffQuery,
    WorkspaceDiffResult,
)
from app.worker.errors import VcsVerificationError, WorkerProtocolError
from app.worker.execution.lifecycle import PendingToolCall, WorkerExecution
from app.worker.transport.framing import WorkerConnectionState, worker_payload

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime

type _QueryResult = ConversationResult | CatalogResult | WorkspaceDiffResult


class WorkerBusinessCallbacks:
    """Mount history, catalog, diff, file reads, and borrowed tool calls without owning execution."""

    def __init__(
        self,
        *,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        runtime: WorkerRuntime,
        connection: WorkerConnectionState,
    ) -> None:
        self.session, self.runtime = session, runtime
        self.connection = connection
        self.pending: dict[int, PendingToolCall] = {}
        self._queries = ConnectionTaskPool[tuple[_QueryResult, str | None]](session.wake, limit=2)
        self._file_reads = ConnectionTaskPool[FileResult](session.wake, limit=4)
        self._archives = ConnectionTaskPool[SessionArchiveResult](session.wake, limit=4)

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        self.routes = routes
        routes.register("worker.history", ConversationQuery, self.on_history)
        routes.register("worker.model_catalog", CatalogQuery, self.on_catalog)
        routes.register("worker.workspace_diff", WorkspaceDiffQuery, self.on_workspace_diff)
        routes.register("worker.file_read", FileQuery, self.on_file_read)
        routes.register("worker.flow_archived", FlowArchived, self.on_flow_archived)
        routes.before_wait(self.prepare)

    async def on_flow_archived(self, call: FlowArchived, message: ServerMessageUnion) -> None:
        if not self.connection.connected:
            raise WorkerProtocolError("thread archival requires completed registration")
        if call.session_id and re.fullmatch(AMP_THREAD_PATTERN, call.session_id):
            # ConnectionTaskPool's key deduplicates in-flight request IDs without leaving
            # app/communication/ modified; both capacity saturation and duplicate keys reply busy.
            if self._archives.try_start(
                partial(self._archive, call, call.session_id), key=call.message_id,
            ) == "busy":
                await self._send_result(self._archive_result(call, False), self.session.epoch)
        else:
            await self._send_result(self._archive_result(call, True), self.session.epoch)

    async def _archive(self, call: FlowArchived, session_id: str) -> SessionArchiveResult:
        # An independent cleanup failure must settle its job without closing the worker connection.
        try:
            ok = await self.runtime.archive_session(session_id)
        except Exception:  # noqa: BLE001
            logger.exception("session archive failed")
            ok = False
        return self._archive_result(call, ok)

    @staticmethod
    def _archive_result(call: FlowArchived, ok: bool) -> SessionArchiveResult:
        return SessionArchiveResult(
            **result_header(call.message_id),
            method=call.method,
            error_message=None if ok else "worker could not archive session",
        )

    async def _send_result(
        self, result: _QueryResult | FileResult | SessionArchiveResult, epoch: str | None,
    ) -> None:
        await self.session.send(worker_payload(epoch, result))

    async def _start_query(
        self, work: Callable[[], Coroutine[Any, Any, _QueryResult]], *,
        busy: _QueryResult, epoch: str | None, allow: bool = True,
    ) -> None:
        async def read() -> tuple[_QueryResult, str | None]:
            return await work(), epoch

        if not allow or self._queries.try_start(read) == "busy":
            await self._send_result(busy, epoch)

    async def on_history(self, call: ConversationQuery, message: ServerMessageUnion) -> None:
        """Keep the driver free to receive registration replies while history is prepared."""
        await self._start_query(
            partial(self._read_history, call),
            busy=ConversationResult(**result_header(call.message_id), method=call.method, error="query_busy"),
            epoch=message.connection_epoch,
        )

    async def on_workspace_diff(self, call: WorkspaceDiffQuery, message: ServerMessageUnion) -> None:
        await self._start_query(
            partial(self._read_workspace_diff, call),
            busy=WorkspaceDiffResult(**result_header(call.message_id), method=call.method, error="query_busy"),
            epoch=message.connection_epoch,
            allow=self.connection.connected,
        )

    async def _read_workspace_diff(self, call: WorkspaceDiffQuery) -> WorkspaceDiffResult:
        try:
            workspace = self.runtime.workspaces.get(call.binding)
            counts, patch = await workspace.diff(previous=call.previous)
            return WorkspaceDiffResult(**result_header(call.message_id), method=call.method,
                                       counts=counts, patch=bytes(patch))
        except (OSError, VcsVerificationError):
            # Ownership and filesystem failures are local to this read.
            pass
        return WorkspaceDiffResult(**result_header(call.message_id), method=call.method, error="workspace_unavailable")

    async def on_catalog(self, call: CatalogQuery, message: ServerMessageUnion) -> None:
        await self._start_query(
            partial(self._read_catalog, call),
            busy=CatalogResult(**result_header(call.message_id), method=call.method, catalogs={}),
            epoch=message.connection_epoch,
            allow=self.connection.connected,
        )

    async def _read_catalog(self, call: CatalogQuery) -> CatalogResult:
        return CatalogResult(**result_header(call.message_id), method=call.method,
                             catalogs=await self.runtime.discover_catalogs())

    async def on_file_read(self, call: FileQuery, message: ServerMessageUnion) -> None:
        if self._file_reads.try_start(partial(self._read_file, call)) == "busy":
            busy = FileResult(**result_header(call.message_id), method=call.method, error="query_busy")
            await self._send_result(busy, self.session.epoch)

    async def _read_file(self, call: FileQuery) -> FileResult:
        try:
            content = await self.runtime.files.read(
                call.file_id, call.binding, read_console=self.runtime.read_console_file,
            )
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
        await asyncio.gather(
            self._queries.aclose(),
            self._file_reads.aclose(),
            self._archives.aclose(),
        )

    async def prepare(self) -> None:
        """Reconcile borrowed work between events, without another callback's lifecycle calls.

        Normal completion retains the sent call until its late reply or assignment retirement.
        A fenced stop withdraws it. Neither path takes ownership of the execution's Future.
        """
        if self.session.closed:
            return
        for query, epoch in self._queries.completed():
            await self._send_result(query, epoch)
        for result in self._file_reads.completed():
            await self._send_result(result, self.session.epoch)
        for archive_result in self._archives.completed():
            await self._send_result(archive_result, self.session.epoch)
        if not self.connection.connected:
            return
        active_tokens: dict[int, str] = {}
        for execution in list(self.runtime.executions.values()):
            assignment = execution.state.assignment
            if assignment is None:
                continue
            if not execution.stopping:
                active_tokens[assignment.job_id] = assignment.assignment_token
            pending = self.pending.get(assignment.job_id)
            if pending is not None and (
                execution.stopping
                or assignment.assignment_token != pending.request.arguments.assignment_token
            ):
                self._release(pending)
            if (
                self.session.epoch is not None
                and execution.lease() is not None
                and assignment.job_id not in self.pending
            ):
                call = execution.pending_tool_call()
                if call is not None:
                    await self.send_tool(execution, call)
        for job_id, pending in list(self.pending.items()):
            if active_tokens.get(job_id) != pending.request.arguments.assignment_token:
                self._release(pending)

    async def send_tool(self, execution: WorkerExecution, call: PendingToolCall) -> None:
        assignment = execution.lease()
        if assignment is None:
            return
        execution.verify_live_lease(assignment)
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
                worker_payload(self.session.epoch, call.request),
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
