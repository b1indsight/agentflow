"""Flow tool routes on the server, fenced by the original worker connection."""

import asyncio
from collections.abc import Callable
from functools import partial

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.protocol import (
    FlowSearchCall,
    FlowSearchResult,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
    ServerMessage,
    ServerMessageUnion,
    ToolCall,
    WorkerMessageUnion,
    message_header,
    result_header,
)
from app.controler.workers.errors import ProtocolViolation
from app.controler.workers.operations import JobOperations
from app.controler.workflow.tools import FlowToolService
from app.persistence.jobs import JobStore


class ServerFlowCallbacks:
    """Admit authorized Flow calls and run their slow work in order with the job's results."""

    def __init__(
        self,
        *,
        worker_id: str,
        session: Session[WorkerMessageUnion, ServerMessageUnion],
        jobs: JobStore,
        tools: FlowToolService,
        operations: JobOperations,
        validate_active: Callable[[int, str], None],
        is_stopping: Callable[[int], bool],
    ) -> None:
        self.worker_id, self.session = worker_id, session
        self.jobs, self.tools = jobs, tools
        self.operations = operations
        self.validate_active, self.is_stopping = validate_active, is_stopping

    @property
    def epoch(self) -> str:
        epoch = self.session.epoch
        if epoch is None:
            raise RuntimeError("server session requires a connection epoch")
        return epoch

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("flow.open_pr", FlowToolRequest, self.on_tool)
        routes.register("server.search_flows", FlowSearchCall, self.on_search)

    async def on_search(self, item: FlowSearchCall, message: WorkerMessageUnion) -> None:
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        if not self.operations.try_tool(item.arguments.job_id, partial(self._search, item)):
            result = FlowSearchResult(**result_header(item.message_id), method=item.method, error="Flow search busy")
            await self.session.send(ServerMessage(**message_header(self.epoch), control=None, payload=[result]))

    async def _search(self, item: FlowSearchCall) -> None:
        if self.is_stopping(item.arguments.job_id):
            result = FlowSearchResult(**result_header(item.message_id), method=item.method, error="assignment stopping")
        else:
            result = await asyncio.to_thread(self.tools.search, item, worker_id=self.worker_id, connection_epoch=self.epoch)
        await self.session.send(ServerMessage(**message_header(self.epoch), control=None, payload=[result]))

    def _validate_tool(self, item: FlowToolRequest) -> None:
        args = item.arguments
        self.validate_active(args.job_id, args.assignment_token)
        job = self.jobs.get_job(args.job_id)
        if job is None or args.flow_id != job.flow_id:
            raise ProtocolViolation("Flow tool call belongs to another Flow")

    async def on_tool(self, item: FlowToolRequest, message: WorkerMessageUnion) -> None:
        self._validate_tool(item)
        if self.is_stopping(item.arguments.job_id):
            return
        if not self.operations.try_tool(item.arguments.job_id, partial(self._execute, item)):
            result = FlowToolResponse(**result_header(item.message_id), method=item.method,
                                      call_id=item.arguments.call_id, error="Flow tool busy",
                                      error_kind=FlowToolErrorKind.TRANSIENT)
            await self.session.send(ServerMessage(**message_header(self.epoch), control=None, payload=[result]))

    async def _execute(self, item: FlowToolRequest) -> None:
        if self.is_stopping(item.arguments.job_id):
            return
        result = await self.tools.execute(
            item, worker_id=self.worker_id, connection_epoch=self.epoch
        )
        # A stop withdraws the worker's tool receiver while remote verification is in flight.
        await self.session.send(
            ServerMessage(**message_header(self.epoch), control=None, payload=[result]),
            is_current=lambda: not self.is_stopping(item.arguments.job_id),
        )

    async def on_unrouted(self, item: ToolCall, message: WorkerMessageUnion) -> None:
        if not isinstance(item, FlowToolRequest):
            raise ProtocolViolation("unregistered message route")
        self._validate_tool(item)
        if self.is_stopping(item.arguments.job_id):
            return
        result = FlowToolResponse(
            **result_header(item.message_id),
            method=item.method,
            call_id=item.arguments.call_id,
            error="unregistered Flow tool",
            error_kind=FlowToolErrorKind.INVALID_REQUEST,
        )
        await self.session.send(
            ServerMessage(**message_header(self.epoch), control=None, payload=[result])
        )
