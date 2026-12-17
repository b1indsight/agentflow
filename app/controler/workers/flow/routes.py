"""Flow tool routes on the server, fenced by the original worker connection."""

import asyncio
from collections.abc import Awaitable, Callable

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.communication.session import Session
from app.contracts.conversation import ConversationFailure
from app.contracts.protocol.common import ToolCall, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.tools import (
    FORK_TIMEOUT_SECONDS,
    CreateFlowCall,
    FlowCommandResult,
    FlowSearchCall,
    FlowSearchResult,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
    ForkFlowCall,
    ForkFlowResult,
    SendCodingCommandCall,
)
from app.controler.workers.conversation import ConversationService
from app.controler.workers.credentials import PushCredentialRenewals
from app.controler.workers.flow.fork import ForkRequest
from app.controler.workers.flow.fork_history import ForkRejected
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.controler.workflow.service import FlowReadOnly
from app.domain.models import CodingBackend
from app.persistence.jobs import JobStore


class ServerFlowCallbacks:
    """Handle Flow calls while borrowing live assignment and stopping checks."""

    def __init__(
        self,
        *,
        worker_id: str,
        session: Session[WorkerMessageUnion, ServerMessageUnion],
        jobs: JobStore,
        tools: FlowToolService,
        conversations: ConversationService,
        matching_backends: Callable[[str], Awaitable[list[CodingBackend]]],
        renewals: PushCredentialRenewals,
        validate_active: Callable[[int, str], None],
        is_stopping: Callable[[int], bool],
    ) -> None:
        self.worker_id, self.session = worker_id, session
        self.jobs, self.tools = jobs, tools
        self.conversations = conversations
        self.matching_backends = matching_backends
        self.renewals = renewals
        self.validate_active, self.is_stopping = validate_active, is_stopping

    @property
    def epoch(self) -> str:
        epoch = self.session.epoch
        if epoch is None:
            raise RuntimeError("server session requires a connection epoch")
        return epoch

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        self.renewals.bind(routes)
        routes.register_unrouted(self.on_unrouted)
        routes.register("flow.open_pr", FlowToolRequest, self.on_tool)
        routes.register("flow.fork_flow", ForkFlowCall, self.on_fork)
        routes.register("flow.create_flow", CreateFlowCall, self.on_command)
        routes.register("flow.send_coding_command", SendCodingCommandCall, self.on_command)
        routes.register("flow.search_flows", FlowSearchCall, self.on_search)

    async def aclose(self) -> None:
        await self.renewals.aclose()

    async def on_fork(self, item: ForkFlowCall, message: WorkerMessageUnion) -> None:
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        header = result_header(item.message_id)
        try:
            if self.is_stopping(item.arguments.job_id):
                raise ForkRejected("assignment stopping")
            request = ForkRequest(self.tools.database, item, self.worker_id, self.epoch)
            async with asyncio.timeout(FORK_TIMEOUT_SECONDS):
                outcome = await request.run(self.conversations)
        except TimeoutError:
            result = ForkFlowResult(**header, method=item.method, error="query_timeout")
        except (FlowToolRejected, ForkRejected, ConversationFailure, FlowReadOnly) as exc:
            result = ForkFlowResult(**header, method=item.method, error=str(exc))
        else:
            result = ForkFlowResult(**header, method=item.method, outcome=outcome)
        await self.session.send_payload(result)

    async def on_command(self, item: CreateFlowCall | SendCodingCommandCall, message: WorkerMessageUnion) -> None:
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        header = result_header(item.message_id)
        try:
            flow_id = await self._dispatch_command(item)
        except FlowToolRejected as exc:
            result = FlowCommandResult(**header, method=item.method, error=str(exc))
        else:
            result = FlowCommandResult(**header, method=item.method, flow_id=flow_id)
        await self.session.send_payload(result)

    async def _dispatch_command(self, item: CreateFlowCall | SendCodingCommandCall) -> int:
        if self.is_stopping(item.arguments.job_id):
            raise FlowToolRejected(FlowToolErrorKind.STALE_ASSIGNMENT, "assignment stopping")
        if isinstance(item, CreateFlowCall):
            # Finish discovery before the transaction rechecks and locks the assignment.
            matches = await self.matching_backends(item.command.model) if item.command.model else []
            return await asyncio.to_thread(
                self.tools.create_flow, item, worker_id=self.worker_id, connection_epoch=self.epoch,
                matching_backends=matches,
            )
        return await asyncio.to_thread(
            self.tools.send_coding_command, item, worker_id=self.worker_id, connection_epoch=self.epoch,
        )

    async def on_search(self, item: FlowSearchCall, message: WorkerMessageUnion) -> None:
        self.validate_active(item.arguments.job_id, item.arguments.assignment_token)
        if self.is_stopping(item.arguments.job_id):
            result = FlowSearchResult(**result_header(item.message_id), method=item.method, error="assignment stopping")
        else:
            result = await asyncio.to_thread(self.tools.search, item, worker_id=self.worker_id, connection_epoch=self.epoch)
        await self.session.send_payload(result)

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
        result = await self.tools.execute(
            item, worker_id=self.worker_id, connection_epoch=self.epoch
        )
        await self.session.send_payload(
            result,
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
        await self.session.send_payload(
            result,
            is_current=lambda: not self.is_stopping(item.arguments.job_id),
        )
