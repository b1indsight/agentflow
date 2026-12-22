"""Flow tool routes on the server, fenced by the original worker connection."""

import asyncio
from collections.abc import Awaitable, Callable

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.communication.session import Session
from app.contracts.conversation import ConversationFailure
from app.contracts.protocol.common import ExecutionIdentity, ToolCall, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.tools import (
    FORK_TIMEOUT_SECONDS,
    CompletionReceipt,
    ConfirmCompletionCall,
    CreateFlowCall,
    FlowCommandCall,
    FlowCommandOutcome,
    FlowCommandResult,
    FlowHistoryCall,
    FlowHistoryResult,
    FlowInfoCall,
    FlowInfoResult,
    FlowSearchCall,
    FlowSearchResult,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
    ForkFlowCall,
    MergeCall,
    MergeResult,
    SendCodingCommandCall,
)
from app.controler.workers.conversation import ConversationService
from app.controler.workers.credentials import PushCredentialRenewals
from app.controler.workers.flow.fork_history import ForkRejected
from app.controler.workers.flow.info import get_flow_info
from app.controler.workers.flow.merges import MergeService
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import CodingBackend
from app.github import GitHubError
from app.persistence.jobs import JobStore


def _query_error(exc: Exception) -> str:
    return "query_timeout" if isinstance(exc, TimeoutError) else str(exc)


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
        matches_current: Callable[[int, str], bool],
        is_stopping: Callable[[int], bool],
    ) -> None:
        self.worker_id, self.session = worker_id, session
        self.jobs, self.tools = jobs, tools
        self.conversations = conversations
        self.matching_backends = matching_backends
        self.renewals = renewals
        self.validate_active, self.is_stopping = validate_active, is_stopping
        self.matches_current = matches_current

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
        routes.register("flow.fork_flow", ForkFlowCall, self.on_command)
        routes.register("flow.confirm_completion", ConfirmCompletionCall, self.on_command)
        routes.register("flow.create_flow", CreateFlowCall, self.on_command)
        routes.register("flow.send_coding_command", SendCodingCommandCall, self.on_command)
        routes.register("flow.get_flow_info", FlowInfoCall, self.on_github)
        routes.register("flow.merge_pr", MergeCall, self.on_github)
        routes.register("flow.read_flow_history", FlowHistoryCall, self.on_history)
        routes.register("flow.search_flows", FlowSearchCall, self.on_search)

    async def aclose(self) -> None:
        await self.renewals.aclose()

    def _validate_active(self, args: ExecutionIdentity) -> None:
        self.validate_active(args.job_id, args.assignment_token)

    def _require_running(self, args: ExecutionIdentity) -> None:
        if self.is_stopping(args.job_id):
            raise FlowToolRejected(FlowToolErrorKind.STALE_ASSIGNMENT, "assignment stopping")

    async def on_command(self, item: FlowCommandCall, message: WorkerMessageUnion) -> None:
        self._validate_active(item.arguments)
        header = result_header(item.message_id)
        try:
            outcome = await self._dispatch_command(item)
        except (TimeoutError, FlowToolRejected, ForkRejected, ConversationFailure) as exc:
            result = FlowCommandResult(**header, method=item.method, error=_query_error(exc))
        else:
            if isinstance(outcome, CompletionReceipt):
                result = FlowCommandResult(**header, method=item.method, completion=outcome)
            elif isinstance(outcome, int):
                result = FlowCommandResult(**header, method=item.method, flow_id=outcome)
            else:
                result = FlowCommandResult(**header, method=item.method, candidates=outcome)
        await self.session.send_payload(result)

    async def _dispatch_command(self, item: FlowCommandCall) -> FlowCommandOutcome:
        self._require_running(item.arguments)
        if isinstance(item, ForkFlowCall):
            async with asyncio.timeout(FORK_TIMEOUT_SECONDS):
                return await self.tools.fork_flow(item, self.conversations, self.worker_id, self.epoch)
        if isinstance(item, ConfirmCompletionCall):
            return await asyncio.to_thread(self.tools.confirm_completion, item, self.worker_id, self.epoch)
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

    async def _github_outcome[T](
        self, args: ExecutionIdentity, seconds: int, fallback: str, execute: Callable[[], Awaitable[T]],
    ) -> tuple[T | None, str | None]:
        try:
            self._require_running(args)
            async with asyncio.timeout(seconds):
                return await execute(), None
        except (FlowToolRejected, GitHubError, TimeoutError) as exc:
            return None, str(exc) or fallback

    async def on_github(self, item: FlowInfoCall | MergeCall, message: WorkerMessageUnion) -> None:
        args = item.arguments
        self._validate_active(args)
        header = result_header(item.message_id)
        result: FlowInfoResult | MergeResult
        if isinstance(item, FlowInfoCall):
            info, error = await self._github_outcome(
                args, 30, "Flow lookup timed out",
                lambda: get_flow_info(self.tools, item, self.worker_id, self.epoch),
            )
            result = FlowInfoResult(**header, method=item.method, info=info, error=error)
        else:
            reply, error = await self._github_outcome(
                args, 90, "timeout: merge outcome unknown",
                lambda: MergeService(self.tools, item, self.worker_id, self.epoch, self.is_stopping).execute(),
            )
            result = MergeResult(**header, method=item.method, result=reply, error=error)
        await self.session.send_payload(
            result, is_current=lambda: result.error is not None or not self.is_stopping(args.job_id),
        )

    async def on_history(self, item: FlowHistoryCall, message: WorkerMessageUnion) -> None:
        async def caller_active() -> bool:
            args = item.arguments
            if not await asyncio.to_thread(self.tools.history_caller_active, item, self.worker_id, self.epoch):
                return False
            return not self.is_stopping(args.job_id) and self.matches_current(args.job_id, args.assignment_token)

        header = result_header(item.message_id)
        try:
            async with asyncio.timeout(35):
                page = await self.tools.read_flow_history(item, self.conversations, self.worker_id, self.epoch)
        except (TimeoutError, FlowToolRejected, ConversationFailure) as exc:
            result = FlowHistoryResult(**header, method=item.method, error=_query_error(exc))
        else:
            result = FlowHistoryResult(**header, method=item.method, page=page)
            if await self.session.send_payload(result, is_current=caller_active):
                return
            result = FlowHistoryResult(**header, method=item.method, error="inactive coding assignment")
        await self.session.send_payload(result)

    async def on_search(self, item: FlowSearchCall, message: WorkerMessageUnion) -> None:
        self._validate_active(item.arguments)
        if self.is_stopping(item.arguments.job_id):
            result = FlowSearchResult(**result_header(item.message_id), method=item.method, error="assignment stopping")
        else:
            result = await asyncio.to_thread(self.tools.search, item, worker_id=self.worker_id, connection_epoch=self.epoch)
        await self.session.send_payload(result)

    def _validate_tool(self, item: FlowToolRequest) -> None:
        args = item.arguments
        self._validate_active(args)
        job = self.jobs.get_job(args.job_id)
        if job is None or args.flow_id != job.flow_id:
            raise ProtocolViolation("Flow tool call belongs to another Flow")

    async def on_tool(self, item: FlowToolRequest, message: WorkerMessageUnion) -> None:
        await self._reply_tool(item, registered=True)

    async def on_unrouted(self, item: ToolCall, message: WorkerMessageUnion) -> None:
        if not isinstance(item, FlowToolRequest):
            raise ProtocolViolation("unregistered message route")
        await self._reply_tool(item, registered=False)

    async def _reply_tool(self, item: FlowToolRequest, *, registered: bool) -> None:
        self._validate_tool(item)
        if self.is_stopping(item.arguments.job_id):
            return
        if registered:
            result = await self.tools.execute(item, worker_id=self.worker_id, connection_epoch=self.epoch)
        else:
            result = FlowToolResponse(
                **result_header(item.message_id),
                method=item.method,
                call_id=item.arguments.call_id,
                error="unregistered Flow tool",
                error_kind=FlowToolErrorKind.INVALID_REQUEST,
            )
        await self.session.send_payload(
            result, is_current=lambda: not self.is_stopping(item.arguments.job_id),
        )
