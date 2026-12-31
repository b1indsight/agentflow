"""Fenced, idempotent Flow tools executed by the control plane."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from typing import TypeVar, get_type_hints
from uuid import UUID

from app.contracts.protocol.common import result_header
from app.contracts.protocol.tools import (
    CompletionReceipt,
    ConfirmCompletionCall,
    CreateFlowCall,
    FlowCall,
    FlowCommandOutcome,
    FlowHistoryCall,
    FlowHistoryPage,
    FlowInfoCall,
    FlowSearchCall,
    FlowSearchItem,
    FlowSearchPage,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
    ForkFlowCall,
    LiveOutcome,
    MergeCall,
    OpenPR,
    ReadFileCall,
    RegisterFileCall,
    SendCodingCommandCall,
    ServiceCall,
    ShareFileCall,
    call_models,
)
from app.contracts.turn import TurnContext
from app.controler.config import FlowReadRule
from app.controler.workers.conversation import ConversationService
from app.controler.workers.flow.fork_history import ForkRejected, select_history, summarize
from app.controler.workers.history import HistorySource
from app.controler.workflow.completion import CompletionConflict, confirm_locked
from app.controler.workflow.creation import FlowService
from app.controler.workflow.service import AgentTaskRejected, ControlService, FlowReadOnly
from app.domain.delivery_models import DeliveryReceipt, OpenedDelivery, PreparedDelivery
from app.domain.models import (
    CodingBackend,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowExecution,
    FlowPriority,
    Job,
    JobKind,
)
from app.github import GitHubApp, GitHubError, GitHubErrorKind
from app.github import repositories as repo_api
from app.persistence.assignments import AssignmentStore
from app.persistence.console import ConsoleStore
from app.persistence.database import Database
from app.persistence.flows import (
    AttemptStore,
    FlowQuotaError,
    FlowReadScope,
    FlowStore,
    InvalidDependency,
)
from app.persistence.jobs import JobStore
from app.persistence.results import ToolCallStore
from app.persistence.stops import StopStore


def _sender(caller: Flow, job: Job, request: CreateFlowCall | SendCodingCommandCall) -> TurnContext:
    return TurnContext(
        source=f"flow:{caller.id}", source_attempt_id=job.attempt_id,
        request_id=str(UUID(request.message_id)), notify=request.command.notify,
    )


class FlowToolRejected(RuntimeError):
    """Expected request/state rejection safe to return across the worker boundary."""

    def __init__(self, kind: FlowToolErrorKind, detail: str) -> None:
        self.kind = kind
        super().__init__(detail)


_Handler = TypeVar("_Handler", bound=Callable[..., LiveOutcome])


def flow_handler(model: type[ServiceCall]) -> Callable[[_Handler], _Handler]:
    """Mark a service method without retaining a service instance or registering on import."""
    def mark(method: _Handler) -> _Handler:
        vars(method)["__flow_call__"] = model
        return method

    return mark


def flow_handlers(service: FlowToolService) -> dict[type[ServiceCall], Callable]:
    """Bind only marked methods on the known service class, never names from a request."""
    handlers: dict[type[ServiceCall], Callable] = {}
    for name, method in vars(FlowToolService).items():
        model = getattr(method, "__flow_call__", None)
        if model is None:
            continue
        if model in handlers:
            raise ValueError(f"duplicate Flow handler for {model.__name__}")
        if get_type_hints(method).get("request", object) is not model:
            raise TypeError(f"Flow handler request type mismatch: {name}")
        handlers[model] = getattr(service, name)
    expected = set(call_models(ServiceCall))
    if handlers.keys() != expected:
        mismatch = sorted(model.__name__ for model in expected.symmetric_difference(handlers))
        raise ValueError(f"Flow handler mismatch: {mismatch}")
    return handlers


class FlowToolService:
    """Dispatch the small registered Flow tool surface behind assignment fences."""

    def __init__(
        self,
        github: GitHubApp,
        *,
        database: Database,
        console: ConsoleStore,
        control: ControlService | None = None,
        read_rules: tuple[FlowReadRule, ...] = (),
    ) -> None:
        self.database = database
        self.console = console
        self.read_rules = read_rules
        self.control = control or ControlService(database=database)
        self.attempts = AttemptStore(database)
        self.tool_calls = ToolCallStore(database)
        self.flows = FlowStore(database)
        self.assignments = AssignmentStore(database)
        self.github = github
        self._locks: dict[int, asyncio.Lock] = {}

    @staticmethod
    def _require_source(
        tx: Database, request: FlowCall, worker_id: str, connection_epoch: str,
    ) -> tuple[Flow, Job]:
        args = request.arguments
        job = JobStore(tx).get_job(args.job_id)
        flow = (
            FlowStore(tx).get_flow(job.required_flow_id)
            if job is not None and job.coding_purpose == "code" else None
        )
        if (
            job is None or job.started_at is None or job.result_received_at is not None
            or (isinstance(request, FlowSearchCall) and job.continues_pr)
            or (isinstance(request, (ConfirmCompletionCall, FlowHistoryCall, RegisterFileCall, ReadFileCall, ShareFileCall))
                and (job.recovery_deadline is not None or job.lease_expires_at is None or job.lease_expires_at <= tx.now()))
            or flow is None or not flow.accepts(JobKind.CODING) or flow.current_attempt_id != job.attempt_id
            or not AssignmentStore(tx).assignment_active(job.id, worker_id, args.assignment_token, connection_epoch)
            or StopStore(tx).has_pending(flow.id)
        ):
            raise FlowToolRejected(FlowToolErrorKind.STALE_ASSIGNMENT, "inactive coding assignment")
        return flow, job

    @classmethod
    def require_coding_workspace(
        cls, tx: Database,
        request: ConfirmCompletionCall | FlowInfoCall | MergeCall | RegisterFileCall | ReadFileCall | ShareFileCall,
        worker_id: str, connection_epoch: str,
    ) -> tuple[Flow, Job, int]:
        """Validate the live workspace and return its Flow, Job and GitHub installation ID."""
        flow, job = cls._require_source(tx, request, worker_id, connection_epoch)
        execution = FlowStore(tx).get_flow_execution(flow.id)
        if (not flow.installation_id or not job.lease_expires_at or job.lease_expires_at <= tx.now()
                or not execution or execution.released_at or execution.worker_id != worker_id
                or (job.workspace, job.generation) != (execution.workspace, execution.generation)
                or not (job.payload or {}).get("coding")):
            raise FlowToolRejected(FlowToolErrorKind.STALE_ASSIGNMENT, "inactive coding workspace")
        return flow, job, flow.installation_id

    def _read_scope(self, caller: Flow) -> FlowReadScope:
        if caller.installation_id is None or caller.installation_id <= 0 or not caller.repo.strip():
            raise FlowToolRejected(FlowToolErrorKind.AUTHORIZATION, "source_unavailable")
        targets = tuple(
            target for rule in self.read_rules if rule.caller_flow_id == caller.id
            for target in rule.target_flow_ids
        )
        return FlowReadScope(caller.installation_id, caller.repo, targets)

    @staticmethod
    def _history_execution(tx: Database, flow: Flow) -> FlowExecution | None:
        if flow.history_only or flow.archive_reason is not None:
            return None
        execution = FlowStore(tx).get_flow_execution(flow.id)
        return execution if execution and not execution.released_at else None

    @classmethod
    def _fork_source(cls, tx: Database, caller: Flow, flow_id: int) -> tuple[int, FlowExecution, str]:
        flow = FlowStore(tx).get_flow(flow_id)
        if not flow or flow.repo != caller.repo or flow.installation_id != caller.installation_id:
            raise ForkRejected("fork_source_unavailable")
        execution = cls._history_execution(tx, flow)
        if not execution:
            raise ForkRejected("fork_source_unavailable")
        return flow.required_attempt_id, execution, flow.base_branch

    def history_caller_active(self, request: FlowHistoryCall, worker_id: str, epoch: str) -> bool:
        """Catch revocations committed while the page waited for the session writer."""
        with self.database.read_snapshot() as tx:
            try:
                self._require_source(tx, request, worker_id, epoch)
            except FlowToolRejected:
                return False
            return True

    async def read_flow_history(
        self, request: FlowHistoryCall, conversations: ConversationService, worker_id: str, epoch: str,
    ) -> FlowHistoryPage:
        """Recheck the caller, read scope and current target binding on each archive read."""
        def resolve() -> HistorySource:
            with self.database.read_snapshot() as tx:
                caller, _ = self._require_source(tx, request, worker_id, epoch)
                target = FlowStore(tx).get_flow(request.query.flow_id, read_scope=self._read_scope(caller))
                if not target or not (execution := self._history_execution(tx, target)):
                    raise FlowToolRejected(FlowToolErrorKind.AUTHORIZATION, "source_unavailable")
                source = HistorySource.for_flow(tx, target.required_attempt_id, execution, request.arguments.job_id)
                if source is None or StopStore(tx).has_pending(execution.flow_id):
                    raise FlowToolRejected(FlowToolErrorKind.AUTHORIZATION, "source_unavailable")
                return source

        return await conversations.read_flow_history(request.query, resolve)

    async def fork_flow(
        self, request: ForkFlowCall, conversations: ConversationService, worker_id: str, epoch: str,
    ) -> FlowCommandOutcome:
        """Authorize the history read and its use, then submit an ordinary creation command."""
        def resolve() -> tuple[int, FlowExecution, str]:
            with self.database.read_snapshot() as tx:
                caller, _ = self._require_source(tx, request, worker_id, epoch)
                return self._fork_source(tx, caller, request.command.flow_id)

        checkout = await asyncio.to_thread(resolve)
        history = await select_history(conversations, request.command, checkout[0])
        if await asyncio.to_thread(resolve) != checkout:
            raise ForkRejected("fork_source_changed")
        if isinstance(history, list):
            return history
        # Avoid submitting a summary Ask when full. Creation rechecks under lock.
        try:
            await asyncio.to_thread(self.flows.check_flow_capacity)
        except FlowQuotaError as exc:
            raise FlowToolRejected(FlowToolErrorKind.CONFLICT, str(exc)) from exc
        command = await summarize(self.database, history)
        command.notify = request.command.notify
        return await asyncio.to_thread(
            self.create_flow, command.to_call(request.arguments, message_id=request.message_id),
            worker_id=worker_id, connection_epoch=epoch, fork=checkout,
        )

    def create_flow(
        self, request: CreateFlowCall, *, worker_id: str, connection_epoch: str,
        matching_backends: Sequence[CodingBackend] = (), fork: tuple[int, FlowExecution, str] | None = None,
    ) -> int:
        """Create a task in the live assignment's repository and return its Flow ID."""
        command = request.command
        with self.database.transaction() as tx:
            caller, _ = self._require_source(tx, request, worker_id, connection_epoch)
            if command.depends_on:
                tx.lock_start_graph(caller.repo, caller.installation_id, exclusive=False)
            tx.lock_workflow(caller.id, share_flow_id=fork[1].flow_id if fork else None)
            caller, job = self._require_source(tx, request, worker_id, connection_epoch)
            backend = None
            if command.model is not None:
                if len(matching_backends) != 1:
                    error = "ambiguous_model" if matching_backends else "model_not_available"
                    raise FlowToolRejected(FlowToolErrorKind.INVALID_REQUEST, error)
                backend = matching_backends[0]
            base_branch = command.base_branch
            base_sha = None
            if fork is not None:
                attempt_id, execution, base_branch = fork
                if self._fork_source(tx, caller, execution.flow_id) != fork:
                    raise ForkRejected("fork_source_changed")
                try:
                    base_sha = AttemptStore(tx).initial_sha(attempt_id, execution)
                except ValueError as exc:
                    raise ForkRejected("invalid_fork_baseline") from exc
            elif base_branch is None:
                delivery = AttemptStore(tx).get_current_attempt(caller).delivery
                if delivery is None:
                    raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "source_branch_unavailable")
                base_branch = delivery.branch
            try:
                created = FlowService(tx).create_flow(
                    caller.repo, None, caller.installation_id, base_branch=base_branch, base_sha=base_sha,
                    task_content=command.task_content, coding_agent=backend, coding_model=command.model,
                    depends_on=command.depends_on, priority=caller.priority or FlowPriority.RESEARCH,
                    turn=_sender(caller, job, request),
                )
            except FlowQuotaError as exc:
                raise FlowToolRejected(FlowToolErrorKind.CONFLICT, str(exc)) from exc
            except InvalidDependency as exc:
                raise FlowToolRejected(FlowToolErrorKind.INVALID_REQUEST, "invalid_dependency") from exc
            if created is None:
                raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "flow_conflict")
            children = dict.fromkeys(child for child in caller.child_flow_ids if child != caller.id)
            FlowStore(tx).set_child_flow_ids(caller.id, [*children, created.id])
            return created.id

    @flow_handler(ConfirmCompletionCall)
    def confirm_completion(
        self, request: ConfirmCompletionCall, worker_id: str, connection_epoch: str,
    ) -> CompletionReceipt:
        target_id = request.command.flow_id
        with self.database.transaction() as tx:
            caller, _ = self._require_source(tx, request, worker_id, connection_epoch)
            locked = tx.lock_workflows([caller.id, target_id])
            caller, job, _ = self.require_coding_workspace(tx, request, worker_id, connection_epoch)
            try:
                receipt, archived = confirm_locked(tx, caller, locked.get(target_id), job.id, request.message_id)
            except PermissionError as exc:
                raise FlowToolRejected(FlowToolErrorKind.AUTHORIZATION, "not the creator") from exc
            except CompletionConflict as exc:
                raise FlowToolRejected(FlowToolErrorKind.CONFLICT, str(exc)) from exc
        if archived:
            self.control.notify_flow_state(archived)
        return receipt

    @flow_handler(SendCodingCommandCall)
    def send_coding_command(
        self, request: SendCodingCommandCall, *, worker_id: str, connection_epoch: str,
    ) -> int:
        """Queue an instruction on the target Flow while the source assignment is active."""
        command = request.command
        with self.database.transaction() as tx:
            # Cross-Flow commands can acquire two different workers in opposite order.
            tx.lock_workers()
            caller, job = self._require_source(tx, request, worker_id, connection_epoch)
            turn = _sender(caller, job, request)
            try:
                ControlService(database=tx).append_agent_task(
                    command.flow_id, command.instruction, turn.request_id, turn=turn,
                )
            except (AgentTaskRejected, FlowReadOnly) as exc:
                raise FlowToolRejected(FlowToolErrorKind.CONFLICT, str(exc)) from exc
            return command.flow_id

    @flow_handler(FlowSearchCall)
    def search(self, request: FlowSearchCall, *, worker_id: str, connection_epoch: str) -> FlowSearchPage:
        """Resolve scope from the live, started delivery coding job in the same snapshot as its page."""
        with self.database.read_snapshot() as tx:
            flow, _ = self._require_source(tx, request, worker_id, connection_epoch)
            page = self.console.using(tx).flows(
                read_scope=self._read_scope(flow), q=request.query.q,
                limit=request.query.limit, cursor=request.query.cursor,
            )
        return FlowSearchPage(
            items=[FlowSearchItem.model_validate(item, from_attributes=True) for item in page.items],
            counts=page.counts, has_more=page.has_more, next_cursor=page.next_cursor,
        )

    async def execute(
        self,
        request: FlowToolRequest,
        *,
        worker_id: str,
        connection_epoch: str,
    ) -> FlowToolResponse:
        """Execute a typed call against the original connection's assignment fences."""
        if request.method != "flow.open_pr":
            return self._error(
                request,
                FlowToolErrorKind.INVALID_REQUEST,
                f"unknown Flow tool: {request.method}",
            )
        async with self._locks.setdefault(request.arguments.flow_id, asyncio.Lock()):
            try:
                result = await self._open_pr(request, worker_id, connection_epoch)
            except FlowToolRejected as exc:
                return self._error(request, exc.kind, str(exc))
            except GitHubError as exc:
                return self._github_error(request, exc)
            return FlowToolResponse(
                **result_header(request.message_id),
                method=request.method,
                call_id=request.arguments.call_id,
                result=result,
            )

    async def _open_pr(
        self,
        request: FlowToolRequest,
        worker_id: str,
        connection_epoch: str,
    ) -> DeliveryReceipt:
        arguments = request.arguments
        if not self.assignments.assignment_active(
            arguments.job_id,
            worker_id,
            arguments.assignment_token,
            connection_epoch,
        ):
            raise FlowToolRejected(
                FlowToolErrorKind.STALE_ASSIGNMENT,
                "Flow tool assignment fence expired",
            )
        flow = self.flows.get_flow(arguments.flow_id)
        job = JobStore(self.database).get_job(arguments.job_id)
        execution = self.flows.get_flow_execution(arguments.flow_id)
        if flow is None or not flow.accepts(JobKind.CODING):
            raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "Flow is not active")
        if (
            job is None
            or job.kind is not JobKind.CODING
            or job.continues_pr
            or job.flow_id != flow.id
            or job.attempt_id != arguments.attempt_id
            or flow.current_attempt_id != arguments.attempt_id
        ):
            raise FlowToolRejected(
                FlowToolErrorKind.STALE_ASSIGNMENT,
                "Flow tool attempt is not current",
            )
        if (
            execution is None
            or execution.released_at is not None
            or execution.worker_id != worker_id
        ):
            raise FlowToolRejected(
                FlowToolErrorKind.STALE_ASSIGNMENT,
                "Flow execution binding does not match worker",
            )
        delivery = self.attempts.get_current_attempt(flow).delivery
        if delivery is None or delivery.base_branch is None:
            raise FlowToolRejected(
                FlowToolErrorKind.CONFLICT,
                "Flow delivery is not prepared",
            )
        if delivery.state in {DeliveryState.CLOSED, DeliveryState.MERGED}:
            raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "PR closed or merged; flow.open_pr is retired")
        if arguments.branch != delivery.branch:
            raise FlowToolRejected(
                FlowToolErrorKind.CONFLICT,
                "worker-verified branch does not match the Flow delivery",
            )
        if arguments.commit_sha != arguments.remote_sha:
            raise FlowToolRejected(
                FlowToolErrorKind.CONFLICT,
                "worker did not verify the pushed commit",
            )
        try:
            intent = OpenPR.model_validate(arguments.arguments)
        except ValueError as exc:
            raise FlowToolRejected(FlowToolErrorKind.INVALID_REQUEST, "invalid open_pr arguments") from exc
        title, body = intent.title, intent.body
        if not title.strip():
            raise FlowToolRejected(FlowToolErrorKind.INVALID_REQUEST, "flow.open_pr title must be a non-empty string")
        selection = intent.review_recipients
        if selection is not None:
            selection = list(dict.fromkeys(selection))
            for ref in selection:
                if ref.startswith("flow:"):
                    target = self.flows.get_flow(int(ref[5:]))
                    if (not target or target.id == flow.id or target.history_only
                            or target.repo != flow.repo or target.installation_id != flow.installation_id):
                        raise FlowToolRejected(FlowToolErrorKind.INVALID_REQUEST, "invalid review Flow")
        if delivery.state != DeliveryState.NONE and selection != delivery.review_recipients:
            raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "review recipients already frozen")
        try:
            call, _ = self.tool_calls.reserve(
                call_id=arguments.call_id,
                flow_id=flow.id,
                attempt_id=arguments.attempt_id,
                job_id=arguments.job_id,
                name=request.method,
                arguments=arguments.arguments,
            )
        except ValueError as exc:
            raise FlowToolRejected(FlowToolErrorKind.CONFLICT, str(exc)) from exc
        if call.response is not None:
            return call.response

        installation_id = flow.installation_id
        if installation_id is None:
            raise FlowToolRejected(
                FlowToolErrorKind.AUTHORIZATION,
                "Flow has no GitHub installation",
            )
        installation = self.github.installation(installation_id)
        remote = await repo_api.fetch_ref(installation, flow.repo, delivery.branch, retry_transient=True)
        if remote.branch != delivery.branch:
            raise FlowToolRejected(
                FlowToolErrorKind.UPSTREAM,
                "GitHub remote returned an unexpected branch",
            )
        if remote.sha != arguments.commit_sha:
            raise FlowToolRejected(
                FlowToolErrorKind.CONFLICT,
                "remote branch SHA does not match the worker-verified commit",
            )
        # The remote read may overlap cancellation or reconnect. Recheck the fence and save
        # both pieces of prepared intent on one connection before acknowledging the tool call.
        with self.database.transaction() as tx:
            attempts_tx = AttemptStore(tx)
            assignments_tx = AssignmentStore(tx)
            current_flow = tx.lock_workflow(flow.id)
            if (
                current_flow is None
                or not current_flow.accepts(JobKind.CODING)
                or current_flow.current_attempt_id != arguments.attempt_id
                or not assignments_tx.assignment_active(
                    arguments.job_id,
                    worker_id,
                    arguments.assignment_token,
                    connection_epoch,
                )
            ):
                raise FlowToolRejected(
                    FlowToolErrorKind.STALE_ASSIGNMENT,
                    "Flow changed during remote verification",
                )
            current_delivery = attempts_tx.get_delivery(flow.id)
            if current_delivery != delivery:
                raise FlowToolRejected(
                    FlowToolErrorKind.CONFLICT,
                    "Flow delivery changed during remote verification",
                )
            if delivery.state is DeliveryState.OPEN:
                if delivery.head_sha != remote.sha:
                    raise FlowToolRejected(
                        FlowToolErrorKind.CONFLICT,
                        "open Flow delivery head does not match the remote branch",
                    )
                prepared_response: DeliveryReceipt = self._delivery_response(delivery)
            else:
                if delivery.state is not DeliveryState.OPENING or delivery.head_sha != remote.sha:
                    delivery.review_recipients = selection
                    delivery.state = DeliveryState.OPENING
                    delivery.head_sha = remote.sha
                    if delivery.title is None:
                        delivery.title = title.strip()
                    if delivery.body is None:
                        delivery.body = self._closing_body(body, flow.issue_number)
                    attempts_tx.update_delivery(delivery)
                prepared_response = PreparedDelivery(
                    status="prepared", head_sha=remote.sha, delivery_version=delivery.version,
                )
            ToolCallStore(tx).complete(arguments.call_id, prepared_response)
        return prepared_response

    @staticmethod
    def _delivery_response(delivery: FlowDelivery) -> OpenedDelivery:
        assert delivery.pr_number is not None and delivery.url is not None
        assert delivery.head_sha is not None
        return OpenedDelivery(pr_number=delivery.pr_number, url=delivery.url,
                              head_sha=delivery.head_sha, delivery_version=delivery.version)

    @staticmethod
    def _closing_body(body: str, issue_number: int | None) -> str:
        if issue_number is None:
            return body
        marker = f"Closes #{issue_number}"
        return body if marker.casefold() in body.casefold() else f"{marker}\n\n{body}".rstrip()

    @staticmethod
    def _github_error(request: FlowToolRequest, error: GitHubError) -> FlowToolResponse:
        kinds = {
            GitHubErrorKind.AUTHENTICATION: FlowToolErrorKind.AUTHORIZATION,
            GitHubErrorKind.PERMISSION: FlowToolErrorKind.AUTHORIZATION,
            GitHubErrorKind.NOT_FOUND: FlowToolErrorKind.NOT_FOUND,
            GitHubErrorKind.CONFLICT: FlowToolErrorKind.CONFLICT,
            GitHubErrorKind.VALIDATION: FlowToolErrorKind.INVALID_REQUEST,
            GitHubErrorKind.RATE_LIMITED: FlowToolErrorKind.RATE_LIMITED,
            GitHubErrorKind.TRANSIENT: FlowToolErrorKind.TRANSIENT,
            GitHubErrorKind.UNEXPECTED_RESPONSE: FlowToolErrorKind.UPSTREAM,
        }
        return FlowToolService._error(
            request,
            kinds[error.kind],
            str(error),
            retryable=error.retryable,
            retry_after=error.retry_after,
        )

    @staticmethod
    def _error(
        request: FlowToolRequest,
        kind: FlowToolErrorKind,
        detail: str,
        *,
        retryable: bool = False,
        retry_after: str | None = None,
    ) -> FlowToolResponse:
        return FlowToolResponse(
            **result_header(request.message_id),
            method=request.method,
            call_id=request.arguments.call_id,
            error=detail,
            error_kind=kind,
            retryable=retryable,
            retry_after=retry_after,
        )
