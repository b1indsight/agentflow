"""Composition root and process-lifetime root lock for a remote worker."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import os
import random
from collections.abc import AsyncIterator, Mapping
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager
from functools import cached_property
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO, Protocol, cast, get_args

from loguru import logger
from pydantic import JsonValue
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from app.communication.dispatch import SessionCallbacks
from app.communication.gateway import Gateway, Registration
from app.communication.requests import ReplyRejected, request_reply
from app.communication.session import Session, SessionClosed, Transport
from app.contracts.catalog import CatalogModel
from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryPage,
    HistoryQuery,
)
from app.contracts.files import FileFailure, decode_file
from app.contracts.protocol.common import (
    ExecutionIdentity,
    StopFence,
    ToolResult,
    call_header,
    message_header,
)
from app.contracts.protocol.execution import (
    AssignmentArguments,
    CodingTask,
    MissingExecution,
    WorkspaceInitTask,
)
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessage, WorkerMessageUnion
from app.contracts.protocol.queries import FileRegister, FileRegistered
from app.contracts.protocol.tools import (
    FORK_TIMEOUT_SECONDS,
    CreateFlowCall,
    FlowCall,
    FlowCommand,
    FlowCommandOutcome,
    FlowCommandResult,
    FlowHistoryCall,
    FlowHistoryPage,
    FlowHistoryQuery,
    FlowHistoryResult,
    FlowInfo,
    FlowInfoCall,
    FlowInfoResult,
    FlowSearchCall,
    FlowSearchPage,
    FlowSearchQuery,
    FlowSearchResult,
    ForkFlowCall,
    GetFlowInfo,
    MergeCall,
    MergeOutcome,
    MergePR,
    MergeResult,
    ReadFile,
    ReadFileCall,
    ReadFileResult,
    RegisterFile,
    RegisterFileCall,
    RegisterFileResult,
    ShareFile,
    ShareFileCall,
    ShareFileResult,
    ShareOutcome,
)
from app.contracts.protocol.workspace import RenewPushCredential, RenewPushCredentialResult
from app.contracts.validation import parse_server_input
from app.domain.inference_models import (
    InferenceCapability,
    InferenceError,
    InferenceFailure,
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import CodingBackend, PushCapability
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.amp.archive import AmpThreadArchives
from app.worker.agents.base import CodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.agents.codex.app_server import CodexAppServerAgent
from app.worker.agents.history_links import link_history
from app.worker.agents.model_catalog import CatalogUnavailable
from app.worker.agents.permissions import FULL_ACCESS
from app.worker.config import WorkerSettings
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.health import HealthFile
from app.worker.state.database import WORKER_ID, KeyValue
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.transfer import WorkerFileService, WorkspaceAccess
from app.worker.transport.business import WorkerBusinessCallbacks
from app.worker.transport.inference import InferenceProtocolError, WorkerInferenceCallbacks
from app.worker.transport.state import WorkerStateCallbacks, control_ack
from app.worker.workspace.credentials import environment_scope, push_redactions
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import VcsVerificationError
from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceOwnershipError

HISTORY_TIMEOUT = 25.0  # Leave time for the reply within the controller's 30-second budget.


class Connection(Protocol):
    async def send(self, data: str) -> None: ...
    async def recv(self) -> str | bytes: ...
    async def close(self, code: int = 1000) -> None: ...


class WebSocketTransport:
    """Map outbound WebSocket IO to the transport shared with the server."""

    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def send_text(self, data: str) -> None:
        await self.connection.send(data)

    async def receive_text(self) -> str:
        try:
            raw = await self.connection.recv()
        except ConnectionClosed as error:
            raise SessionClosed(str(error)) from error
        return raw.decode() if isinstance(raw, bytes) else raw

    async def close(self, code: int = 1000) -> None:
        await self.connection.close(code)


def validate_worker_environment(
    settings: WorkerSettings, source: Mapping[str, str] | None = None
) -> None:
    """Fail closed when a full-access coding agent shares control-plane process secrets."""

    if not settings.trusted_host_execution:
        return
    values = os.environ if source is None else source
    exposed = sorted(key for key, value in values.items() if value and environment_scope(key) == "control")
    if exposed:
        raise RuntimeError(
            "trusted-host CodingAgent cannot start with control-plane secrets in the worker "
            f"environment: {', '.join(exposed)}"
        )


class WorkerStartupError(RuntimeError):
    """Identity or local startup failed and reconnecting would just repeat the error."""


class WorkerRootLock:
    """Prevent two worker processes from mutating the same workspace root."""

    def __init__(self, worker_root: Path, worker_id: str | None = None, *, require_identity: bool = False) -> None:
        self.worker_root = worker_root
        self.worker_id = worker_id
        self._require_identity = require_identity
        self._handle: IO[str] | None = None

    def acquire(self, *, defer_identity: bool = False) -> None:
        if self._handle is not None:
            return
        self.worker_root.mkdir(parents=True, exist_ok=True)
        handle = (self.worker_root / ".worker.lock").open("a+")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            handle.close()
            raise RuntimeError(f"worker root already in use: {self.worker_root}") from exc
        self._handle = handle
        if not defer_identity and (self._require_identity or self.worker_id is not None):
            try:
                self.bind(self.worker_id)
            except BaseException:
                self.release()
                raise

    def bind(self, worker_id: str | None) -> None:
        """Check the configured and persisted identities before initializing a new root."""
        if self.worker_id is not None and self.worker_id != worker_id:
            raise WorkerStartupError("authenticated worker ID does not match the configured identity")
        identity = KeyValue(self.worker_root, WORKER_ID)
        recorded = identity.get()
        if recorded is None:
            if worker_id is None:
                raise WorkerStartupError(f"set AGENTFLOW_WORKER_ID on first startup for {self.worker_root}")
            identity.set(worker_id)
            self.worker_id = worker_id
        elif not recorded.strip():
            raise WorkerStartupError(f"empty worker identity in {self.worker_root}")
        elif worker_id is not None and recorded.strip() != worker_id:
            raise WorkerStartupError(f"worker root belongs to {recorded.strip()}, not {worker_id}: {self.worker_root}")
        else:
            self.worker_id = recorded.strip()

    def release(self) -> None:
        if self._handle is None:
            return
        fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        self._handle.close()
        self._handle = None


class WorkerRuntime:
    """Run a worker with the configured capabilities on a supplied transport or WebSocket."""

    def __init__(self, settings: WorkerSettings, *, agent: CodingAgent | None = None) -> None:
        self.settings = settings
        self._custom_agent = agent is not None
        if agent is not None:
            if agent.trusted_host and not settings.trusted_host_execution:
                raise ValueError("this backend requires trusted-host execution")
            if settings.execute:
                if agent.backend != settings.coding_agent:
                    raise ValueError("agent does not match the configured coding backend")
                self._agents[agent.backend] = agent
            self.coding_agent = agent
        self._shutdown_requested = asyncio.Event()
        self._connection_task: asyncio.Task[None] | None = None
        self.executions: dict[int, WorkerExecution] = {}
        self._changed = asyncio.Event()
        self._initialized = False
        self.gateway = Gateway[ServerMessageUnion, WorkerMessageUnion]()
        self._ready_or_closed = asyncio.Event()
        self._connected = False
        self._registrations = 0

    @cached_property
    def files(self) -> WorkerFileService:
        return WorkerFileService(self.settings.worker_root, lambda: self.workspaces)

    async def read_console_file(self, backend: str, source: dict[str, JsonValue]) -> bytes:
        agent = self._agents.get(backend)
        if agent is None:
            raise FileFailure("file_unreadable")
        return await agent.read_file(source, root=self.settings.worker_root)

    @cached_property
    def root_lock(self) -> WorkerRootLock:
        return WorkerRootLock(self.settings.worker_root, self.settings.worker_id, require_identity=True)

    @property
    def worker_id(self) -> str:
        identity = self.root_lock.worker_id
        if identity is None:
            raise RuntimeError("worker identity has not been loaded from its root")
        return identity

    @cached_property
    def workspaces(self) -> RepositoryWorkspaces:
        return RepositoryWorkspaces(
            self.settings.worker_root, self.worker_id,
            limit=self.settings.worker_repo_workspace_limit,
        )

    @cached_property
    def skills(self) -> SkillService:
        return SkillService.for_pool(self.workspaces)

    @cached_property
    def _agents(self) -> dict[str, CodingAgent]:
        # Coding, inference, history and files share instances; per-run state stays in each call.
        return {
            "agy": AgyAgent(trusted_host=self.settings.trusted_host_execution,
                            permissions=FULL_ACCESS, timeout=self.settings.agy_run_timeout_seconds),
            "codex": CodexAgent(trusted_host=self.settings.trusted_host_execution,
                                permissions=FULL_ACCESS,
                                history_files=self.settings.worker_root / "history-files",
                                timeout=self.settings.codex_run_timeout_seconds),
            "codex-app-server": CodexAppServerAgent(
                trusted_host=self.settings.trusted_host_execution, permissions=FULL_ACCESS,
                history_files=self.settings.worker_root / "history-files",
                timeout=self.settings.codex_run_timeout_seconds,
            ),
            "amp": AmpCodingAgent(trusted_host=self.settings.trusted_host_execution,
                                  permissions=FULL_ACCESS,
                                  history_root=self.settings.worker_root / "amp-history",
                                  timeout=self.settings.amp_run_timeout_seconds),
        }

    def initialize(self) -> None:
        """Load every Flow only while the process owns its root; reconnects keep live owners."""
        if not self.settings.execute or self._initialized:
            return
        self.workspaces.initialize()
        for flow_id in ExecutionState.scan(self.settings.worker_root):
            self.executions[flow_id] = self._create_execution(flow_id)
        self._initialized = True

    @cached_property
    def coding_agent(self) -> CodingAgent:
        return self._agents[self.settings.coding_agent]

    @property
    def registered_coding_agent(self) -> CodingBackend | None:
        """Startup backend advertised on Register; None for non-agent providers like Bub."""
        if self.settings.execute:
            return self.settings.coding_agent
        backend = self.coding_agent.backend
        if backend not in get_args(CodingBackend.__value__):
            return None
        return cast(CodingBackend, backend)

    @property
    def registered_allowed_agents(self) -> tuple[CodingBackend, ...] | None:
        """Authorized coding backends available for coding and/or inference on this worker."""
        default = self.registered_coding_agent
        if default is None:
            return None
        if self._custom_agent and not self.settings.execute:
            return (default,)
        return self.settings.allowed_coding_agents

    async def discover_catalogs(self) -> dict[CodingBackend, list[CatalogModel] | None]:
        """Discover the allowed backends in parallel within the same request deadline."""
        async def discover(backend: CodingBackend) -> list[CatalogModel] | None:
            try:
                models = await self._agents[backend].discover_models()
            except (CatalogUnavailable, TimeoutError):
                return None
            return models if len(models) <= 1024 else None

        backends = self.settings.allowed_coding_agents
        # Both Codex transports use the same binary, credentials and model discovery.
        shared = "codex" in backends and "codex-app-server" in backends
        sources = [b for b in backends if not (shared and b == "codex-app-server")]
        catalogs = dict(zip(sources, await asyncio.gather(*(discover(b) for b in sources)), strict=True))
        if shared:
            catalogs["codex-app-server"] = catalogs["codex"]
        return catalogs

    def _create_execution(self, flow_id: int) -> WorkerExecution:
        state = ExecutionState(self.settings.worker_root, flow_id)

        def observe_session(session_id: str) -> None:
            if state.observed_session_id is None:
                state.observed_session_id = session_id
                self.notify()

        executor = WorkerExecutor(
            self.settings.worker_root,
            self.coding_agent,
            worker_id=self.worker_id, state=state, workspaces=self.workspaces, skills=self.skills,
            allowed_agents={name: self._agents[name] for name in self.settings.allowed_coding_agents},
            renew=self._renew_push_credential, on_session_started=observe_session,
        )
        return WorkerExecution(
            worker_id=self.worker_id, executor=executor, state=state,
            on_change=self.notify, history=self._read_flow_history, search=self._search_flows, command=self._flow_command,
            info=self._get_flow_info, merge=self._merge, transfer=self._transfer_file,
        )

    def lookup_execution(self, job_id: int, token: str | None = None) -> WorkerExecution | None:
        """Resolve immutable job credentials, never a worker-wide current pointer."""
        for execution in self.executions.values():
            record = execution.state.load()
            if record is not None and record.job_id == job_id:
                if token is not None and record.assignment_token != token:
                    raise WorkerProtocolError("execution token does not match its journal")
                return execution
        return None

    def execution_for(self, job_id: int, token: str | None = None) -> WorkerExecution:
        execution = self.lookup_execution(job_id, token)
        if execution is None:
            raise WorkerProtocolError("execution journal is missing")
        return execution

    def missing_stop(self, fence: StopFence) -> MissingExecution:
        owner = self.executions.get(fence.flow_id)
        if owner is not None and owner.state.assignment is not None and owner.state.assignment.job_id == fence.job_id:
            raise ExecutionStateError("accepted assignment lost its journal")
        return MissingExecution(**fence.model_dump(), outcome="not_received")

    def receive(self, assignment: AssignmentArguments) -> WorkerExecution:
        """Validate the supplied concrete location before recording or starting an executor."""
        if not self.settings.execute:
            raise WorkerProtocolError("coding is disabled for this worker")
        execution = self.executions.get(assignment.flow_id)
        if execution is not None:
            record = execution.state.load()
            if record is not None and (record.job_id, record.assignment_token) == (
                assignment.job_id, assignment.assignment_token,
            ):
                agent = None if isinstance(assignment.task, WorkspaceInitTask) else assignment.task.coding_agent
                if record.workspace != assignment.binding or record.coding_agent != agent or (
                    execution.state.assignment is not None and execution.state.assignment != assignment
                ):
                    raise WorkerProtocolError("repeated assignment changed its execution target")
                return execution
        try:
            workspace = self.workspaces.for_assignment(
                assignment.binding, initial=isinstance(assignment.task, WorkspaceInitTask),
            )
        except WorkspaceOwnershipError as error:
            raise WorkerProtocolError("assignment workspace is unavailable or has a stale generation") from error
        for other in self.executions.values():
            record = other.state.load()
            if (other is not execution and record is not None
                    and record.workspace is not None
                    and record.workspace.workspace == workspace.id
                    and other.may_modify_workspace()):
                raise WorkerProtocolError("workspace has another live or unknown execution")
        if execution is None:
            execution = self._create_execution(assignment.flow_id)
        execution.receive(assignment)
        self.executions[assignment.flow_id] = execution
        return execution

    async def read_history(self, query: HistoryQuery) -> HistoryPage:
        """Page native history first, then register destinations only in its outbound copy."""
        if not self.settings.execute:
            return HistoryPage(session_id=query.session_id, status="unsupported")
        deadline = asyncio.get_running_loop().time() + HISTORY_TIMEOUT
        backend = "amp" if query.session_id.startswith("T-") else "codex"
        if query.session_id.startswith("agy-"):
            backend = "agy"
        source = self._agents[backend]
        # History requests identify a session, not an assignment. Mask every token the
        # worker still holds without sharing mutable executor state with the reader thread.
        scope = push_redactions.set({token for execution in self.executions.values()
                                     for token in execution.state.push_tokens}) if backend == "codex" else None
        try:
            async with asyncio.timeout_at(deadline):
                page = await asyncio.to_thread(source.read_history, query)
        except TimeoutError:
            raise ConversationFailure("query_timeout") from None
        finally:
            if scope is not None:
                push_redactions.reset(scope)
        if query.read_only:
            # No attachment publication, file capabilities or raw tool payloads on this wire.
            for item in page.items:
                if item.public_role is None:
                    item.content = ConversationContent()
                if item.call_id:
                    item.call_id = hashlib.sha256(item.call_id.encode()).hexdigest()
            return page

        return await self._publish_history(page, backend, query.session_id, deadline)

    def inference_capability(self) -> InferenceCapability | None:
        """Describe the authorized backend; actual execution checks native prerequisites."""
        if self.coding_agent.trusted_host is False:
            return None
        return InferenceCapability(adapter_version=self.coding_agent.adapter_version)

    async def infer(
        self, task: InferenceTask, *, coding_agent: CodingBackend | None = None,
        model: str | None = None, effort: str | None = None,
    ) -> InferenceOutput:
        """Adapt the external inference contract to the authorized coding agent's start API."""
        if coding_agent is None or coding_agent == self.registered_coding_agent:
            agent = self.coding_agent
        else:
            allowed = self.registered_allowed_agents or ()
            if coding_agent not in allowed:
                raise InferenceError(InferenceFailure(code="configuration"), backend=f"{coding_agent}/v1")
            agent = self._agents[coding_agent]
        adapter_version = agent.adapter_version
        if self.inference_capability() is None or agent.trusted_host is False:
            raise InferenceError(InferenceFailure(code="configuration"), backend=adapter_version)
        validate_worker_environment(self.settings)  # Library callers need not have entered run().
        with ExitStack() as cleanup:
            cwd = (self.workspaces.inference_path if self.settings.execute else
                   Path(cleanup.enter_context(TemporaryDirectory(prefix="agentflow-infer-"))))
            result = await agent.start(
                task.messages, cwd, output_schema=task.output_schema,
                context=None, model=model, effort=effort,
                max_output_bytes=task.max_output_bytes, timeout_seconds=task.timeout_seconds,
            )
        if result.exit_code != 0 or result.failure_kind is not None:
            raise InferenceError(InferenceFailure(
                code="execution_timeout" if result.failure_kind == "timeout"
                else result.failure_kind or "backend_error",
                retry_after_seconds=result.retry_after_seconds,
            ), backend=adapter_version)
        return InferenceOutput(
            request_id=task.request_id, request_digest=task.digest, text=result.last_message,
            adapter_version=adapter_version, model=result.model,
        )

    async def _request_server[R: ToolResult](
        self,
        call: RenewPushCredential | FlowCall | FileRegister,
        reply_type: type[R],
        *,
        timeout: float,
        registration: Registration[ServerMessageUnion, WorkerMessageUnion] | None = None,
    ) -> R:
        target = self.gateway.get("server") if registration is None else registration
        if not self._connected or target is None:
            raise SessionClosed("worker is not connected")
        message = WorkerMessage(**message_header(target.session.epoch), control=None, payload=[call])
        response, _ = await request_reply(target, call, reply_type, message, timeout=timeout)
        return response

    async def _renew_push_credential(self, assignment: AssignmentArguments) -> PushCapability:
        """Use only the live execution and connection; a failed renewal is never replayed."""
        registration = self.gateway.get("server")
        execution = self.executions.get(assignment.flow_id)
        if registration is None or execution is None or execution.lease() is not assignment:
            raise VcsVerificationError("capability", "push credential renewal unavailable")
        call = RenewPushCredential(
            **call_header(), method="worker.renew_push_credential",
            arguments=ExecutionIdentity(job_id=assignment.job_id, assignment_token=assignment.assignment_token),
        )
        try:
            # Share the renewal deadline with any remaining reconnect writes.
            timeout = 25.0
            if not self._connected:
                loop = asyncio.get_running_loop()
                deadline = loop.time() + timeout
                async with asyncio.timeout_at(deadline):
                    await self._ready_or_closed.wait()
                timeout = deadline - loop.time()
                if (timeout <= 0 or not self._connected or self.gateway.get("server") is not registration
                        or execution.lease() is not assignment):
                    raise SessionClosed("renewal connection or execution expired")
            response = await self._request_server(
                call, RenewPushCredentialResult, timeout=timeout, registration=registration,
            )
        except (TimeoutError, SessionClosed, ReplyRejected):
            raise VcsVerificationError("capability", "push credential renewal unavailable") from None
        if (response.secret is None or execution.lease() is not assignment
                or self.gateway.get("server") is not registration):
            raise VcsVerificationError("capability", "push credential renewal denied")
        return response.secret

    async def _read_flow_history(
        self, identity: ExecutionIdentity, query: FlowHistoryQuery,
    ) -> FlowHistoryPage:
        call = FlowHistoryCall(**call_header(), method="flow.read_flow_history", arguments=identity, query=query)
        response = await self._flow_request(call, FlowHistoryResult)
        assert response.page is not None
        return response.page

    async def _search_flows(
        self, identity: ExecutionIdentity, query: FlowSearchQuery,
    ) -> FlowSearchPage:
        """Bind the read to one registered session, just like file registration; never replay it."""
        call = FlowSearchCall(
            **call_header(), method="flow.search_flows", arguments=identity, query=query,
        )
        response = await self._flow_request(call, FlowSearchResult)
        assert response.page is not None
        return response.page

    async def _flow_command(self, identity: ExecutionIdentity, command: FlowCommand) -> FlowCommandOutcome:
        response = await self._flow_request(command.to_call(identity), FlowCommandResult)
        if response.completion is not None:
            return response.completion
        if response.flow_id is not None:
            return response.flow_id
        assert response.candidates is not None
        return response.candidates

    async def _get_flow_info(self, identity: ExecutionIdentity, query: GetFlowInfo) -> FlowInfo:
        call = FlowInfoCall(**call_header(), method="flow.get_flow_info", arguments=identity, query=query)
        response = await self._flow_request(call, FlowInfoResult)
        assert response.info is not None
        return response.info

    async def _merge(self, identity: ExecutionIdentity, query: MergePR) -> MergeOutcome:
        call = MergeCall(**call_header(), method="flow.merge_pr", arguments=identity, query=query)
        response = await self._flow_request(call, MergeResult)
        assert response.result is not None
        return response.result

    async def _flow_request[R: (
        ShareFileResult, ReadFileResult, FlowSearchResult, FlowHistoryResult, FlowInfoResult, FlowCommandResult, MergeResult,
    )](
        self, call: FlowCall, reply_type: type[R],
    ) -> R:
        try:
            # Model discovery and Flow information lookups can each take up to 30 seconds.
            discover = isinstance(call, CreateFlowCall) and call.command.model is not None
            if isinstance(call, (ForkFlowCall, MergeCall)):
                timeout = FORK_TIMEOUT_SECONDS + 5.0
            else:
                timeout = 40.0 if discover or isinstance(call, (FlowInfoCall, FlowHistoryCall, ReadFileCall)) else 10.0
            response = await self._request_server(call, reply_type, timeout=timeout)
        except TimeoutError:
            raise WorkerProtocolError("Flow tool timed out") from None
        except SessionClosed:
            raise WorkerProtocolError("Flow tool unavailable") from None
        except ReplyRejected:
            raise WorkerProtocolError("Invalid Flow tool response") from None
        if response.error is not None:
            raise WorkerProtocolError(response.error)
        return response

    @asynccontextmanager
    async def _registration(self) -> AsyncIterator[Registration[ServerMessageUnion, WorkerMessageUnion]]:
        connection = self.gateway.get("server")
        if not self.settings.execute or not self._connected or connection is None:
            raise FileFailure("worker_unavailable")
        if self._registrations >= 4:
            raise FileFailure("query_busy")
        self._registrations += 1
        try:
            connection.session.check_request()
            async with asyncio.timeout(10):
                yield connection
        except TimeoutError:
            raise FileFailure("query_timeout") from None
        except SessionClosed:
            raise FileFailure("worker_unavailable") from None
        except ReplyRejected:
            raise FileFailure("invalid_response") from None
        finally:
            self._registrations -= 1

    async def register_file(
        self, source: Path | str, backend: str | None = None, *, session_id: str | None = None,
    ) -> str:
        """Publish a console link without granting workspace access."""
        async with self._registration() as connection:
            owner = backend or self.settings.coding_agent
            handle = await self._agents[owner].register_file(source, self.files, session_id=session_id)
            call = FileRegister(**call_header(), method="server.file_register", file_id=handle)
            result = await self._request_server(call, FileRegistered, timeout=10, registration=connection)
            if result.error is not None:
                raise FileFailure(result.error)
            assert result.link is not None
            return result.link

    async def _publish_history(self, page: HistoryPage, backend: str, session_id: str, deadline: float) -> HistoryPage:
        async def register(path: Path | str, owner: str) -> str:
            if isinstance(path, Path) and not path.is_absolute():
                return await self.register_file(path, owner, session_id=session_id)
            return await self.register_file(path, owner)

        return await link_history(page, register, backend=backend, deadline=deadline)

    async def _transfer_file(
        self, identity: ExecutionIdentity, query: ReadFile | RegisterFile | ShareFile,
    ) -> dict[str, object]:
        """Dispatch MCP tools under one live coding assignment."""
        execution = self.lookup_execution(identity.job_id, identity.assignment_token)
        assignment = execution.lease() if execution else None
        if not execution or not assignment or not isinstance(assignment.task, CodingTask):
            raise WorkerProtocolError("inactive coding assignment")
        access = WorkspaceAccess(assignment.binding, assignment.task.attempt_id, lambda: execution.lease() is assignment)

        async def authorize(request: ShareFile) -> ShareOutcome:
            call = ShareFileCall(**call_header(), arguments=identity, method="flow.share_file", query=request)
            shared = await self._flow_request(call, ShareFileResult)
            assert shared.outcome is not None
            return shared.outcome

        try:
            if isinstance(query, ShareFile):
                outcome = await self.files.share(access, query, authorize)
                return outcome.model_dump(exclude_none=True)
            if isinstance(query, RegisterFile):
                async with self._registration() as connection:
                    handle = await self.files.register(query.path, access)
                    register = RegisterFileCall(**call_header(), arguments=identity, method="flow.register_file",
                                                file_id=handle)
                    result = await self._request_server(register, RegisterFileResult, timeout=10, registration=connection)
                    if result.error is not None:
                        raise FileFailure(result.error)
                    assert result.file_ref is not None
                    return {"file_ref": result.file_ref}
            call = ReadFileCall(**call_header(), arguments=identity, method="flow.read_file", file_ref=query.file_ref)
            response = await self._flow_request(call, ReadFileResult)
            assert response.content_base64 is not None
            return await self.files.receive(access, decode_file(response.content_base64))
        except FileFailure as exc:
            raise WorkerProtocolError(exc.code) from None

    def notify(self) -> None:
        self._changed.set()

    async def wait_changed(self) -> None:
        """One readiness observer covers all executions, independent of their count."""
        await self._changed.wait()
        self._changed.clear()

    async def _run_connections(self, transport: Transport | None = None) -> None:
        """Serve the supplied connection once, or authenticate and reconnect over WebSocket."""
        if transport is not None:
            self._connection_task = asyncio.current_task()
            try:
                await self._serve_connection(transport)
            except SessionClosed:
                pass  # The host owns reconnection for a supplied transport.
            finally:
                self._connection_task = None
            return
        settings = self.settings
        if settings.serve_ws_url is None or settings.worker_token is None:
            raise ValueError("run() requires a transport when no WebSocket is configured")
        delay = settings.reconnect_min_backoff
        try:
            while not self._shutdown_requested.is_set():
                try:
                    async with connect(
                        settings.serve_ws_url,
                        max_size=16 * 1024 * 1024,
                        additional_headers={
                            "Authorization": f"Bearer {settings.worker_token.get_secret_value()}",
                        },
                    ) as connection:
                        if self._shutdown_requested.is_set():
                            break
                        response = connection.response
                        ids = response.headers.get_all("X-FlowTool-Worker-ID") if response else []
                        if len(ids) != 1 or not ids[0].strip():
                            raise WorkerStartupError("missing or ambiguous worker ID in WebSocket handshake")
                        try:
                            self.root_lock.bind(ids[0])
                        except WorkerStartupError:
                            raise
                        except Exception as error:
                            raise WorkerStartupError("cannot load worker identity") from error
                        delay = settings.reconnect_min_backoff
                        self._connection_task = asyncio.create_task(
                            self._serve_connection(WebSocketTransport(connection))
                        )
                        await self._connection_task
                except (asyncio.CancelledError, WorkerStartupError):
                    raise
                except Exception as error:  # noqa: BLE001 — reconnect after protocol/transport loss.
                    jitter = random.uniform(
                        1 - settings.reconnect_jitter, 1 + settings.reconnect_jitter
                    )
                    wait = delay * jitter
                    logger.warning("worker connection lost; retrying in {:.2f}s: {}", wait, error)
                    try:
                        await asyncio.wait_for(self._shutdown_requested.wait(), timeout=wait)
                    except TimeoutError:
                        delay = min(delay * 2, settings.reconnect_max_backoff)
        finally:
            if self._connection_task is not None:
                self._connection_task.cancel()
                await asyncio.gather(self._connection_task, return_exceptions=True)
                self._connection_task = None

    async def _serve_connection(self, transport: Transport) -> None:
        try:
            self.initialize()
        except Exception as error:
            # Retrying a broken local journal as a network failure can hide startup errors indefinitely.
            raise WorkerStartupError("cannot initialize worker root") from error
        session = Session[ServerMessageUnion, WorkerMessageUnion](
            transport,
            parse=parse_server_input,
            make_ack=control_ack,
        )
        async with AsyncExitStack() as cleanup:
            try:
                inference = WorkerInferenceCallbacks(
                    session=session, inference=self, ready=lambda: state.ready,
                )
                state = WorkerStateCallbacks(
                    worker_id=self.worker_id, session=session, runtime=self,
                    on_ready=self._set_connected, inference=self.inference_capability(),
                    inference_callbacks=inference,
                )
                callbacks: list[SessionCallbacks[ServerMessageUnion]] = [state, inference]
                if self.settings.execute:
                    business = WorkerBusinessCallbacks(
                        session=session, runtime=self, ready=lambda: state.ready,
                    )
                    archives = AmpThreadArchives(session, ready=lambda: state.ready)
                    callbacks.extend((business, archives))
                    cleanup.push_async_callback(business.aclose)
                cleanup.push_async_callback(inference.aclose)
                cleanup.push_async_callback(state.aclose)
            except BaseException:
                await session.close()
                raise
            try:
                await self.gateway.serve("server", session, *callbacks, replace=False)
            except InferenceProtocolError as error:
                raise WorkerProtocolError(str(error)) from error

    def _set_connected(self, connected: bool) -> None:
        self._connected = connected
        self._ready_or_closed.set()
        if not connected:
            self._ready_or_closed = asyncio.Event()

    async def run(self, transport: Transport | None = None) -> None:
        """Serve one supplied connection, or reconnect over the configured WebSocket until stopped."""
        validate_worker_environment(self.settings)
        health_task = None
        use_root = transport is None or self.settings.execute or self.settings.worker_id is None
        if use_root:
            # A standalone worker learns its identity only from the authenticated handshake.
            self.root_lock.acquire(defer_identity=transport is None and self.settings.serve_ws_url is not None)
        if self.settings.worker_status_path:
            health_task = asyncio.create_task(self._report_health())
        communication = asyncio.create_task(self._run_connections(transport))
        cancelled = False
        try:
            await asyncio.shield(communication)
        except asyncio.CancelledError:
            cancelled = True
        finally:
            self.gateway.seal()
            if not communication.done() and not communication.cancelling():
                communication.cancel()
            try:
                # Join communication before execution cleanup; repeated process cancellation
                # must not interrupt either join and release the root while children are alive.
                while not communication.done():
                    try:
                        await asyncio.shield(communication)
                    except asyncio.CancelledError:
                        cancelled = True
                if not communication.cancelled():
                    communication.result()
            finally:
                try:
                    try:
                        await self.gateway.close()
                    finally:
                        cleanup = asyncio.gather(
                            *(execution.shutdown() for execution in self.executions.values()),
                            return_exceptions=True,
                        )
                        while not cleanup.done():
                            try:
                                await asyncio.shield(cleanup)
                            except asyncio.CancelledError:
                                cancelled = True
                        outcomes = cleanup.result()
                        failures = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
                        if failures:
                            raise BaseExceptionGroup("worker execution cleanup failed", failures)
                except asyncio.CancelledError:
                    cancelled = True
                finally:
                    try:
                        if health_task is not None:
                            health_task.cancel()
                            await asyncio.gather(health_task, return_exceptions=True)
                    finally:
                        if use_root:
                            self.root_lock.release()
        if cancelled and not self._shutdown_requested.is_set():
            raise asyncio.CancelledError

    async def _report_health(self) -> None:
        assert self.settings.worker_status_path is not None
        marker = HealthFile(self.settings.worker_status_path)
        try:
            while True:
                marker.write(self._connected)
                await asyncio.sleep(5)
        finally:
            marker.write(False)

    def stop(self) -> None:
        """Request shutdown from the worker's event loop; await run() to finish cleanup."""
        self._shutdown_requested.set()
        self._set_connected(False)
        self.gateway.seal()
        if self._connection_task is not None and not self._connection_task.cancelling():
            self._connection_task.cancel()
