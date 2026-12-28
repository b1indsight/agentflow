"""Composition root and process-lifetime root lock for a remote worker."""

from __future__ import annotations

import asyncio
import fcntl
import os
from collections.abc import Mapping
from contextlib import AsyncExitStack, ExitStack
from functools import cached_property
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO, cast

from pydantic import JsonValue, ValidationError

from app.communication.dispatch import SessionCallbacks
from app.communication.gateway import Gateway
from app.communication.session import Session, Transport
from app.contracts.catalog import CatalogModel
from app.contracts.conversation import ConversationFailure, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.contracts.protocol.common import StopArguments
from app.contracts.protocol.execution import (
    AssignmentArguments,
    MissingExecution,
    WorkspaceInitTask,
)
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.domain.ask import (
    AskError,
    AskFailure,
    InferenceCapability,
)
from app.domain.models import CODING_BACKENDS, CodingBackend, PushCapability
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.base import CodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.agents.history_links import read_history
from app.worker.agents.history_store import HistoryStore
from app.worker.agents.model_catalog import CatalogUnavailable
from app.worker.async_utils import shield_join
from app.worker.config import WorkerSettings
from app.worker.errors import VcsVerificationError, WorkerProtocolError, WorkerStartupError
from app.worker.execution.ask import AskRunner
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.health import HealthFile
from app.worker.native_history import HistoryQuery as NativeHistoryQuery
from app.worker.permissions import FULL_ACCESS
from app.worker.state.database import WORKER_ID, KeyValue
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.state.record import ExecutionRecord
from app.worker.state.sessions import attempt_session
from app.worker.transfer import WorkerFileService
from app.worker.transport.business import WorkerBusinessCallbacks
from app.worker.transport.client import (
    WebSocketConfig,
    WebSocketTransport,  # noqa: F401 -- compatibility re-export
    WorkerTransportClient,
)
from app.worker.transport.state import WorkerStateCallbacks
from app.worker.transport.workspace import WorkerWorkspaceCallbacks
from app.worker.workspace.credentials import environment_scope
from app.worker.workspace.skill import SkillService
from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceOwnershipError

HISTORY_TIMEOUT = 25.0  # Leave time for the reply within the controller's 30-second budget.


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


class WorkerRootLock:
    """Prevent two worker processes from mutating the same workspace root."""

    def __init__(self, worker_root: Path, worker_id: str | None = None) -> None:
        self.worker_root = worker_root
        self.worker_id = worker_id
        self._handle: IO[str] | None = None

    @property
    def locked(self) -> bool:
        return self._handle is not None

    def acquire(self, *, bind_identity: bool | None = None) -> None:
        """Lock the worker root and bind its identity unless deferred or omitted."""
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
        should_bind = (self.worker_id is not None) if bind_identity is None else bind_identity
        if should_bind:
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
    """Composition root and execution/capability registry for a worker process."""

    def __init__(self, settings: WorkerSettings, *, agent: CodingAgent | None = None) -> None:
        self.settings = settings
        self.asks = AskRunner(self._ask_context)
        self._custom_agent = agent is not None
        if agent is not None:
            if agent.trusted_host and not settings.trusted_host_execution:
                raise ValueError("this backend requires trusted-host execution")
            if settings.execute:
                if agent.backend != settings.coding_agent:
                    raise ValueError("agent does not match the configured coding backend")
                self._agents[agent.backend] = agent
            self.coding_agent = agent
        self.executions: dict[int, WorkerExecution] = {}
        self._changed = asyncio.Event()
        self._initialized = False
        self._pinned_root: tuple[str, int, int] | None = None
        self.transport = WorkerTransportClient(execute=settings.execute, files=lambda: self.files)

    @property
    def connected(self) -> bool:
        return self.transport.connected

    @property
    def gateway(self) -> Gateway[ServerMessageUnion, WorkerMessageUnion]:
        return self.transport.gateway

    @cached_property
    def files(self) -> WorkerFileService:
        return WorkerFileService(self.settings.worker_root, lambda: self.workspaces)

    @cached_property
    def history_store(self) -> HistoryStore:
        """Share attachment registration and the local history store across coding turns and imports."""
        return HistoryStore(self.settings.worker_root, self.files)

    async def read_console_file(self, backend: str, source: dict[str, JsonValue]) -> bytes:
        agent = self._agents.get(backend)
        if agent is None:
            raise FileFailure("file_unreadable")
        return await agent.read_file(source, root=self.settings.worker_root)

    @cached_property
    def root_lock(self) -> WorkerRootLock:
        return WorkerRootLock(self.settings.worker_root, self.settings.worker_id)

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
            budget_bytes=self.settings.worker_workspace_budget_bytes,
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
                                history_store=self.history_store,
                                timeout=self.settings.codex_run_timeout_seconds),
            "amp": AmpCodingAgent(trusted_host=self.settings.trusted_host_execution,
                                  permissions=FULL_ACCESS,
                                  history_root=self.settings.worker_root / "amp-history",
                                  timeout=self.settings.amp_run_timeout_seconds),
        }

    def _verify_root_identity(self) -> None:
        expected = self._pinned_root or next(
            (e.state.pinned_root for e in self.executions.values() if e.state.pinned_root is not None),
            None,
        )
        if expected is not None:
            ExecutionState.root_identity(self.settings.worker_root, expected)
            self._pinned_root = expected

    def initialize(self) -> None:
        """Load every Flow only while the process owns its root; reconnects keep live owners."""
        if not self.settings.execute or self._initialized:
            return
        self._pinned_root = ExecutionState.root_identity(self.settings.worker_root)
        self.workspaces.initialize()
        for flow_id in ExecutionState.scan(self.settings.worker_root):
            self.executions[flow_id] = self._create_execution(flow_id)
        self._initialized = True

    def _initialize_for_connection(self) -> None:
        try:
            self.initialize()
        except Exception as error:
            # Retrying a broken local journal as a network failure can hide startup errors indefinitely.
            raise WorkerStartupError("cannot initialize worker root") from error

    def _bind_handshake(self, worker_id: str) -> None:
        try:
            self.root_lock.bind(worker_id)
        except WorkerStartupError:
            raise
        except Exception as error:
            raise WorkerStartupError("cannot load worker identity") from error
        self._initialize_for_connection()

    def _websocket_config(self) -> WebSocketConfig | None:
        settings = self.settings
        if settings.serve_ws_url is None or settings.worker_token is None:
            return None
        return WebSocketConfig(
            url=settings.serve_ws_url,
            token=settings.worker_token,
            min_backoff=settings.reconnect_min_backoff,
            max_backoff=settings.reconnect_max_backoff,
            jitter=settings.reconnect_jitter,
        )

    def _build_callbacks(
        self,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        cleanup: AsyncExitStack,
    ) -> list[SessionCallbacks[ServerMessageUnion]]:
        connection = self.transport.connection
        workspace = (
            WorkerWorkspaceCallbacks(
                session=session,
                workspaces=self.workspaces,
                skills=self.skills,
                worker_root=self.settings.worker_root,
                connection=connection,
            )
            if self.settings.execute
            else None
        )
        state = WorkerStateCallbacks(
            worker_id=self.worker_id,
            session=session,
            runtime=self,
            connection=connection,
            inference=self.inference_capability(),
            workspace=workspace,
        )
        callbacks: list[SessionCallbacks[ServerMessageUnion]] = [state]
        if workspace is not None:
            business = WorkerBusinessCallbacks(
                session=session, runtime=self, connection=connection,
            )
            callbacks.extend((workspace, business))
            cleanup.push_async_callback(business.aclose)
            cleanup.push_async_callback(workspace.aclose)
        cleanup.push_async_callback(state.aclose)
        return callbacks

    async def _serve_connection(self, transport: Transport) -> None:
        """Internal single-connection entry enforcing runtime environment and root-lock checks."""
        validate_worker_environment(self.settings)
        if self.settings.execute and not self.root_lock.locked:
            raise WorkerStartupError("worker root lock must be held before serving a connection")
        self._initialize_for_connection()
        await self.transport.serve(transport, self._build_callbacks)

    async def _run_connections(self, transport: Transport | None = None) -> None:
        """Internal reconnect loop entry enforcing runtime environment and root-lock checks."""
        validate_worker_environment(self.settings)
        if (self.settings.execute or transport is None) and not self.root_lock.locked:
            raise WorkerStartupError("worker root lock must be held before serving a connection")
        await self._start_transport(transport)

    @cached_property
    def coding_agent(self) -> CodingAgent:
        return self._agents[self.settings.coding_agent]

    @property
    def registered_coding_agent(self) -> CodingBackend | None:
        """Startup backend advertised on Register; None for non-agent providers like Bub."""
        if self.settings.execute:
            return self.settings.coding_agent
        backend = self.coding_agent.backend
        if backend not in CODING_BACKENDS:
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
        return dict(zip(backends, await asyncio.gather(*(discover(b) for b in backends)), strict=True))

    async def _renew_push_credential(self, assignment: AssignmentArguments) -> PushCapability:
        assert assignment.flow_id is not None
        execution = self.executions.get(assignment.flow_id)
        if execution is None:
            raise VcsVerificationError("capability", "push credential renewal unavailable")
        return await self.transport.renew_push_credential(
            assignment, is_active=lambda: execution.lease() is assignment,
        )

    @cached_property
    def executor(self) -> WorkerExecutor:
        return WorkerExecutor(
            self.coding_agent, workspaces=self.workspaces, skills=self.skills,
            allowed_agents={name: self._agents[name] for name in self.settings.allowed_coding_agents},
            renew=self._renew_push_credential, asks=self.asks,
        )

    def _create_execution(self, flow_id: int) -> WorkerExecution:
        state = ExecutionState(self.settings.worker_root, flow_id)
        return WorkerExecution(
            worker_id=self.worker_id, executor=self.executor, state=state,
            on_change=self.notify, dispatch_live=self.transport.dispatch_live,
        )

    def _load_matching(
        self, execution: WorkerExecution, job_id: int, token: str,
    ) -> tuple[WorkerExecution, ExecutionRecord] | None:
        record = execution.state.load()
        if record is None or record.job_id != job_id:
            return None
        if record.assignment_token != token:
            raise WorkerProtocolError("execution token does not match its journal")
        return execution, record

    def _match(self, job_id: int, token: str) -> tuple[WorkerExecution, ExecutionRecord] | None:
        """Resolve immutable job credentials, never a worker-wide current pointer."""
        for execution in self.executions.values():
            assignment = execution.state.assignment
            if assignment is not None and assignment.job_id == job_id:
                matched = self._load_matching(execution, job_id, token)
                if matched is not None:
                    return matched
        self._verify_root_identity()
        flow_id = ExecutionState.flow_for_job(self.settings.worker_root, job_id)
        if flow_id is None:
            return None
        owner = self.executions.get(flow_id)
        return self._load_matching(owner, job_id, token) if owner is not None else None

    def lookup_execution(self, job_id: int, token: str) -> WorkerExecution | None:
        match = self._match(job_id, token)
        return match[0] if match else None

    def execution_for(self, job_id: int, token: str) -> tuple[WorkerExecution, ExecutionRecord]:
        """Use the validated journal only within this synchronous transition."""
        execution = self._match(job_id, token)
        if execution is None:
            raise WorkerProtocolError("execution journal is missing")
        return execution

    def missing_stop(self, fence: StopArguments) -> MissingExecution:
        owner = self.executions.get(fence.flow_id) if fence.flow_id is not None else None
        if owner is not None and owner.state.assignment is not None and owner.state.assignment.job_id == fence.job_id:
            raise ExecutionStateError("accepted assignment lost its journal")
        return MissingExecution(**fence.model_dump(), outcome="not_received")

    def receive(self, assignment: AssignmentArguments) -> tuple[WorkerExecution, ExecutionRecord]:
        """Validate the supplied concrete location before recording or starting an executor."""
        if assignment.flow_id is None:
            local = WorkerExecution(
                worker_id=self.settings.worker_id or "local", executor=WorkerExecutor(asks=self.asks),
                state=ExecutionState(self.settings.worker_root, None),
                on_change=self.notify,
            )
            return local, local.receive(assignment)
        if not self.settings.execute:
            raise WorkerProtocolError("coding is disabled for this worker")
        assert assignment.flow_id is not None
        execution = self.executions.get(assignment.flow_id)
        previous = execution.state.load() if execution else None
        if execution and previous and (previous.job_id, previous.assignment_token) == (
            assignment.job_id, assignment.assignment_token,
        ):
            agent = None if isinstance(assignment.task, WorkspaceInitTask) else assignment.task.coding_agent
            if previous.workspace != assignment.binding or previous.coding_agent != agent or (
                execution.state.assignment is not None and execution.state.assignment != assignment
            ):
                raise WorkerProtocolError("repeated assignment changed its execution target")
            return execution, previous
        try:
            workspace = self.workspaces.for_assignment(
                assignment.binding, initial=isinstance(assignment.task, WorkspaceInitTask),
            )
        except WorkspaceOwnershipError as error:
            raise WorkerProtocolError("assignment workspace is unavailable or has a stale generation") from error
        for other in self.executions.values():
            if other is execution or not other.has_active_task:
                continue
            other_assignment = other.state.assignment
            if other_assignment is not None:
                if other_assignment.binding.workspace == workspace.id:
                    raise WorkerProtocolError("workspace has another live or unknown execution")
                continue
            record = other.state.load()
            if record is not None and record.workspace is not None and record.workspace.workspace == workspace.id:
                raise WorkerProtocolError("workspace has another live or unknown execution")
        self._verify_root_identity()
        if ExecutionState.has_unsettled_workspace(
            self.settings.worker_root, workspace.id, exclude_flow=assignment.flow_id,
        ):
            raise WorkerProtocolError("workspace has another live or unknown execution")
        if execution is None:
            execution = self._create_execution(assignment.flow_id)
        record = execution.receive(assignment, previous)
        self.executions[assignment.flow_id] = execution
        return execution, record

    async def read_history(self, query: HistoryQuery) -> HistoryPage:
        """Supply the shared history reader with the current credentials and file operations."""
        if not self.settings.execute:
            return HistoryPage(attempt_id=query.attempt_id, status="unsupported")
        # Codex records are independently readable by Attempt, including imported history.
        sid = await asyncio.to_thread(attempt_session, self.settings.worker_root, query.attempt_id)
        try:
            native = NativeHistoryQuery(session_id=sid, **query.model_dump())
        except ValidationError:
            raise ConversationFailure("history_unreadable") from None
        deadline = asyncio.get_running_loop().time() + HISTORY_TIMEOUT

        async def register(path: Path | str, owner: str) -> str:
            if isinstance(path, Path) and await asyncio.to_thread(self.files.requires_session, path):
                return await self.register_file(path, owner, session_id=sid)
            return await self.register_file(path, owner)

        page = await read_history(
            native, self._agents, deadline=deadline, register=register, publish=self.publish_files,
            push_tokens={token for execution in self.executions.values() for token in execution.state.push_tokens},
        )

        return page.for_attempt(native)

    async def archive_session(self, session_id: str) -> bool:
        return await AmpCodingAgent.archive_thread(session_id)

    def inference_capability(self) -> InferenceCapability | None:
        """Describe the authorized backend; actual execution checks native prerequisites."""
        if self.coding_agent.trusted_host is False:
            return None
        return InferenceCapability(adapter_version=self.coding_agent.adapter_version)

    def _ask_context(self, cleanup: ExitStack, coding_agent: CodingBackend | None) -> tuple[CodingAgent, Path]:
        """Authorize a repository-free backend and allocate its directory for this invocation."""
        if coding_agent is None or coding_agent == self.registered_coding_agent:
            agent = self.coding_agent
        else:
            allowed = self.registered_allowed_agents or ()
            if coding_agent not in allowed:
                raise AskError(AskFailure(code="configuration"), backend=f"{coding_agent}/v1")
            agent = self._agents[coding_agent]
        adapter_version = agent.adapter_version
        if self.inference_capability() is None or agent.trusted_host is False:
            raise AskError(AskFailure(code="configuration"), backend=adapter_version)
        validate_worker_environment(self.settings)  # Library callers need not have entered run().
        cwd = (self.workspaces.inference_path if self.settings.execute else
               Path(cleanup.enter_context(TemporaryDirectory(prefix="agentflow-infer-"))))
        return agent, cwd

    async def register_file(
        self, source: Path | str, backend: str | None = None, *, session_id: str | None = None,
    ) -> str:
        """Publish a console link without granting workspace access."""
        owner = backend or self.settings.coding_agent
        return await self.transport.register_file(
            lambda: self._agents[owner].register_file(source, self.files, session_id=session_id)
        )

    async def publish_files(self, handle: str) -> str:
        """Register one local handle with the controller and return its public link."""
        return await self.transport.publish_files(handle)

    def notify(self) -> None:
        self._changed.set()

    async def wait_changed(self) -> None:
        """One readiness observer covers all executions, independent of their count."""
        await self._changed.wait()
        self._changed.clear()

    async def run(self, transport: Transport | None = None) -> None:
        """Serve one supplied connection, or reconnect over the configured WebSocket until stopped."""
        validate_worker_environment(self.settings)
        health_task: asyncio.Task[None] | None = None
        use_root = transport is None or self.settings.execute or self.settings.worker_id is None
        if use_root:
            # A standalone worker learns its identity only from the authenticated handshake.
            self.root_lock.acquire(
                bind_identity=not (transport is None and self.settings.serve_ws_url is not None),
            )
        if self.settings.worker_status_path:
            health_task = asyncio.create_task(self._report_health())
        communication = asyncio.create_task(self._start_transport(transport))
        cancelled = False
        try:
            await asyncio.shield(communication)
        except asyncio.CancelledError:
            cancelled = True
        finally:
            cancelled |= await self._shutdown_runtime(communication, health_task, use_root=use_root)
        if cancelled and not self.transport.shutdown_requested:
            raise asyncio.CancelledError

    async def _start_transport(self, transport: Transport | None) -> None:
        if transport is not None:
            self._initialize_for_connection()
        await self.transport.run(
            transport,
            build_callbacks=self._build_callbacks,
            ws=self._websocket_config(),
            on_handshake=self._bind_handshake,
        )

    async def _shutdown_runtime(
        self,
        communication: asyncio.Task[None],
        health_task: asyncio.Task[None] | None,
        *,
        use_root: bool,
    ) -> bool:
        """Join communication, close transport, clean up executions, stop health, then unlock."""
        cancelled = False
        self.transport.seal()
        if not communication.done() and not communication.cancelling():
            communication.cancel()
        try:
            # Join communication before execution cleanup; repeated process cancellation
            # must not interrupt either join and release the root while children are alive.
            _, comm_cancelled = await shield_join(communication)
            cancelled |= comm_cancelled
        finally:
            try:
                cancelled |= await self._close_transport_and_executions()
            finally:
                try:
                    if health_task is not None:
                        health_task.cancel()
                        _, health_cancelled = await shield_join(
                            asyncio.gather(health_task, return_exceptions=True)
                        )
                        cancelled |= health_cancelled
                finally:
                    if use_root:
                        self.root_lock.release()
        return cancelled

    async def _close_transport_and_executions(self) -> bool:
        cancelled = False
        try:
            try:
                await self.transport.close()
            finally:
                cleanup = asyncio.gather(
                    *(execution.shutdown() for execution in self.executions.values()),
                    return_exceptions=True,
                )
                outcomes, cleanup_cancelled = await shield_join(cleanup)
                cancelled |= cleanup_cancelled
                assert outcomes is not None
                failures = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
                if failures:
                    raise BaseExceptionGroup("worker execution cleanup failed", failures)
        except asyncio.CancelledError:
            cancelled = True
        return cancelled

    async def _report_health(self) -> None:
        assert self.settings.worker_status_path is not None
        marker = HealthFile(self.settings.worker_status_path)
        try:
            while True:
                marker.write(self.connected)
                await asyncio.sleep(5)
        finally:
            marker.write(False)

    def stop(self) -> None:
        """Request shutdown from the worker's event loop; await run() to finish cleanup."""
        self.transport.stop()
