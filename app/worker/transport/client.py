"""Worker outbound transport client: WebSocket reconnect loop, gateway, and server RPCs."""

from __future__ import annotations

import asyncio
import random
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Protocol

from loguru import logger
from pydantic import SecretStr
from websockets import exceptions as ws_errors
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from app.communication.dispatch import SessionCallbacks
from app.communication.gateway import Gateway, Registration
from app.communication.requests import ReplyRejected, request_reply
from app.communication.session import Session, SessionClosed, SessionTimeout, Transport
from app.contracts.files import FileFailure, decode_file
from app.contracts.protocol.common import ExecutionIdentity, ToolResult, call_header
from app.contracts.protocol.execution import AssignmentArguments, CodingTask
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import FileRegister, FileRegistered
from app.contracts.protocol.tools import (
    FORK_TIMEOUT_SECONDS,
    CreateFlowCall,
    FlowCall,
    FlowHistoryCall,
    FlowInfoCall,
    FlowResult,
    ForkFlowCall,
    LiveOutcome,
    LiveQuery,
    LiveResult,
    MergeCall,
    ReadFile,
    ReadFileCall,
    ReadFileResult,
    RegisterArtifact,
    RegisterFile,
    RegisterFileCall,
    RegisterFileResult,
    ShareFile,
    ShareFileCall,
    ShareFileResult,
)
from app.contracts.protocol.workspace import RenewPushCredential, RenewPushCredentialResult
from app.contracts.validation import parse_server_input
from app.domain.models import PushCapability
from app.telemetry.logging import ReconnectError
from app.worker.errors import VcsVerificationError, WorkerProtocolError, WorkerStartupError
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.transfer import WorkerFileService, WorkspaceAccess
from app.worker.transport.framing import WorkerConnectionState, control_ack, worker_payload

type CallbackBuilder = Callable[
    [Session[ServerMessageUnion, WorkerMessageUnion], AsyncExitStack],
    list[SessionCallbacks[ServerMessageUnion]],
]


# Match subclasses before their parents, especially SessionClosed and TLS errors under OSError.
_RECONNECT_ERRORS = (
    (ws_errors.InvalidStatus, ReconnectError.STATUS),
    # websockets 14 predates HTTP proxy support.
    (getattr(ws_errors, "InvalidProxyStatus", ()), ReconnectError.PROXY_STATUS),
    (ws_errors.InvalidHandshake, ReconnectError.HANDSHAKE),
    (SessionClosed, ReconnectError.CLOSED),
    (SessionTimeout, ReconnectError.SESSION_TIMEOUT),
    (WorkerProtocolError, ReconnectError.PROTOCOL),
    (socket.gaierror, ReconnectError.DNS),
    (ConnectionRefusedError, ReconnectError.REFUSED),
    (ConnectionResetError, ReconnectError.RESET),
    (TimeoutError, ReconnectError.TIMEOUT),
    (ssl.SSLCertVerificationError, ReconnectError.CERTIFICATE),
    (ssl.SSLError, ReconnectError.TLS),
    (OSError, ReconnectError.OS),
)


def _warn_reconnect(error: Exception, *, upgraded: bool) -> None:
    """Log only the retry phase, a fixed category and available numeric codes."""
    kind = next(
        (label for cls, label in _RECONNECT_ERRORS if isinstance(error, cls)),
        ReconnectError.UNKNOWN,
    )
    status = None
    if kind in (ReconnectError.STATUS, ReconnectError.PROXY_STATUS):
        status = getattr(getattr(error, "response", None), "status_code", None)
    errno = error.errno if isinstance(error, OSError) else None
    logger.bind(
        event="worker_reconnect_failed",
        reason_code="after_upgrade" if upgraded else "before_upgrade",
        exception_type=kind,
        http_status=status if type(status) is int else None,
        errno=errno if type(errno) is int else None,
    ).warning("Worker connection failed, retrying")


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


@dataclass(frozen=True)
class WebSocketConfig:
    """Connection and backoff parameters for an outbound worker WebSocket."""

    url: str
    token: SecretStr
    min_backoff: float
    max_backoff: float
    jitter: float


class WorkerTransportClient:
    """Own gateway, single connection readiness state, reconnect loop, and outbound RPCs.

    The client holds no reference to ``WorkerRuntime``; startup checks, root locking,
    initialization, and session-callback assembly remain owned by the runtime.
    """

    def __init__(self, *, execute: bool, files: Callable[[], WorkerFileService]) -> None:
        self._execute = execute
        self._files = files
        self.gateway = Gateway[ServerMessageUnion, WorkerMessageUnion]()
        self.connection = WorkerConnectionState()
        self._shutdown_requested = asyncio.Event()
        self._connection_task: asyncio.Task[None] | None = None
        self._registrations = 0

    @property
    def connected(self) -> bool:
        return self.connection.connected

    @property
    def shutdown_requested(self) -> bool:
        return self._shutdown_requested.is_set()

    async def request_server[R: ToolResult](
        self,
        call: RenewPushCredential | FlowCall | FileRegister,
        reply_type: type[R],
        *,
        timeout: float,
        registration: Registration[ServerMessageUnion, WorkerMessageUnion] | None = None,
    ) -> R:
        target = self.gateway.get("server") if registration is None else registration
        if not self.connection.connected or target is None:
            raise SessionClosed("worker is not connected")
        message = worker_payload(target.session.epoch, call)
        response, _ = await request_reply(target, call, reply_type, message, timeout=timeout)
        return response

    async def renew_push_credential(
        self,
        assignment: AssignmentArguments,
        *,
        is_active: Callable[[], bool],
    ) -> PushCapability:
        """Use only the live execution and connection; a failed renewal is never replayed."""
        registration = self.gateway.get("server")
        if registration is None or not is_active():
            raise VcsVerificationError("capability", "push credential renewal unavailable")
        call = RenewPushCredential(
            **call_header(), method="worker.renew_push_credential",
            arguments=ExecutionIdentity(job_id=assignment.job_id, assignment_token=assignment.assignment_token),
        )
        try:
            # Share the renewal deadline with any remaining reconnect writes.
            timeout = 25.0
            if not self.connection.connected:
                loop = asyncio.get_running_loop()
                deadline = loop.time() + timeout
                async with asyncio.timeout_at(deadline):
                    await self.connection.wait_change()
                timeout = deadline - loop.time()
                if (
                    timeout <= 0
                    or not self.connection.connected
                    or self.gateway.get("server") is not registration
                    or not is_active()
                ):
                    raise SessionClosed("renewal connection or execution expired")
            response = await self.request_server(
                call, RenewPushCredentialResult, timeout=timeout, registration=registration,
            )
        except (TimeoutError, SessionClosed, ReplyRejected):
            raise VcsVerificationError("capability", "push credential renewal unavailable") from None
        if (
            response.secret is None
            or not is_active()
            or self.gateway.get("server") is not registration
        ):
            raise VcsVerificationError("capability", "push credential renewal denied")
        return response.secret

    async def dispatch_live(
        self, execution: WorkerExecution, assignment: AssignmentArguments, query: LiveQuery,
    ) -> LiveOutcome:
        if isinstance(query, (ReadFile, RegisterArtifact, RegisterFile, ShareFile)):
            return await self._transfer_file(execution, assignment, query)
        identity = ExecutionIdentity(job_id=assignment.job_id, assignment_token=assignment.assignment_token)
        call = query.to_call(identity)
        reply_type: type[LiveResult] = call.reply_type()
        response = await self._flow_request(call, reply_type)
        return response.success()

    async def _flow_request[R: FlowResult](self, call: FlowCall, reply_type: type[R]) -> R:
        try:
            # Model discovery and Flow information lookups can each take up to 30 seconds.
            discover = isinstance(call, CreateFlowCall) and call.command.model is not None
            if isinstance(call, (ForkFlowCall, MergeCall)):
                timeout = FORK_TIMEOUT_SECONDS + 5.0
            else:
                timeout = 40.0 if discover or isinstance(call, (FlowInfoCall, FlowHistoryCall, ReadFileCall)) else 10.0
            response = await self.request_server(call, reply_type, timeout=timeout)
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
        if not self._execute or not self.connection.connected or connection is None:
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

    async def register_file(self, prepare: Callable[[], Awaitable[str]]) -> str:
        """Prepare a local file handle and publish its console link under registration bounds."""
        async with self._registration() as connection:
            handle = await prepare()
            return await self._publish_handle(handle, connection)

    async def publish_files(self, handle: str) -> str:
        """Register one local handle with the controller and return its public link."""
        async with self._registration() as connection:
            return await self._publish_handle(handle, connection)

    async def _publish_handle(
        self, handle: str, connection: Registration[ServerMessageUnion, WorkerMessageUnion],
    ) -> str:
        call = FileRegister(**call_header(), method="server.file_register", file_id=handle)
        result = await self.request_server(call, FileRegistered, timeout=10, registration=connection)
        if result.error is not None:
            raise FileFailure(result.error)
        assert result.link is not None
        return result.link

    async def _transfer_file(
        self,
        execution: WorkerExecution,
        assignment: AssignmentArguments,
        query: ReadFile | RegisterArtifact | RegisterFile | ShareFile,
    ) -> dict[str, object]:
        """Dispatch MCP file tools using the caller's verified live coding lease."""
        if not isinstance(assignment.task, CodingTask) or execution.lease() is not assignment:
            raise WorkerProtocolError("inactive coding assignment")
        identity = ExecutionIdentity(job_id=assignment.job_id, assignment_token=assignment.assignment_token)
        access = WorkspaceAccess(
            assignment.binding, assignment.task.attempt_id, lambda: execution.lease() is assignment,
        )

        try:
            if isinstance(query, ShareFile):
                if not access.active():
                    raise FileFailure("file_not_found")
                share = ShareFileCall(**call_header(), arguments=identity, method="flow.share_file", query=query)
                shared = await self._flow_request(share, ShareFileResult)
                assert shared.outcome is not None
                return shared.outcome.model_dump(exclude_none=True)
            if isinstance(query, (RegisterArtifact, RegisterFile)):
                artifact = isinstance(query, RegisterArtifact)
                async with self._registration() as connection:
                    handle = await self._files().register_workspace(query.path, access, artifact=artifact)
                    register = RegisterFileCall(
                        **call_header(), arguments=identity, method="flow.register_file", file_id=handle,
                        artifact=artifact,
                    )
                    result = await self.request_server(
                        register, RegisterFileResult, timeout=10, registration=connection,
                    )
                    if result.error is not None:
                        raise FileFailure(result.error)
                    assert result.file_ref is not None
                    if artifact:
                        return {"artifact_ref": f"artifact:{result.file_ref}"}
                    return {"file_ref": result.file_ref}
            call = ReadFileCall(**call_header(), arguments=identity, method="flow.read_file", file_ref=query.file_ref)
            response = await self._flow_request(call, ReadFileResult)
            assert response.content_base64 is not None
            return await self._files().receive(access, decode_file(response.content_base64))
        except FileFailure as exc:
            raise WorkerProtocolError(exc.code) from None

    async def serve(self, transport: Transport, build_callbacks: CallbackBuilder) -> None:
        """Drive one session over ``transport`` with caller-supplied session callbacks."""
        session = Session[ServerMessageUnion, WorkerMessageUnion](
            transport,
            parse=parse_server_input,
            make_ack=control_ack,
        )
        async with AsyncExitStack() as cleanup:
            try:
                callbacks = build_callbacks(session, cleanup)
            except BaseException:
                await session.close()
                raise
            await self.gateway.serve("server", session, *callbacks, replace=False)

    async def run(
        self,
        transport: Transport | None = None,
        *,
        build_callbacks: CallbackBuilder,
        ws: WebSocketConfig | None = None,
        on_handshake: Callable[[str], None] | None = None,
    ) -> None:
        """Serve one supplied connection, or reconnect over WebSocket until stopped."""
        if transport is not None:
            self._connection_task = asyncio.current_task()
            try:
                await self.serve(transport, build_callbacks)
            except SessionClosed:
                pass  # The host owns reconnection for a supplied transport.
            finally:
                self._connection_task = None
            return
        if ws is None:
            raise ValueError("run() requires a transport when no WebSocket is configured")
        delay = ws.min_backoff
        try:
            while not self._shutdown_requested.is_set():
                upgraded = False
                try:
                    async with connect(
                        ws.url,
                        max_size=16 * 1024 * 1024,
                        additional_headers={
                            "Authorization": f"Bearer {ws.token.get_secret_value()}",
                        },
                    ) as connection:
                        # Registration happens later, inside the session.
                        upgraded = True
                        if self._shutdown_requested.is_set():
                            break
                        response = connection.response
                        ids = response.headers.get_all("X-FlowTool-Worker-ID") if response else []
                        if len(ids) != 1 or not ids[0].strip():
                            raise WorkerStartupError("missing or ambiguous worker ID in WebSocket handshake")
                        if on_handshake is not None:
                            on_handshake(ids[0])
                        delay = ws.min_backoff
                        self._connection_task = asyncio.create_task(
                            self.serve(WebSocketTransport(connection), build_callbacks)
                        )
                        await self._connection_task
                except (asyncio.CancelledError, WorkerStartupError):
                    raise
                except Exception as error:  # noqa: BLE001 — reconnect after protocol/transport loss.
                    jitter = random.uniform(1 - ws.jitter, 1 + ws.jitter)
                    wait = delay * jitter
                    _warn_reconnect(error, upgraded=upgraded)
                    try:
                        await asyncio.wait_for(self._shutdown_requested.wait(), timeout=wait)
                    except TimeoutError:
                        delay = min(delay * 2, ws.max_backoff)
        finally:
            if self._connection_task is not None:
                self._connection_task.cancel()
                await asyncio.gather(self._connection_task, return_exceptions=True)
                self._connection_task = None

    def seal(self) -> None:
        """Reject new registrations before closing the gateway."""
        self.gateway.seal()

    async def close(self) -> None:
        """Close the active gateway registration and wait for session teardown."""
        await self.gateway.close()

    def stop(self) -> None:
        """Seal outbound transport, mark disconnected, and cancel any active connection."""
        self._shutdown_requested.set()
        self.connection.set_connected(False)
        self.gateway.seal()
        if self._connection_task is not None and not self._connection_task.cancelling():
            self._connection_task.cancel()
