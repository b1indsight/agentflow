"""Temporary request/reply ownership, without selection or retry policy."""

import asyncio
from collections.abc import Callable
from typing import Literal

from app.communication.gateway import Gateway, Registration
from app.communication.session import Session, SessionClosed
from app.contracts.protocol.common import ToolCall, ToolResult, message_header
from app.contracts.protocol.messages import (
    Message,
    ServerMessage,
    ServerMessageUnion,
    ServerPayload,
    WorkerMessageUnion,
)


class ReplyRejected(ValueError):
    """The connection owner authorized rejection of this request's reply."""


async def request_reply[Incoming: Message, Outgoing: Message, Reply: ToolResult](
    registration: Registration[Incoming, Outgoing], call: ToolCall, reply_type: type[Reply],
    message: Outgoing, *, timeout: float,
) -> tuple[Reply, Incoming]:
    """Bind before sending and join owned writes on every exit, including EOF races."""
    session, routes = registration.session, registration.routes
    future: asyncio.Future[tuple[Reply, Incoming]] = asyncio.get_running_loop().create_future()
    sending: asyncio.Task[bool] | None = None

    async def deliver(reply: Reply, incoming: Incoming) -> None:
        if not future.done():
            future.set_result((reply, incoming))

    async def rejected(reason: str) -> None:
        if not future.done():
            future.set_exception(ReplyRejected("request reply rejected"))

    def closed() -> None:
        if not future.done():
            future.set_exception(SessionClosed("request connection closed"))
        # A completed write can still be resuming. EOF must preserve its drained reply.

    try:
        session.check_request()
        routes.expect_reply(call, reply_type, deliver, on_rejected=rejected, on_closed=closed)
        async with asyncio.timeout(timeout):
            sending = asyncio.create_task(session.send(message, is_current=lambda: not future.done()))
            await asyncio.wait((sending, future), return_when=asyncio.FIRST_COMPLETED)
            if future.done():
                future.result()  # Rejection/closure wins even while waiting for the send lock.
            if not await sending:
                raise SessionClosed("request not written")
            return await future
    finally:
        routes.forget_reply(call.message_id)
        try:
            if sending is not None:
                sending.cancel()
                await asyncio.gather(sending, return_exceptions=True)
        finally:
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()


async def server_request_reply[Reply: ToolResult](
    registration: Registration[WorkerMessageUnion, ServerMessageUnion],
    call: ToolCall,
    reply_type: type[Reply],
    *,
    timeout: float,
) -> tuple[Reply, WorkerMessageUnion]:
    """Send a single server ToolCall wrapped in a ServerMessage and await its typed reply."""
    payload: ServerPayload = call  # type: ignore[assignment]
    return await request_reply(
        registration, call, reply_type,
        ServerMessage(**message_header(registration.session.epoch), control=None, payload=[payload]),
        timeout=timeout,
    )


class BoundedQueryBroker[Error: Exception]:
    """Enforce per-session and global in-flight limits around worker request/reply queries."""

    def __init__(
        self,
        peers: Gateway[WorkerMessageUnion, ServerMessageUnion],
        *,
        error_type: Callable[
            [Literal["worker_unavailable", "query_busy", "query_timeout", "invalid_response"]],
            Error,
        ],
        timeout: float,
        max_total: int = 64,
        max_per_session: int = 4,
    ) -> None:
        self._peers = peers
        self._error = error_type
        self.timeout = timeout
        self._max_total = max_total
        self._max_per_session = max_per_session
        self._inflight: dict[Session[WorkerMessageUnion, ServerMessageUnion], int] = {}

    async def request[Reply: ToolResult](
        self, worker_id: str, call: ToolCall, reply_type: type[Reply],
    ) -> tuple[Reply, WorkerMessageUnion]:
        registration = self._peers.get(worker_id)
        if registration is None or registration.session.epoch is None:
            raise self._error("worker_unavailable")
        session = registration.session
        if sum(self._inflight.values()) >= self._max_total or self._inflight.get(session, 0) >= self._max_per_session:
            raise self._error("query_busy")
        self._inflight[session] = self._inflight.get(session, 0) + 1
        try:
            return await server_request_reply(registration, call, reply_type, timeout=self.timeout)
        except TimeoutError as exc:
            raise self._error("query_timeout") from exc
        except SessionClosed as exc:
            raise self._error("worker_unavailable") from exc
        except ReplyRejected as exc:
            raise self._error("invalid_response") from exc
        finally:
            self._inflight[session] -= 1
            if not self._inflight[session]:
                del self._inflight[session]
