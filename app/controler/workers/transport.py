"""Authenticate inbound worker sockets and hand one Session to the business driver."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from typing import Protocol
from uuid import uuid4

from fastapi import WebSocketDisconnect
from loguru import logger
from pydantic import ValidationError

from app.communication.server_protocol import ProtocolViolation, protocol_error
from app.communication.session import Session, SessionClosed, SessionOverflow, Transport
from app.contracts.protocol.common import message_header
from app.contracts.protocol.messages import (
    Register,
    ServerMessage,
    ServerMessageUnion,
    WorkerMessageUnion,
    parse_worker_message,
)
from app.contracts.validation import parse_worker_input
from app.domain.inference_models import LOCAL_BUB_WORKER_ID


class WorkerSocket(Transport, Protocol):
    @property
    def headers(self) -> Mapping[str, str]: ...

    async def accept(self, *, headers: list[tuple[bytes, bytes]]) -> None: ...


class _SocketTransport:
    """Keep already-disconnected ASGI closes out of shared Session cleanup."""

    def __init__(self, socket: WorkerSocket) -> None:
        self.socket = socket

    async def send_text(self, data: str) -> None:
        await self.socket.send_text(data)

    async def receive_text(self) -> str:
        try:
            return await self.socket.receive_text()
        except WebSocketDisconnect as error:
            raise SessionClosed(str(error) or type(error).__name__) from error

    async def close(self, code: int = 1000) -> None:
        # The peer is already gone; Session must still join its communication tasks.
        with suppress(WebSocketDisconnect):
            await self.socket.close(code)


def control_ack(message_id: str) -> ServerMessage:
    """Build a receipt-only message; it grants no connection or assignment authority."""
    return ServerMessage(
        **(message_header(None) | {"ack": True, "ack_id": message_id}),
        control=None,
        payload=[],
    )


async def serve_worker(
    socket: WorkerSocket,
    *,
    authenticate: Callable[[str], str | None],
    serve: Callable[
        [str, Register, Session[WorkerMessageUnion, ServerMessageUnion]], Awaitable[None]
    ],
) -> None:
    """Validate the actual first message, then transfer cleanup to the Runtime's driver."""
    scheme, _, token = socket.headers.get("authorization", "").partition(" ")
    worker_id = await asyncio.to_thread(authenticate, token) if scheme == "Bearer" and token else None
    # Legacy clients also assert an ID. Never grant the controller's in-process priority remotely.
    claimed = socket.headers.get("x-flowtool-worker-id")
    if not worker_id or worker_id == LOCAL_BUB_WORKER_ID or (claimed is not None and claimed != worker_id):
        await socket.close(code=1008)
        return
    session: Session[WorkerMessageUnion, ServerMessageUnion] | None = None
    close_code = 1000
    handed_off = False
    try:
        try:
            await socket.accept(headers=[(b"x-flowtool-worker-id", worker_id.encode("ascii"))])
            # Authenticate the first protocol message before publishing a Session.
            register = parse_worker_message(await socket.receive_text())
            if not isinstance(register, Register) or register.worker_id != worker_id:
                raise ProtocolViolation("worker registration does not match authenticated identity")
            session = Session(
                _SocketTransport(socket),
                parse=parse_worker_input,
                make_ack=control_ack,
                epoch=uuid4().hex,
            )
            session.register_control(register)
            session.start()
        except (WebSocketDisconnect, ConnectionError, TimeoutError) as exc:
            logger.bind(
                event="worker_disconnected", reason_code="connection_lost", worker_id=worker_id
            ).opt(exception=exc).info("")
        except (ProtocolViolation, SessionOverflow, ValidationError) as exc:
            error = protocol_error(exc, None)
            close_code = 1008
            logger.warning("worker protocol violation: {}", error.detail)
            with suppress(WebSocketDisconnect, ConnectionError):
                if session is None:
                    await socket.send_text(error.model_dump_json())
                else:
                    await session.send(error)
        else:
            # No await between transfer and the Runtime entering its own cleanup scope.
            handed_off = True
            await serve(worker_id, register, session)
    finally:
        if not handed_off:
            if session is not None:
                await session.close(close_code)
            else:
                await socket.close(close_code)
