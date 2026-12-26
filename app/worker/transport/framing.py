"""Shared worker transport framing helpers and single connection-readiness state."""

from __future__ import annotations

import asyncio

from app.contracts.protocol.common import message_header
from app.contracts.protocol.messages import (
    Heartbeat,
    ServerMessage,
    WorkerMessage,
    WorkerMessageUnion,
    WorkerPayload,
)


class WorkerConnectionState:
    """Single connection-readiness state shared by outbound RPCs and session callbacks."""

    def __init__(self) -> None:
        self._connected = False
        self._changed = asyncio.Event()

    @property
    def connected(self) -> bool:
        return self._connected

    def set_connected(self, connected: bool) -> None:
        self._connected = connected
        self._changed.set()
        if not connected:
            self._changed = asyncio.Event()

    async def wait_change(self) -> None:
        await self._changed.wait()


def control_ack(ack_id: str) -> WorkerMessageUnion:
    """Build a worker-to-controller control acknowledgement."""
    return WorkerMessage(
        **(message_header(None) | {"ack": True, "ack_id": ack_id}),
        control=None,
        payload=[],
    )


def server_control_ack(ack_id: str) -> ServerMessage:
    """Build a controller-to-worker control acknowledgement for in-process peers."""
    return ServerMessage(
        **(message_header(None) | {"ack": True, "ack_id": ack_id}),
        control=None,
        payload=[],
    )


def worker_payload(epoch: str | None, *items: WorkerPayload) -> WorkerMessage:
    """Wrap one or more worker business payloads in a standard session envelope."""
    return WorkerMessage(**message_header(epoch), control=None, payload=list(items))


def heartbeat_message(epoch: str | None, job_id: int, assignment_token: str) -> Heartbeat:
    """Build a connection-epoch heartbeat for one active or stopping assignment."""
    return Heartbeat(
        **message_header(epoch),
        control="heartbeat",
        payload=[],
        job_id=job_id,
        assignment_token=assignment_token,
    )
