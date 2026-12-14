"""Connection failure policy for an established server-side protocol session."""

from contextlib import suppress

from loguru import logger
from pydantic import ValidationError

from app.communication.session import Session, SessionOverflow
from app.contracts.protocol.common import message_header
from app.contracts.protocol.messages import ProtocolError, ServerMessageUnion, WorkerMessageUnion


class ProtocolViolation(RuntimeError):
    """The peer sent a message outside its protocol authority."""


def protocol_error(error: Exception, epoch: str | None) -> ProtocolError:
    """Use the same peer-facing diagnostic before and after the session is published."""
    invalid = isinstance(error, ValidationError)
    return ProtocolError(
        **message_header(epoch), control="error", payload=[],
        code="invalid_message" if invalid else "protocol_violation",
        detail="message failed protocol validation" if invalid else (str(error) or type(error).__name__),
    )


class ServerProtocol:
    def __init__(
        self, session: Session[WorkerMessageUnion, ServerMessageUnion], peer_id: str,
        *, retryable: type[Exception],
    ) -> None:
        self.session, self.peer_id, self.retryable = session, peer_id, retryable
        self.disconnect_reason: str | None = None

    async def disconnected(self, error: Exception) -> None:
        self.disconnect_reason = str(error) or type(error).__name__
        if isinstance(error, SessionOverflow):
            await self.report(error)
        else:
            logger.bind(event="worker_disconnected", reason_code="connection_lost", worker_id=self.peer_id).opt(
                exception=error
            ).info("")

    async def failed(self, error: Exception) -> int:
        if isinstance(error, self.retryable):
            self.disconnect_reason = str(error)
            return 1013
        if isinstance(error, (ProtocolViolation, ValidationError)):
            await self.report(error)
            return 1008
        raise error

    async def report(self, error: Exception) -> None:
        message = protocol_error(error, self.session.epoch)
        self.disconnect_reason = message.detail
        logger.warning("worker protocol violation: {}", message.detail)
        with suppress(ConnectionError):
            await self.session.send(message)
