"""Protocol failures shared by worker admission and server business callbacks."""

from app.communication.server_protocol import ProtocolViolation

__all__ = ["ProtocolViolation"]
