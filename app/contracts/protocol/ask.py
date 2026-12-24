"""Shared Ask task and receipt envelopes and workspace-specific model I/O.

The enclosing assignment owns workspace identity and lease checks. Image bytes
are independently bounded and included in the request digest.
"""

from pydantic import Field

from app.contracts.input_images import InputImage
from app.contracts.protocol.common import ProtocolModel
from app.domain.ask import AskInput, AskOutput


class Task[T](ProtocolModel):
    """Dispatch one typed business input over the owning job channel."""

    kind: str
    input: T


class Receipt[R](ProtocolModel):
    """Return a successful business outcome. The job channel carries failures."""

    kind: str
    output: R


class WorkspaceAskInput(AskInput):
    images: list[InputImage] = Field(default_factory=list)
    timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class WorkspaceAskOutput(AskOutput):
    session_id: str | None = None
