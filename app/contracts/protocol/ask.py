"""Workspace extensions to the single-turn Ask protocol.

The enclosing assignment owns workspace identity and lease checks. Image bytes
are independently bounded and included in the request digest.
"""

from pydantic import Field

from app.contracts.input_images import InputImage
from app.domain.ask import AskInput, AskOutput


class WorkspaceAskInput(AskInput):
    images: list[InputImage] = Field(default_factory=list)
    timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class WorkspaceAskOutput(AskOutput):
    session_id: str | None = None
