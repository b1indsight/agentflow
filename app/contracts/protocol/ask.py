"""Shared Ask task and receipt envelopes and workspace-specific model I/O.

The enclosing assignment owns workspace identity and lease checks. Image bytes
are independently bounded and included in the request digest.
"""

from typing import Literal, Self

from pydantic import Field, model_validator

from app.contracts.input_images import InputImage
from app.contracts.protocol.common import ClaimIdentity, MessageId, ProtocolModel, ToolResult
from app.domain.ask import AskInput, AskOutput
from app.domain.inference_models import InferenceFailure, InferenceOutput, InferenceTask
from app.domain.models import CodingBackend


class Task[T](ProtocolModel):
    """Dispatch one typed business input over the owning job channel."""

    kind: Literal["ask"] = "ask"
    input: T


class Receipt[R](ProtocolModel):
    """Return a successful business outcome. The job channel carries failures."""

    kind: Literal["ask"] = "ask"
    output: R


class WorkspaceAskInput(AskInput):
    images: list[InputImage] = Field(default_factory=list)
    timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class WorkspaceAskOutput(AskOutput):
    session_id: str | None = None


class JobArguments[T](ClaimIdentity):
    task: T
    model: str | None = None
    effort: str | None = None


class StandaloneArguments(JobArguments[Task[InferenceTask]]):
    coding_agent: CodingBackend | None = None


class StandaloneResult(Receipt[InferenceOutput]):
    """Typed Ask output for a model call."""


class AskTerminal(ClaimIdentity):
    """Model answer without wire headers, stored in the same inbox as journaled work."""

    type: Literal["ask"] = "ask"
    reply_to: MessageId
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None

    @model_validator(mode="after")
    def _outcome(self) -> Self:
        if (self.output is None) == (self.failure is None):
            raise ValueError("Ask requires one output or failure")
        return self


class StoredInferenceResult(ToolResult):
    """Retain the original JSON field order and read pre-v72 durable receipts."""

    _outcome_spec = ("output", "failure", "inference result requires exactly one outcome")

    method: Literal["worker.execute", "worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None
