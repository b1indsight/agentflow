"""Shared Ask task and receipt envelopes and workspace-specific model I/O.

The enclosing assignment owns workspace identity and lease checks. Image bytes
are independently bounded and included in the request digest.
"""

from typing import Literal, Self

from pydantic import Field, model_validator

from app.contracts.input_images import InputImage
from app.contracts.protocol.common import ExecutionIdentity, ProtocolModel, ToolResult
from app.domain.ask import AskInput, AskOutput
from app.domain.inference_models import InferenceFailure, InferenceOutput, InferenceTask
from app.domain.models import CodingBackend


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


class InferenceDispatch(Task[InferenceTask]):
    kind: Literal["inference"] = "inference"


class InferenceReceipt(ProtocolModel):
    kind: Literal["inference"] = "inference"
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None

    @model_validator(mode="after")
    def _outcome(self) -> Self:
        if (self.output is None) == (self.failure is None):
            raise ValueError("inference requires exactly one outcome")
        return self


class InferenceIdentity(ExecutionIdentity):
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)


class InferenceStop(InferenceIdentity):
    kind: Literal["inference"]


class InferenceArguments(InferenceIdentity):
    task: InferenceDispatch
    coding_agent: CodingBackend | None = None
    model: str | None = None
    effort: str | None = None


class StoredInferenceResult(ToolResult):
    """Retain the original JSON field order and read pre-v72 durable receipts."""

    _outcome_spec = ("output", "failure", "inference result requires exactly one outcome")

    method: Literal["worker.execute", "worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None
