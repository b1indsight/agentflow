"""Shared Ask task and receipt envelopes and workspace-specific model I/O.

The enclosing assignment owns workspace identity and lease checks. Image bytes
are independently bounded and included in the request digest.
"""

from typing import Literal

from pydantic import Field

from app.contracts.input_images import InputImage
from app.contracts.protocol.common import ClaimIdentity, ProtocolModel, ToolResult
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
    """Ask without a workspace returns the validated model output directly."""


class StoredInferenceResult(ToolResult):
    """Retain the original JSON field order and read pre-v72 durable receipts."""

    _outcome_spec = ("output", "failure", "inference result requires exactly one outcome")

    method: Literal["worker.execute", "worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: InferenceOutput | None = None
    failure: InferenceFailure | None = None
