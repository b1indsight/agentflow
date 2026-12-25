"""Worker inference dispatch request and result sub-protocol."""

from __future__ import annotations

from typing import Literal, Self

from pydantic import Field, model_validator

from app.contracts.protocol.ask import Receipt, Task
from app.contracts.protocol.common import ToolCall, ToolResult
from app.domain.inference_models import InferenceFailure, InferenceOutput, InferenceTask
from app.domain.models import CodingBackend


class InferenceDispatch(Task[InferenceTask]):
    kind: Literal["inference"] = "inference"


class InferenceReceipt(Receipt[InferenceOutput]):
    kind: Literal["inference"] = "inference"


class InferenceRequest(ToolCall):
    method: Literal["worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    arguments: InferenceDispatch
    coding_agent: CodingBackend | None = None
    model: str | None = None
    effort: str | None = None

    @model_validator(mode="after")
    def _request_identity(self) -> Self:
        if self.message_id != self.arguments.input.request_id:
            raise ValueError("inference request identity mismatch")
        return self


class _InferenceResult[R](ToolResult):
    _outcome_spec = ("output", "failure", "inference result requires exactly one outcome")

    method: Literal["worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: R | None = None
    failure: InferenceFailure | None = None


class StoredInferenceResult(_InferenceResult[InferenceOutput]):
    """Preserve the original JSON format and field order for durable result digests."""


class InferenceResult(_InferenceResult[InferenceReceipt]):
    def stored(self) -> StoredInferenceResult:
        """Strip the transport envelope before hashing and persisting the result."""
        return StoredInferenceResult(
            **self.model_dump(exclude={"output"}),
            output=self.output.output if self.output is not None else None,
        )
