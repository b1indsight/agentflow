"""Text-only Ask calls with inference dispatch, retry and failure semantics."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.domain.ask import (
    MAX_INPUT_BYTES,
    MAX_OUTPUT_BYTES,
    AdapterVersion,
    AskInput,
    AskMessage,
    AskOutput,
    AskResponseError,
    RequestId,
)
from app.domain.attempts import CodingBackend

InferenceMessage = AskMessage
LOCAL_BUB_WORKER_ID = "__local_bub__"
FailureCode = Literal[
    "unavailable", "busy", "connection_closed", "rpc_timeout", "execution_timeout",
    "rate_limited", "backend_unavailable", "authentication", "configuration",
    "invalid_response", "output_limit", "backend_error", "cancelled",
]
StopReason = Literal["max_attempts", "deadline", "non_retryable", "unavailable"]
_RECOVERABLE = frozenset({
    "busy", "connection_closed", "rpc_timeout", "execution_timeout", "rate_limited",
    "backend_unavailable",
})


class InferenceModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class InferenceTask(AskInput):
    """Dispatched inference always requires a finite deadline."""

    timeout_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)


class InferenceOutput(AskOutput):
    def validate_for(self, task: InferenceTask) -> None:
        try:
            self.parse_for(task)
        except AskResponseError as error:
            raise InferenceError(InferenceFailure(code=error.code)) from None


class InferenceCapability(InferenceModel):
    adapter_version: AdapterVersion
    formats: frozenset[Literal["text", "json"]] = frozenset({"text", "json"})
    max_input_bytes: int = Field(default=MAX_INPUT_BYTES, strict=True, gt=0, le=MAX_INPUT_BYTES)
    max_output_bytes: int = Field(default=MAX_OUTPUT_BYTES, strict=True, gt=0, le=MAX_OUTPUT_BYTES)

    def supports(self, task: InferenceTask) -> bool:
        return (("json" if task.output_schema is not None else "text") in self.formats
                and len(task.model_dump_json().encode()) <= self.max_input_bytes
                and task.max_output_bytes <= self.max_output_bytes)


class InferenceFailure(InferenceModel):
    code: FailureCode
    retry_after_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)

    @property
    def recoverable(self) -> bool:
        return self.code in _RECOVERABLE


class InferenceSummary(InferenceModel):
    """Stable end-of-call facts; callers attach their own Flow/batch attribution."""

    logical_call_id: RequestId
    attempts: int = Field(strict=True, ge=0, le=3)
    max_attempts: Literal[3] = 3
    stop_reason: StopReason
    last_failure_code: FailureCode
    last_worker_id: str | None = None
    backend: AdapterVersion | None = None
    finished_at: datetime
    elapsed_ms: int = Field(ge=0)

    @property
    def notify(self) -> bool:
        return self.last_failure_code != "cancelled" and (self.attempts == self.max_attempts or (
            self.attempts > 0 and self.stop_reason == "deadline"
        ))


class InferenceJob(InferenceModel):
    """One durable logical call; only authorized dispatches consume its three attempts.

    ``task`` never changes. ``current_task`` and its epoch identify one dispatch, even
    across controller restarts. Excluded workers cannot be reused for unknown outcomes;
    other failed workers are merely deprioritized after confirmed cleanup.
    """

    task: InferenceTask
    current_task: InferenceTask | None = None
    deadline_at: datetime
    # Retain "flow_naming" solely so persisted historical inference rows still deserialize.
    validation: Literal["text", "review", "flow_naming"] = "text"
    batch_id: int | None = None
    summary: InferenceSummary | None = None
    consumed: bool = False
    cancel_failure: InferenceFailure | None = None
    failures: list[InferenceFailure] = Field(default_factory=list, max_length=3)
    avoid_workers: frozenset[str] = frozenset()
    excluded_workers: frozenset[str] = frozenset()
    next_attempt_at: datetime | None = None
    assignment_epoch: str | None = None
    coding_agent: CodingBackend | None = None
    backend: AdapterVersion | None = None
    source_attempt_id: int | None = None
    context_digest: str | None = None


class InferenceError(Exception):
    """A failed inference, without raw provider output or credentials."""

    def __init__(self, failure: InferenceFailure, *, backend: str | None = None) -> None:
        super().__init__(failure.code)
        self.failure, self.backend = failure, backend
