"""Single-turn Ask inputs, outputs, failure reporting and standalone execution data."""

import hashlib
import json
from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from app.domain.attempts import CodingBackend
from app.domain.json import strict_json

MAX_INPUT_BYTES = 128_000
MAX_OUTPUT_BYTES = 64_000
RequestId = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]
AdapterVersion = Annotated[str, Field(strict=True, pattern=r"^[a-zA-Z0-9._/-]{1,64}$")]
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


class AskModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AskMessage(AskModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(strict=True, max_length=MAX_INPUT_BYTES)


class AskInput(AskModel):
    """One model turn. Scheduling, permissions and workspace binding belong to the caller."""

    version: Literal[1] = 1
    request_id: RequestId = Field(default_factory=lambda: uuid4().hex)
    messages: list[AskMessage] = Field(min_length=1, max_length=64)
    output_schema: dict[str, JsonValue] | None = None
    max_output_bytes: int = Field(default=MAX_OUTPUT_BYTES, strict=True, gt=0, le=MAX_OUTPUT_BYTES)
    timeout_seconds: float | None = Field(default=60.0, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _bounds(self) -> Self:
        # Bound the text envelope independently of attachments added by specialized callers.
        if len(self.model_dump_json(include=set(AskInput.model_fields)).encode()) > MAX_INPUT_BYTES:
            raise ValueError("ask input exceeds byte limit")
        pending: list[tuple[JsonValue, int]] = [(self.output_schema, 0)]
        while pending:
            value, depth = pending.pop()
            if depth > 32:
                raise ValueError("ask schema exceeds nesting limit")
            if isinstance(value, dict):
                ref = value.get("$ref")
                if isinstance(ref, str) and not ref.startswith("#"):
                    raise ValueError("external schema references are not supported")
                pending.extend((child, depth + 1) for child in value.values())
            elif isinstance(value, list):
                pending.extend((child, depth + 1) for child in value)
        return self

    @property
    def digest(self) -> str:
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True,
                               ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


class AskOutput(AskModel):
    request_id: RequestId
    request_digest: str = Field(strict=True, pattern=r"^[0-9a-f]{64}$")
    text: str = Field(strict=True, max_length=MAX_OUTPUT_BYTES)
    adapter_version: AdapterVersion
    model: str | None = Field(default=None, strict=True, max_length=256)

    @model_validator(mode="after")
    def _bytes(self) -> Self:
        if len(self.text.encode()) > MAX_OUTPUT_BYTES:
            raise ValueError("ask output exceeds byte limit")
        return self

    def parse_for(self, task: AskInput) -> object:
        """Check identity and bounds before decoding. Business validation stays with the caller."""
        if self.request_id != task.request_id or self.request_digest != task.digest:
            raise AskResponseError("invalid_response")
        if len(self.text.encode()) > task.max_output_bytes:
            raise AskResponseError("output_limit")
        if not self.text.strip():
            raise AskResponseError("invalid_response")
        if task.output_schema is None:
            return self.text
        try:
            return strict_json(self.text)
        except ValueError:
            raise AskResponseError("invalid_response") from None


class AskResponseError(ValueError):
    def __init__(self, code: Literal["invalid_response", "output_limit"]) -> None:
        super().__init__(code)
        self.code = code


class StandaloneAskInput(AskInput):
    """Standalone Ask calls require a finite execution timeout."""

    timeout_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)


class StandaloneAskOutput(AskOutput):
    def validate_for(self, task: StandaloneAskInput) -> None:
        try:
            self.parse_for(task)
        except AskResponseError as error:
            raise AskError(AskFailure(code=error.code)) from None


class InferenceCapability(AskModel):
    adapter_version: AdapterVersion
    formats: frozenset[Literal["text", "json"]] = frozenset({"text", "json"})
    max_input_bytes: int = Field(default=MAX_INPUT_BYTES, strict=True, gt=0, le=MAX_INPUT_BYTES)
    max_output_bytes: int = Field(default=MAX_OUTPUT_BYTES, strict=True, gt=0, le=MAX_OUTPUT_BYTES)

    def supports(self, task: StandaloneAskInput) -> bool:
        return (("json" if task.output_schema is not None else "text") in self.formats
                and len(task.model_dump_json().encode()) <= self.max_input_bytes
                and task.max_output_bytes <= self.max_output_bytes)


class AskFailure(AskModel):
    code: FailureCode
    retry_after_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)

    @property
    def recoverable(self) -> bool:
        return self.code in _RECOVERABLE


class InferenceSummary(AskModel):
    """Stable end-of-call facts; callers attach their own Flow/batch attribution."""

    logical_call_id: RequestId
    attempts: int = Field(strict=True, ge=0)
    # A recorded fact for notifications, never a retry budget.
    max_attempts: int = Field(default=1, ge=1, strict=True)
    stop_reason: StopReason
    last_failure_code: FailureCode
    last_worker_id: str | None = None
    backend: AdapterVersion | None = None
    finished_at: datetime
    elapsed_ms: int = Field(ge=0)

    @property
    def notify(self) -> bool:
        return self.attempts > 0 and self.last_failure_code != "cancelled"


class AskInvocation(AskModel):
    """The two input fields fixed at dispatch for receipt verification."""

    request_id: RequestId
    timeout_seconds: float = Field(gt=0, allow_inf_nan=False)


class ExecutionBudget(AskModel):
    """Attribution, assignment and settlement facts for a standalone Ask."""

    logical_call_id: RequestId
    validation: Literal["text", "review"] = "text"
    batch_id: int | None = None
    source_attempt_id: int | None = None
    context_digest: str | None = None

    invocation: AskInvocation | None = None
    assignment_epoch: str | None = None
    coding_agent: CodingBackend | None = None
    backend: AdapterVersion | None = None

    summary: InferenceSummary | None = None
    cancel_failure: AskFailure | None = None
    failures: list[AskFailure] = Field(default_factory=list)

    def retry_delayed(self, now: datetime) -> bool:
        """Measure the provider's delay from settlement, never from the latest scan."""
        if not self.failures or self.summary is None:
            return False
        delay = self.failures[-1].retry_after_seconds
        return delay is not None and (now - self.summary.finished_at).total_seconds() < delay


class AskError(Exception):
    """A failed Ask call without raw provider output or credentials."""

    def __init__(self, failure: AskFailure, *, backend: str | None = None, settled: bool = False) -> None:
        super().__init__(failure.code)
        self.failure, self.backend = failure, backend
        self.settled = settled
