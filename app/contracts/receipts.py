"""Durable receipts and finite historical readers, deliberately separate from wire parsing.

Decoding is read-only. The caller retains corrupt/unknown data and controls normal writes,
application transactions and acknowledgements; a decoded receipt grants none of those.
"""

from __future__ import annotations

import hashlib
import json
from typing import Annotated, Literal, Self

from pydantic import (
    AwareDatetime,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    StrictInt,
    TypeAdapter,
    model_validator,
)

from app.contracts.protocol.common import ClaimIdentity, MessageId, ProtocolModel, ToolResult
from app.contracts.protocol.execution import (
    AskResult,
    ExecutionStopped,
    Failed,
    MissingExecution,
    Succeeded,
    matches_terminal_digest,
)
from app.domain.inference_models import InferenceFailure, InferenceOutput

_JSON = TypeAdapter(dict[str, JsonValue])
_INTEGER = TypeAdapter(StrictInt)


class _LegacyHeader(ProtocolModel):
    protocol_version: Annotated[Literal[14, 15], BeforeValidator(_INTEGER.validate_python)]
    connection_epoch: str


class LegacySucceeded(Succeeded, _LegacyHeader):
    """Known stored v14/v15 success; required metadata is checked before projection."""

    type: Literal["succeeded"]

    def terminal(self) -> Succeeded:
        return Succeeded(
            job_id=self.job_id, assignment_token=self.assignment_token, result=self.result
        )


class LegacyFailed(Failed, _LegacyHeader):
    type: Literal["failed"]

    def terminal(self) -> Failed:
        return Failed(job_id=self.job_id, assignment_token=self.assignment_token, error=self.error)


LegacyTerminal = Annotated[LegacySucceeded | LegacyFailed, Field(discriminator="type")]
_LEGACY_TERMINAL: TypeAdapter[LegacyTerminal] = TypeAdapter(LegacyTerminal)


class MergeArchiveNotice(ProtocolModel):
    """Control's frozen business conclusion; never a Worker execution or cleanup receipt."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    type: Literal["merge_archive"] = "merge_archive"
    job_id: int = Field(gt=0)
    flow_id: int = Field(gt=0)
    attempt_id: int = Field(gt=0)
    repo: str = Field(min_length=1)
    pr_number: int = Field(gt=0)
    merged_at: AwareDatetime
    merge_commit_sha: str = Field(min_length=1)


def merge_notice_digest(notice: MergeArchiveNotice) -> str:
    """Hash the complete immutable notice, independently of Worker terminal digests."""
    return hashlib.sha256(json.dumps(
        notice.model_dump(mode="json"), sort_keys=True, separators=(",", ":"),
    ).encode()).hexdigest()


class LegacyAnswer(ClaimIdentity):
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


class ResultInbox(ProtocolModel):
    """One stored business outcome and its origin, with no delivery metadata."""

    version: Annotated[Literal[1, 3], BeforeValidator(_INTEGER.validate_python)] = 1
    source: Literal["worker", "control"]
    terminal: Annotated[Succeeded | Failed | MergeArchiveNotice, Field(discriminator="type")]

    @model_validator(mode="after")
    def _control_outcome(self) -> Self:
        if isinstance(self.terminal, MergeArchiveNotice):
            if self.source != "control" or self.version != 3:
                raise ValueError("merge notices require a v3 Control inbox")
            return self
        if self.version != 1:
            raise ValueError("execution outcomes require the v1 inbox")
        if (self.source == "control" and isinstance(self.terminal, Failed) and not isinstance(self.terminal.error, str)
                and self.terminal.error.code != "invalid_response"):
            raise ValueError("control cannot report provider failures")
        if self.source == "control" and not isinstance(self.terminal, Failed):
            raise ValueError("control may only persist a failure outcome")
        return self


def decode_result_inbox(
    data: dict[str, JsonValue],
    *,
    job_id: int,
    assignment_token: str | None,
    result_digest: str,
    expected_reply_to: str | None = None,
) -> ResultInbox:
    """Read a versioned inbox or a known v14/v15 terminal against the owning job.

    No input mutation, default-version inference or writeback occurs. An unassigned control
    failure alone can use the historical token='control' sentinel. Actual application and
    source-aware lifecycle SQL remain the caller's responsibility.
    """
    raw = data.get("terminal")
    if "version" in data and isinstance(raw, dict) and raw.get("type") == "ask":
        answer = LegacyAnswer.model_validate(raw)
        if expected_reply_to is not None and answer.reply_to != expected_reply_to:
            raise ValueError("legacy Ask invocation mismatch")
        if not matches_terminal_digest(answer.model_dump(mode="json"), result_digest):
            raise ValueError("legacy Ask digest mismatch")
        return _convert_answer(data, answer, job_id, assignment_token)
    if "version" in data:
        inbox = ResultInbox.model_validate(data)
    elif data.get("method") in ("worker.execute", "worker.infer"):
        legacy = StoredInferenceResult.model_validate(data)
        if expected_reply_to is not None and legacy.reply_to != expected_reply_to:
            raise ValueError("legacy Ask invocation mismatch")
        if (legacy.job_id != job_id or legacy.assignment_token != assignment_token
                or hashlib.sha256(legacy.model_dump_json().encode()).hexdigest() != result_digest):
            raise ValueError("legacy Ask result does not match its assignment or digest")
        return _convert_answer({"source": "worker"}, LegacyAnswer(
            job_id=legacy.job_id, assignment_token=legacy.assignment_token, reply_to=legacy.reply_to,
            output=legacy.output, failure=legacy.failure,
        ), job_id, assignment_token)
    else:
        previous = _LEGACY_TERMINAL.validate_python(data)
        inbox = ResultInbox(
            source="control" if previous.connection_epoch == "control" else "worker",
            terminal=previous.terminal(),
        )
    terminal = inbox.terminal
    if isinstance(terminal, MergeArchiveNotice):
        if (terminal.job_id != job_id or assignment_token is not None
                or merge_notice_digest(terminal) != result_digest):
            raise ValueError("merge notice does not match its local job or digest")
        return inbox
    control_token = (
        inbox.source == "control"
        and assignment_token is None
        and terminal.assignment_token == "control"
    )
    if (
        terminal.job_id != job_id
        or (terminal.assignment_token != assignment_token and not control_token)
        or not matches_terminal_digest(terminal, result_digest)
    ):
        raise ValueError("result inbox does not match its assignment or digest")
    return inbox


def _stop_digest(receipt: ExecutionStopped, version: Literal[14, 15]) -> str:
    # The v15 field order and Pydantic JSON encoding are a persisted hash contract,
    # independent of the current wire version. Do not hash a message or tool_result.
    projection: dict[str, JsonValue] = {
        "protocol_version": version,
        "request_id": receipt.request_id,
        "flow_id": receipt.flow_id,
        "job_id": receipt.job_id,
        "assignment_token": receipt.assignment_token,
        "type": "execution_stopped",
        "execution_nonce": receipt.execution_nonce,
    }
    return hashlib.sha256(_JSON.dump_json(projection)).hexdigest()


def stop_receipt_digest(receipt: ExecutionStopped | MissingExecution) -> str:
    """Preserve historical hashes; negative receipts have a separate digest domain."""
    if isinstance(receipt, MissingExecution):
        return hashlib.sha256(b"missing_execution:" + receipt.model_dump_json().encode()).hexdigest()
    return _stop_digest(receipt, 15)


def matches_stop_receipt(receipt: ExecutionStopped | MissingExecution, stored_digest: str) -> bool:
    """Check a real receipt against known v14/v15 hashes; never reconstruct evidence.

    A match is only a content check. The caller must still prove the original stop fence,
    execution cleanup and application/effect completion before acknowledging a stop.
    """
    return stored_digest == stop_receipt_digest(receipt) or (
        isinstance(receipt, ExecutionStopped) and stored_digest == _stop_digest(receipt, 14)
    )


def _convert_answer(data: dict[str, JsonValue], answer: LegacyAnswer, job_id: int, token: str | None) -> ResultInbox:
    if answer.job_id != job_id or answer.assignment_token != token:
        raise ValueError("legacy Ask identity mismatch")
    outcome: Succeeded | Failed
    if answer.output is not None:
        if answer.output.request_id != answer.reply_to:
            raise ValueError("legacy Ask invocation mismatch")
        outcome = Succeeded(job_id=job_id, assignment_token=answer.assignment_token, result=AskResult(output=answer.output))
    else:
        assert answer.failure is not None
        outcome = Failed(job_id=job_id, assignment_token=answer.assignment_token, error=answer.failure)
    return ResultInbox.model_validate({**data, "terminal": outcome})
