"""Shared protocol envelope primitives, base calls/results, headers and stable IDs."""

from __future__ import annotations

import json
from typing import Annotated, ClassVar, Literal, Self, TypedDict, get_args
from uuid import UUID, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer, model_validator

from app.domain.models import PushCapability

ProtocolVersion = Literal[78]
PROTOCOL_VERSION: ProtocolVersion = get_args(ProtocolVersion)[0]


MAX_PAYLOAD_ITEMS = 32


MessageId = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]


ConnectionEpoch = Annotated[str, Field(strict=True, min_length=1, max_length=64)]


_ID_NAMESPACE = UUID("46ebd500-2f34-463f-b746-f5c03b53b0ac")


class ProtocolModel(BaseModel):
    """Strict protocol base so malformed remote input fails at the trust boundary."""

    model_config = ConfigDict(extra="forbid")


def _serialize_wire_push_capability(value: PushCapability) -> dict[str, object]:
    return {**value.model_dump(mode="json"), "token": value.token.get_secret_value()}


WirePushCapability = Annotated[
    PushCapability,
    PlainSerializer(_serialize_wire_push_capability, when_used="json"),
]


class ExecutionIdentity(ProtocolModel):
    """Identity of one Job claim across messages and reconnections."""

    job_id: int
    assignment_token: str


class ClaimIdentity(ExecutionIdentity):
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)


class StopArguments(ClaimIdentity):
    """Every cancellation requires a proof identity, even without a Flow journal."""

    request_id: str = Field(min_length=1)
    flow_id: int | None = None


type StopReasonCode = Literal["stopping", "ownership_unknown", "waiting_exit", "cleanup_failed"]


class StopProgress(ProtocolModel):
    """Advisory observation only. Never a stop receipt or lease renewal."""

    request_id: str = Field(strict=True, min_length=1, max_length=128)
    reason: StopReasonCode
    retry_after_seconds: int | None = Field(default=None, strict=True, ge=1, le=30)


class ToolCall(ProtocolModel):
    """One typed invocation; its identity survives transport repackaging when replayed."""

    type: Literal["tool_call"]
    message_id: MessageId
    reply_to: None
    method: str

    def execution(self) -> tuple[int, str] | None:
        """The coding assignment this item reports on; None for independent queries."""
        return None


class _ExecutionCall(ToolCall):
    arguments: ExecutionIdentity | StopArguments

    def execution(self) -> tuple[int, str]:
        return self.arguments.job_id, self.arguments.assignment_token


class ToolResult(ProtocolModel):
    """A method-specific result correlated to one invocation, not its containing message."""

    _outcome_spec: ClassVar[tuple[str, str, str] | None] = None

    type: Literal["tool_result"]
    message_id: MessageId
    reply_to: MessageId
    method: str

    @model_validator(mode="after")
    def _reply_identity(self) -> Self:
        if self.reply_to == self.message_id:
            raise ValueError("a result cannot reply to itself")
        if self._outcome_spec is not None:
            ok_field, err_field, message = self._outcome_spec
            if (getattr(self, ok_field) is None) == (getattr(self, err_field) is None):
                raise ValueError(message)
        return self

    def execution(self) -> tuple[int, str] | None:
        """The coding assignment this item reports on; None for independent queries."""
        return None


class _ExecutionResult(ToolResult):
    result: ExecutionIdentity | StopArguments

    def execution(self) -> tuple[int, str]:
        return self.result.job_id, self.result.assignment_token


class PayloadValidationError(ProtocolModel):
    """Fixed public failure; never carry input, field names or validator diagnostics."""

    code: Literal["validation_error"]
    message: Literal["message payload failed validation"]


class ValidationErrorResult(ToolResult):
    """Reject one item by its original ID, without claiming any business acceptance."""

    error: PayloadValidationError


def _stable_id(parts: list[str | int]) -> MessageId:
    return uuid5(_ID_NAMESPACE, json.dumps(parts, ensure_ascii=False, separators=(",", ":"))).hex


class MessageHeader(TypedDict):
    protocol_version: ProtocolVersion
    message_id: MessageId
    connection_epoch: str | None
    ack: bool
    ack_id: MessageId | None


def message_header(connection_epoch: str | None) -> MessageHeader:
    """Construct fresh delivery metadata without supplying defaults to the wire parser."""
    return {
        "protocol_version": PROTOCOL_VERSION,
        "message_id": uuid4().hex,
        "connection_epoch": connection_epoch,
        "ack": False,
        "ack_id": None,
    }


class CallHeader(TypedDict):
    type: Literal["tool_call"]
    message_id: MessageId
    reply_to: None


def call_header(message_id: MessageId | None = None) -> CallHeader:
    """Construct an invocation header, retaining a stable identity when replaying."""
    return {"type": "tool_call", "message_id": message_id or uuid4().hex, "reply_to": None}


class ResultHeader(TypedDict):
    type: Literal["tool_result"]
    message_id: MessageId
    reply_to: MessageId


def result_header(reply_to: MessageId, message_id: MessageId | None = None) -> ResultHeader:
    """Correlate a result to its invocation rather than the containing message."""
    return {
        "type": "tool_result",
        "message_id": message_id or uuid4().hex,
        "reply_to": reply_to,
    }
