"""Directional wire messages, discriminated payload unions, control frames and parsers."""

from __future__ import annotations

from typing import Annotated, ClassVar, Literal, Self, get_args

from pydantic import (
    Discriminator,
    Field,
    StrictBool,
    Tag,
    TypeAdapter,
    field_validator,
    model_validator,
)

from app.contracts.protocol.common import (
    MAX_PAYLOAD_ITEMS,
    ConnectionEpoch,
    MessageId,
    ProtocolModel,
    ProtocolVersion,
    ToolCall,
    ToolResult,
    ValidationErrorResult,
)
from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    ExecuteRequest,
    ExecuteResult,
    RecoveryDecision,
    RecoveryDescriptor,
    RecoveryRejected,
    SessionStarted,
    Started,
    StopAccepted,
    StopExecution,
    StopResult,
)
from app.contracts.protocol.inference import InferenceRequest, InferenceResult
from app.contracts.protocol.queries import (
    CatalogQuery,
    CatalogResult,
    ConversationQuery,
    ConversationResult,
    FileQuery,
    FileRegister,
    FileRegistered,
    FileResult,
)
from app.contracts.protocol.tools import (
    ConfirmCompletionCall,
    CreateFlowCall,
    FlowCommandResult,
    FlowHistoryCall,
    FlowHistoryResult,
    FlowInfoCall,
    FlowInfoResult,
    FlowSearchCall,
    FlowSearchResult,
    FlowToolRequest,
    FlowToolResponse,
    ForkFlowCall,
    MergeCall,
    MergeResult,
    ReadFileCall,
    ReadFileResult,
    RegisterFileCall,
    RegisterFileResult,
    SendCodingCommandCall,
    ShareFileCall,
    ShareFileResult,
)
from app.contracts.protocol.workspace import (
    FlowArchived,
    ProvisionResult,
    RenewPushCredential,
    RenewPushCredentialResult,
    RepositoryDemand,
    SessionArchiveResult,
    SyncSkills,
    WorkspaceDiffQuery,
    WorkspaceDiffResult,
)
from app.domain.inference_models import InferenceCapability
from app.domain.models import CodingBackend, WorkspaceInventory, normalize_coding_backend

# The two fixed packages, grouped by receiving endpoint. Each alias is
# the only list of its members; directional parsing and _FIXED_METHODS derive from them.
type WorkerCalls = (
    ExecuteRequest | StopExecution | ConversationQuery | WorkspaceDiffQuery | FileQuery | InferenceRequest
    | RecoveryRejected | RepositoryDemand | CatalogQuery | SyncSkills | FlowArchived
)


type WorkerResults = (
    ExecuteResult | StopResult | ConversationResult | WorkspaceDiffResult | FileResult | InferenceResult | ProvisionResult
    | CatalogResult | SessionArchiveResult
)


type ServerCalls = (
    SessionStarted | Started | AcceptResultRequest | AcceptStop | FileRegister
    | ShareFileCall | RegisterFileCall | ReadFileCall
    | ForkFlowCall | ConfirmCompletionCall | CreateFlowCall | SendCodingCommandCall
    | FlowHistoryCall | FlowInfoCall | MergeCall | FlowSearchCall | RenewPushCredential
)


type ServerResults = (
    AcceptResultResponse | StopAccepted | FileRegistered
    | ShareFileResult | RegisterFileResult | ReadFileResult
    | FlowCommandResult | FlowHistoryResult | FlowInfoResult | MergeResult | FlowSearchResult | RenewPushCredentialResult
)


_FIXED_METHODS = frozenset(
    get_args(model.model_fields["method"].annotation)[0]
    for package in (WorkerCalls, ServerCalls)
    for model in get_args(package.__value__)
)


def _call_tag(value: object) -> str | None:
    """Unknown names retain the existing typed Flow INVALID_REQUEST path.

    Known methods never fall back after malformed arguments, including a known method sent
    in the wrong direction. This selects a schema only; it never invokes code named by input.
    """
    if isinstance(value, (ToolCall, ToolResult)):
        method: object = value.method
    elif isinstance(value, dict):
        method = value.get("method")
    else:
        return None
    if not isinstance(method, str):
        return None
    return "fixed" if method in _FIXED_METHODS else "flow_tool"


def _result_tag(value: object) -> str | None:
    if isinstance(value, ValidationErrorResult):
        return "validation_error"
    if isinstance(value, dict) and isinstance(value.get("error"), dict):
        # An error object is never retried as a success/domain-error schema.
        return "validation_error"
    return _call_tag(value)


type WorkerPayload = Annotated[
    Annotated[
        Annotated[ServerCalls, Field(discriminator="method"), Tag("fixed")]
        | Annotated[FlowToolRequest, Tag("flow_tool")],
        Discriminator(_call_tag),
    ]
    | Annotated[
        Annotated[WorkerResults, Field(discriminator="method"), Tag("fixed")]
        | Annotated[ValidationErrorResult, Tag("validation_error")],
        Discriminator(_result_tag),
    ],
    Field(discriminator="type"),
]


type ServerPayload = Annotated[
    Annotated[WorkerCalls, Field(discriminator="method")]
    | Annotated[
        Annotated[ServerResults, Field(discriminator="method"), Tag("fixed")]
        | Annotated[FlowToolResponse, Tag("flow_tool")]
        | Annotated[ValidationErrorResult, Tag("validation_error")],
        Discriminator(_result_tag),
    ],
    Field(discriminator="type"),
]


def reaction_job(item: ToolCall | ToolResult) -> int | None:
    """Identify job-local ordering, including server commands that carry no worker liveness."""
    if identity := item.execution():
        return identity[0]
    if isinstance(item, (ExecuteRequest, StopExecution, RecoveryRejected)):
        return item.arguments.job_id
    if isinstance(item, (InferenceRequest, InferenceResult)):
        return item.job_id
    return None


class Message[Payload: ToolCall | ToolResult](ProtocolModel):
    """Common message fields. Every field is required, including explicit nulls and [].

    Use a concrete control or directional message and its directional parser. This model
    performs static checks only; receipt ACKs confer no business completion or authority.
    """

    protocol_version: ProtocolVersion
    _no_payload_error: ClassVar[str | None] = None

    message_id: MessageId
    connection_epoch: ConnectionEpoch | None
    ack: StrictBool
    ack_id: MessageId | None
    control: Literal["register", "registered", "inventory", "heartbeat", "cancel_job", "error"] | None
    payload: list[Payload] = Field(max_length=MAX_PAYLOAD_ITEMS)

    @field_validator("protocol_version", mode="before")
    @classmethod
    def _version_type(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("protocol_version must be an integer")
        return value

    @model_validator(mode="after")
    def _message_contract(self) -> Self:
        if self.ack != (self.ack_id is not None):
            raise ValueError("ack and ack_id must occur together")
        ids = [item.message_id for item in self.payload]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate payload message_id")
        if self.control is None and not self.payload:
            if not self.ack or self.connection_epoch is not None:
                raise ValueError("empty payload without control requires a null-epoch ACK")
        elif self.control == "register":
            if self.connection_epoch is not None or self.ack:
                raise ValueError("Register has no epoch or prior control to acknowledge")
        elif self.control != "error" and self.connection_epoch is None:
            raise ValueError("established-connection messages require an epoch")
        if self._no_payload_error is not None and self.payload:
            raise ValueError(self._no_payload_error)
        return self


class WorkerMessage(Message[WorkerPayload]):
    """Worker message with control=None; empty payload is allowed only for a receipt ACK."""

    control: Literal[None]  # noqa: PYI061 - Pydantic's discriminator requires Literal for null.


class ServerMessage(Message[ServerPayload]):
    """Server message with control=None; empty payload is allowed only for a receipt ACK."""

    control: Literal[None]  # noqa: PYI061 - Pydantic's discriminator requires Literal for null.


class InventoryPage(ProtocolModel):
    """A bounded snapshot page. The receiver explicitly requests each subsequent page."""

    inventory: list[WorkspaceInventory] = Field(max_length=MAX_PAYLOAD_ITEMS)
    recoveries: list[RecoveryDescriptor] = Field(max_length=MAX_PAYLOAD_ITEMS)
    inventory_complete: StrictBool


class Register(Message[WorkerPayload], InventoryPage):
    control: Literal["register"]
    worker_id: str
    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    repo_workspace_limit: int = Field(strict=True, gt=0)
    execution_limit: int = Field(strict=True, gt=0)
    execute: StrictBool = True
    coding_agent: CodingBackend | None
    # Absence identifies a legacy worker: dispatch only its default, without a task field.
    allowed_coding_agents: list[CodingBackend] | None = Field(default=None, exclude_if=lambda v: v is None)
    inference: InferenceCapability | None

    @field_validator("allowed_coding_agents", mode="before")
    @classmethod
    def _normalize_allowed_agents(cls, value: object) -> object:
        if isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
            return list(dict.fromkeys(normalize_coding_backend(item) for item in value))
        return value

    @model_validator(mode="after")
    def _recovery_payload(self) -> Self:
        if self.execute and self.coding_agent is None:
            raise ValueError("coding workers must declare their agent type")
        if self.allowed_coding_agents is not None:
            if self.coding_agent is None:
                raise ValueError("allowed coding agents require a default agent")
            if self.coding_agent not in self.allowed_coding_agents:
                raise ValueError("allowed coding agents must include the default")
        if not self.execute and self.recoveries:
            raise ValueError("infer-only workers cannot recover coding execution")
        if self.payload:
            raise ValueError("registration acceptances follow recovery decisions")
        return self


class Inventory(Message[WorkerPayload], InventoryPage):
    _no_payload_error = "inventory cannot carry business payload"

    control: Literal["inventory"]


class Registered(Message[ServerPayload]):
    _no_payload_error = "registration decisions cannot carry business payload"

    control: Literal["registered"]
    heartbeat_interval: float
    recoveries: list[RecoveryDecision] = Field(max_length=MAX_PAYLOAD_ITEMS)
    ready: StrictBool


class Heartbeat(Message[WorkerPayload]):
    control: Literal["heartbeat"]
    job_id: int
    assignment_token: str

    @model_validator(mode="after")
    def _execution_payload(self) -> Self:
        if any(isinstance(item, RenewPushCredential) for item in self.payload):
            raise ValueError("credential renewal must not refresh the assignment lease")
        for item in self.payload:
            identity = item.execution()
            if identity is not None and identity != (self.job_id, self.assignment_token):
                raise ValueError("heartbeat and payload belong to different executions")
        return self


class CancelJob(Message[ServerPayload]):
    """Cancel only the inference assignment identified by this connection and token."""

    _no_payload_error = "CancelJob cannot carry business payload"

    control: Literal["cancel_job"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)


class ProtocolError(Message[ServerPayload]):
    _no_payload_error = "ProtocolError cannot carry business payload"

    control: Literal["error"]
    code: str
    detail: str


WorkerMessageUnion = Annotated[Register | Inventory | Heartbeat | WorkerMessage, Field(discriminator="control")]


ServerMessageUnion = Annotated[
    Registered | CancelJob | ProtocolError | ServerMessage, Field(discriminator="control")
]


_WORKER_MESSAGES: TypeAdapter[WorkerMessageUnion] = TypeAdapter(WorkerMessageUnion)


_SERVER_MESSAGES: TypeAdapter[ServerMessageUnion] = TypeAdapter(ServerMessageUnion)


def parse_worker_message(raw: str) -> WorkerMessageUnion:
    """Validate the complete worker message before any control or payload has effects."""

    return _WORKER_MESSAGES.validate_json(raw)


def parse_server_message(raw: str) -> ServerMessageUnion:
    """Validate the complete server message; historical records use durable decoders instead."""

    return _SERVER_MESSAGES.validate_json(raw)
