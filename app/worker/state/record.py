"""Schema and validation for durable SQLite execution records."""

from __future__ import annotations

from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    BeforeValidator,
    Field,
    JsonValue,
    StrictInt,
    TypeAdapter,
    model_validator,
)

from app.contracts.protocol.common import ProtocolModel
from app.contracts.protocol.execution import (
    ArchiveIdentity,
    ExecutionStopped,
    RecoveryDescriptor,
    TerminalPayload,
    matches_terminal_digest,
)
from app.domain.models import CodingBackend, WorkspaceBinding
from app.domain.tracing import TraceId

_INTEGER = TypeAdapter(StrictInt)


class AgentInvocationRecord(BaseModel, extra="forbid"):
    mode: Literal["start", "resume"]
    session_id: str | None
    exit_code: int
    failure: str | None = None


class ExecutionRecord(ProtocolModel):
    """Validated execution evidence for one Flow."""

    version: Annotated[Literal[5], BeforeValidator(_INTEGER.validate_python)] = 5
    coding_agent: CodingBackend | None = None
    job_id: int
    trace_id: TraceId | None = None
    attempt_id: int | None = Field(default=None, gt=0)
    flow_id: int | None
    assignment_token: str
    state: Literal["received", "started", "succeeded", "failed"]
    result_digest: str | None = None
    terminal: TerminalPayload | None = None
    acknowledged_terminal: dict[str, JsonValue] | None = None
    invocations: list[AgentInvocationRecord] = Field(default_factory=list)
    # Legacy SQLite columns remain readable for stored execution evidence.
    archive_task: ArchiveIdentity | None = None
    root_identity: tuple[str, int, int] | None
    acknowledged: bool = False
    workspace: WorkspaceBinding | None = None
    workspace_bound: bool = False
    execution_nonce: str | None = None
    stopped: ExecutionStopped | None = None

    def recovery(self, *, executor_active: bool) -> RecoveryDescriptor:
        if self.flow_id is None:
            raise ValueError("connection-local executions cannot be recovered")
        return RecoveryDescriptor(
            job_id=self.job_id,
            assignment_token=self.assignment_token,
            state=self.state,
            result_digest=self.result_digest,
            stop_request_id=self.stopped.request_id if self.stopped else None,
            executor_active=self.state == "started" and executor_active,
        )

    @model_validator(mode="after")
    def _evidence(self) -> Self:
        if (self.flow_id is None) != (self.root_identity is None):
            raise ValueError("journal requires both a Flow and a root")
        if self.workspace_bound and self.workspace is None:
            raise ValueError("bound execution is missing its workspace")
        if self.workspace is not None and self.workspace.flow_id != self.flow_id:
            raise ValueError("workspace belongs to another Flow")
        if self.terminal is not None and (
            (self.terminal.job_id, self.terminal.assignment_token)
            != (self.job_id, self.assignment_token)
            or not matches_terminal_digest(self.terminal, self.result_digest)
            or self.terminal.type != self.state
        ):
            raise ValueError("journal result does not match its assignment, state or digest")
        if self.acknowledged_terminal is not None:
            receipt = self.acknowledged_terminal
            if ((not self.acknowledged and self.stopped is None) or self.terminal is not None or self.state != "succeeded"
                    or receipt.get("type") != self.state or receipt.get("job_id") != self.job_id
                    or receipt.get("assignment_token") != self.assignment_token
                    or not matches_terminal_digest(receipt, self.result_digest)):
                raise ValueError("acknowledged terminal does not match its settled execution")
        elif self.terminal is None and (
            self.result_digest is not None or self.state in {"succeeded", "failed"}
        ):
            raise ValueError("terminal journal evidence is missing")
        if self.stopped is not None and (
            self.stopped.job_id,
            self.stopped.flow_id,
            self.stopped.assignment_token,
            self.stopped.execution_nonce,
        ) != (self.job_id, self.flow_id, self.assignment_token, self.execution_nonce):
            raise ValueError("journal stop receipt does not match its execution")
        return self
