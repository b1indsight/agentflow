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

from app.contracts.conversation import JobHistoryRange
from app.contracts.protocol.common import ProtocolModel
from app.contracts.protocol.execution import (
    ArchiveIdentity,
    ExecutionStopped,
    TerminalPayload,
    matches_terminal_digest,
)
from app.domain.models import CodingBackend, WorkspaceBinding

_INTEGER = TypeAdapter(StrictInt)


class AgentInvocationRecord(BaseModel, extra="forbid"):
    mode: Literal["start", "resume", "fallback"]
    session_id: str | None
    exit_code: int
    failure: str | None = None
    after_push_expiry: bool = Field(default=False, exclude_if=lambda value: not value)


class ExecutionRecord(ProtocolModel):
    """Validated execution evidence for one Flow."""

    version: Annotated[Literal[5], BeforeValidator(_INTEGER.validate_python)] = 5
    coding_agent: CodingBackend | None = Field(default=None, exclude_if=lambda value: value is None)
    job_id: int
    flow_id: int
    assignment_token: str
    state: Literal["received", "started", "succeeded", "failed"]
    result_digest: str | None = None
    terminal: TerminalPayload | None = None
    acknowledged_terminal: dict[str, JsonValue] | None = None
    revision_phase: Literal["resume", "fallback"] | None = None
    fallback_consumed: bool = False
    invocations: list[AgentInvocationRecord] = Field(default_factory=list)
    # Legacy SQLite columns remain readable for stored execution evidence.
    archive_task: ArchiveIdentity | None = None
    root_identity: tuple[str, int, int]
    acknowledged: bool = False
    retire_after_ack: bool = False
    cleanup_verified: bool = False
    workspace: WorkspaceBinding | None = None
    workspace_bound: bool = False
    execution_nonce: str | None = None
    history: JobHistoryRange | None = None
    stopped: ExecutionStopped | None = None

    @model_validator(mode="before")
    @classmethod
    def _legacy_fields(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        normalized = dict(data)
        # A finished pre-v41 archive keeps the original terminal payload for digest checks.
        if normalized.get("acknowledged") or normalized.get("state") in ("succeeded", "failed"):
            archive = normalized.get("archive_task")
            if isinstance(archive, dict) and "repo_identity" in archive:
                normalized["archive_task"] = {
                    key: value for key, value in archive.items() if key != "repo_identity"
                }
        raw_workspace = normalized.get("workspace")
        if isinstance(raw_workspace, dict) and "slot_id" in raw_workspace and "workspace" not in raw_workspace:
            raw_workspace = {**raw_workspace, "workspace": raw_workspace["slot_id"]}
            del raw_workspace["slot_id"]
            normalized["workspace"] = raw_workspace
        legacy_keys = {"selected_repository", "selected_workspace", "selected_generation"}
        if legacy_keys & normalized.keys():
            selected_repository = normalized.pop("selected_repository", None)
            selected_workspace = normalized.pop("selected_workspace", None)
            selected_generation = normalized.pop("selected_generation", None)
            if (selected_workspace is None) != (selected_generation is None):
                raise ValueError("incomplete selected workspace identity")
            if raw_workspace is not None:
                if not isinstance(raw_workspace, dict):
                    raise ValueError("invalid legacy workspace binding")
                if selected_repository != raw_workspace.get("repository"):
                    raise ValueError("workspace belongs to another selected repository")
                if (selected_workspace, selected_generation) != (
                    raw_workspace.get("workspace"), raw_workspace.get("generation"),
                ):
                    raise ValueError("workspace differs from the selected assignment target")
                normalized.setdefault("workspace_bound", True)
            elif selected_workspace is not None:
                if selected_repository is None:
                    raise ValueError("incomplete selected workspace identity")
                normalized["workspace"] = {
                    "workspace": selected_workspace,
                    "repository": selected_repository,
                    "generation": selected_generation,
                    "flow_id": normalized.get("flow_id"),
                }
                normalized.setdefault("workspace_bound", False)
        return normalized

    @model_validator(mode="after")
    def _evidence(self) -> Self:
        if self.retire_after_ack and (not self.acknowledged or self.archive_task is None):
            raise ValueError("journal retirement has no acknowledged archive")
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
