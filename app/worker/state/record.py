"""Schema and validation for durable SQLite execution records."""

from __future__ import annotations

import subprocess
import sys
from functools import cache
from pathlib import Path
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    BaseModel,
    BeforeValidator,
    Field,
    JsonValue,
    StrictInt,
    TypeAdapter,
    model_validator,
)

from app.contracts.protocol import (
    ArchiveTask,
    ExecutionStopped,
    ProtocolModel,
    TerminalPayload,
    matches_terminal_digest,
)
from app.domain.models import CodingBackend, WorkspaceBinding

_INTEGER = TypeAdapter(StrictInt)
LOST_EXECUTOR_ERROR = "Worker lost the executor before it returned a result"


@cache
def host_boot_id() -> str | None:
    """A host reboot, unlike a worker restart, proves detached writers have exited."""
    try:
        if sys.platform == "darwin":
            value = subprocess.check_output(
                ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"], text=True, timeout=2,
            )
        elif sys.platform == "linux":
            value = Path("/proc/sys/kernel/random/boot_id").read_text()
        else:
            return None
        return UUID(value.strip()).hex
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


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
    archive_task: ArchiveTask | None = None
    root_identity: tuple[str, int, int]
    acknowledged: bool = False
    retire_after_ack: bool = False
    cleanup_verified: bool = False
    workspace: WorkspaceBinding | None = None
    selected_repository: str | None = None
    selected_workspace: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    selected_generation: int | None = Field(default=None, strict=True, gt=0)
    execution_nonce: str | None = None
    writer_boot: str | None = Field(default=None, pattern=r"^(unknown|[a-f0-9]{32})$")
    stopped: ExecutionStopped | None = None

    @property
    def writer_unconfirmed(self) -> bool:
        """A lost executor can leave children running even after failure acceptance."""
        if self.state != "failed" or self.writer_boot is None or self.stopped is not None:
            return False
        current = host_boot_id()
        return current is None or self.writer_boot in ("unknown", current)

    @model_validator(mode="before")
    @classmethod
    def _historical_archive_task(cls, data: object) -> object:
        # A finished pre-v41 archive keeps the original terminal payload for digest checks.
        if isinstance(data, dict) and (data.get("acknowledged") or data.get("state") in ("succeeded", "failed")):
            archive = data.get("archive_task")
            if isinstance(archive, dict) and "repo_identity" in archive:
                return {**data, "archive_task": {key: value for key, value in archive.items() if key != "repo_identity"}}
        return data

    @model_validator(mode="after")
    def _evidence(self) -> Self:
        if self.retire_after_ack and (not self.acknowledged or self.archive_task is None):
            raise ValueError("journal retirement has no acknowledged archive")
        if (self.selected_workspace is None) != (self.selected_generation is None):
            raise ValueError("incomplete selected workspace identity")
        if self.workspace is not None:
            if self.workspace.flow_id != self.flow_id:
                raise ValueError("workspace belongs to another Flow")
            if self.selected_repository != self.workspace.repository:
                raise ValueError("workspace belongs to another selected repository")
            if (self.selected_workspace, self.selected_generation) != (
                self.workspace.slot_id, self.workspace.generation
            ):
                raise ValueError("workspace differs from the selected assignment target")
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
