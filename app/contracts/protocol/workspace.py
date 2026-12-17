"""Workspace provisioning, diff, skill sync, credential renewal and archive sub-protocol."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import ConfigDict, Field, SecretStr, field_serializer, model_validator

from app.contracts.protocol.common import (
    ExecutionIdentity,
    ProtocolModel,
    ToolCall,
    ToolResult,
    WirePushCapability,
    _ExecutionCall,
)
from app.domain.models import (
    MAX_WORKSPACE_DIFF_BYTES,
    WorkspaceBinding,
    WorkspaceDiff,
)


class RenewPushCredential(_ExecutionCall):
    """Worker-only request; installation, repository and permissions are server-owned."""

    method: Literal["worker.renew_push_credential"]
    arguments: ExecutionIdentity


class RenewPushCredentialResult(ToolResult):
    _outcome_spec = ("secret", "error", "credential renewal requires exactly one outcome")

    method: Literal["worker.renew_push_credential"]
    secret: WirePushCapability | None = None
    error: str | None = None


class WorkspaceBaselineQuery(ToolCall):
    method: Literal["worker.workspace_baseline"]
    binding: WorkspaceBinding


class WorkspaceBaselineResult(ToolResult):
    _outcome_spec = ("base_sha", "error", "baseline requires exactly one outcome")

    method: Literal["worker.workspace_baseline"]
    base_sha: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    error: Literal["workspace_unavailable", "query_busy"] | None = None


class WorkspaceDiffQuery(ToolCall):
    method: Literal["worker.workspace_diff"]
    binding: WorkspaceBinding
    previous: bool = Field(default=False, exclude_if=lambda value: not value)


class WorkspaceDiffResult(ToolResult):
    """Return the existing line counts and bounded Git bytes for a live read."""

    model_config = ConfigDict(ser_json_bytes="base64", val_json_bytes="base64")

    method: Literal["worker.workspace_diff"]
    counts: WorkspaceDiff | None = None
    patch: bytes | None = Field(default=None, max_length=MAX_WORKSPACE_DIFF_BYTES)
    error: Literal["workspace_unavailable", "query_busy"] | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if self.error is None:
            if self.counts is None or self.patch is None:
                raise ValueError("workspace diff requires counts and patch")
        elif self.counts is not None or self.patch is not None:
            raise ValueError("failed workspace diff cannot contain counts or patch")
        return self


class SkillRepositorySource(ProtocolModel):
    """The inference workspace has no assignment token; clone with a skill-repo-only read grant."""

    repository: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$")
    # A configured but inaccessible source must not be mistaken for a cleared setting.
    token: SecretStr | None

    @field_serializer("token", when_used="json")
    def _serialize_token(self, token: SecretStr | None) -> str | None:
        return token.get_secret_value() if token else None


class SyncSkills(ToolCall):
    method: Literal["worker.sync_skills"]
    source: SkillRepositorySource | None


class FlowArchived(ToolCall):
    """An attempt has been archived. Upgraded pending notices may only identify its session."""

    method: Literal["worker.flow_archived"]
    flow_id: int | None = Field(gt=0)
    attempt_id: int | None = Field(gt=0)
    session_id: str | None

    @model_validator(mode="after")
    def _identity(self) -> Self:
        if (self.flow_id is None) != (self.attempt_id is None):
            raise ValueError("flow and attempt IDs must appear together")
        if self.flow_id is None and not self.session_id:
            raise ValueError("a legacy archive notification must identify its session")
        return self


class SessionArchiveResult(ToolResult):
    method: Literal["worker.flow_archived"]
    error_message: str | None = None


class RepositoryDemand(ToolCall):
    """Level-triggered capacity request; it grants no job or Flow ownership."""

    method: Literal["worker.provision"]
    repository: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*$")


class ProvisionError(StrEnum):
    """Public repository-local failures; only filesystem errors retry automatically."""

    INVALID_REPOSITORY = "invalid_repository"
    WORKSPACE_CONFLICT = "workspace_conflict"
    FILESYSTEM_ERROR = "filesystem_error"


class ProvisionResult(ToolResult):
    """Finish one capacity request; only separately reported inventory grants capacity."""

    method: Literal["worker.provision"]
    repository: str
    error: ProvisionError | None
