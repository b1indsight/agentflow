"""Durable inventory schema shared by workspace allocation and database migration."""

from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.worker.errors import VcsVerificationError
from app.worker.workspace.credentials import validate_repository
from app.worker.workspace.workspace import Workspace


class InferenceWorkspace(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    directory_identity: tuple[int, int] | None = None

    @model_validator(mode="before")
    @classmethod
    def _legacy_slot_id(cls, data: object) -> object:
        if isinstance(data, dict) and "slot_id" in data and "workspace" not in data:
            normalized = dict(data)
            normalized["workspace"] = normalized.pop("slot_id")
            return normalized
        return data


class WorkspaceManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", serialize_by_alias=True)
    version: Literal[3] = 3
    worker_id: str
    root_identity: tuple[str, int, int]
    inference: InferenceWorkspace | None = None
    workspaces: list[Workspace] = Field(alias="slots", default_factory=list)

    def validate_owner(self, worker_id: str | None) -> Self:
        if worker_id is not None and self.worker_id != worker_id:
            raise VcsVerificationError("workspace", "workspace manifest belongs to another worker")
        ids = [workspace.id for workspace in self.workspaces]
        if self.inference is not None:
            ids.append(self.inference.workspace)
        if len(ids) != len(set(ids)):
            raise VcsVerificationError("workspace", "duplicate workspace manifest locations")
        flows = [workspace.flow_id for workspace in self.workspaces if workspace.flow_id is not None]
        if len(flows) != len(set(flows)):
            raise VcsVerificationError("workspace", "Flow has multiple workspace bindings")
        for workspace in self.workspaces:
            expected = Path("workspaces", *validate_repository(workspace.repository), workspace.id)
            if workspace.relative_path != str(expected):
                raise VcsVerificationError("workspace", "invalid workspace manifest path")
        return self
