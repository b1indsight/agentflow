"""Durable inventory schema shared by workspace allocation and database migration."""

import re
from collections.abc import Iterable
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.domain.models import WorkspaceBinding, WorkspaceInventory
from app.worker.errors import VcsVerificationError


class WorkspaceSlot(BaseModel):
    """A concrete inventory location, optionally reserved by a real Flow."""

    model_config = ConfigDict(extra="forbid")
    workspace: str = Field(pattern=r"^[0-9a-f]{32}$")
    repository: str
    generation: int = Field(gt=0)
    flow_id: int | None = Field(default=None, gt=0)
    baseline: str | None = Field(default=None, pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
    # Only an explicit interrupted preparation allows a destructive same-generation retry.
    preparing: bool = Field(default=False, strict=True, exclude_if=lambda value: not value)
    relative_path: str
    kind: Literal["copy", "worktree"]
    directory_identity: tuple[int, int] | None = None
    # Retain pre-v53 release evidence until the next generation claims this slot.
    release_job_id: int | None = None
    release_assignment_token: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _legacy_slot(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        normalized = dict(data)
        if "slot_id" in normalized and "workspace" not in normalized:
            normalized["workspace"] = normalized.pop("slot_id")
        if "binding" in normalized and "flow_id" not in normalized:
            binding = normalized.pop("binding")
            if binding is not None:
                if not isinstance(binding, dict):
                    raise ValueError("invalid legacy workspace binding")
                binding_workspace = binding.get("workspace", binding.get("slot_id"))
                if (
                    binding_workspace != normalized.get("workspace")
                    or binding.get("repository") != normalized.get("repository")
                    or binding.get("generation") != normalized.get("generation")
                ):
                    raise ValueError("workspace binding does not match inventory")
                normalized["flow_id"] = binding.get("flow_id")
        return normalized

    @property
    def binding(self) -> WorkspaceBinding | None:
        if self.flow_id is None:
            return None
        return WorkspaceBinding(
            workspace=self.workspace,
            repository=self.repository,
            generation=self.generation,
            flow_id=self.flow_id,
        )

    def inventory_item(self) -> WorkspaceInventory:
        return WorkspaceInventory(
            workspace=self.workspace,
            repository=self.repository,
            generation=self.generation,
            flow_id=self.flow_id,
        )

    @model_validator(mode="after")
    def _fences(self) -> Self:
        if self.preparing and (self.flow_id is None or self.release_job_id is not None):
            raise ValueError("preparation requires an active binding")
        if (self.release_job_id is None) != (self.release_assignment_token is None):
            raise ValueError("incomplete release receipt fence")
        return self


class WorkspaceOwnershipError(VcsVerificationError):
    """The assigned target no longer matches the pool's allocation."""


def assigned_slot[Slot: (WorkspaceSlot, WorkspaceInventory)](
    slots: Iterable[Slot], target: WorkspaceBinding, *, initial: bool,
) -> Slot:
    """Resolve a dispatch against reported inventory or the live slots under the repository lock."""
    slot = next((s for s in slots if s.workspace == target.workspace), None)
    if (slot is None or slot.repository != target.repository
            or target.generation < slot.generation
            or (target.generation > slot.generation and not initial)):
        raise WorkspaceOwnershipError("workspace", "assigned workspace identity or generation mismatch")
    if target.generation == slot.generation and slot.flow_id not in {None, target.flow_id}:
        raise WorkspaceOwnershipError("workspace", "assigned workspace is still bound")
    return slot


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
    model_config = ConfigDict(extra="forbid")
    version: Literal[3] = 3
    worker_id: str
    root_identity: tuple[str, int, int]
    inference: InferenceWorkspace | None = None
    slots: list[WorkspaceSlot] = Field(default_factory=list)

    def validate_owner(self, worker_id: str | None) -> Self:
        if worker_id is not None and self.worker_id != worker_id:
            raise VcsVerificationError("workspace", "workspace manifest belongs to another worker")
        ids = [slot.workspace for slot in self.slots]
        if self.inference is not None:
            ids.append(self.inference.workspace)
        if len(ids) != len(set(ids)):
            raise VcsVerificationError("workspace", "duplicate workspace manifest locations")
        flows = [slot.flow_id for slot in self.slots if slot.flow_id is not None]
        if len(flows) != len(set(flows)):
            raise VcsVerificationError("workspace", "Flow has multiple workspace bindings")
        for slot in self.slots:
            expected = Path("workspaces", *validate_repository(slot.repository), slot.workspace)
            if slot.relative_path != str(expected):
                raise VcsVerificationError("workspace", "invalid workspace manifest path")
        return self


def validate_repository(repository: str) -> tuple[str, str]:
    """Accept only an unambiguous GitHub owner/repository, never a path or URL."""
    parts = repository.split("/")
    if (len(parts) != 2 or any(
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", part)
        or part in {".", ".."} or "--flow-" in part for part in parts
    )):
        raise VcsVerificationError("binding", "invalid repository identity")
    return parts[0], parts[1]
