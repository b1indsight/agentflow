"""Durable workspace identities and inventory validation, independent of filesystem operations."""

import re
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from app.domain.models import WorkspaceBinding
from app.domain.vcs import CommitSha
from app.worker.errors import VcsVerificationError

_DIRECTORY_IDENTITY = TypeAdapter(tuple[int, int])


def decode_inference(record: object) -> tuple[str, tuple[int, int] | None]:
    """Read the default directory reservation from SQLite or a legacy import."""
    match record:
        case {"workspace": name, **rest}:
            identity = rest.pop("directory_identity", None)
            if rest:
                raise ValueError("unexpected inference fields")
        case _:
            raise ValueError("invalid inference record")
    if not isinstance(name, str) or not re.fullmatch(r"[0-9a-f]{32}", name):
        raise ValueError("invalid inference workspace ID")
    return name, _DIRECTORY_IDENTITY.validate_python(identity) if identity is not None else None


def validate_repository(repository: str) -> tuple[str, str]:
    """Accept only an unambiguous GitHub owner/repository, never a path or URL."""
    parts = repository.split("/")
    if (len(parts) != 2 or any(
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", part)
        or part in {".", ".."} or "--flow-" in part for part in parts
    )):
        raise VcsVerificationError("binding", "invalid repository identity")
    return parts[0], parts[1]


class WorkspaceOwnershipError(VcsVerificationError):
    """The assigned target no longer matches the pool's allocation."""


class Workspace(BaseModel):
    """Durable slot inventory, including interrupted preparations."""

    model_config = ConfigDict(extra="forbid", frozen=True, serialize_by_alias=True)
    id: str = Field(alias="workspace", pattern=r"^[0-9a-f]{32}$")
    repository: str
    generation: int = Field(gt=0)
    flow_id: int | None = Field(default=None, gt=0)
    revision: CommitSha | None = Field(alias="baseline", default=None)
    # Older allocations predate target tracking and use the default Flow target.
    target_ref: str = "refs/remotes/origin/main"
    # Only an explicit interrupted preparation allows a destructive same-generation retry.
    preparing: bool = Field(default=False, strict=True, exclude_if=lambda value: not value)
    # Retain the previous access-log key across interrupted generation changes.
    previous_generation: int | None = Field(default=None, gt=0, exclude_if=lambda value: value is None)
    relative_path: str
    kind: Literal["copy", "worktree"]
    directory_identity: tuple[int, int] | None = None
    # Retain pre-v53 release evidence until the next generation claims this slot.
    release_job_id: int | None = None
    release_assignment_token: str | None = None

    @property
    def binding(self) -> WorkspaceBinding:
        if self.flow_id is None:
            raise WorkspaceOwnershipError("workspace", "workspace is unbound")
        return WorkspaceBinding(
            workspace=self.id,
            repository=self.repository,
            generation=self.generation,
            flow_id=self.flow_id,
        )

    @property
    def registered(self) -> bool:
        # An interrupted mkdir reserves an ID, but does not create usable capacity.
        return self.directory_identity is not None or self.flow_id is not None

    @model_validator(mode="after")
    def _validate_record(self) -> Self:
        expected = Path("workspaces", *validate_repository(self.repository), self.id)
        if self.relative_path != str(expected):
            raise VcsVerificationError("workspace", "invalid workspace manifest path")
        if self.preparing and (self.flow_id is None or self.release_job_id is not None):
            raise ValueError("preparation requires an active binding")
        if self.previous_generation is not None and (
            not self.preparing or self.previous_generation >= self.generation
        ):
            raise ValueError("previous generation requires a newer preparation")
        if (self.release_job_id is None) != (self.release_assignment_token is None):
            raise ValueError("incomplete release receipt fence")
        return self


def index_workspaces(inference_id: str | None, entries: list[Workspace]) -> dict[str, Workspace]:
    """Enforce the same inventory constraints on SQLite upgrades, reads and offline imports."""
    workspaces = {w.id: w for w in entries}
    if len(workspaces) != len(entries) or inference_id in workspaces:
        raise VcsVerificationError("workspace", "duplicate workspace manifest locations")
    flows = [w.flow_id for w in entries if w.flow_id is not None]
    if len(flows) != len(set(flows)):
        raise VcsVerificationError("workspace", "Flow has multiple workspace bindings")
    return workspaces
