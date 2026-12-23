"""A repository workspace, its durable state and checkout operations."""

from __future__ import annotations

import asyncio
import shutil
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from app.domain.models import WorkspaceBinding, WorkspaceDiff
from app.domain.vcs import CommitSha
from app.worker.workspace.credentials import validate_repository
from app.worker.workspace.git_identity import configure_git_identity
from app.worker.workspace.vcs import (
    VcsVerificationError,
    _required_stdout,
    align_repository,
    clean_repository,
    filesystem_operation,
    require_idle_repository,
    verify_checkout,
    worktree_registered,
)
from app.worker.workspace.workspace_diff import workspace_diff


class WorkspaceOwnershipError(VcsVerificationError):
    """The assigned target no longer matches the pool's allocation."""


class Workspace(BaseModel):
    """A registered checkout. Each allocation gets a new immutable snapshot."""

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

    # Only a checkout delivered by get() can access the live directory.
    _locate: Callable[[WorkspaceBinding], tuple[Workspace, Path]] | None = PrivateAttr(default=None)
    _lock: asyncio.Lock | None = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _legacy_record(cls, data: object) -> object:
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

    def _checkout(self) -> tuple[Path, str]:
        if self.revision is None or self._locate is None:
            raise VcsVerificationError("workspace", "workspace is not ready")
        current, path = self._locate(self.binding)
        verify_checkout(current.revision, self.revision, stage="workspace")
        return path, self.revision

    @property
    def _repository_lock(self) -> asyncio.Lock:
        if self._lock is None:
            raise VcsVerificationError("workspace", "workspace is not ready")
        return self._lock

    @property
    def path(self) -> Path:
        return self._checkout()[0]

    @property
    def baseline(self) -> str:
        return self._checkout()[1]

    async def diff(self, *, previous: bool = False, delivered: str | None = None) -> tuple[WorkspaceDiff, bytearray]:
        async with self._repository_lock:
            path, baseline = self._checkout()
            return await workspace_diff(path, baseline, previous=previous, delivered=delivered,
                                        target_ref=self.target_ref)

    async def configure_git_identity(self, bot_login: str, bot_user_id: int) -> None:
        async with self._repository_lock:
            await configure_git_identity(self.path, bot_login, bot_user_id)

    async def _prepare(self, path: Path, seed: Path, revision: str,
                       discard: Callable[[], Awaitable[None]]) -> None:
        """Only called under the repository lock, before recording the baseline."""
        empty = not any(path.iterdir())
        if self.kind == "copy":
            if empty:
                await require_idle_repository(seed)
                if (seed / ".git").is_file():
                    raise VcsVerificationError("workspace", "linked seed cannot be fully copied")
                try:
                    await filesystem_operation(shutil.copytree, seed, path,
                                               symlinks=True, dirs_exist_ok=True)
                except BaseException:
                    await discard()
                    raise
            if (path / ".git").is_file():
                raise VcsVerificationError("workspace", "full copy has external Git metadata")
            await clean_repository(path)
            await align_repository(path, seed, revision)
        else:
            if not (seed / ".git").is_dir():
                raise VcsVerificationError("workspace", "overflow requires a standalone Git seed")
            if empty:
                await _required_stdout("workspace", "git", "worktree", "add", "--detach",
                                       str(path), revision, cwd=seed)
            else:
                await self._verify_worktree(path, seed)
                await clean_repository(path)
                await _required_stdout("workspace", "git", "checkout", "--no-overwrite-ignore",
                                       "--detach", revision, cwd=path)

    async def _verify_worktree(self, path: Path, seed: Path) -> None:
        common = await _required_stdout(
            "workspace", "git", "rev-parse", "--path-format=absolute", "--git-common-dir", cwd=path,
        )
        if Path(common) != seed / ".git" or not await worktree_registered(seed, path):
            raise VcsVerificationError("workspace", "worktree ownership does not match seed")
