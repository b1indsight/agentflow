"""Worker-owned directories; the controller assigns generations and the runtime fences writers.

The runtime holds WorkerRootLock and proves the previous executor has stopped before accepting
a newer allocation. Filesystem failures are operation results, never persistent failure states.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
from collections import defaultdict
from collections.abc import Callable, Iterator
from pathlib import Path
from uuid import uuid4

from loguru import logger
from pydantic import TypeAdapter

from app.contracts.protocol.workspace import ProvisionError
from app.domain.branches import validate_base_branch
from app.domain.models import PushCapability, WorkspaceBinding, WorkspaceInventory
from app.worker.config import DEFAULT_WORKSPACE_BUDGET_BYTES
from app.worker.state.database import (
    INFERENCE,
    POOL_ROOT,
    SLOTS,
    WORKER_ID,
    KeyValue,
    sync_directory,
    transaction,
)
from app.worker.workspace import artifacts
from app.worker.workspace.credentials import validate_repository
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import (
    VcsVerificationError,
    ensure_seed,
    filesystem_operation,
    ignored_files,
    require_repository,
    verify_checkout,
)
from app.worker.workspace.workspace import Workspace, WorkspaceOwnershipError

_ROOT_IDENTITY = TypeAdapter(tuple[str, int, int])
_DIRECTORY_IDENTITY = TypeAdapter(tuple[int, int])


class RepositoryProvisionError(VcsVerificationError):
    """A local capacity refusal that does not invalidate the shared worker manifest."""

    def __init__(self, code: ProvisionError, message: str) -> None:
        super().__init__("workspace", message)
        self.code = code


class RepositoryWorkspaces:
    """Own registered directories on one event loop under the runtime's root lock.

    Provisioning needs no credentials or Flow. A lookup never selects a replacement location.
    Manifest transactions contain no awaits. The repository lock serializes preparation with
    asynchronous checkout operations. Acknowledgements never change directory ownership.
    """

    def __init__(self, root: Path, worker_id: str, *, limit: int = 2,
                 budget_bytes: int = DEFAULT_WORKSPACE_BUDGET_BYTES):
        if limit < 1:
            raise ValueError("workspace limit must be positive")
        self.root = root.absolute()
        self.worker_id = worker_id
        self.limit = limit
        self.budget_bytes = budget_bytes
        self._reclaim_lock = asyncio.Lock()
        self._repository_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._opened_directories: dict[Path, tuple[int, int]] = {}

    def _managed(self, relative: Path) -> Path:
        if relative.is_absolute() or ".." in relative.parts:
            raise VcsVerificationError("workspace", "workspace path escapes worker root")
        cursor = self.root
        for component in (".", *relative.parts):
            cursor /= component
            if cursor.is_symlink() or (cursor.exists() and not cursor.is_dir()):
                raise VcsVerificationError("workspace", "repository path is a file or symlink")
        return cursor

    @staticmethod
    def decode_inference(record: object) -> tuple[str, tuple[int, int] | None]:
        """Read the default directory reservation from SQLite or a legacy import."""
        match record:
            case {"workspace": name, **rest} | {"slot_id": name, **rest}:
                identity = rest.pop("directory_identity", None)
                if rest:
                    raise ValueError("unexpected inference fields")
            case _:
                raise ValueError("invalid inference record")
        if not isinstance(name, str) or not re.fullmatch(r"[0-9a-f]{32}", name):
            raise ValueError("invalid inference workspace ID")
        return name, _DIRECTORY_IDENTITY.validate_python(identity) if identity is not None else None

    @staticmethod
    def index(inference_id: str | None, entries: list[Workspace]) -> dict[str, Workspace]:
        """Enforce the same inventory constraints on SQLite reads and offline imports."""
        workspaces = {w.id: w for w in entries}
        if len(workspaces) != len(entries) or inference_id in workspaces:
            raise VcsVerificationError("workspace", "duplicate workspace manifest locations")
        flows = [w.flow_id for w in entries if w.flow_id is not None]
        if len(flows) != len(set(flows)):
            raise VcsVerificationError("workspace", "Flow has multiple workspace bindings")
        return workspaces

    def _load(self) -> tuple[tuple[str, bool] | None, dict[str, Workspace]]:
        self._managed(Path("."))
        self.root.mkdir(parents=True, exist_ok=True)
        self._directory_identity(self.root)
        with transaction(self.root) as db:
            rows = dict(db.execute("SELECT key,value FROM kv WHERE key GLOB 'workspace/*' ORDER BY rowid"))
            owner = db.execute("SELECT value FROM kv WHERE key=?", (WORKER_ID,)).fetchone()
        if owner and owner[0] != self.worker_id:
            raise VcsVerificationError("workspace", "workspace manifest belongs to another worker/root")
        if not rows:
            for relative in ("workspaces", "inference"):
                locations = self._managed(Path(relative))
                if locations.exists() and any(locations.iterdir()):
                    raise VcsVerificationError("workspace", "workspace manifest missing; refusing adoption")
            return None, {}
        try:
            if owner is None:
                raise ValueError("missing worker identity")
            _ROOT_IDENTITY.validate_json(rows.pop(POOL_ROOT))
            raw = rows.pop(INFERENCE, None)
            name, identity = self.decode_inference(json.loads(raw)) if raw is not None else (None, None)
            entries = []
            for key, raw in rows.items():
                workspace = Workspace.model_validate_json(raw)
                if key != SLOTS + workspace.id:
                    raise ValueError("workspace identity differs from its key")
                entries.append(workspace)
        except (KeyError, ValueError) as error:
            raise VcsVerificationError("workspace", "invalid workspace manifest") from error
        inference = (name, identity is not None) if name is not None else None
        return inference, self.index(name, entries)

    def _save(self, *workspaces: Workspace) -> None:
        with transaction(self.root, write=True) as db:
            KeyValue.set_many(db, {SLOTS + workspace.id: workspace.model_dump_json() for workspace in workspaces})

    def _directory_identity(self, path: Path) -> tuple[int, int]:
        # A restored volume has new inodes. Pin each directory only for this runtime.
        stat = path.stat()
        identity = stat.st_dev, stat.st_ino
        if self._opened_directories.setdefault(path, identity) != identity:
            raise VcsVerificationError("workspace", "workspace directory identity changed")
        return identity

    def initialize(self) -> None:
        """Create the default workspace once, or reopen the registered directory."""
        inference, _ = self._load()
        if inference is None:
            directory = self._managed(Path("inference"))
            if directory.exists() and any(directory.iterdir()):
                raise VcsVerificationError("workspace", "unregistered inference workspace")
            name = uuid4().hex
            with transaction(self.root, write=True) as db:
                KeyValue.set_many(db, {
                    WORKER_ID: self.worker_id,
                    POOL_ROOT: json.dumps((str(self.root.resolve()), *self._directory_identity(self.root))),
                    INFERENCE: json.dumps({"workspace": name, "directory_identity": None}),
                })
        else:
            name, registered = inference
            if registered:
                self._directory(inference)
                return
        # An interruption after mkdir but before recording identity cannot authorize adoption.
        path = self._managed(Path("inference", name))
        if path.exists():
            raise VcsVerificationError("workspace", "inference initialization requires recovery")
        path.mkdir(parents=True, mode=0o700)
        sync_directory(path.parent)
        identity = self._directory_identity(path)
        KeyValue(self.root, INFERENCE).set(json.dumps({"workspace": name, "directory_identity": identity}))

    @property
    def inference_path(self) -> Path:
        return self._directory(self._load()[0])

    def _directory(self, workspace: Workspace | tuple[str, bool] | None) -> Path:
        if workspace is None:
            raise VcsVerificationError("workspace", "default workspace has not been initialized")
        if isinstance(workspace, Workspace):
            relative, registered = Path(workspace.relative_path), workspace.directory_identity is not None
        else:
            name, registered = workspace
            relative = Path("inference", name)
        path = self._managed(relative)
        if not path.exists():
            raise VcsVerificationError("workspace", "workspace directory is missing")
        if not registered:
            raise VcsVerificationError("workspace", "workspace directory identity is missing")
        self._directory_identity(path)
        return path

    def inventory(self) -> tuple[WorkspaceInventory, ...]:
        """Report registered identities without turning transient IO failures into pool state.

        A missing directory can still have an allocation record. Only an unfinished provisioning
        attempt with no binding or proven directory is omitted; it is retried in place.
        """
        inference, workspaces = self._load()
        default = self._directory(inference)
        return (
            WorkspaceInventory(workspace=default.name, repository=None, generation=1, flow_id=None),
            *(WorkspaceInventory(workspace=w.id, repository=w.repository, generation=w.generation, flow_id=w.flow_id)
              for w in workspaces.values() if w.registered),
        )

    def _materialize(self, workspace: Workspace) -> Workspace:
        """Create only an explicitly unmaterialized location, never adopt existing contents."""
        if workspace.directory_identity is not None:
            self._directory(workspace)
            return workspace
        path = self._managed(Path(workspace.relative_path))
        if path.exists():
            raise VcsVerificationError("workspace", "unregistered workspace unexpectedly exists")
        path.mkdir(parents=True, mode=0o700)
        self._opened_directories.pop(path, None)
        identity = self._directory_identity(path)
        sync_directory(path.parent)
        return workspace.model_copy(update={"directory_identity": identity})

    async def provision(self, repository: str, *, target_count: int | None = None) -> None:
        """Register empty concrete directories up to this repository's configured quota."""
        try:
            owner, name = validate_repository(repository)
        except VcsVerificationError as error:
            raise RepositoryProvisionError(ProvisionError.INVALID_REPOSITORY, str(error)) from error
        self.initialize()
        _, workspaces = self._load()
        # Shared root/manifest failures remain fatal. Only this repository's operations
        # below may become an ordinary capacity result on the shared connection.
        self._managed(Path("workspaces"))
        registered = [w for w in workspaces.values() if w.repository == repository]
        known = {w.id for w in registered}
        try:
            directory = self._managed(Path("workspaces", owner, name))
            if directory.exists() and any(p.name not in known for p in directory.iterdir()):
                raise VcsVerificationError("workspace", "unregistered repository workspace; refusing adoption")
        except VcsVerificationError as error:
            raise RepositoryProvisionError(ProvisionError.WORKSPACE_CONFLICT, str(error)) from error
        except OSError as error:
            raise RepositoryProvisionError(ProvisionError.FILESYSTEM_ERROR, "repository directory unavailable") from error
        # Failed creation reserves its ID, not a permanent failure state or an extra workspace.
        # No awaits in this transaction: concurrent demands cannot over-provision.
        # The target is absolute so a retried request cannot spend capacity twice.
        target = self.limit if target_count is None else min(target_count, self.limit)
        remaining = target - sum(w.registered for w in registered)
        for index in range(max(len(registered), target)):
            if index == len(registered):
                workspace_id = uuid4().hex
                workspace = Workspace(
                    workspace=workspace_id, repository=repository, generation=1,
                    relative_path=str(Path("workspaces", owner, name, workspace_id)),
                    kind="worktree" if any(w.kind == "copy" for w in registered) else "copy",
                )
                registered.append(workspace)
                self._save(workspace)
            else:
                workspace = registered[index]
            if workspace.flow_id is not None:
                continue
            if not workspace.registered:
                if remaining <= 0:
                    continue
                remaining -= 1
            try:
                workspace = self._materialize(workspace)
            except VcsVerificationError as error:
                raise RepositoryProvisionError(ProvisionError.WORKSPACE_CONFLICT, str(error)) from error
            except OSError as error:
                raise RepositoryProvisionError(ProvisionError.FILESYSTEM_ERROR, "workspace creation failed") from error
            self._save(workspace)

    def _registered_paths(self) -> Iterator[Path]:
        inference, workspaces = self._load()
        yield self._directory(inference)
        for workspace in workspaces.values():
            if workspace.directory_identity is not None or self._managed(Path(workspace.relative_path)).exists():
                yield self._directory(workspace)

    def for_assignment(self, target: WorkspaceBinding, *, initial: bool) -> Workspace:
        """Resolve the registered location before receipt, without opening or altering the checkout."""
        inference, workspaces = self._load()
        self._directory(inference)
        workspace = workspaces.get(target.workspace)
        if (workspace is None or workspace.repository != target.repository
                or not workspace.registered
                or target.generation < workspace.generation
                or (target.generation > workspace.generation and not initial)):
            raise WorkspaceOwnershipError("workspace", "assigned workspace identity or generation mismatch")
        if target.generation == workspace.generation:
            if workspace.flow_id not in {None, target.flow_id}:
                raise WorkspaceOwnershipError("workspace", "assigned workspace is still bound")
            if workspace.release_job_id is not None:
                raise WorkspaceOwnershipError("workspace", "assigned workspace was released")
        return workspace

    def _owned(self, binding: WorkspaceBinding) -> Workspace:
        _, workspaces = self._load()
        workspace = workspaces.get(binding.workspace)
        if workspace is None or workspace.flow_id is None or workspace.binding != binding:
            raise WorkspaceOwnershipError("workspace", "workspace ownership or allocation generation mismatch")
        return workspace

    def _ready(self, binding: WorkspaceBinding) -> tuple[Workspace, Path]:
        workspace = self._owned(binding)
        if workspace.preparing or workspace.revision is None or workspace.release_job_id is not None:
            raise VcsVerificationError("workspace", "workspace is not ready")
        path = self._directory(workspace)
        require_repository(path)
        return workspace, path

    async def _discard_partial_copy(self, binding: WorkspaceBinding) -> None:
        path = self._directory(self._owned(binding))
        await filesystem_operation(shutil.rmtree, path)
        self._save(self._owned(binding).model_copy(update={"directory_identity": None}))

    def history_media(self, binding: WorkspaceBinding) -> Path:
        """Private media belongs to one slot generation, independent of checkout disk budgets."""
        return self._media_directory(binding.workspace, binding.generation)

    def _media_directory(self, slot: str, generation: int) -> Path:
        return self._managed(Path("artifacts", slot, str(generation)))

    def _clear_history_media(self, slot: str, generation: int) -> None:
        directory = self._media_directory(slot, generation)
        if directory.exists():
            shutil.rmtree(directory)

    async def _reclaim(self, target: WorkspaceBinding, previous: int,
                       authorize: Callable[[], None]) -> None:
        """Count all slots but reclaim only the checkout locked for this handover."""
        candidates: list[artifacts.Artifact] = []
        used = 0
        for workspace in self._load()[1].values():
            if not workspace.registered:
                continue
            try:
                directory = self._directory(workspace)
                generation = previous if workspace.id == target.workspace else None
                if generation:
                    require_repository(directory)
                ignored = await ignored_files(directory) if generation else set()
                size, found = await filesystem_operation(artifacts.scan, self.root, directory, generation, ignored)
            except (OSError, VcsVerificationError):
                logger.warning("Skipping unavailable workspace {}. Disk usage is incomplete", workspace.id)
                continue
            used += size
            candidates.extend(found)

        for item in sorted(candidates, key=artifacts.Artifact.order):
            if used <= self.budget_bytes:
                break
            directory = self._directory(self._owned(target))
            try:
                require_repository(directory)
                ignored = await ignored_files(directory, item.target)
                if any(item.directory / name not in ignored for name in item.files):
                    continue
            except (OSError, VcsVerificationError):
                logger.warning("Skipping unverifiable artifact in workspace {}", target.workspace)
                continue
            authorize()
            directory = self._directory(self._owned(target))
            try:
                used -= await filesystem_operation(
                    artifacts.remove, directory, self._opened_directories[directory], item,
                )
            except OSError:
                logger.warning("Could not remove artifact in workspace {}", target.workspace)
        if used > self.budget_bytes:
            logger.warning("Workspace budget exceeded by {} bytes after artifact cleanup", used - self.budget_bytes)

    async def file_operation[T](self, binding: WorkspaceBinding, operation: Callable[[int, Path], T],
                                *, active: Callable[[], bool] | None = None) -> T:
        """Fence checkout reuse until even a cancelled filesystem operation has finished."""
        async with self._repository_locks[binding.repository]:
            _, path = self._ready(binding)
            if active is not None and not active():
                raise WorkspaceOwnershipError("workspace", "assignment ended")
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                stat = os.fstat(fd)
                if (stat.st_dev, stat.st_ino) != self._opened_directories[path]:
                    raise WorkspaceOwnershipError("workspace", "workspace directory changed")
                return await filesystem_operation(operation, fd, path)
            finally:
                os.close(fd)

    async def get(
        self, binding: WorkspaceBinding, *,
        initial_target: Callable[[], WorkspaceBinding] | None = None,
        base_branch: str | None = None, base_sha: str | None = None, remote: str = "origin",
        push_token: PushCapability | None = None, skills: SkillService | None = None,
    ) -> Workspace:
        """Return a usable checkout with a baseline and completed always-on skill setup.

        Only a started INITIAL supplies a live journal target. Its authority lasts for this
        call alone. Readers and reconnects require the exact ready binding.
        """
        if initial_target is not None:
            if base_branch is None or skills is None:
                raise ValueError("INITIAL requires a base branch and skill service")
            await self._initialize(binding, initial_target, base_branch, base_sha, remote, push_token, skills)
        workspace, _ = self._ready(binding)
        workspace._locate = self._ready
        workspace._lock = self._repository_locks[binding.repository]
        return workspace

    async def _initialize(
        self, target: WorkspaceBinding, current_target: Callable[[], WorkspaceBinding],
        base_branch: str, base_sha: str | None, remote: str, push_token: PushCapability | None, skills: SkillService,
    ) -> None:
        """Resume the authorized INITIAL from the last durable preparation step."""
        def authorize() -> None:
            if current_target() != target:
                raise WorkspaceOwnershipError("workspace", "initialization target changed")

        owner, name = validate_repository(target.repository)
        try:
            validate_base_branch(base_branch)
        except ValueError as error:
            raise VcsVerificationError("bootstrap", str(error)) from error
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", remote):
            raise VcsVerificationError("bootstrap", "invalid task remote")
        # Serialize seed refreshes and preparation, without blocking other repositories.
        lock = self._repository_locks[target.repository]
        async with lock:
            authorize()
            workspace = self.for_assignment(target, initial=True)
            same = workspace.flow_id is not None and workspace.binding == target
            if same and workspace.revision is not None:
                verify_checkout(workspace.revision, base_sha, stage="workspace")
                if not workspace.preparing:
                    return
                require_repository(self._directory(workspace))
            else:
                # Pre-marker records cannot prove the checkout was never handed out.
                if (same and not workspace.preparing and workspace.directory_identity is not None
                        and any(self._directory(workspace).iterdir())):
                    raise VcsVerificationError("workspace", "existing workspace has no allocation baseline")
                seed = self._managed(Path("repos", owner, name))
                seed.parent.mkdir(parents=True, exist_ok=True)
                # A failed fetch must leave the previous allocation untouched.
                revision = await ensure_seed(seed, target.repository, base_branch, remote, push_token, base_sha)
                authorize()
                workspace = self._begin_preparation(target)
                path = self._directory(workspace)
                skills.clear(target.workspace, path)
                await workspace._prepare(path, seed, revision, lambda: self._discard_partial_copy(target))
                authorize()
                workspace = self._owned(target)
                if workspace.previous_generation is not None:
                    # Retain previous_generation until cleanup and initialization both finish.
                    await filesystem_operation(self._clear_history_media, target.workspace, workspace.previous_generation)
                    # Concurrent initializations must not spend the same excess twice.
                    async with self._reclaim_lock:
                        authorize()
                        await self._reclaim(target, workspace.previous_generation, authorize)
                    authorize()
                    workspace = self._owned(target)
                require_repository(self._directory(workspace))
                self._save(workspace.model_copy(update={
                    "previous_generation": None, "revision": revision,
                    "target_ref": f"refs/remotes/{remote}/{base_branch}",
                }))

        # First sync can take minutes. Keep sibling checkouts usable while waiting for it.
        async with skills.acquire() as checkout, lock:
            authorize()
            workspace = self._owned(target)
            path = self._directory(workspace)
            if not workspace.preparing:
                return
            require_repository(path)
            skills.install_always_on(target.workspace, path, checkout)
            workspace = self._owned(target)
            path = self._directory(workspace)
            require_repository(path)
            self._save(workspace.model_copy(update={"preparing": False}))

    def _begin_preparation(self, target: WorkspaceBinding) -> Workspace:
        """Transfer the binding atomically before touching the repository directory."""
        # Other repositories may have updated the shared manifest while fetching.
        _, workspaces = self._load()
        current = workspaces[target.workspace]
        previous_generation = current.previous_generation
        if target.generation > current.generation and current.revision is not None:
            previous_generation = current.generation
        workspace = current.model_copy(update={
            "previous_generation": previous_generation,
            "generation": target.generation, "flow_id": target.flow_id, "preparing": True,
            "revision": None, "release_job_id": None, "release_assignment_token": None,
        })
        # A Flow can move to a different location. Persist both sides in the same transaction.
        previous = [w.model_copy(update={"flow_id": None, "preparing": False, "previous_generation": None})
                    for w in workspaces.values() if w.id != target.workspace and w.flow_id == target.flow_id]
        self._save(workspace, *previous)
        if workspace.directory_identity is None:
            workspace = self._materialize(workspace)
            self._save(workspace)
        return workspace
