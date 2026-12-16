"""Worker-owned directories; the controller assigns generations and the runtime fences writers.

The runtime holds WorkerRootLock and proves the previous executor has stopped before accepting
a newer allocation. Filesystem failures are operation results, never persistent failure states.
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from app.contracts.protocol.workspace import ProvisionError
from app.domain.branches import validate_base_branch
from app.domain.models import PushCapability, WorkspaceBinding, WorkspaceInventory
from app.worker.state.database import (
    INFERENCE,
    POOL_ROOT,
    SLOTS,
    WORKER_ID,
    KeyValue,
    sync_directory,
    transaction,
)
from app.worker.workspace.credentials import validate_repository
from app.worker.workspace.inventory import InferenceWorkspace, WorkspaceManifest
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import (
    VcsVerificationError,
    ensure_seed,
    filesystem_operation,
    require_repository,
)
from app.worker.workspace.workspace import Workspace, WorkspaceOwnershipError


class RepositoryProvisionError(VcsVerificationError):
    """A local capacity refusal that does not invalidate the shared worker manifest."""

    def __init__(self, code: ProvisionError, message: str) -> None:
        super().__init__("workspace", message)
        self.code = code


@dataclass(frozen=True)
class _Initialization:
    target: Callable[[], WorkspaceBinding]
    base_branch: str
    remote: str
    skills: SkillService
    push_token: PushCapability | None = field(repr=False)

    def authorize(self, binding: WorkspaceBinding) -> None:
        if self.target() != binding:
            raise WorkspaceOwnershipError("workspace", "initialization target changed")


@contextmanager
def initial_checkout(
    pool: RepositoryWorkspaces, target: Callable[[], WorkspaceBinding], *,
    base_branch: str, push_token: PushCapability | None, skills: SkillService, remote: str = "origin",
) -> Iterator[None]:
    """Only the started INITIAL task can prepare its journal target, never child tasks or readers."""
    task = asyncio.current_task()
    if task is None or task in pool._initial:
        raise RuntimeError("expected a single INITIAL per task")
    pool._initial[task] = _Initialization(target, base_branch, remote, skills, push_token)
    try:
        yield
    finally:
        del pool._initial[task]


class RepositoryWorkspaces:
    """Own registered directories on one event loop under the runtime's root lock.

    Provisioning needs no credentials or Flow. A lookup never selects a replacement location.
    Manifest transactions contain no awaits. The repository lock serializes preparation with
    asynchronous checkout operations. Acknowledgements never change directory ownership.
    """

    def __init__(self, root: Path, worker_id: str, *, limit: int = 2):
        if limit < 1:
            raise ValueError("workspace limit must be positive")
        self.root = root.absolute()
        self.worker_id = worker_id
        self.limit = limit
        self._initial: dict[asyncio.Task[object], _Initialization] = {}
        self._repository_locks: dict[str, asyncio.Lock] = {}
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

    def _load(self) -> WorkspaceManifest:
        self._managed(Path("."))
        self.root.mkdir(parents=True, exist_ok=True)
        identity = self._directory_identity(self.root)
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
            return WorkspaceManifest(worker_id=self.worker_id, root_identity=(str(self.root.resolve()), *identity))
        try:
            root_identity = json.loads(rows.pop(POOL_ROOT))
            inference = rows.pop(INFERENCE, None)
            workspaces = []
            for key, raw in rows.items():
                workspace = Workspace.model_validate_json(raw)
                if key != SLOTS + workspace.id:
                    raise ValueError("workspace identity differs from its key")
                workspaces.append(workspace)
            if owner is None:
                raise ValueError("missing worker identity")
            manifest = WorkspaceManifest(
                worker_id=owner[0], root_identity=root_identity, slots=workspaces,
                inference=InferenceWorkspace.model_validate_json(inference) if inference is not None else None,
            )
        except (KeyError, ValueError) as error:
            raise VcsVerificationError("workspace", "invalid workspace manifest") from error
        return manifest.validate_owner(self.worker_id)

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
        manifest = self._load()
        if manifest.inference is None:
            directory = self._managed(Path("inference"))
            if directory.exists() and any(directory.iterdir()):
                raise VcsVerificationError("workspace", "unregistered inference workspace")
            manifest.inference = InferenceWorkspace(workspace=uuid4().hex)
            with transaction(self.root, write=True) as db:
                KeyValue.set_many(db, {
                    WORKER_ID: self.worker_id,
                    POOL_ROOT: json.dumps(manifest.root_identity),
                    INFERENCE: manifest.inference.model_dump_json(),
                })
        inference = manifest.inference
        path = self._managed(Path("inference", inference.workspace))
        if inference.directory_identity is None:
            # An interruption after mkdir but before recording identity cannot authorize adoption.
            if path.exists():
                raise VcsVerificationError("workspace", "inference initialization requires recovery")
            path.mkdir(parents=True, mode=0o700)
            sync_directory(path.parent)
            inference.directory_identity = self._directory_identity(path)
            with transaction(self.root, write=True) as db:
                KeyValue.set_many(db, {INFERENCE: inference.model_dump_json()})
        self._verify_inference(manifest)

    def _verify_inference(self, manifest: WorkspaceManifest) -> Path:
        inference = manifest.inference
        if inference is None:
            raise VcsVerificationError("workspace", "default workspace has not been initialized")
        path = self._managed(Path("inference", inference.workspace))
        if inference.directory_identity is None or not path.exists():
            raise VcsVerificationError("workspace", "default workspace identity is missing")
        self._directory_identity(path)
        return path

    @property
    def inference_path(self) -> Path:
        return self._verify_inference(self._load())

    def _directory(self, workspace: Workspace) -> Path:
        path = self._managed(Path(workspace.relative_path))
        if not path.exists():
            raise VcsVerificationError("workspace", "repository workspace is missing")
        if workspace.directory_identity is None:
            raise VcsVerificationError("workspace", "workspace directory identity is missing")
        self._directory_identity(path)
        return path

    def inventory(self) -> tuple[WorkspaceInventory, ...]:
        """Report registered identities without turning transient IO failures into pool state.

        A missing directory can still have an allocation record. Only an unfinished provisioning
        attempt with no binding or proven directory is omitted; it is retried in place.
        """
        manifest = self._load()
        self._verify_inference(manifest)
        assert manifest.inference is not None
        items = [WorkspaceInventory(workspace=manifest.inference.workspace, repository=None,
                                    generation=1, flow_id=None)]
        for workspace in manifest.workspaces:
            if not workspace.registered:
                continue
            items.append(workspace.inventory_item())
        return tuple(items)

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

    async def provision(self, repository: str) -> None:
        """Register empty concrete directories up to this repository's configured quota."""
        try:
            owner, name = validate_repository(repository)
        except VcsVerificationError as error:
            raise RepositoryProvisionError(ProvisionError.INVALID_REPOSITORY, str(error)) from error
        self.initialize()
        manifest = self._load()
        # Shared root/manifest failures remain fatal. Only this repository's operations
        # below may become an ordinary capacity result on the shared connection.
        self._managed(Path("workspaces"))
        registered = [w for w in manifest.workspaces if w.repository == repository]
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
        for index in range(max(len(registered), self.limit)):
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
            try:
                workspace = self._materialize(workspace)
            except VcsVerificationError as error:
                raise RepositoryProvisionError(ProvisionError.WORKSPACE_CONFLICT, str(error)) from error
            except OSError as error:
                raise RepositoryProvisionError(ProvisionError.FILESYSTEM_ERROR, "workspace creation failed") from error
            self._save(workspace)

    def _registered_paths(self) -> Iterator[Path]:
        manifest = self._load()
        yield self._verify_inference(manifest)
        for workspace in manifest.workspaces:
            if workspace.directory_identity is not None or self._managed(Path(workspace.relative_path)).exists():
                yield self._directory(workspace)

    def for_assignment(self, target: WorkspaceBinding, *, initial: bool) -> Workspace:
        """Resolve the registered location before receipt, without opening or altering the checkout."""
        manifest = self._load()
        self._verify_inference(manifest)
        workspace = next((w for w in manifest.workspaces if w.id == target.workspace), None)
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
        for workspace in self._load().workspaces:
            if workspace.id == binding.workspace and workspace._matches(binding):
                return workspace
        raise WorkspaceOwnershipError("workspace", "workspace ownership or allocation generation mismatch")

    def _current_path(self, workspace: Workspace) -> Path:
        current = self._owned(workspace.binding)
        if current.preparing or current.release_job_id is not None or current.revision != workspace.revision:
            raise VcsVerificationError("workspace", "workspace is not ready")
        return self._directory(current)

    async def _discard_partial_copy(self, binding: WorkspaceBinding) -> None:
        path = self._directory(self._owned(binding))
        await filesystem_operation(shutil.rmtree, path)
        self._save(self._owned(binding).model_copy(update={"directory_identity": None}))

    def _repository_lock(self, repository: str) -> asyncio.Lock:
        return self._repository_locks.setdefault(repository, asyncio.Lock())

    async def get(self, binding: WorkspaceBinding) -> Workspace:
        """Return a usable checkout with a baseline and completed always-on skill setup.

        Only the current INITIAL may finish interrupted work. All other callers require
        the exact ready binding, including on reconnect.
        """
        task = asyncio.current_task()
        initial = self._initial.get(task) if task is not None else None
        if initial is not None:
            await self._initialize(binding, initial)
        workspace = self._owned(binding)
        require_repository(self._directory(workspace))
        return workspace._open(self._current_path, self._repository_lock(binding.repository))

    async def _initialize(self, target: WorkspaceBinding, initial: _Initialization) -> None:
        base_branch, remote = initial.base_branch, initial.remote
        owner, name = validate_repository(target.repository)
        try:
            validate_base_branch(base_branch)
        except ValueError as error:
            raise VcsVerificationError("bootstrap", str(error)) from error
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", remote):
            raise VcsVerificationError("bootstrap", "invalid task remote")
        # Serialize seed refreshes and preparation, without blocking other repositories.
        async with self._repository_lock(target.repository):
            initial.authorize(target)
            workspace = self.for_assignment(target, initial=True)
            same = workspace._matches(target)
            if same and workspace.revision is not None:
                if not workspace.preparing:
                    return
                require_repository(self._directory(workspace))
            else:
                # Pre-marker records cannot prove the checkout was never handed out.
                if (same and not workspace.preparing and workspace.directory_identity is not None
                        and any(self._directory(workspace).iterdir())):
                    raise VcsVerificationError("workspace", "existing workspace has no allocation baseline")
                await self._align(target, initial, self._managed(Path("repos", owner, name)))

        # First sync can take minutes. Keep sibling checkouts usable while waiting for it.
        async with initial.skills.acquire() as checkout, self._repository_lock(target.repository):
            initial.authorize(target)
            workspace = self._owned(target)
            path = self._directory(workspace)
            if not workspace.preparing:
                return
            require_repository(path)
            initial.skills.install_always_on(target.workspace, path, checkout)
            workspace = self._owned(target)
            path = self._directory(workspace)
            require_repository(path)
            self._save(workspace.model_copy(update={"preparing": False}))

    async def _align(self, target: WorkspaceBinding, initial: _Initialization, seed: Path) -> None:
        seed.parent.mkdir(parents=True, exist_ok=True)
        # A failed fetch must not make a retry mistake stale contents for an active Flow.
        revision = await ensure_seed(seed, target.repository, initial.base_branch, initial.remote, initial.push_token)
        initial.authorize(target)
        # Other repositories may have updated the shared manifest while fetching.
        manifest = self._load()
        workspace = next(w for w in manifest.workspaces if w.id == target.workspace)._begin(target)
        # A Flow can move to a different location. Persist both sides in the same transaction.
        previous = [w.model_copy(update={"flow_id": None, "preparing": False})
                    for w in manifest.workspaces if w.id != target.workspace and w.flow_id == target.flow_id]
        self._save(workspace, *previous)
        if workspace.directory_identity is None:
            workspace = self._materialize(workspace)
            self._save(workspace)
        path = self._directory(workspace)
        initial.skills.clear(target.workspace, path)
        await workspace._prepare(path, seed, revision, lambda: self._discard_partial_copy(target))
        initial.authorize(target)
        workspace = self._owned(target)
        require_repository(self._directory(workspace))
        self._save(workspace.model_copy(update={"revision": revision}))
