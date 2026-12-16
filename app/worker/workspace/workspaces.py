"""Worker-owned directories; the controller assigns generations and the runtime fences writers.

The runtime holds WorkerRootLock and proves the previous executor has stopped before accepting
a newer allocation. Filesystem failures are operation results, never persistent slot states.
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
from app.domain.models import PushCapability, WorkspaceBinding, WorkspaceDiff, WorkspaceInventory
from app.worker.state.database import (
    INFERENCE,
    POOL_ROOT,
    SLOTS,
    WORKER_ID,
    KeyValue,
    sync_directory,
    transaction,
)
from app.worker.workspace.git_identity import configure_git_identity
from app.worker.workspace.inventory import (
    InferenceWorkspace,
    WorkspaceManifest,
    WorkspaceSlot,
    validate_repository,
)
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import (
    VcsVerificationError,
    _required_stdout,
    align_repository,
    clean_repository,
    ensure_seed,
    filesystem_operation,
    require_idle_repository,
    require_repository,
    worktree_registered,
)
from app.worker.workspace.workspace_diff import workspace_diff


class RepositoryProvisionError(VcsVerificationError):
    """A local capacity refusal that does not invalidate the shared worker manifest."""

    def __init__(self, code: ProvisionError, message: str) -> None:
        super().__init__("workspace", message)
        self.code = code


class WorkspaceOwnershipError(VcsVerificationError):
    """The assigned target no longer matches the pool's allocation."""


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
            slots = []
            for key, raw in rows.items():
                slot = WorkspaceSlot.model_validate_json(raw)
                if key != SLOTS + slot.workspace:
                    raise ValueError("slot identity differs from its key")
                slots.append(slot)
            if owner is None:
                raise ValueError("missing worker identity")
            manifest = WorkspaceManifest(
                worker_id=owner[0], root_identity=root_identity, slots=slots,
                inference=InferenceWorkspace.model_validate_json(inference) if inference is not None else None,
            )
        except (KeyError, ValueError) as error:
            raise VcsVerificationError("workspace", "invalid workspace manifest") from error
        return manifest.validate_owner(self.worker_id)

    def _write_slots(self, *slots: WorkspaceSlot) -> None:
        with transaction(self.root, write=True) as db:
            KeyValue.set_many(db, {SLOTS + slot.workspace: slot.model_dump_json() for slot in slots})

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

    def _verify_slot(self, slot: WorkspaceSlot) -> Path:
        path = self._managed(Path(slot.relative_path))
        if not path.exists():
            raise VcsVerificationError("workspace", "repository workspace is missing")
        if slot.directory_identity is None:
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
        for slot in manifest.slots:
            if slot.directory_identity is None and slot.flow_id is None:
                continue
            items.append(slot.inventory_item())
        return tuple(items)

    def _materialize(self, slot: WorkspaceSlot) -> None:
        """Create only an explicitly unmaterialized location, never adopt existing contents."""
        if slot.directory_identity is not None:
            self._verify_slot(slot)
            return
        path = self._managed(Path(slot.relative_path))
        if path.exists():
            raise VcsVerificationError("workspace", "unregistered workspace unexpectedly exists")
        path.mkdir(parents=True, mode=0o700)
        self._opened_directories.pop(path, None)
        slot.directory_identity = self._directory_identity(path)
        sync_directory(path.parent)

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
        slots = [s for s in manifest.slots if s.repository == repository]
        known = {s.workspace for s in slots}
        try:
            directory = self._managed(Path("workspaces", owner, name))
            if directory.exists() and any(p.name not in known for p in directory.iterdir()):
                raise VcsVerificationError("workspace", "unregistered repository workspace; refusing adoption")
        except VcsVerificationError as error:
            raise RepositoryProvisionError(ProvisionError.WORKSPACE_CONFLICT, str(error)) from error
        except OSError as error:
            raise RepositoryProvisionError(ProvisionError.FILESYSTEM_ERROR, "repository directory unavailable") from error
        # Failed creation reserves its ID, not a permanent failure state or an extra slot.
        # No awaits in this transaction: concurrent demands cannot over-provision.
        for index in range(max(len(slots), self.limit)):
            if index == len(slots):
                slot_id = uuid4().hex
                slot = WorkspaceSlot(
                    workspace=slot_id, repository=repository, generation=1,
                    relative_path=str(Path("workspaces", owner, name, slot_id)),
                    kind="worktree" if any(s.kind == "copy" for s in slots) else "copy",
                )
                slots.append(slot)
                self._write_slots(slot)
            else:
                slot = slots[index]
            if slot.flow_id is not None:
                continue
            try:
                self._materialize(slot)
            except VcsVerificationError as error:
                raise RepositoryProvisionError(ProvisionError.WORKSPACE_CONFLICT, str(error)) from error
            except OSError as error:
                raise RepositoryProvisionError(ProvisionError.FILESYSTEM_ERROR, "workspace creation failed") from error
            self._write_slots(slot)

    def _registered_paths(self) -> Iterator[Path]:
        manifest = self._load()
        yield self._verify_inference(manifest)
        for slot in manifest.slots:
            if slot.directory_identity is not None or self._managed(Path(slot.relative_path)).exists():
                yield self._verify_slot(slot)

    def _owned(self, binding: WorkspaceBinding) -> WorkspaceSlot:
        for slot in self._load().slots:
            if slot.workspace == binding.workspace and slot.binding == binding:
                return slot
        raise WorkspaceOwnershipError("workspace", "workspace ownership or allocation generation mismatch")

    def _resolve(self, binding: WorkspaceBinding) -> tuple[WorkspaceSlot, Path]:
        slot = self._owned(binding)
        return slot, self._verify_slot(slot)

    async def _discard_partial_copy(self, binding: WorkspaceBinding) -> None:
        _, path = self._resolve(binding)
        await filesystem_operation(shutil.rmtree, path)
        slot = self._owned(binding)
        slot.directory_identity = None
        self._write_slots(slot)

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
        workspace = Workspace(self, binding)
        workspace._checkout()
        return workspace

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
            slot = next((s for s in self._load().slots if s.workspace == target.workspace), None)
            if slot is None or slot.repository != target.repository or target.generation < slot.generation:
                raise WorkspaceOwnershipError("workspace", "assigned workspace identity or generation mismatch")
            if target.generation == slot.generation and (
                slot.release_job_id is not None or (slot.binding is not None and slot.binding != target)
            ):
                raise WorkspaceOwnershipError("workspace", "assigned workspace is still bound or released")
            if slot.binding == target and slot.baseline is not None:
                if not slot.preparing:
                    return
                require_repository(self._verify_slot(slot))
            else:
                # Pre-marker records cannot prove a populated checkout was never handed out.
                if (slot.binding == target and not slot.preparing and slot.directory_identity is not None
                        and any(self._verify_slot(slot).iterdir())):
                    raise VcsVerificationError("workspace", "existing workspace has no allocation baseline")
                await self._align(target, initial, self._managed(Path("repos", owner, name)))

        # First sync can take minutes. Keep sibling checkouts usable while waiting for it.
        async with initial.skills.acquire() as checkout, self._repository_lock(target.repository):
            initial.authorize(target)
            slot, path = self._resolve(target)
            if not slot.preparing:
                return
            require_repository(path)
            initial.skills.install_always_on(target.workspace, path, checkout)
            slot, path = self._resolve(target)
            require_repository(path)
            slot.preparing = False
            self._write_slots(slot)

    async def _align(self, target: WorkspaceBinding, initial: _Initialization, seed: Path) -> None:
        seed.parent.mkdir(parents=True, exist_ok=True)
        # A failed fetch must not make a retry mistake stale contents for an active Flow.
        revision = await ensure_seed(seed, target.repository, initial.base_branch, initial.remote, initial.push_token)
        initial.authorize(target)
        # Other repositories may have updated the shared manifest while fetching.
        manifest = self._load()
        slot = next(s for s in manifest.slots if s.workspace == target.workspace)
        changed = [slot]
        for previous in manifest.slots:
            if previous.workspace != target.workspace and previous.flow_id == target.flow_id:
                # Runtime has joined/validated this Flow before accepting its new INITIAL.
                previous.flow_id = None
                previous.preparing = False
                changed.append(previous)
        if target.generation > slot.generation:
            slot.release_job_id = slot.release_assignment_token = None
        slot.flow_id, slot.generation, slot.baseline = target.flow_id, target.generation, None
        slot.preparing = True
        self._write_slots(*changed)
        if slot.directory_identity is None:
            self._materialize(slot)
            self._write_slots(slot)
        initial.skills.clear(target.workspace, self._verify_slot(slot))
        await self._prepare(target, seed, revision)
        initial.authorize(target)
        slot, path = self._resolve(target)
        require_repository(path)
        slot.baseline = revision
        self._write_slots(slot)

    async def _prepare(self, binding: WorkspaceBinding, seed: Path, revision: str) -> None:
        """Only called under the repository lock, before recording the baseline."""
        slot, path = self._resolve(binding)
        empty = not any(path.iterdir())
        if slot.kind == "copy":
            copying = False
            try:
                if empty:
                    await require_idle_repository(seed)
                    if (seed / ".git").is_file():
                        raise VcsVerificationError("workspace", "linked seed cannot be fully copied")
                    copying = True
                    await filesystem_operation(shutil.copytree, seed, path,
                                               symlinks=True, dirs_exist_ok=True)
                    copying = False
                if (path / ".git").is_file():
                    raise VcsVerificationError("workspace", "full copy has external Git metadata")
                await clean_repository(path)
                await align_repository(path, seed, revision)
            except BaseException:
                if copying:
                    await self._discard_partial_copy(binding)
                raise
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


class Workspace:
    """Operations for one allocation. A reused directory must never authorize an old binding."""

    def __init__(self, pool: RepositoryWorkspaces, binding: WorkspaceBinding) -> None:
        self._pool = pool
        self._binding = binding

    @property
    def binding(self) -> WorkspaceBinding:
        return self._binding

    def _checkout(self) -> tuple[Path, str]:
        slot, path = self._pool._resolve(self.binding)
        if slot.preparing or slot.baseline is None or slot.release_job_id is not None:
            raise VcsVerificationError("workspace", "workspace is not ready")
        require_repository(path)
        return path, slot.baseline

    @property
    def path(self) -> Path:
        return self._checkout()[0]

    @property
    def baseline(self) -> str:
        return self._checkout()[1]

    async def diff(self, *, previous: bool = False) -> tuple[WorkspaceDiff, bytearray]:
        async with self._pool._repository_lock(self.binding.repository):
            path, baseline = self._checkout()
            return await workspace_diff(path, baseline, previous=previous)

    async def configure_git_identity(self, bot_login: str, bot_user_id: int) -> None:
        async with self._pool._repository_lock(self.binding.repository):
            await configure_git_identity(self.path, bot_login, bot_user_id)
