"""Worker file service for console links, workspace delivery and private attachments."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import stat
from collections.abc import Awaitable, Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from threading import Lock
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter, ValidationError

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.tools import ShareFile, ShareOutcome
from app.domain.models import WorkspaceBinding
from app.worker.errors import VcsVerificationError
from app.worker.permissions import PathRule, RestrictedFileSystem, resolve_file_access
from app.worker.state.database import transaction
from app.worker.workspace.artifacts import record_access
from app.worker.workspace.workspaces import RepositoryWorkspaces

_FILE_SOURCE = TypeAdapter(dict[str, JsonValue])


def resolve_session_file(directory: Path, relative: Path) -> Path:
    """Bind a relative Markdown link to an existing file within the original workspace."""
    try:
        root = directory.resolve(strict=True)
        target = (root / relative).resolve(strict=True)
        if target.is_relative_to(root):
            _require_access(root, root / relative)
            return target
    except FileNotFoundError:
        raise FileFailure("file_not_found") from None
    except (OSError, ValueError, RuntimeError):
        pass
    raise FileFailure("file_unreadable")


class LocalFile(BaseModel):
    """An explicitly registered inode; in-place edits are allowed, replacement is not."""

    model_config = ConfigDict(extra="forbid")

    path: Path
    device: int
    inode: int


def _read(path: Path, expected: LocalFile | None = None) -> tuple[LocalFile, bytes]:
    # Opening nonblocking prevents a replaced file/FIFO from hanging a worker thread.
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    return _read_descriptor(descriptor, path, expected)


def _read_descriptor(
    descriptor: int, path: Path, expected: LocalFile | None,
) -> tuple[LocalFile, bytes]:
    with os.fdopen(descriptor, "rb") as stream:
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
            raise FileFailure("file_unreadable")
        identity = LocalFile(path=path, device=metadata.st_dev, inode=metadata.st_ino)
        if expected is not None and identity != expected:
            raise FileFailure("file_changed")
        if metadata.st_size > MAX_FILE_BYTES:
            raise FileFailure("file_too_large")
        content = stream.read(MAX_FILE_BYTES + 1)
        if len(content) > MAX_FILE_BYTES:
            raise FileFailure("file_too_large")
        return identity, content


_DIRECTORY = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY


class RegisteredFile(BaseModel):
    binding: WorkspaceBinding
    attempt_id: int
    file: LocalFile
    size_bytes: int | None = None


def _read_workspace(root: int, path: Path, expected: LocalFile | None = None) -> tuple[LocalFile, bytes]:
    if (path.is_absolute() or not path.parts
            or any(part.casefold() in {"..", ".git", ".jj"} for part in path.parts)):
        raise FileFailure("file_unreadable")
    with ExitStack() as stack:
        directory = root
        for part in path.parts[:-1]:
            directory = os.open(part, _DIRECTORY, dir_fd=directory)
            stack.callback(os.close, directory)
        fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
        return _read_descriptor(fd, path, expected)


@contextmanager
def _directory(root: Path, path: Path, *, create: bool = False) -> Iterator[int]:
    """Anchor each private directory lookup to the previous open descriptor."""
    with ExitStack() as stack:
        fd = os.open(root, _DIRECTORY)
        stack.callback(os.close, fd)
        for name in path.relative_to(root).parts:
            if create:
                try:
                    os.mkdir(name, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            fd = os.open(name, _DIRECTORY, dir_fd=fd)
            stack.callback(os.close, fd)
        yield fd


def _require_access(directory: Path, path: Path, *, write: bool = False) -> None:
    rule = PathRule("workspace", PurePosixPath("."), "write" if write else "read")
    policy = RestrictedFileSystem((rule,))
    if (".." in path.parts or not path.is_absolute()
            or resolve_file_access(policy, PurePosixPath(path), workspace=PurePosixPath(directory)) != rule.access):
        raise FileFailure("file_not_found")


async def _operate[T](pool: RepositoryWorkspaces, binding: WorkspaceBinding, operation: Callable[[int, Path], T],
                     *, active: Callable[[], bool] | None = None) -> T:
    try:
        return await pool.file_operation(binding, operation, active=active)
    except (FileNotFoundError, VcsVerificationError):
        raise FileFailure("file_not_found") from None
    except (OSError, ValueError, sqlite3.Error):
        raise FileFailure("file_unreadable") from None


@dataclass(frozen=True)
class WorkspaceAccess:
    binding: WorkspaceBinding
    attempt_id: int
    active: Callable[[], bool]


async def read_local_file(source: dict[str, JsonValue]) -> bytes:
    """Read a registered local identity without interpreting native backend records."""
    try:
        local = LocalFile.model_validate(source)
        return (await asyncio.to_thread(_read, local.path, local))[1]
    except FileNotFoundError:
        raise FileFailure("file_not_found") from None
    except (OSError, ValidationError):
        raise FileFailure("file_unreadable") from None


@dataclass(frozen=True)
class InlineMedia:
    """Decoded Codex media held until the original workspace binding has been verified."""

    name: str
    data: bytes


class HistoryFile(BaseModel):
    """Console-only reference bound to the workspace that produced the history item."""

    binding: WorkspaceBinding
    file: LocalFile
    media: bool


# Only this worker owns the root. Concurrent native queries must reuse the same inode.
_history_publication = Lock()


def _publish_media(directory: int, name: str, data: bytes) -> LocalFile:
    """Anchor staging, publication and verification to one open directory."""
    with _history_publication:
        try:
            identity, saved = _read_workspace(directory, Path(name))
        except FileNotFoundError:
            staging = f".{uuid4().hex}.tmp"
            fd = os.open(staging, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                os.replace(staging, name, src_dir_fd=directory, dst_dir_fd=directory)
            except BaseException:
                os.unlink(staging, dir_fd=directory)
                raise
            identity, saved = _read_workspace(directory, Path(name))
    if saved != data:
        raise FileFailure("file_changed")
    return identity


def save_history_file(path: Path, data: bytes) -> None:
    """Materialize a native query's media in its configured cache."""
    root = path.parent.parent
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with _directory(root, path.parent, create=True) as directory:
        _publish_media(directory, path.name, data)


class WorkerFileService:
    """Local file identities and workspace operations, independent of transport."""

    def __init__(self, root: Path, workspaces: Callable[[], RepositoryWorkspaces]) -> None:
        self._workspaces = workspaces
        self._root = root.absolute()

    def _register_source(self, backend: str, source: dict[str, JsonValue], *, handle: str | None = None) -> str:
        """Reuse the original handle across backends, including imported registrations."""
        key = json.dumps(source, sort_keys=True)
        try:
            with transaction(self._root, write=True) as db:
                row = db.execute("SELECT handle FROM file_links WHERE source=? LIMIT 1", (key,)).fetchone()
                if row:
                    return row[0]
                handle = handle or uuid4().hex
                db.execute("INSERT INTO file_links VALUES (?, ?, ?)", (handle, backend, key))
                return handle
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            raise FileFailure("file_unreadable") from None

    def _lookup(self, handle: str) -> tuple[str, dict[str, JsonValue]]:
        try:
            with transaction(self._root) as db:
                row = db.execute("SELECT backend, source FROM file_links WHERE handle=?", (handle,)).fetchone()
                if row is None:
                    raise FileFailure("file_not_found")
                backend, source = row
                if not isinstance(backend, str):
                    raise FileFailure("file_unreadable")
                return backend, _FILE_SOURCE.validate_json(source)
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            raise FileFailure("file_unreadable") from None

    async def register(
        self, source: Path | dict[str, JsonValue] | str, owner: str | WorkspaceAccess,
    ) -> str:
        """Return a local handle. Workspace sources always use the bound directory."""
        if isinstance(owner, WorkspaceAccess):
            if not isinstance(source, str):
                raise FileFailure("file_unreadable")
            return await _operate(
                self._workspaces(), owner.binding,
                lambda root, directory: self._register_workspace(root, directory, owner, source),
                active=owner.active,
            )
        if isinstance(source, str):
            raise FileFailure("file_unreadable")
        return await asyncio.to_thread(self._register_console, source, owner)

    def _folder(self, kind: str, binding: WorkspaceBinding, attempt: int) -> Path:
        return self._root / "files" / kind / str(binding.flow_id) / str(attempt)

    def _publish(self, access: WorkspaceAccess, kind: str, content: bytes) -> tuple[str, Path]:
        directory = self._folder(kind, access.binding, access.attempt_id)
        path = directory / uuid4().hex
        with _directory(self._root, directory, create=True) as fd:
            _require_access(directory, path, write=True)
            output = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
            try:
                with os.fdopen(output, "wb") as stream:
                    stream.write(content)
                    stream.flush()
                    metadata = os.fstat(stream.fileno())
                if not access.active():
                    raise FileFailure("file_not_found")
                identity = LocalFile(path=path, device=metadata.st_dev, inode=metadata.st_ino)
                record = RegisteredFile(binding=access.binding, attempt_id=access.attempt_id,
                                        file=identity, size_bytes=len(content))
                return self._register_source(kind, record.model_dump(mode="json"), handle=path.name), path
            except (OSError, FileFailure):
                os.unlink(path.name, dir_fd=fd)
                raise

    def _stored(self, kind: str, record: RegisteredFile) -> bytes:
        directory = self._folder(kind, record.binding, record.attempt_id)
        path = record.file.path
        if path.parent != directory:
            raise FileFailure("file_not_found")
        _require_access(directory, path)
        with _directory(self._root, directory) as fd:
            expected = record.file.model_copy(update={"path": Path(path.name)})
            return _read_workspace(fd, expected.path, expected)[1]

    def _register_workspace(self, root: int, directory: Path, access: WorkspaceAccess, source: str) -> str:
        path = Path(source)
        if "://" in source:
            raise FileFailure("file_unreadable")
        if path.is_absolute():
            folder = self._folder("received", access.binding, access.attempt_id)
            _require_access(folder, path)
            if path.parent != folder:
                raise FileFailure("file_not_found")
            backend, data = self._lookup(path.name)
            if backend != "received":
                raise FileFailure("file_not_found")
            record = RegisteredFile.model_validate(data)
            if record.binding != access.binding or record.attempt_id != access.attempt_id or record.file.path != path:
                raise FileFailure("file_not_found")
            content = self._stored(backend, record)
        else:
            _, content = self._read_bound(root, directory, access.binding, path)
        return self._publish(access, "shared", content)[0]

    def _worker_entries(self, path: Path) -> set[str]:
        """Identify top-level entries even when resolve() retains alternate casing."""
        entries = set()
        try:
            for candidate in (path.absolute(), path.resolve()):
                for part in (candidate, *candidate.parents):
                    try:
                        if part.parent == self._root or part.parent.samefile(self._root):
                            entries.add(part.name.casefold())
                            break
                    except FileNotFoundError:
                        continue
        except (OSError, ValueError, RuntimeError):
            raise FileFailure("file_not_found") from None
        return entries

    def requires_session(self, path: Path) -> bool:
        """Bind history links into managed checkouts to the original session directory."""
        return not path.is_absolute() or "workspaces" in self._worker_entries(path)

    def _check_console(self, path: Path) -> None:
        private = {"artifacts", "files", "worker.sqlite3", "worker.sqlite3-wal", "worker.sqlite3-shm",
                   "worker.sqlite3-journal", "repos", "inference"}
        if ".." in path.parts or private.intersection(self._worker_entries(path)):
            raise FileFailure("file_not_found")
        policy = RestrictedFileSystem((
            PathRule("absolute", PurePosixPath("/"), "read"),
            *(PathRule("workspace", PurePosixPath(name), "deny") for name in private),
        ))
        if resolve_file_access(policy, PurePosixPath(path.absolute()), workspace=PurePosixPath(self._root)) == "deny":
            raise FileFailure("file_not_found")

    def _read_bound(self, root: int, directory: Path, binding: WorkspaceBinding, path: Path,
                    expected: LocalFile | None = None) -> tuple[LocalFile, bytes]:
        """Read under the repository lock and include the access in artifact retention decisions."""
        _require_access(directory, directory / path)
        identity, content = _read_workspace(root, path, expected)
        record_access(self._root, binding, path, identity.device, identity.inode)
        return identity, content

    async def register_history(self, source: Path | InlineMedia, binding: WorkspaceBinding) -> str:
        """Register a live original or decoded media only while its generation owns the slot."""
        pool = self._workspaces()

        def collect(fd: int, directory: Path) -> str:
            if isinstance(source, InlineMedia):
                folder = pool.history_media(binding)
                name = Path(source.name)
                if (len(source.data) > MAX_FILE_BYTES or name.name != source.name
                        or name.stem != hashlib.sha256(source.data).hexdigest()):
                    raise FileFailure("file_unreadable")
                with _directory(self._root, folder, create=True) as media_fd:
                    identity = _publish_media(media_fd, name.name, source.data)
            else:
                target = resolve_session_file(directory, source)
                self._check_console(target)
                relative = target.relative_to(directory.resolve(strict=True))
                identity, _ = self._read_bound(fd, directory, binding, relative)
            record = HistoryFile(binding=binding, file=identity, media=isinstance(source, InlineMedia))
            return self._register_source("history", record.model_dump(mode="json"))

        return await _operate(pool, binding, collect)

    async def _read_history(self, record: HistoryFile) -> bytes:
        pool = self._workspaces()

        def read(fd: int, directory: Path) -> bytes:
            path = record.file.path
            if not record.media:
                return self._read_bound(fd, directory, record.binding, path, record.file)[1]
            with _directory(self._root, pool.history_media(record.binding)) as media_fd:
                _, data = _read_workspace(media_fd, path, record.file)
            if hashlib.sha256(data).hexdigest() != path.stem:
                raise FileFailure("file_changed")
            return data

        return await _operate(pool, record.binding, read)

    def _register_console(self, source: Path | dict[str, JsonValue], backend: str) -> str:
        try:
            if isinstance(source, Path):
                self._check_console(source)
                resolved = source.resolve(strict=True)
                if resolved != source:
                    self._check_console(resolved)
                identity, _ = _read(resolved)
                record = identity.model_dump(mode="json")
            else:
                record = source
            return self._register_source(backend, record)
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (OSError, ValueError, RuntimeError):
            raise FileFailure("file_unreadable") from None

    async def read(
        self, handle: str, binding: WorkspaceBinding | None = None, *,
        read_console: Callable[[str, dict[str, JsonValue]], Awaitable[bytes]] | None = None,
    ) -> bytes:
        """Serve the Controller using the recorded backend, never a caller-supplied path."""
        backend, source = await asyncio.to_thread(self._lookup, handle)
        try:
            if binding is not None:
                if backend not in {"workspace", "shared"}:
                    raise FileFailure("file_not_found")
                workspace = RegisteredFile.model_validate(source)
                if workspace.binding != binding:
                    raise FileFailure("file_not_found")
                if backend == "shared":
                    return await asyncio.to_thread(self._stored, backend, workspace)
                return await _operate(
                    self._workspaces(), binding,
                    lambda root, directory: _read_workspace(root, workspace.file.path, workspace.file)[1],
                )
            if backend in {"workspace", "shared", "received"}:
                raise FileFailure("file_not_found")
            if backend == "history":
                return await self._read_history(HistoryFile.model_validate(source))
            if isinstance(source.get("path"), str):
                await asyncio.to_thread(self._check_console, Path(str(source["path"])))
            if read_console is not None:
                return await read_console(backend, source)
            return await read_local_file(source)
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (OSError, ValidationError):
            raise FileFailure("file_unreadable") from None

    async def receive(self, access: WorkspaceAccess, content: bytes) -> dict[str, object]:
        """Write a delivery only while the destination assignment still owns the workspace."""
        if len(content) > MAX_FILE_BYTES:
            raise FileFailure("file_too_large")
        _, path = await _operate(
            self._workspaces(), access.binding,
            lambda root, directory: self._publish(access, "received", content), active=access.active,
        )
        return {"path": str(path), "size_bytes": len(content)}

    async def share(
        self, access: WorkspaceAccess, query: ShareFile, authorize: Callable[[ShareFile], Awaitable[ShareOutcome]],
    ) -> ShareOutcome:
        """Only the Controller can grant or revoke access to an existing reference."""
        if not access.active():
            raise FileFailure("file_not_found")
        return await authorize(query)
