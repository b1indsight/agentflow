"""Worker file service for console links, workspace delivery and private attachments."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter, ValidationError

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.tools import ShareFile, ShareOutcome
from app.domain.models import WorkspaceBinding
from app.worker.errors import VcsVerificationError
from app.worker.state.database import transaction
from app.worker.workspace.workspaces import RepositoryWorkspaces

_FILE_SOURCE = TypeAdapter(dict[str, JsonValue])


def resolve_session_file(directory: Path, relative: Path) -> Path:
    """Bind a relative Markdown link to an existing file within the original workspace."""
    try:
        root = directory.resolve(strict=True)
        target = (root / relative).resolve(strict=True)
        if target.is_relative_to(root):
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
    descriptor: int, path: Path, expected: LocalFile | None, *, single_link: bool = False,
) -> tuple[LocalFile, bytes]:
    with os.fdopen(descriptor, "rb") as stream:
        metadata = os.fstat(stream.fileno())
        if not stat.S_ISREG(metadata.st_mode) or (single_link and metadata.st_nlink != 1):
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
        return _read_descriptor(fd, path, expected, single_link=True)


def _receive(root: int, content: bytes) -> dict[str, object]:
    name = uuid4().hex
    with ExitStack() as stack:
        try:
            os.mkdir("received", 0o700, dir_fd=root)
        except FileExistsError:
            pass
        directory = os.open("received", _DIRECTORY, dir_fd=root)
        stack.callback(os.close, directory)
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(content)
        except OSError:
            os.unlink(name, dir_fd=directory)
            raise
    return {"path": f"received/{name}", "size_bytes": len(content)}


async def _operate[T](pool: RepositoryWorkspaces, binding: WorkspaceBinding, operation: Callable[[int], T],
                     *, active: Callable[[], bool] | None = None) -> T:
    try:
        return await pool.file_operation(binding, operation, active=active)
    except (FileNotFoundError, VcsVerificationError):
        raise FileFailure("file_not_found") from None
    except (OSError, ValueError):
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


class WorkerFileService:
    """Local file identities and workspace operations, independent of transport."""

    def __init__(self, root: Path, workspaces: Callable[[], RepositoryWorkspaces]) -> None:
        self._workspaces = workspaces
        self._root = root

    def _register_source(self, backend: str, source: dict[str, JsonValue]) -> str:
        """Reuse the original handle across backends, including imported registrations."""
        key = json.dumps(source, sort_keys=True)
        try:
            with transaction(self._root, write=True) as db:
                row = db.execute("SELECT handle FROM file_links WHERE source=? LIMIT 1", (key,)).fetchone()
                if row:
                    return row[0]
                handle = uuid4().hex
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
                lambda root: self._register_workspace(root, owner, source),
                active=owner.active,
            )
        if isinstance(source, str):
            raise FileFailure("file_unreadable")
        return await asyncio.to_thread(self._register_console, source, owner)

    def _register_workspace(self, root: int, access: WorkspaceAccess, path: str) -> str:
        if "://" in path:
            raise FileFailure("file_unreadable")
        identity, _ = _read_workspace(root, Path(path))
        record = RegisteredFile(binding=access.binding, attempt_id=access.attempt_id, file=identity)
        return self._register_source("workspace", record.model_dump(mode="json"))

    def _register_console(self, source: Path | dict[str, JsonValue], backend: str) -> str:
        try:
            if isinstance(source, Path):
                identity, _ = _read(source.resolve(strict=True))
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
                if backend != "workspace":
                    raise FileFailure("file_not_found")
                workspace = RegisteredFile.model_validate(source)
                if workspace.binding != binding:
                    raise FileFailure("file_not_found")
                return await _operate(
                    self._workspaces(), binding,
                    lambda root: _read_workspace(root, workspace.file.path, workspace.file)[1],
                )
            if backend == "workspace":
                raise FileFailure("file_not_found")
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
        return await _operate(
            self._workspaces(), access.binding, lambda root: _receive(root, content), active=access.active,
        )

    async def share(
        self, access: WorkspaceAccess, query: ShareFile, authorize: Callable[[ShareFile], Awaitable[ShareOutcome]],
    ) -> ShareOutcome:
        """Only the Controller can grant or revoke access to an existing reference."""
        if not access.active():
            raise FileFailure("file_not_found")
        return await authorize(query)
