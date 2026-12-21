"""Worker file service for console links, workspace delivery and private attachments."""

from __future__ import annotations

import asyncio
import os
import stat
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, ValidationError

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.tools import ShareFile, ShareOutcome
from app.domain.models import WorkspaceBinding
from app.worker.errors import VcsVerificationError
from app.worker.state.database import FileLinks
from app.worker.workspace.workspaces import RepositoryWorkspaces


def _resolve_session_file(directory: Path, relative: Path) -> Path:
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


class Attachment(BaseModel, ABC):
    """Remote identity stored with its original backend for lazy retrieval."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    url: str

    @abstractmethod
    async def read(self, worker_root: Path) -> bytes: ...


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


def _register_workspace(root: int, files: FileLinks, binding: WorkspaceBinding, attempt_id: int, path: str) -> str:
    if "://" in path:
        raise FileFailure("file_unreadable")
    identity, _ = _read_workspace(root, Path(path))
    record = RegisteredFile(binding=binding, attempt_id=attempt_id, file=identity)
    return files.register("workspace", record.model_dump(mode="json"))


@dataclass(frozen=True)
class WorkspaceAccess:
    binding: WorkspaceBinding
    attempt_id: int
    active: Callable[[], bool]


class WorkerFileService:
    """Local file identities and workspace operations, independent of transport."""

    def __init__(
        self, root: Path, workspaces: Callable[[], RepositoryWorkspaces], *,
        attachments: Mapping[str, type[Attachment]] | None = None,
    ) -> None:
        self._root = root
        self._attachments = dict(attachments or {})
        self._workspaces = workspaces
        self.store = FileLinks(root)

    async def register(
        self, source: Path | Attachment | str, owner: str | WorkspaceAccess, *, directory: Path | None = None,
    ) -> str:
        """Return a local handle. Workspace sources always use the bound directory."""
        if isinstance(owner, WorkspaceAccess):
            if not isinstance(source, str) or directory is not None:
                raise FileFailure("file_unreadable")
            return await _operate(
                self._workspaces(), owner.binding,
                lambda root: _register_workspace(root, self.store, owner.binding, owner.attempt_id, source),
                active=owner.active,
            )
        if isinstance(source, str):
            raise FileFailure("file_unreadable")
        return await asyncio.to_thread(self._register_console, source, owner, directory)

    def _register_console(self, source: Path | Attachment, backend: str, directory: Path | None) -> str:
        try:
            if isinstance(source, Path):
                if directory is not None:
                    source = _resolve_session_file(directory, source)
                identity, _ = _read(source.resolve(strict=True))
                record = identity.model_dump(mode="json")
            else:
                record = source.model_dump(mode="json")
            return self.store.register(backend, record)
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (OSError, ValueError, RuntimeError):
            raise FileFailure("file_unreadable") from None

    async def read(self, handle: str, binding: WorkspaceBinding | None = None) -> bytes:
        """Serve the Controller using the recorded backend, never a caller-supplied path."""
        backend, source = await asyncio.to_thread(self.store.lookup, handle)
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
            if "url" in source:
                adapter = self._attachments.get(backend)
                if adapter is None:
                    raise FileFailure("file_unreadable")
                return await adapter.model_validate(source).read(self._root)
            local = LocalFile.model_validate(source)
            return (await asyncio.to_thread(_read, local.path, local))[1]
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
