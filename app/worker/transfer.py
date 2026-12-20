"""Workspace-scoped file handles. Never resolve an Agent-supplied path on the Controller."""

import asyncio
import os
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel

from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.base import LocalFile, read_descriptor
from app.worker.errors import VcsVerificationError
from app.worker.state.database import FileLinks
from app.worker.workspace.workspaces import RepositoryWorkspaces

_DIRECTORY = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY


class RegisteredFile(BaseModel):
    binding: WorkspaceBinding
    attempt_id: int
    file: LocalFile


def _read(root: int, path: Path, expected: LocalFile | None = None) -> tuple[LocalFile, bytes]:
    if (path.is_absolute() or not path.parts
            or any(part.casefold() in {"..", ".git", ".jj"} for part in path.parts)):
        raise FileFailure("file_unreadable")
    with ExitStack() as stack:
        directory = root
        for part in path.parts[:-1]:
            directory = os.open(part, _DIRECTORY, dir_fd=directory)
            stack.callback(os.close, directory)
        fd = os.open(path.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
        return read_descriptor(fd, path, expected, single_link=True)


def receive(root: int, content: bytes) -> dict[str, object]:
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


async def operate[T](pool: RepositoryWorkspaces, binding: WorkspaceBinding, operation: Callable[[int], T],
                     *, active: Callable[[], bool] | None = None) -> T:
    try:
        return await pool.file_operation(binding, operation, active=active)
    except (FileNotFoundError, VcsVerificationError):
        raise FileFailure("file_not_found") from None
    except (OSError, ValueError):
        raise FileFailure("file_unreadable") from None


def register(root: int, files: FileLinks, binding: WorkspaceBinding, attempt_id: int, path: str) -> str:
    if "://" in path:
        raise FileFailure("file_unreadable")
    identity, _ = _read(root, Path(path))
    record = RegisteredFile(binding=binding, attempt_id=attempt_id, file=identity)
    return files.register("workspace", record.model_dump(mode="json"))


async def fetch(pool: RepositoryWorkspaces, files: FileLinks, binding: WorkspaceBinding, handle: str) -> bytes:
    backend, source = await asyncio.to_thread(files.lookup, handle)
    if backend != "workspace":
        raise FileFailure("file_not_found")
    try:
        record = RegisteredFile.model_validate(source)
    except ValueError:
        raise FileFailure("file_unreadable") from None
    if record.binding != binding:
        raise FileFailure("file_not_found")
    return await operate(pool, binding, lambda root: _read(root, record.file.path, record.file)[1])
