"""Worker file service for console links, workspace delivery and private attachments."""

from __future__ import annotations

import asyncio
import os
import stat
from collections.abc import AsyncIterator, Callable
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, ValidationError

from app.communication.gateway import Registration
from app.communication.requests import ReplyRejected
from app.communication.session import SessionClosed
from app.contracts.conversation import HistoryPage
from app.contracts.files import MAX_FILE_BYTES, FileFailure, decode_file
from app.contracts.protocol.common import ExecutionIdentity, call_header
from app.contracts.protocol.execution import CodingTask
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import FileRegister, FileRegistered
from app.contracts.protocol.tools import (
    ReadFile,
    ReadFileCall,
    ReadFileResult,
    RegisterFile,
    RegisterFileCall,
    RegisterFileResult,
    ShareFile,
    ShareFileCall,
    ShareFileResult,
)
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_links import link_history
from app.worker.errors import VcsVerificationError, WorkerProtocolError
from app.worker.state.database import FileLinks
from app.worker.workspace.workspaces import RepositoryWorkspaces

if TYPE_CHECKING:
    from app.worker.runtime import WorkerRuntime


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


class WorkerFileService:
    """One per Worker. Bind registrations to their original connection and reads to their scope."""

    def __init__(self, runtime: WorkerRuntime) -> None:
        self._runtime = runtime
        self._root = runtime.settings.worker_root
        self.store = FileLinks(self._root)
        self._registrations = 0

    @asynccontextmanager
    async def _registration(self) -> AsyncIterator[Registration[ServerMessageUnion, WorkerMessageUnion]]:
        runtime = self._runtime
        connection = runtime.gateway.get("server")
        if not runtime.settings.execute or not runtime._connected or connection is None:
            raise FileFailure("worker_unavailable")
        if self._registrations >= 4:
            raise FileFailure("query_busy")
        self._registrations += 1
        try:
            connection.session.check_request()
            async with asyncio.timeout(10):
                yield connection
        except TimeoutError:
            raise FileFailure("query_timeout") from None
        except SessionClosed:
            raise FileFailure("worker_unavailable") from None
        except ReplyRejected:
            raise FileFailure("invalid_response") from None
        finally:
            self._registrations -= 1

    def register_source(self, source: Path | str, backend: str, *, session_id: str | None = None) -> str:
        """Persist a console source locally. Only the opaque handle crosses the wire."""
        agent = self._runtime._agents[backend]
        try:
            if isinstance(source, Path):
                if session_id is not None and not source.is_absolute():
                    source = _resolve_session_file(agent.session_directory(session_id), source)
                identity, _ = _read(source.resolve(strict=True))
                record = identity.model_dump(mode="json")
            else:
                record = agent.attachment_source(source)
            return self.store.register(agent.backend, record)
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (OSError, ValueError, RuntimeError):
            raise FileFailure("file_unreadable") from None

    async def register_file(
        self, source: Path | str, backend: str | None = None, *, session_id: str | None = None,
    ) -> str:
        """Publish a console link without granting workspace access."""
        async with self._registration() as connection:
            owner = backend or self._runtime.settings.coding_agent
            handle = await asyncio.to_thread(self.register_source, source, owner, session_id=session_id)
            call = FileRegister(**call_header(), method="server.file_register", file_id=handle)
            result = await self._runtime._request_server(call, FileRegistered, timeout=10, registration=connection)
            if result.error is not None:
                raise FileFailure(result.error)
            assert result.link is not None
            return result.link

    async def publish_history(self, page: HistoryPage, backend: str, session_id: str, deadline: float) -> HistoryPage:
        async def register(path: Path | str, owner: str) -> str:
            if isinstance(path, Path) and not path.is_absolute():
                return await self.register_file(path, owner, session_id=session_id)
            return await self.register_file(path, owner)

        return await link_history(page, register, backend=backend, deadline=deadline)

    async def read_file(self, handle: str, binding: WorkspaceBinding | None = None) -> bytes:
        """Serve the Controller using the recorded backend, never a caller-supplied path."""
        if not self._runtime.settings.execute:
            raise FileFailure("worker_unavailable")
        backend, source = await asyncio.to_thread(self.store.lookup, handle)
        try:
            if binding is not None:
                if backend != "workspace":
                    raise FileFailure("file_not_found")
                workspace = RegisteredFile.model_validate(source)
                if workspace.binding != binding:
                    raise FileFailure("file_not_found")
                return await _operate(
                    self._runtime.workspaces, binding,
                    lambda root: _read_workspace(root, workspace.file.path, workspace.file)[1],
                )
            if backend == "workspace":
                raise FileFailure("file_not_found")
            agent = self._runtime._agents.get(backend)
            if agent is None:
                raise FileFailure("file_unreadable")
            if "url" in source:
                return await agent.read_attachment(source, root=self._root)
            local = LocalFile.model_validate(source)
            return (await asyncio.to_thread(_read, local.path, local))[1]
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (OSError, ValidationError):
            raise FileFailure("file_unreadable") from None

    async def _register_reference(
        self, identity: ExecutionIdentity, path: str, binding: WorkspaceBinding, attempt: int,
        active: Callable[[], bool],
    ) -> str:
        async with self._registration() as connection:
            handle = await _operate(
                self._runtime.workspaces, binding,
                lambda root: _register_workspace(root, self.store, binding, attempt, path),
                active=active,
            )
            call = RegisterFileCall(**call_header(), arguments=identity, method="flow.register_file", file_id=handle)
            result = await self._runtime._request_server(call, RegisterFileResult, timeout=10, registration=connection)
            if result.error is not None:
                raise FileFailure(result.error)
            assert result.file_ref is not None
            return result.file_ref

    async def transfer_file(
        self, identity: ExecutionIdentity, query: ReadFile | RegisterFile | ShareFile,
    ) -> dict[str, object]:
        """Dispatch MCP tools under one live coding assignment."""
        runtime = self._runtime
        execution = runtime.lookup_execution(identity.job_id, identity.assignment_token)
        assignment = execution.lease() if execution else None
        if not execution or not assignment or not isinstance(assignment.task, CodingTask):
            raise WorkerProtocolError("inactive coding assignment")
        if isinstance(query, ShareFile):
            share = ShareFileCall(**call_header(), arguments=identity, method="flow.share_file", query=query)
            shared = await runtime._flow_request(share, ShareFileResult)
            assert shared.outcome is not None
            return shared.outcome.model_dump(exclude_none=True)

        binding = assignment.binding
        attempt = assignment.task.attempt_id

        def active() -> bool:
            return execution.lease() is assignment

        try:
            if isinstance(query, RegisterFile):
                ref = await self._register_reference(identity, query.path, binding, attempt, active)
                return {"file_ref": ref}
            call = ReadFileCall(**call_header(), arguments=identity, method="flow.read_file", file_ref=query.file_ref)
            response = await runtime._flow_request(call, ReadFileResult)
            assert response.content_base64 is not None
            content = decode_file(response.content_base64)
            return await _operate(runtime.workspaces, binding, lambda root: _receive(root, content), active=active)
        except FileFailure as exc:
            raise WorkerProtocolError(exc.code) from None
