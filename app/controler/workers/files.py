"""Register opaque file links and route bounded reads to their owning worker."""

import asyncio
import base64
import re

from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.communication.dispatch import Dispatcher
from app.communication.gateway import Gateway
from app.communication.requests import BoundedQueryBroker
from app.communication.session import Session
from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.common import call_header, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import FileQuery, FileRegister, FileRegistered, FileResult
from app.persistence.console import FileLinkStore
from app.persistence.database import Database


class FileService(BoundedQueryBroker[FileFailure]):
    """Resolve durable links; the selected Session owns reply correlation and cleanup."""

    def __init__(self, peers: Gateway[WorkerMessageUnion, ServerMessageUnion], *, database: Database) -> None:
        super().__init__(peers, error_type=FileFailure, timeout=10.0)
        self.store = FileLinkStore(database)

    async def _query(self, link_id: str, *, markdown_links: bool) -> tuple[str, FileResult]:
        """Query the registering worker without retrying on a different connection."""
        if not re.fullmatch(r"[0-9a-f]{32}", link_id):
            raise FileFailure("file_not_found")
        link = await asyncio.to_thread(self.store.get, link_id)
        if link is None:
            raise FileFailure("file_not_found")
        request = FileQuery(**call_header(), method="worker.file_read", file_id=link.file_id,
                            markdown_links=markdown_links)
        response, _ = await self.request(link.worker_id, request, FileResult)
        if response.error is not None:
            raise FileFailure(response.error)
        if markdown_links != (response.references is not None):
            raise FileFailure("invalid_response")
        return link.worker_id, response

    async def markdown_links(self, link_id: str) -> dict[str, str]:
        worker, result = await self._query(link_id, markdown_links=True)
        return {digest: (await asyncio.to_thread(self.store.register, worker, handle)).link_id
                for digest, handle in (result.references or {}).items()}

    async def read(self, link_id: str) -> bytes:
        _, response = await self._query(link_id, markdown_links=False)
        assert response.content_base64 is not None
        try:
            content = base64.b64decode(response.content_base64, validate=True)
            if len(content) > MAX_FILE_BYTES:
                raise ValueError("file exceeds limit")
        except ValueError:
            raise FileFailure("invalid_response") from None
        return content


class ServerFileCallbacks:
    """Keep bounded registration IO off the serial driver; replies stay on that driver."""

    def __init__(self, *, worker_id: str, session: Session[WorkerMessageUnion, ServerMessageUnion],
                 store: FileLinkStore) -> None:
        self.worker_id, self.session, self.store = worker_id, session, store
        self._pending: set[asyncio.Task[FileRegistered]] = set()

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("server.file_register", FileRegister, self.on_register)
        routes.before_wait(self.prepare)

    async def on_register(self, call: FileRegister, message: WorkerMessageUnion) -> None:
        # ServerCallbacks authorizes the envelope before any file callback runs.
        if len(self._pending) >= 4:
            await self._send(FileRegistered(**result_header(call.message_id), method=call.method,
                                            error="query_busy"))
            return
        task = asyncio.create_task(self._register(call))
        self._pending.add(task)
        task.add_done_callback(self._completed)

    def _completed(self, task: asyncio.Task[FileRegistered]) -> None:
        if not task.cancelled():
            task.exception()
        self.session.wake()

    async def _register(self, call: FileRegister) -> FileRegistered:
        """Only the authenticated connection supplies the worker identity."""
        try:
            link = await asyncio.to_thread(self.store.register, self.worker_id, call.file_id)
            return FileRegistered(**result_header(call.message_id), method=call.method,
                                  link=f"/api/files/{link.link_id}")
        except (DatabaseError, PoolTimeout):
            return FileRegistered(**result_header(call.message_id), method=call.method,
                                  error="registration_unavailable")

    async def _send(self, result: FileRegistered) -> None:
        await self.session.send_payload(result)

    async def prepare(self) -> None:
        # Like worker file reads, this bounded burst does not consume Session watch slots.
        for task in tuple(self._pending):
            if task.done():
                self._pending.remove(task)
                await self._send(task.result())

    async def aclose(self) -> None:
        for task in self._pending:
            task.cancel()
        await asyncio.gather(*self._pending, return_exceptions=True)
        self._pending.clear()
