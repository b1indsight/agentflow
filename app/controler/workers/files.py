"""Register opaque file links and route bounded reads to their owning worker."""

import asyncio
import base64
import re
from collections.abc import Callable
from functools import partial

from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.communication.dispatch import Dispatcher
from app.communication.gateway import Gateway
from app.communication.requests import BoundedQueryBroker
from app.communication.session import Session
from app.contracts.files import FileFailure, decode_file
from app.contracts.protocol.common import call_header, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import FileQuery, FileRegister, FileRegistered, FileResult
from app.contracts.protocol.tools import (
    ReadFileCall,
    ReadFileResult,
    RegisterFileCall,
    RegisterFileResult,
    ShareFileCall,
    ShareFileResult,
    ShareOutcome,
)
from app.controler.config import FileShareRule
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import FlowState, WorkspaceBinding
from app.persistence.console import FileLink, FileLinkStore, FileOwner
from app.persistence.database import Database
from app.persistence.flows import FlowStore

type FileCall = ShareFileCall | FileRegister | RegisterFileCall | ReadFileCall
type FileReply = ShareFileResult | FileRegistered | RegisterFileResult | ReadFileResult


class FileService(BoundedQueryBroker[FileFailure]):
    """Resolve durable links; the selected Session owns reply correlation and cleanup."""

    def __init__(self, peers: Gateway[WorkerMessageUnion, ServerMessageUnion], *, database: Database,
                 rules: tuple[FileShareRule, ...] = ()) -> None:
        super().__init__(peers, error_type=FileFailure, timeout=10.0)
        self.store = FileLinkStore(database)
        self.rules = rules

    def allows(self, installation: int, source: str, target: str) -> bool:
        return any(rule.installation_id == installation and rule.source == source and rule.target == target
                   for rule in self.rules)

    async def read(self, link_id: str) -> bytes:
        """Retrieve current bytes with no cache or retry on a different connection."""
        if not re.fullmatch(r"[0-9a-f]{32}", link_id):
            raise FileFailure("file_not_found")
        link = await asyncio.to_thread(self.store.get, link_id)
        if link is None or link.owner is not None:
            raise FileFailure("file_not_found")
        return await self.fetch(link)

    async def fetch(self, link: FileLink) -> bytes:
        request = FileQuery(**call_header(), method="worker.file_read", file_id=link.file_id,
                            binding=link.owner.binding if link.owner else None)
        response, _ = await self.request(link.worker_id, request, FileResult)
        if response.error is not None:
            raise FileFailure(response.error)
        assert response.content_base64 is not None
        return decode_file(response.content_base64)


class ServerFileCallbacks:
    """Keep bounded registration and read IO off the serial driver; replies stay on that driver."""

    def __init__(self, *, worker_id: str, session: Session[WorkerMessageUnion, ServerMessageUnion],
                 files: FileService, tools: FlowToolService, matches_current: Callable[[int, str], bool],
                 is_stopping: Callable[[int], bool]) -> None:
        self.worker_id, self.session = worker_id, session
        self.files, self.tools = files, tools
        self.matches_current, self.is_stopping = matches_current, is_stopping
        self._pending: dict[asyncio.Task[FileReply], FileCall] = {}

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("server.file_register", FileRegister, self.on_file)
        routes.register("flow.register_file", RegisterFileCall, self.on_file)
        routes.register("flow.read_file", ReadFileCall, self.on_file)
        routes.register("flow.share_file", ShareFileCall, self.on_file)
        routes.before_wait(self.prepare)

    async def on_file(self, call: FileCall, message: WorkerMessageUnion) -> None:
        # ServerCallbacks authorizes the envelope before any file callback runs.
        if len(self._pending) >= 4:
            await self.session.send_payload(self._error(call, FileFailure("query_busy")))
            return
        task = asyncio.create_task(self._handle(call))
        self._pending[task] = call
        task.add_done_callback(self._completed)

    def _completed(self, task: asyncio.Task[FileReply]) -> None:
        if not task.cancelled():
            task.exception()
        self.session.wake()

    @staticmethod
    def _error(call: FileCall, exc: FileFailure) -> FileReply:
        header = result_header(call.message_id)
        if isinstance(call, ShareFileCall):
            return ShareFileResult(**header, method=call.method, error=exc.code)
        if isinstance(call, ReadFileCall):
            return ReadFileResult(**header, method=call.method, error=exc.code)
        if isinstance(call, RegisterFileCall):
            return RegisterFileResult(**header, method=call.method, error=exc.code)
        return FileRegistered(**header, method=call.method, error=exc.code)

    def _share(self, call: ShareFileCall) -> ShareOutcome:
        epoch = self.session.epoch
        if not epoch:
            raise FileFailure("file_not_found")
        query = call.query
        target_id = query.target_flow_id
        with self.tools.database.transaction() as tx:
            require = self.tools.require_coding_workspace
            source, _, _ = require(tx, call, self.worker_id, epoch)
            # Serialize grant changes with source retirement and target Attempt changes.
            tx.lock_workflow(source.id, share_flow_id=target_id)
            source, job, installation = require(tx, call, self.worker_id, epoch)
            store = FileLinkStore(tx)
            link = store.get(query.file_ref)
            if not link or not link.owner or link.worker_id != self.worker_id:
                raise FileFailure("file_not_found")
            owner = link.owner
            binding = owner.binding
            if (owner.installation_id != installation or owner.attempt_id != source.current_attempt_id
                    or binding.flow_id != source.id or binding.repository != source.repo
                    or (binding.workspace, binding.generation) != (job.workspace, job.generation)):
                raise FileFailure("file_not_found")
            if query.revoke:
                store.revoke(link.link_id, target_id)
                return ShareOutcome(target_flow_id=target_id, granted=False)

            target = FlowStore(tx).get_flow(target_id)
            if (not target or target.history_only or target.archive_reason or target.state == FlowState.ARCHIVED
                    or not target.current_attempt_id or target.installation_id != installation
                    or target.repo == source.repo or not self.files.allows(installation, source.repo, target.repo)):
                raise FileFailure("file_not_found")
            store.grant(link.link_id, target)
            return ShareOutcome(target_flow_id=target_id, target_attempt_id=target.current_attempt_id, granted=True)

    def _resolve(self, call: RegisterFileCall | ReadFileCall) -> FileLink:
        epoch = self.session.epoch
        if not epoch:
            raise FileFailure("file_not_found")
        database = self.tools.database
        with (database.read_snapshot() if isinstance(call, ReadFileCall) else database.transaction()) as tx:
            caller, job, installation = self.tools.require_coding_workspace(tx, call, self.worker_id, epoch)
            store = FileLinkStore(tx)
            if isinstance(call, RegisterFileCall):
                assert job.workspace and job.generation
                binding = WorkspaceBinding(workspace=job.workspace, generation=job.generation,
                                           repository=caller.repo, flow_id=caller.id)
                owner = FileOwner(binding=binding, installation_id=installation, attempt_id=caller.required_attempt_id)
                link = store.register(self.worker_id, call.file_id, owner)
                if link.owner != owner:
                    raise FileFailure("file_not_found")
                return link
            record = store.get(call.file_ref)
            if record is None or record.owner is None:
                raise FileFailure("file_not_found")
            owner = record.owner
            binding = owner.binding
            if installation != owner.installation_id:
                raise FileFailure("file_not_found")
            if caller.repo != binding.repository and (
                not self.files.allows(installation, binding.repository, caller.repo)
                or not store.granted(record.link_id, caller)
            ):
                raise FileFailure("file_not_found")
            flows = FlowStore(tx)
            source = flows.get_flow(binding.flow_id)
            execution = flows.get_flow_execution(binding.flow_id)
            if (not source or source.history_only or source.archive_reason is not None
                    or source.current_attempt_id != owner.attempt_id or source.repo != binding.repository
                    or source.installation_id != installation or not execution or execution.released_at
                    or (execution.worker_id, execution.workspace, execution.generation)
                    != (record.worker_id, binding.workspace, binding.generation)):
                raise FileFailure("file_not_found")
            return record

    async def _handle(self, call: FileCall) -> FileReply:
        """Only the authenticated connection supplies the worker identity."""
        try:
            if isinstance(call, ShareFileCall):
                outcome = await asyncio.to_thread(self._share, call)
                return ShareFileResult(**result_header(call.message_id), method=call.method, outcome=outcome)
            if isinstance(call, ReadFileCall):
                link = await asyncio.to_thread(self._resolve, call)
                content = await self.files.fetch(link)
                return ReadFileResult(**result_header(call.message_id), method=call.method,
                                      content_base64=base64.b64encode(content).decode())
            if isinstance(call, RegisterFileCall):
                link = await asyncio.to_thread(self._resolve, call)
                return RegisterFileResult(**result_header(call.message_id), method=call.method, file_ref=link.link_id)
            link = await asyncio.to_thread(self.files.store.register, self.worker_id, call.file_id)
            if link.owner is not None:
                raise FileFailure("file_not_found")
            return FileRegistered(**result_header(call.message_id), method=call.method,
                                  link=f"/api/files/{link.link_id}")
        except FileFailure as exc:
            return self._error(call, exc)
        except FlowToolRejected:
            return self._error(call, FileFailure("file_not_found"))
        except (DatabaseError, PoolTimeout):
            return self._error(call, FileFailure("registration_unavailable"))

    async def _still_authorized(self, call: ReadFileCall) -> bool:
        # Run under the Session write guard, after waiting for earlier messages.
        try:
            await asyncio.to_thread(self._resolve, call)
        except (FileFailure, FlowToolRejected, DatabaseError, PoolTimeout):
            return False
        args = call.arguments
        return self.matches_current(args.job_id, args.assignment_token) and not self.is_stopping(args.job_id)

    async def prepare(self) -> None:
        # Like worker file reads, this bounded burst does not consume Session watch slots.
        for task in tuple(self._pending):
            if task.done():
                call = self._pending.pop(task)
                result = task.result()
                if isinstance(call, ReadFileCall) and not result.error:
                    if await self.session.send_payload(result, is_current=partial(self._still_authorized, call)):
                        continue
                    result = self._error(call, FileFailure("file_not_found"))
                await self.session.send_payload(result)

    async def aclose(self) -> None:
        for task in self._pending:
            task.cancel()
        await asyncio.gather(*self._pending, return_exceptions=True)
        self._pending.clear()
