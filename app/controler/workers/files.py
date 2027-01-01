"""Register opaque file links and route bounded reads to their owning worker."""

import asyncio
import base64
import re
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial

from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.communication.dispatch import Dispatcher
from app.communication.gateway import Gateway
from app.communication.requests import BoundedQueryBroker
from app.communication.session import Session
from app.communication.tasks import ConnectionTaskPool, send_guarded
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
from app.domain.models import ArchiveReason, Flow, FlowState, Job, WorkspaceBinding
from app.persistence.console import FileLink, FileLinkStore, FileOwner
from app.persistence.database import Database
from app.persistence.flows import FlowStore

type FileCall = ShareFileCall | FileRegister | RegisterFileCall | ReadFileCall
type FileReply = ShareFileResult | FileRegistered | RegisterFileResult | ReadFileResult


@dataclass(frozen=True)
class FileCaller:
    """Connection identity supplied by the authenticated session."""

    worker_id: str
    epoch: str | None


class FileService(BoundedQueryBroker[FileFailure]):
    """Resolve durable links; the selected Session owns reply correlation and cleanup."""

    def __init__(self, peers: Gateway[WorkerMessageUnion, ServerMessageUnion], *, database: Database,
                 rules: tuple[FileShareRule, ...] = ()) -> None:
        super().__init__(peers, error_type=FileFailure, timeout=10.0)
        self._database = database
        self.rules = rules

    def _allows(self, installation: int, source: str, target: str) -> bool:
        return any(rule.installation_id == installation and rule.source == source and rule.target == target
                   for rule in self.rules)

    @staticmethod
    def _workspace(
        tx: Database, peer: FileCaller, call: RegisterFileCall | ReadFileCall | ShareFileCall,
    ) -> tuple[Flow, Job, int]:
        if not peer.epoch:
            raise FileFailure("file_not_found")
        try:
            return FlowToolService.require_coding_workspace(tx, call, peer.worker_id, peer.epoch)
        except FlowToolRejected:
            raise FileFailure("file_not_found") from None

    @staticmethod
    def _owner(flow: Flow, job: Job, installation: int) -> FileOwner:
        assert job.workspace and job.generation
        binding = WorkspaceBinding(workspace=job.workspace, generation=job.generation,
                                   repository=flow.repo, flow_id=flow.id)
        return FileOwner(snapshot=True, binding=binding, installation_id=installation,
                         attempt_id=flow.required_attempt_id)

    async def register(self, peer: FileCaller, call: FileRegister | RegisterFileCall) -> FileLink:
        return await asyncio.to_thread(self._register, peer, call)

    def _register(self, peer: FileCaller, call: FileRegister | RegisterFileCall) -> FileLink:
        """Keep console handles and assignment references in disjoint ownership scopes."""
        owner = None
        if isinstance(call, RegisterFileCall):
            with self._database.transaction() as tx:
                owner = self._owner(*self._workspace(tx, peer, call))
                owner.artifact = call.artifact
                link = FileLinkStore(tx).register(peer.worker_id, call.file_id, owner)
        else:
            link = FileLinkStore(self._database).register(peer.worker_id, call.file_id)
        if link.owner != owner:
            raise FileFailure("file_not_found")
        return link

    async def share(self, peer: FileCaller, call: ShareFileCall) -> ShareOutcome:
        return await asyncio.to_thread(self._share, peer, call)

    def _share(self, peer: FileCaller, call: ShareFileCall) -> ShareOutcome:
        query = call.query
        target_id = query.target_flow_id
        with self._database.transaction() as tx:
            source, _, _ = self._workspace(tx, peer, call)
            # Serialize grant changes with source retirement and target Attempt changes.
            tx.lock_workflow(source.id, share_flow_id=target_id)
            source, job, installation = self._workspace(tx, peer, call)
            store = FileLinkStore(tx)
            link = store.get(query.file_ref)
            if (not link or link.worker_id != peer.worker_id or link.owner is None or link.owner.artifact
                    or not link.owner.same_assignment(self._owner(source, job, installation))):
                raise FileFailure("file_not_found")
            if query.revoke:
                store.revoke(link.link_id, target_id)
                return ShareOutcome(target_flow_id=target_id, granted=False)

            target = FlowStore(tx).get_flow(target_id)
            if (not target or target.history_only or target.archive_reason or target.state == FlowState.ARCHIVED
                    or not target.current_attempt_id or target.installation_id != installation
                    or target.repo == source.repo or not self._allows(installation, source.repo, target.repo)):
                raise FileFailure("file_not_found")
            store.grant(link.link_id, target)
            return ShareOutcome(target_flow_id=target_id, target_attempt_id=target.current_attempt_id, granted=True)

    def _resolve(self, peer: FileCaller, call: ReadFileCall) -> FileLink:
        with self._database.read_snapshot() as tx:
            caller, _, installation = self._workspace(tx, peer, call)
            store = FileLinkStore(tx)
            record = store.get(call.file_ref)
            if record is None or record.owner is None or record.owner.artifact:
                raise FileFailure("file_not_found")
            owner = record.owner
            binding = owner.binding
            if installation != owner.installation_id:
                raise FileFailure("file_not_found")
            if caller.repo != binding.repository and (
                not self._allows(installation, binding.repository, caller.repo)
                or not store.granted(record.link_id, caller)
            ):
                raise FileFailure("file_not_found")
            flows = FlowStore(tx)
            source = flows.get_flow(binding.flow_id)
            execution = flows.get_flow_execution(binding.flow_id)
            if (not source or source.history_only or (source.archive_reason is not None
                    and not (owner.snapshot and source.archive_reason == ArchiveReason.SUCCEEDED))
                    or source.current_attempt_id != owner.attempt_id or source.repo != binding.repository
                    or source.installation_id != installation or not execution
                    or (execution.released_at and not owner.snapshot)
                    or (execution.worker_id, execution.workspace, execution.generation)
                    != (record.worker_id, binding.workspace, binding.generation)):
                raise FileFailure("file_not_found")
            return record

    async def read(self, reference: str | ReadFileCall, *, peer: FileCaller | None = None) -> bytes:
        """Resolve the caller's scope before contacting the original Worker."""
        link: FileLink | None
        if isinstance(reference, ReadFileCall):
            if peer is None:
                raise FileFailure("file_not_found")
            link = await asyncio.to_thread(self._resolve, peer, reference)
        else:
            if peer is not None or not re.fullmatch(r"[0-9a-f]{32}", reference):
                raise FileFailure("file_not_found")
            link = await asyncio.to_thread(FileLinkStore(self._database).get, reference)
            if link is None or link.owner is not None:
                raise FileFailure("file_not_found")
        return await self._fetch(link)

    def _resolve_artifact(self, flow_id: int, reference: str) -> FileLink:
        with self._database.read_snapshot() as tx:
            link = FileLinkStore(tx).get(reference)
            if not link or not link.owner or not link.owner.artifact or link.owner.binding.flow_id != flow_id:
                raise FileFailure("file_not_found")
            owner = link.owner
            flow = FlowStore(tx).get_flow(flow_id)
            # Snapshots survive subsequent attempts, but never a move to read-only history.
            if (not flow or flow.history_only or flow.repo != owner.binding.repository
                    or flow.installation_id != owner.installation_id):
                raise FileFailure("file_not_found")
            return link

    async def read_artifact(self, flow_id: int, reference: str) -> bytes:
        if not 0 < flow_id < 2**63 or not re.fullmatch(r"[0-9a-f]{32}", reference):
            raise FileFailure("file_not_found")
        link = await asyncio.to_thread(self._resolve_artifact, flow_id, reference)
        content = await self._fetch(link)
        if link != await asyncio.to_thread(self._resolve_artifact, flow_id, reference):
            raise FileFailure("file_not_found")
        return content

    async def still_authorized(self, peer: FileCaller, call: ReadFileCall) -> bool:
        """Recheck the grant and both assignments immediately before sending bytes."""
        try:
            await asyncio.to_thread(self._resolve, peer, call)
        except (FileFailure, DatabaseError, PoolTimeout):
            return False
        return True

    async def _fetch(self, link: FileLink) -> bytes:
        request = FileQuery(**call_header(), method="worker.file_read", file_id=link.file_id,
                            binding=link.owner.binding if link.owner else None,
                            artifact_attempt_id=link.owner.attempt_id if link.owner and link.owner.artifact else None)
        response, _ = await self.request(link.worker_id, request, FileResult)
        if response.error is not None:
            raise FileFailure(response.error)
        assert response.content_base64 is not None
        return decode_file(response.content_base64)


class ServerFileCallbacks:
    """Keep bounded registration and read IO off the serial driver; replies stay on that driver."""

    def __init__(self, *, worker_id: str, session: Session[WorkerMessageUnion, ServerMessageUnion],
                 files: FileService, matches_current: Callable[[int, str], bool],
                 is_stopping: Callable[[int], bool]) -> None:
        self.worker_id, self.session = worker_id, session
        self.files = files
        self.matches_current, self.is_stopping = matches_current, is_stopping
        self._tasks = ConnectionTaskPool[tuple[FileCall, FileReply]](session.wake, limit=4)

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("server.file_register", FileRegister, self.on_file)
        routes.register("flow.register_file", RegisterFileCall, self.on_file)
        routes.register("flow.read_file", ReadFileCall, self.on_file)
        routes.register("flow.share_file", ShareFileCall, self.on_file)
        routes.before_wait(self.prepare)

    async def on_file(self, call: FileCall, message: WorkerMessageUnion) -> None:
        # ServerCallbacks authorizes the envelope before any file callback runs.
        async def run() -> tuple[FileCall, FileReply]:
            return call, await self._handle(call)

        if self._tasks.try_start(run) == "busy":
            await self.session.send_payload(self._error(call, FileFailure("query_busy")))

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

    async def _handle(self, call: FileCall) -> FileReply:
        """Only the authenticated connection supplies the worker identity."""
        peer = FileCaller(self.worker_id, self.session.epoch)
        try:
            if isinstance(call, ShareFileCall):
                outcome = await self.files.share(peer, call)
                return ShareFileResult(**result_header(call.message_id), method=call.method, outcome=outcome)
            if isinstance(call, ReadFileCall):
                content = await self.files.read(call, peer=peer)
                return ReadFileResult(**result_header(call.message_id), method=call.method,
                                      content_base64=base64.b64encode(content).decode())
            link = await self.files.register(peer, call)
            if isinstance(call, RegisterFileCall):
                return RegisterFileResult(**result_header(call.message_id), method=call.method, file_ref=link.link_id)
            return FileRegistered(**result_header(call.message_id), method=call.method,
                                  link=f"/api/files/{link.link_id}")
        except FileFailure as exc:
            return self._error(call, exc)
        except (DatabaseError, PoolTimeout):
            return self._error(call, FileFailure("registration_unavailable"))

    async def _still_authorized(self, call: ReadFileCall) -> bool:
        # Run under the Session write guard, after waiting for earlier messages.
        if not await self.files.still_authorized(FileCaller(self.worker_id, self.session.epoch), call):
            return False
        args = call.arguments
        return self.matches_current(args.job_id, args.assignment_token) and not self.is_stopping(args.job_id)

    async def prepare(self) -> None:
        # Like worker file reads, this bounded burst does not consume Session watch slots.
        for call, result in self._tasks.completed():
            if isinstance(call, ReadFileCall) and not result.error:
                await send_guarded(
                    self.session, result, is_current=partial(self._still_authorized, call),
                    rejected=self._error(call, FileFailure("file_not_found")),
                )
            else:
                await self.session.send_payload(result)

    async def aclose(self) -> None:
        await self._tasks.aclose()
