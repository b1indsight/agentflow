"""Handle worker-local session archive jobs without occupying a workspace."""

import re
from collections.abc import Callable
from functools import partial

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.session import Session, SessionOverflow
from app.contracts.conversation import AMP_THREAD_PATTERN
from app.contracts.protocol.common import message_header, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessage, WorkerMessageUnion
from app.contracts.protocol.workspace import FlowArchived, SessionArchiveResult
from app.worker.agents.amp import AmpCodingAgent
from app.worker.errors import WorkerProtocolError


class AmpThreadArchives:
    def __init__(self, session: Session[ServerMessageUnion, WorkerMessageUnion], ready: Callable[[], bool]) -> None:
        self.session, self.ready = session, ready

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        routes.register("worker.flow_archived", FlowArchived, self.on_flow_archived)

    async def on_flow_archived(self, call: FlowArchived, message: ServerMessageUnion) -> None:
        if not self.ready():
            raise WorkerProtocolError("thread archival requires completed registration")
        if call.session_id and re.fullmatch(AMP_THREAD_PATTERN, call.session_id):
            try:
                self.session.watch(call.message_id, partial(self._archive, call.session_id),
                                   partial(self._reply, call))
            except SessionOverflow:
                await self._reply(call, False)
        else:
            await self._reply(call, True)

    async def _archive(self, session_id: str) -> bool:
        # An independent cleanup failure must settle its job without closing the worker connection.
        try:
            return await AmpCodingAgent.archive_thread(session_id)
        except Exception:  # noqa: BLE001
            logger.exception("session archive failed")
            return False

    async def _reply(self, call: FlowArchived, ok: bool) -> None:
        result = SessionArchiveResult(**result_header(call.message_id), method=call.method,
                                      error_message=None if ok else "worker could not archive session")
        await self.session.send(WorkerMessage(**message_header(self.session.epoch), control=None, payload=[result]))
