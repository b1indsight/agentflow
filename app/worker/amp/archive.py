"""Handle best-effort thread archive notifications on an execution worker."""

import asyncio
import re
from collections.abc import Callable

from app.communication.dispatch import Dispatcher
from app.contracts.conversation import AMP_THREAD_PATTERN
from app.contracts.protocol import FlowArchived, ServerMessageUnion
from app.worker.amp import AmpCodingAgent
from app.worker.execution.lifecycle import WorkerProtocolError


class AmpThreadArchives:
    """Run Amp cleanup in the background and drain it when the connection closes."""

    def __init__(self, ready: Callable[[], bool]) -> None:
        self.ready = ready
        self._archives: set[asyncio.Task[None]] = set()

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        routes.register("worker.flow_archived", FlowArchived, self.on_flow_archived)

    async def on_flow_archived(self, call: FlowArchived, message: ServerMessageUnion) -> None:
        if not self.ready():
            raise WorkerProtocolError("thread archival requires completed registration")
        if not call.session_id or not re.fullmatch(AMP_THREAD_PATTERN, call.session_id):
            return
        archive = asyncio.create_task(AmpCodingAgent.archive_thread(call.session_id))
        self._archives.add(archive)
        archive.add_done_callback(self._archives.discard)

    async def aclose(self) -> None:
        await asyncio.gather(*self._archives, return_exceptions=True)
