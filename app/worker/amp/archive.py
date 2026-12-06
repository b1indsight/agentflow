"""Handle best-effort thread archive notifications on an execution worker."""

import asyncio
from collections.abc import Callable

from app.communication.dispatch import Dispatcher
from app.contracts.protocol import ArchiveAmpThread, ServerMessageUnion
from app.worker.amp import AmpCodingAgent
from app.worker.execution.lifecycle import WorkerProtocolError


class AmpThreadArchives:
    """Run Amp cleanup in the background and drain it when the connection closes."""

    def __init__(self, ready: Callable[[], bool]) -> None:
        self.ready = ready
        self._archives: set[asyncio.Task[None]] = set()

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        routes.register("worker.archive_amp_thread", ArchiveAmpThread, self.on_archive_thread)

    async def on_archive_thread(self, call: ArchiveAmpThread, message: ServerMessageUnion) -> None:
        if not self.ready():
            raise WorkerProtocolError("thread archival requires completed registration")
        archive = asyncio.create_task(AmpCodingAgent.archive_thread(call.thread_id))
        self._archives.add(archive)
        archive.add_done_callback(self._archives.discard)

    async def aclose(self) -> None:
        await asyncio.gather(*self._archives, return_exceptions=True)
