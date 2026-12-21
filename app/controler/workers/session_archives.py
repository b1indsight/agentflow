"""Supply workspace-independent session archive jobs to the per-Flow dispatch queue."""

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import WorkerMessageUnion
from app.contracts.protocol.workspace import FlowArchived, SessionArchiveResult
from app.controler.workers.dispatch_queue import DispatchQueue, SessionArchiveCall
from app.persistence.session_archives import SessionArchiveStore


class SessionArchives:
    def __init__(
        self, store: SessionArchiveStore, worker_id: str, epoch: str, queue: DispatchQueue,
        routes: Dispatcher[WorkerMessageUnion], ready: Callable[[], bool],
        send: Callable[[FlowArchived], Awaitable[bool]],
    ) -> None:
        self.store, self.worker_id, self.epoch = store, worker_id, epoch
        self.queue, self.routes, self.ready, self.send = queue, routes, ready, send
        self.current: SessionArchiveCall | None = None
        self.reply_deadline: float | None = None
        routes.before_wait(self.supply)

    async def supply(self) -> None:
        if (self.current is not None and self.reply_deadline is not None
                and asyncio.get_running_loop().time() >= self.reply_deadline):
            await self.finish(self.current, "worker session archive receipt timed out")
        if not self.ready() or self.current is not None:
            return
        for job in self.store.pending(self.worker_id, occupied=(flow for flow, _ in self.queue.heads()), limit=1):
            assert job.payload is not None
            request = FlowArchived(**call_header(), method="worker.flow_archived", **job.payload)
            self.current = SessionArchiveCall(job, request)
            self.queue.enqueue(self.current.request.flow_id, self.current)

    async def dispatch(self, entry: SessionArchiveCall) -> bool:
        if self.reply_deadline is not None:
            return False
        if not self.store.claim(entry.job, entry.request.message_id, self.epoch):
            self.remove(entry)
            return False
        self.queue.rotate(entry.request.flow_id)
        self.reply_deadline = asyncio.get_running_loop().time() + 60  # Amp CLI timeout is 20 seconds.
        self.routes.expect_reply(entry.request, SessionArchiveResult, partial(self.on_result, entry),
                                 on_rejected=partial(self.finish, entry))
        await self.send(entry.request)
        return True

    async def on_result(self, entry: SessionArchiveCall, result: SessionArchiveResult, message: WorkerMessageUnion) -> None:
        await self.finish(entry, result.error_message)

    async def finish(self, entry: SessionArchiveCall, error: str | None) -> None:
        self.store.finish(entry.job.id, self.worker_id, entry.request.message_id, self.epoch, error)
        self.routes.forget_reply(entry.request.message_id)
        self.remove(entry)

    def remove(self, entry: SessionArchiveCall) -> None:
        self.queue.remove(entry.request.flow_id, entry)
        self.current = None
        self.reply_deadline = None
