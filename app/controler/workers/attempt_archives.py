"""Supply workspace-independent Attempt archive jobs to the per-Flow dispatch queue."""

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import WorkerMessageUnion
from app.contracts.protocol.workspace import AttemptArchiveResult, FlowArchived
from app.controler.workers.dispatch_queue import AttemptArchiveCall, DispatchQueue
from app.persistence.attempt_archives import AttemptArchiveStore


class AttemptArchives:
    def __init__(
        self, store: AttemptArchiveStore, worker_id: str, epoch: str, queue: DispatchQueue,
        routes: Dispatcher[WorkerMessageUnion], ready: Callable[[], bool],
        send: Callable[[FlowArchived], Awaitable[bool]],
    ) -> None:
        self.store, self.worker_id, self.epoch = store, worker_id, epoch
        self.queue, self.routes, self.ready, self.send = queue, routes, ready, send
        self.current: AttemptArchiveCall | None = None
        self.reply_deadline: float | None = None
        routes.before_wait(self.supply)

    async def supply(self) -> None:
        if (self.current is not None and self.reply_deadline is not None
                and asyncio.get_running_loop().time() >= self.reply_deadline):
            await self.finish(self.current, "worker Attempt archive receipt timed out")
        if not self.ready() or self.current is not None:
            return
        for job in self.store.pending(self.worker_id, occupied=(flow for flow, _ in self.queue.heads()), limit=1):
            assert job.payload is not None
            request = FlowArchived(**call_header(), method="worker.flow_archived", trace_id=job.trace_id, **job.payload)
            self.current = AttemptArchiveCall(job, request)
            self.queue.enqueue(self.current.request.flow_id, self.current)

    async def dispatch(self, entry: AttemptArchiveCall) -> bool:
        if self.reply_deadline is not None:
            return False
        if not self.store.claim(entry.job, entry.request.message_id, self.epoch):
            self.remove(entry)
            return False
        self.queue.rotate(entry.request.flow_id)
        self.reply_deadline = asyncio.get_running_loop().time() + 60  # Amp CLI timeout is 20 seconds.
        self.routes.expect_reply(entry.request, AttemptArchiveResult, partial(self.on_result, entry),
                                 on_rejected=partial(self.finish, entry))
        self._log(entry, "job_dispatched", "ok")
        await self.send(entry.request)
        return True

    async def on_result(self, entry: AttemptArchiveCall, result: AttemptArchiveResult, message: WorkerMessageUnion) -> None:
        await self.finish(entry, result.error_message)

    async def finish(self, entry: AttemptArchiveCall, error: str | None) -> None:
        if self.store.finish(entry.job.id, self.worker_id, entry.request.message_id, self.epoch, error):
            self._log(entry, "job_result", "execution_failed" if error is not None else "ok")
        self.routes.forget_reply(entry.request.message_id)
        self.remove(entry)

    def _log(self, entry: AttemptArchiveCall, event: str, reason: str) -> None:
        # An independent cleanup owns no workspace. Its request identifies the archived Attempt.
        logger.bind(event=event, reason_code=reason, trace_id=entry.job.trace_id,
                    flow_id=entry.request.flow_id, attempt_id=entry.request.attempt_id,
                    worker_id=self.worker_id, job_id=entry.job.id).info("")

    def remove(self, entry: AttemptArchiveCall) -> None:
        self.queue.remove(entry.request.flow_id, entry)
        self.current = None
        self.reply_deadline = None
