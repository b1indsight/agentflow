"""Connection-owned asynchronous Flow operations for one worker."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable

from app.contracts.protocol import MAX_PAYLOAD_ITEMS


class JobOperations:
    """Order operations per admitted job and limit concurrent work across the connection."""

    def __init__(self, wake: Callable[[], None]) -> None:
        self._wake = wake
        self._pending: dict[int, deque[asyncio.Task[None]]] = {}
        self._slots = asyncio.Semaphore(MAX_PAYLOAD_ITEMS)

    async def after(self, job_id: int, operation: Callable[[], Awaitable[object]]) -> None:
        """Run a protocol transition inline unless it depends on earlier work for this job."""
        if job_id in self._pending:
            await self.submit(job_id, operation)
        else:
            await operation()

    def try_tool(self, job_id: int, operation: Callable[[], Awaitable[object]]) -> bool:
        """Reject excess optional calls without holding up receipts or queries."""
        if len(self._pending.get(job_id, ())) >= MAX_PAYLOAD_ITEMS:
            return False
        self._enqueue(job_id, operation)
        return True

    async def submit(self, job_id: int, operation: Callable[[], Awaitable[object]]) -> None:
        # Leave one whole envelope of room for terminal/stop receipts behind a tool burst.
        # Apply backpressure to further replays instead of dropping durable work.
        pending = self._pending.get(job_id)
        if pending and len(pending) >= 2 * MAX_PAYLOAD_ITEMS:
            await pending[0]
            await self.reap()
        self._enqueue(job_id, operation)

    def _enqueue(self, job_id: int, operation: Callable[[], Awaitable[object]]) -> None:
        pending = self._pending.setdefault(job_id, deque())
        previous = pending[-1] if pending else None

        async def run() -> None:
            if previous is not None:
                await previous
            async with self._slots:
                await operation()

        task = asyncio.create_task(run())
        pending.append(task)
        task.add_done_callback(lambda _: self._wake())

    async def reap(self) -> None:
        """Report operation failures through the same driver that admitted them."""
        for job_id, pending in tuple(self._pending.items()):
            while pending and pending[0].done():
                task = pending.popleft()
                if not pending:
                    del self._pending[job_id]
                task.result()

    async def drain(self) -> None:
        """Finish already received commands on peer EOF, including their ordered receipts."""
        if self._pending:
            await asyncio.wait(
                [tasks[-1] for tasks in self._pending.values()], return_when=asyncio.FIRST_EXCEPTION,
            )
            await self.reap()

    async def aclose(self) -> None:
        tasks = [task for pending in self._pending.values() for task in pending]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._pending.clear()
