"""Bounded work owned and drained by a single connection driver."""

import asyncio
from collections.abc import Callable, Coroutine, Hashable, Iterator
from typing import Any, Literal

from app.communication.session import Session, WriteGuard
from app.contracts.protocol.messages import Message, ServerMessageUnion, ServerPayload


class ConnectionTaskPool[T]:
    """Keep completed work charged against capacity until the driver collects it."""

    def __init__(self, wake: Callable[[], None], *, limit: int) -> None:
        self._wake = wake
        self._limit = limit
        self._pending: dict[asyncio.Task[T], Hashable | None] = {}

    def try_start(
        self, work: Callable[[], Coroutine[Any, Any, T] | None], *, key: Hashable | None = None,
    ) -> Literal["started", "busy", "declined"]:
        """Check capacity and optional uniqueness before the factory can decline or create work."""
        if len(self._pending) >= self._limit or (key is not None and key in self._pending.values()):
            return "busy"
        coroutine = work()
        if coroutine is None:
            return "declined"
        task = asyncio.create_task(coroutine)
        self._pending[task] = key
        task.add_done_callback(self._completed)
        return "started"

    def _completed(self, task: asyncio.Task[T]) -> None:
        if not task.cancelled():
            task.exception()
        self._wake()

    def completed(self) -> Iterator[T]:
        """Collect one result at a time so a failed write leaves siblings available for cleanup."""
        for task in tuple(self._pending):
            if task.done():
                del self._pending[task]
                yield task.result()

    async def aclose(self) -> None:
        """Cancel and join remaining work without delivering any more replies."""
        for task in self._pending:
            task.cancel()
        await asyncio.gather(*self._pending, return_exceptions=True)
        self._pending.clear()


async def send_guarded[Incoming: Message](
    session: Session[Incoming, ServerMessageUnion], item: ServerPayload, *,
    is_current: WriteGuard, rejected: ServerPayload,
) -> None:
    """Let the session check at write time and send a fallback only on guard rejection."""
    if not await session.send_payload(item, is_current=is_current):
        await session.send_payload(rejected)
