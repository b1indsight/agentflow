"""Shared asyncio lifecycle helpers kept free of internal application imports."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, Protocol


class Joinable[T_co](Protocol):
    """Read-only surface of an asyncio Future or Task awaited by ``shield_join``."""

    def done(self) -> bool: ...
    def cancelled(self) -> bool: ...
    def result(self) -> T_co: ...
    def add_done_callback(self, fn: Callable[[Any], object], /) -> None: ...


async def shield_join[T](
    task: Joinable[T], *, on_cancel: Callable[[], object] | None = None,
) -> tuple[T | None, bool]:
    """Wait for a task or future to finish without letting caller cancellation interrupt it.

    Returns ``(result, cancelled)`` where ``result`` is ``None`` if ``task`` itself was
    cancelled (any non-cancellation exception from ``task`` propagates) and ``cancelled``
    reports whether the calling task was cancelled while waiting. When provided,
    ``on_cancel`` runs immediately each time caller cancellation is caught while waiting.
    """
    done = asyncio.Event()
    if task.done():
        done.set()
    else:
        task.add_done_callback(lambda _: done.set())
    cancelled = False
    while not done.is_set():
        try:
            await done.wait()
        except asyncio.CancelledError:
            cancelled = True
            if on_cancel is not None:
                on_cancel()
    if task.cancelled():
        return None, cancelled
    return task.result(), cancelled
