"""Connection-owned execution of routed messages, ordered only across shared dependencies."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

type Ready = Callable[[], Awaitable[None]]
type Keys = frozenset[int | str] | None


@dataclass(frozen=True)
class Reaction:
    """A routed envelope. None fences the connection, shared keys preserve arrival order."""

    keys: Keys
    run: Ready


class Reactions:
    def __init__(self, completed: Callable[[asyncio.Task[None]], None]) -> None:
        self.pending: dict[asyncio.Task[None], Keys] = {}
        self.bytes = 0
        self._completed = completed
        self._failed = False

    def submit(self, reaction: Reaction, size: int) -> None:
        """Hand off without awaiting business code. The reader bounds pending count and bytes."""
        before = [
            task for task, keys in self.pending.items()
            if keys is None or reaction.keys is None or not keys.isdisjoint(reaction.keys)
        ]

        async def run() -> None:
            for task in before:
                await asyncio.shield(task)
            if not self._failed:
                try:
                    await reaction.run()
                except BaseException:
                    # A fatal protocol/handler error fences all work that has yet to start.
                    self._failed = True
                    raise

        def done(task: asyncio.Task[None]) -> None:
            del self.pending[task]
            self.bytes -= size
            self._completed(task)

        task = asyncio.create_task(run())
        self.pending[task] = reaction.keys
        self.bytes += size
        task.add_done_callback(done)
