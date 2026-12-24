"""Publish authorized history files and append linked records outside the RPC reader."""

import asyncio
import mimetypes
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from itertools import islice
from pathlib import Path

from app.contracts.conversation import HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_links import link_record
from app.worker.state.history import Attachment, HistoryStore
from app.worker.transfer import InlineMedia, WorkerFileService

_BATCH_ITEMS = 16


@dataclass(frozen=True)
class HistoryRecorder:
    """Record batches using the workspace bound by the caller, never a path from a notification."""

    store: HistoryStore
    files: WorkerFileService
    publish: Callable[[str], Awaitable[str]]

    async def append(self, session_id: str, items: Iterable[HistoryItem], *,
                     binding: WorkspaceBinding, attempt_id: int, stopping: asyncio.Event | None = None) -> None:
        """Drain potentially blocking file conversion in bounded batches before closing an import."""
        iterator = iter(items)
        while batch := await asyncio.to_thread(list, islice(iterator, _BATCH_ITEMS)):
            pending = await asyncio.to_thread(self.store.pending, session_id, batch)
            if pending:
                rows = await self._batch(session_id, pending, binding, stopping)
                await asyncio.to_thread(self.store.append, session_id, rows, flow_id=binding.flow_id, attempt_id=attempt_id)
            if len(batch) < _BATCH_ITEMS:
                break

    async def _batch(
        self, session_id: str, items: list[HistoryItem], binding: WorkspaceBinding, stopping: asyncio.Event | None,
    ) -> list[tuple[HistoryItem, list[Attachment]]]:
        """Share four registrations and one deadline across the batch, retaining insertion order."""
        if stopping and stopping.is_set():
            return [(item, []) for item in items]
        deadline = asyncio.get_running_loop().time() + 10
        slots = asyncio.Semaphore(4)
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(self._link(session_id, item, binding, slots, deadline)) for item in items]
            if stopping is not None:
                stop = group.create_task(stopping.wait())
                pending = set(tasks)
                while pending and not stop.done():
                    done, _ = await asyncio.wait([*pending, stop], return_when=asyncio.FIRST_COMPLETED)
                    pending.difference_update(done)
                stop.cancel()
                for task in pending:
                    task.cancel()
        return [(item, []) if task.cancelled() else task.result() for item, task in zip(items, tasks, strict=True)]

    async def _link(self, session_id: str, item: HistoryItem, binding: WorkspaceBinding,
                    slots: asyncio.Semaphore, deadline: float) -> tuple[HistoryItem, list[Attachment]]:
        handles: dict[Path | InlineMedia, str] = {}

        async def register(source: Path | str | InlineMedia, backend: str) -> str:
            if isinstance(source, str) or backend != "codex":
                raise FileFailure("file_not_found")
            async with slots:
                handle = await self.files.register_history(source, binding)
                handles[source] = handle
                return await self.publish(handle)

        linked, references = await link_record(session_id, item, register, deadline=deadline)
        attachments = []
        for source, link in references:
            media_type = mimetypes.guess_type(source.name)[0] or "application/octet-stream"
            attachments.append(Attachment(handles[source], source.name, media_type, link))
        return linked, attachments
