"""Append history and local references without waiting for the controller."""

import asyncio
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from itertools import islice
from pathlib import Path

from app.contracts.conversation import HistoryItem, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_file import MAX_LOCAL_FILES, MAX_PAGE, HistoryPageBuilder
from app.worker.agents.history_links import link_record
from app.worker.state.history import Attachment, HistoryStore
from app.worker.transfer import InlineMedia, WorkerFileService

_BATCH_ITEMS = 16


def recorded_page(store: HistoryStore, query: HistoryQuery, after_seq: int) -> tuple[HistoryPage, list[list[Attachment]]]:
    """Fit detached records after import has assigned their final source IDs."""
    page = HistoryPageBuilder(query, MAX_PAGE)
    associations: list[list[Attachment]] = []
    handles: set[str] = set()
    with closing(store.records(query.session_id, after_seq, query.limit + 1)) as rows:
        for seq, item, refs in rows:
            handles.update(ref.handle for ref in refs)
            if (associations and len(handles) > MAX_LOCAL_FILES) or not page.try_append(item):
                return page.finish(after_seq, "recorded", has_more=True), associations
            associations.append(refs)
            after_seq = seq
    return page.finish(after_seq, "recorded", has_more=False), associations


@dataclass(frozen=True)
class HistoryRecorder:
    """Record batches using the workspace bound by the caller, never a path from a notification."""

    store: HistoryStore
    files: WorkerFileService

    async def append(self, session_id: str, items: Iterable[HistoryItem], *,
                     binding: WorkspaceBinding, attempt_id: int) -> None:
        """Drain potentially blocking file conversion in bounded batches before closing an import."""
        iterator = iter(items)
        while batch := await asyncio.to_thread(list, islice(iterator, _BATCH_ITEMS)):
            pending = await asyncio.to_thread(self.store.pending, session_id, batch)
            if pending:
                deadline = asyncio.get_running_loop().time() + 10
                rows = []
                for item in pending:
                    rows.append(await self._link(session_id, item, binding, deadline))
                await asyncio.to_thread(self.store.append, session_id, rows, flow_id=binding.flow_id, attempt_id=attempt_id)
            if len(batch) < _BATCH_ITEMS:
                break

    async def _link(self, session_id: str, item: HistoryItem, binding: WorkspaceBinding,
                    deadline: float) -> tuple[HistoryItem, list[Attachment]]:
        async def register(source: Path | str | InlineMedia, backend: str) -> str:
            if isinstance(source, str) or backend != "codex":
                raise FileFailure("file_not_found")
            return await self.files.register_history(source, binding)

        return await link_record(session_id, item, register, deadline=deadline)
