"""Append history and local references without waiting for the controller."""

import asyncio
import os
import re
from collections.abc import Iterable
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path

from pydantic import Field

from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_file import MAX_LOCAL_FILES, MAX_PAGE, HistoryPageBuilder
from app.worker.agents.history_links import link_record
from app.worker.state.history import Attachment, HistoryStore
from app.worker.transfer import InlineMedia, WorkerFileService
from app.worker.workspace.credentials import credential_values, redact_agent_text

_BATCH_ITEMS = 16


class RecordedHistoryPage(HistoryPage):
    """Worker-only publication metadata, excluded from the wire response."""

    attachments: list[list[Attachment]] = Field(exclude=True, repr=False)


def recorded_page(
    store: HistoryStore, query: HistoryQuery,
) -> tuple[HistoryPage, list[list[Attachment]]] | None:
    """Read a recorded session or leave a legacy session and its offsets to the native reader."""
    after_seq, identity = query.position
    if identity not in (None, "recorded"):
        if not re.fullmatch(r"[0-9]+:[0-9]+:[0-9a-f]{64}", identity):
            raise ConversationFailure("cursor_invalid")
        return None  # The rollout reader validates the original file identity and byte boundary.

    page = HistoryPageBuilder(query, MAX_PAGE)
    associations: list[list[Attachment]] = []
    handles: set[str] = set()
    secrets = credential_values(os.environ)
    with store.records(query.session_id, after_seq, query.limit + 1) as rows:
        if rows is None:
            if identity is not None:
                raise ConversationFailure("cursor_invalid")
            return None
        for seq, item, refs in rows:
            # Preserve native observation identity across a verified rollout import.
            suffix = item.id.rsplit(":", 1)[-1] if item.id.startswith("file:") else f"recorded:{seq}"
            item.id = f"{query.session_id}:{suffix}"
            content = item.content
            content.text = redact_agent_text(content.text, secrets)
            if content.arguments:
                content.arguments = redact_agent_text(content.arguments, secrets)
            if content.name:
                content.name = redact_agent_text(content.name, secrets)
            if item.call_id:
                item.call_id = redact_agent_text(item.call_id, secrets)
            if item.timestamp:
                item.timestamp = redact_agent_text(item.timestamp, secrets)
            handles.update(ref.handle for ref in refs)
            if (associations and len(handles) > MAX_LOCAL_FILES) or not page.try_append(item):
                return page.finish(after_seq, "recorded", has_more=True), associations
            associations.append([replace(ref, name=redact_agent_text(ref.name, secrets)) for ref in refs])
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
