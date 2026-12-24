"""Append history and local references without waiting for the controller."""

import asyncio
import os
import sqlite3
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field

from app.contracts.conversation import (
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
    native_history_id,
    recorded_history_id,
)
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_file import (
    MAX_LOCAL_FILES,
    MAX_PAGE,
    HistoryPageBuilder,
    redact_history_field,
    tool_summary,
    unsafe_call_id,
)
from app.worker.agents.history_links import link_record
from app.worker.state.history import (
    Attachment,
    HistoryDatabase,
    RecoveryBatch,
    import_offset,
    settle_history,
)
from app.worker.transfer import InlineMedia, WorkerFileService
from app.worker.workspace.credentials import credential_values, redact_agent_text

if TYPE_CHECKING:
    from app.worker.agents.codex.converter import CodexHistoryConverter

_BATCH_ITEMS = 16


class RecordedHistoryPage(HistoryPage):
    """Worker-only publication metadata, excluded from the wire response."""

    attachments: list[list[Attachment]] = Field(exclude=True, repr=False)


def recorded_page(
    store: HistoryDatabase, query: HistoryQuery,
) -> tuple[HistoryPage, list[list[Attachment]]] | None:
    """Read a recorded session or leave a legacy session and its offsets to the native reader."""
    after_seq, identity = query.position
    page = HistoryPageBuilder(query, MAX_PAGE)
    associations: list[list[Attachment]] = []
    handles: set[str] = set()
    secrets = credential_values(os.environ)
    with store.records(query.session_id, after_seq, query.limit + 1) as snapshot:
        if snapshot is None:
            if identity and identity.startswith("recorded"):
                raise ConversationFailure("cursor_invalid")
            return None
        source, rows = snapshot
        if identity not in (None, source):
            raise ConversationFailure("cursor_invalid")
        for seq, item, refs in rows:
            if item.id.startswith("file:"):
                item.id = native_history_id(query.session_id, import_offset(item.id))
            else:
                item.id = recorded_history_id(query.session_id, seq)
            if item.timestamp:
                item.timestamp = redact_history_field(item.timestamp, secrets, MAX_HISTORY_TIMESTAMP)
            if unsafe_call_id(item.call_id, secrets):
                if item.kind == "message":
                    item.call_id = None
                else:
                    item = tool_summary(item.id, item.timestamp, result=item.kind == "tool_result")
                    refs = []
            content = item.content
            content.text = redact_agent_text(content.text, secrets)
            if content.arguments:
                content.arguments = redact_agent_text(content.arguments, secrets)
            if content.name:
                content.name = redact_history_field(content.name, secrets, MAX_HISTORY_TOOL_FIELD)
            handles.update(ref.handle for ref in refs)
            if (associations and len(handles) > MAX_LOCAL_FILES) or not page.try_append(item):
                return page.finish(after_seq, source, has_more=True), associations
            associations.append([replace(ref, name=redact_agent_text(ref.name, secrets)) for ref in refs])
            after_seq = seq
    return page.finish(after_seq, source, has_more=False), associations


@dataclass(frozen=True)
class HistoryStore(HistoryDatabase):
    """Bind a live writer to one allocation for the entire turn."""

    files: WorkerFileService

    @asynccontextmanager
    async def recording(
        self, session_id: str, binding: WorkspaceBinding, attempt_id: int, *, new: bool = False,
    ) -> AsyncIterator["_HistoryWriter"]:
        """Exclude recovery until all accepted batches have finished, including on cancellation."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        with self._exclusive(session_id):
            if new:
                await settle_history(asyncio.to_thread(self._start_session, session_id))
            writer = _HistoryWriter(self, session_id, binding, attempt_id)
            try:
                yield writer
            finally:
                await settle_history(writer.close())

    async def link_batch(
        self, session_id: str, items: Sequence[HistoryItem], binding: WorkspaceBinding,
    ) -> list[tuple[HistoryItem, list[Attachment]]]:
        """Resolve live and rebuilt references with the same batch deadline and allocation."""
        async def register(source: Path | str | InlineMedia, backend: str) -> str:
            if isinstance(source, str) or backend != "codex":
                raise FileFailure("file_not_found")
            return await self.files.register_history(source, binding)

        deadline = asyncio.get_running_loop().time() + 10
        return [await link_record(session_id, item, register, deadline=deadline) for item in items]


class _HistoryWriter:
    """Serialize live batches and reject use outside the owning recording context."""

    def __init__(self, store: HistoryStore, session_id: str, binding: WorkspaceBinding, attempt_id: int):
        self._store = store
        self._session_id = session_id
        self._binding = binding
        self._attempt_id = attempt_id
        self._lock = asyncio.Lock()
        self._closed = False

    async def close(self) -> None:
        self._closed = True
        async with self._lock:
            pass

    async def append(self, items: Iterable[HistoryItem]) -> None:
        """Filter replayed events before resolving files against the original workspace."""
        async with self._lock:
            if self._closed:
                raise RuntimeError("history writer closed")
            iterator = iter(items)
            while batch := await settle_history(asyncio.to_thread(list, islice(iterator, _BATCH_ITEMS))):
                pending = await settle_history(asyncio.to_thread(self._store._pending, self._session_id, batch))
                if pending:
                    rows = await self._store.link_batch(self._session_id, pending, self._binding)
                    await settle_history(asyncio.to_thread(
                        self._store._append, self._session_id, rows,
                        flow_id=self._binding.flow_id, attempt_id=self._attempt_id,
                    ))


@dataclass(frozen=True)
class HistoryOwner:
    """Trusted allocation for a run of projected items. The last run extends to EOF."""

    binding: WorkspaceBinding
    attempt_id: int
    count: int | None = None


@dataclass(frozen=True)
class HistoryRecovery:
    """Rebuild one session from one trusted rollout, including all original assignments."""

    store: HistoryStore
    converter: "CodexHistoryConverter"

    async def recover(self, session_id: str, rollout: Path, ownership: Sequence[HistoryOwner]) -> None:
        """Replace only after the entire file converts and every supplied run is populated."""
        owners = tuple(ownership)
        if (not owners or owners[-1].count is not None
                or any(type(o.count) is not int or o.count <= 0 for o in owners[:-1])
                or any(type(o.attempt_id) is not int or o.attempt_id <= 0
                       or o.binding.flow_id != owners[0].binding.flow_id for o in owners)):
            raise ConversationFailure("history_unavailable")

        async def batches() -> AsyncIterator[RecoveryBatch]:
            # The last unbounded run forces the native reader to verify EOF.
            stream = self.converter.convert(session_id, rollout)
            for owner in owners:
                items = islice(stream, owner.count)
                consumed = 0
                while batch := await settle_history(asyncio.to_thread(list, islice(items, _BATCH_ITEMS))):
                    rows = await self.store.link_batch(session_id, batch, owner.binding)
                    yield RecoveryBatch(owner.binding.flow_id, owner.attempt_id, rows)
                    consumed += len(batch)
                if not consumed or owner.count is not None and consumed != owner.count:
                    raise ConversationFailure("history_unavailable")

        try:
            await self.store._rebuild(session_id, rollout, batches())
        except (OSError, ValueError, RecursionError, sqlite3.Error, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error
