"""Project recorded history and recover complete Codex sessions."""

import asyncio
import os
import sqlite3
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field

from app.contracts.conversation import (
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    ConversationFailure,
    HistoryPage,
    HistoryQuery,
    native_history_id,
    recorded_history_id,
)
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_file import (
    MAX_LOCAL_FILES,
    MAX_PAGE,
    HistoryPageBuilder,
    redact_history_field,
    tool_summary,
    unsafe_call_id,
)
from app.worker.agents.history_store import BATCH_ITEMS, HistoryStore, RecoveryBatch
from app.worker.state.history import Attachment, import_offset, settle_history
from app.worker.workspace.credentials import credential_values, redact_agent_text

if TYPE_CHECKING:
    from app.worker.agents.codex.converter import CodexHistoryConverter


class RecordedHistoryPage(HistoryPage):
    """Worker-only publication metadata, excluded from the wire response."""

    attachments: list[list[Attachment]] = Field(exclude=True, repr=False)


def recorded_page(
    store: HistoryStore, query: HistoryQuery,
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
                while batch := await settle_history(asyncio.to_thread(list, islice(items, BATCH_ITEMS))):
                    rows = await self.store.link_batch(session_id, batch, owner.binding)
                    yield RecoveryBatch(owner.binding.flow_id, owner.attempt_id, rows)
                    consumed += len(batch)
                if not consumed or owner.count is not None and consumed != owner.count:
                    raise ConversationFailure("history_unavailable")

        try:
            await self.store._rebuild(session_id, rollout, batches())
        except (OSError, ValueError, RecursionError, sqlite3.Error, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error
