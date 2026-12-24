"""Project recorded history and recover complete Codex sessions."""

import asyncio
import os
import sqlite3
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

from app.contracts.conversation import (
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    Attachment,
    ConversationFailure,
    HistoryItem,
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
from app.worker.agents.history_store import BATCH_ITEMS, HistoryStore, RecoveryBatch, history_source
from app.worker.state.database import transaction
from app.worker.state.history import import_offset, settle_history
from app.worker.workspace.credentials import credential_values, redact_agent_text

if TYPE_CHECKING:
    from app.worker.agents.codex.history import CodexHistory


def recorded_page(
    store: HistoryStore, query: HistoryQuery,
) -> HistoryPage | None:
    """Read a recorded session or leave a legacy session and its offsets to the native reader."""
    after_seq, identity = query.position
    page = HistoryPageBuilder(query, MAX_PAGE)
    associations: list[list[Attachment]] = []
    handles: set[str] = set()
    secrets = credential_values(os.environ)
    with transaction(store.root) as db:
        source = history_source(db, query.session_id)
        if source is None:
            if identity and identity.startswith("recorded"):
                raise ConversationFailure("cursor_invalid")
            return None
        if identity not in (None, source):
            raise ConversationFailure("cursor_invalid")
        end = db.execute("SELECT coalesce(max(seq),0) FROM session_items WHERE session_id=?",
                         (query.session_id,)).fetchone()[0]
        if after_seq > end:
            raise ConversationFailure("cursor_invalid")
        limit = min(query.limit + 1, end - after_seq)
        rows = db.execute("SELECT seq,item,flow_id,attempt_id FROM session_items "
                          "WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?", (query.session_id, after_seq, limit))
        has_more = False
        for seq in range(after_seq + 1, after_seq + limit + 1):
            row = rows.fetchone()
            if row is None or row["seq"] != seq:
                raise ConversationFailure("history_unavailable")
            item = HistoryItem.model_validate_json(row["item"])
            refs = [Attachment(*ref) for ref in db.execute(
                "SELECT handle,name,media_type,link FROM history_attachments "
                "WHERE flow_id=? AND attempt_id=? AND seq=? ORDER BY position", (row["flow_id"], row["attempt_id"], seq),
            )]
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
                has_more = True
                break
            associations.append([replace(ref, name=redact_agent_text(ref.name, secrets)) for ref in refs])
            after_seq = seq
    result = page.finish(after_seq, source, has_more=has_more)
    result._attachments = associations
    return result


@dataclass(frozen=True)
class HistoryRecovery:
    """Rebuild one session from one trusted rollout, including all original assignments."""

    store: HistoryStore
    history: "CodexHistory"

    async def recover(
        self, session_id: str, rollout: Path, ownership: Sequence[tuple[WorkspaceBinding, int, int | None]],
    ) -> None:
        """Supply (binding, attempt_id, visible item count) per run, ending with None for EOF."""
        owners = tuple(ownership)
        if not owners or owners[-1][2] is not None:
            raise ConversationFailure("history_unavailable")
        for index, (binding, attempt_id, count) in enumerate(owners):
            if (type(attempt_id) is not int or attempt_id <= 0 or binding.flow_id != owners[0][0].flow_id
                    or (index < len(owners) - 1 and (type(count) is not int or count <= 0))):
                raise ConversationFailure("history_unavailable")

        async def batches() -> AsyncIterator[RecoveryBatch]:
            # The last unbounded run forces the native reader to verify EOF.
            stream = self.history.from_file(session_id, rollout)
            for binding, attempt_id, count in owners:
                items = islice(stream, count)
                consumed = 0
                while batch := await settle_history(asyncio.to_thread(list, islice(items, BATCH_ITEMS))):
                    yield RecoveryBatch(binding, attempt_id, batch)
                    consumed += len(batch)
                if not consumed or count is not None and consumed != count:
                    raise ConversationFailure("history_unavailable")

        try:
            await self.store._rebuild(session_id, rollout, batches())
        except (OSError, ValueError, RecursionError, sqlite3.Error, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error
