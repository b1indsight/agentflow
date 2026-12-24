"""Recover attempt histories from a trusted Codex rollout."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

from app.contracts.conversation import ConversationFailure
from app.domain.models import SessionBusy, WorkspaceBinding
from app.worker.agents.history_store import BATCH_ITEMS, HistoryStore, RecoveryBatch
from app.worker.state.history import settle_history

if TYPE_CHECKING:
    from app.worker.agents.codex.history import CodexHistory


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
            await self.store._rebuild(owners[0][0].flow_id, rollout, batches())
        except SessionBusy as error:
            raise ConversationFailure("query_busy") from error
        except (OSError, ValueError, RecursionError, sqlite3.Error, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error
