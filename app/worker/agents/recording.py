"""Recover attempt histories from a trusted Codex rollout."""

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from app.contracts.conversation import ConversationFailure
from app.domain.models import SessionBusy, WorkspaceBinding
from app.worker.agents.history_store import HistoryStore

if TYPE_CHECKING:
    from app.worker.agents.codex.history import CodexHistory


@dataclass(frozen=True)
class HistoryRecovery:
    """Restore one attempt from its trusted Codex rollout."""

    store: HistoryStore
    history: "CodexHistory"

    async def recover(self, path: Path, attempt: tuple[WorkspaceBinding, int]) -> None:
        """Use the same (binding, attempt_id) pair as live recording."""
        try:
            async with self.store.recording(*attempt) as writer:
                await writer._restore(path, self.history.from_file(path))
        except SessionBusy as error:
            raise ConversationFailure("query_busy") from error
        except (OSError, ValueError, RecursionError, sqlite3.Error, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error
