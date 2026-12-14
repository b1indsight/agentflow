"""Locate and verify Codex session files for local readers."""

import json
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

from app.contracts.conversation import ConversationFailure
from app.worker.agents.history_file import MAX_LINE


class CodexRollouts:
    def __init__(self) -> None:
        self.root = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex"))).resolve()
        self._reads = threading.BoundedSemaphore(2)

    @contextmanager
    def reader(self) -> Iterator[None]:
        # Hold the permit in the thread: cancelling to_thread cannot stop file I/O.
        if not self._reads.acquire(blocking=False):
            raise ConversationFailure("query_busy")
        try:
            yield
        finally:
            self._reads.release()

    def path(self, session_id: str) -> Path | None:
        # Prefer the active copy during archival; opening validates the candidate.
        count = 0
        for directory in (self.root / "sessions", self.root / "archived_sessions"):
            if not directory.exists():
                continue
            if directory.is_symlink():
                # followlinks=False does not protect the walk's starting directory.
                raise ConversationFailure("history_unreadable")
            for parent, dirs, names in os.walk(directory, followlinks=False, onerror=self._walk_error):
                count += len(dirs) + len(names)
                if count > 50000:
                    raise ConversationFailure("history_limit")
                for name in names:
                    if not name.startswith("rollout-") or not name.endswith(".jsonl"):
                        continue
                    if name[-42:-6] != session_id:
                        continue
                    return Path(parent) / name
        return None

    @staticmethod
    def _walk_error(error: OSError) -> None:
        raise error

    @staticmethod
    def read_metadata(file: BinaryIO, session_id: str) -> tuple[bytes, dict]:
        raw = file.readline(MAX_LINE + 1)
        if len(raw) > MAX_LINE or not raw.endswith(b"\n"):
            raise ConversationFailure("history_unreadable")
        meta = json.loads(raw)
        if not isinstance(meta, dict) or meta.get("type") != "session_meta":
            raise ConversationFailure("history_unreadable")
        payload = meta.get("payload")
        if not isinstance(payload, dict) or payload.get("id") != session_id:
            raise ConversationFailure("history_unreadable")
        return raw, payload
