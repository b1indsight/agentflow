"""Read Codex rollouts for explicit recovery and resume settings."""

from __future__ import annotations

import io
import json
import os
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO

import ijson

from app.contracts.conversation import (
    ConversationFailure,
    HistoryItem,
)
from app.domain.models import AgentModelSettings
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_file import (
    MAX_LINE,
    MAX_SCAN,
    open_history_file,
)

_METADATA_ROWS = ("event_msg", "turn_context", "session_meta", "token_usage_record", "world_state")


def _large_record(raw: bytes) -> dict:
    """Skip private trees before allocation, including checkpoints with the discriminator last."""
    payload_fields = {
        "type", "phase", "channel", "role", "content", "author", "recipient", "id", "call_id",
        "name", "arguments", "input", "output", "action", "status", "tools", "revised_prompt",
        "result", "latest_token_usage_record", "compaction_response_id",
    }
    fields = {1: {"type", "timestamp", "payload"}, 2: payload_fields}
    builder = ijson.ObjectBuilder()
    depth = 0
    try:
        events = ijson.basic_parse(io.BytesIO(raw))
        for event, value in events:
            if event == "map_key" and depth in fields and value not in fields[depth]:
                kind, _ = next(events)
                nested = int(kind in ("start_map", "start_array"))
                while nested:
                    kind, _ = next(events)
                    nested += (kind in ("start_map", "start_array")) - (kind in ("end_map", "end_array"))
                continue
            depth += (event in ("start_map", "start_array")) - (event in ("end_map", "end_array"))
            # Match json.loads for decimals without overflowing on unsigned integers.
            builder.event(event, float(value) if isinstance(value, Decimal) else value)
    except (ijson.JSONError, StopIteration, ValueError) as exc:
        row = getattr(builder, "value", None)
        checkpoint = isinstance(row, dict) and row.get("type") == "compacted"
        raise ConversationFailure("history_unreadable" if checkpoint else "history_limit") from exc
    return builder.value


def _adjacent_context_tokens(file: BinaryIO, boundary: int, *, before: bool) -> int | None:
    """Read the nearest context counter across checkpoint bookkeeping, never across another activity.

    Positional reads leave the import position unchanged.
    Discard partial edge records and omit the estimate if the bounded window is insufficient.
    """
    size = min(MAX_LINE, boundary) if before else MAX_LINE
    start = boundary - size if before else boundary
    lines = os.pread(file.fileno(), size, start).split(b"\n")[:-1]
    if before:
        if start:
            lines = lines[1:]
        lines.reverse()
    for raw in lines:
        try:
            row = json.loads(raw)
            kind = row.get("type")
            payload = row.get("payload", {})
            if kind == "event_msg" and payload.get("type") == "token_count":
                value = payload["info"]["last_token_usage"]["total_tokens"]
                return value if type(value) is int and value >= 0 else None
            if before and kind == "token_usage_record":
                continue
            if not before and (kind in ("world_state", "turn_context") or
                               (kind == "event_msg" and payload.get("type") == "thread_settings_applied")):
                continue
        except (ValueError, KeyError, AttributeError, TypeError):
            pass
        break
    return None


class CodexHistory:
    """Read only explicit session IDs under the same CODEX_HOME used by Codex exec.

    Rollout response_item records are canonical; event_msg duplicates, reasoning,
    tool catalog metadata (additional_tools), and internal compaction/configuration
    controls are deliberately excluded. Non-text blocks and unknown records map to
    explicit placeholders. Each input line is bounded to 8 MiB.
    """

    def __init__(self, rollouts: CodexRollouts, *, secrets: tuple[str, ...] = ()) -> None:
        self.converter = CodexHistoryConverter(secrets)
        self._rollouts = rollouts

    def initial_model_settings(self, session_id: str) -> AgentModelSettings | None:
        """Read the actual first turn, including for sessions created before model pinning."""
        path = self._rollouts.path(session_id)
        if path is None:
            return None
        with open_history_file(self._rollouts.root, path) as file:
            self._rollouts.read_metadata(file, session_id)
            # The first turn can follow a large tool catalog. Bound the whole prefix
            # independently of transcript length and ignore incomplete final records.
            while (remaining := MAX_SCAN - file.tell()) > 0:
                raw = file.readline(remaining)
                if not raw.endswith(b"\n"):
                    break
                if b'"turn_context"' not in raw:
                    continue
                row = json.loads(raw)
                if isinstance(row, dict) and row.get("type") == "turn_context":
                    payload = row.get("payload")
                    if isinstance(payload, dict) and payload.get("model"):
                        return AgentModelSettings(model=payload["model"], effort=payload.get("effort"))
                    break
        return None

    def from_file(self, path: Path) -> Iterator[HistoryItem]:
        """Import complete events from one verified rollout, preserving byte offsets."""
        if not path.match("rollout-*.jsonl"):
            raise ConversationFailure("history_unreadable")
        session_id = path.stem[-36:]
        if ".." in path.parts or not any(path.is_relative_to(self._rollouts.root / folder)
                                         for folder in ("sessions", "archived_sessions")):
            raise ConversationFailure("history_unreadable")
        try:
            with self._rollouts.reader(), open_history_file(self._rollouts.root, path) as file:
                self._rollouts.read_metadata(file, session_id)
                while True:
                    offset = file.tell()
                    raw = file.readline(MAX_SCAN + 1)
                    if not raw:
                        return
                    if len(raw) > MAX_SCAN:
                        raise ConversationFailure("history_limit")
                    if not raw.endswith(b"\n"):
                        raise ConversationFailure("history_unavailable")
                    row = _large_record(raw) if len(raw) > MAX_LINE else json.loads(raw)
                    if not isinstance(row, dict):
                        row = {}
                    if row.get("type") in _METADATA_ROWS:
                        continue
                    if row.get("type") == "compacted":
                        row["before"] = _adjacent_context_tokens(file, offset, before=True)
                        row["after"] = _adjacent_context_tokens(file, file.tell(), before=False)
                    yield from self.converter.convert(session_id, row, offset=offset)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            raise ConversationFailure("history_unreadable") from exc
