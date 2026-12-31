"""Read verified Codex rollouts for recovery, usage and resume settings."""

from __future__ import annotations

import io
import json
import os
import re
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO

from pydantic import ValidationError

from app.contracts.conversation import (
    ConversationFailure,
    HistoryItem,
)
from app.contracts.protocol.execution import AgentUsage, TokenUsage, UsageWindow
from app.domain.models import AgentModelSettings
from app.domain.steps import StepUpdateResult, UpdateSteps
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.history_file import (
    MAX_LINE,
    MAX_PAGE,
    MAX_SCAN,
    HistoryPageBuilder,
    HistoryReaders,
    open_history_file,
    read_only_item,
)
from app.worker.agents.history_store import HistoryStore
from app.worker.history_redaction import CLIPPED_ID, redact_history_item
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.workspace.credentials import credential_values

_METADATA_ROWS = ("event_msg", "turn_context", "session_meta", "token_usage_record", "world_state")


def latest_steps(writer: HistoryStore) -> UpdateSteps | None:
    """Recover the latest confirmed replacement, including an explicit clear."""
    results: dict[str, StepUpdateResult] = {}
    with closing(writer.recent_items()) as items:
        for item in items:
            if not item.call_id:
                continue
            if (item.kind == "tool_result" and item.role == "tool" and not item.truncated
                    and '"changed"' in item.content.text):
                try:
                    results[item.call_id] = StepUpdateResult.model_validate_json(item.content.text)
                except ValidationError:
                    continue
            if item.kind != "tool_call":
                continue
            result = results.pop(item.call_id, None)
            if (result is None or item.role != "assistant" or item.truncated
                    or item.content.name != "update_steps" or not item.content.arguments):
                continue
            try:
                update = UpdateSteps.model_validate_json(item.content.arguments)
            except ValidationError:
                continue
            if update.result(changed=result.changed) == result:
                return update
    return None


def _large_record(raw: bytes) -> dict:
    """Skip private trees before allocation, including checkpoints with the discriminator last."""
    import ijson
    from ijson.backends import python as python_json

    payload_fields = {
        "type", "phase", "channel", "role", "content", "author", "recipient", "id", "call_id",
        "name", "arguments", "input", "output", "action", "status", "tools", "revised_prompt",
        "result", "latest_token_usage_record", "compaction_response_id",
    }
    fields = {1: {"type", "timestamp", "payload"}, 2: payload_fields}
    builder = ijson.ObjectBuilder()
    depth = 0
    try:
        # The native parser loses or rejects unpaired surrogates. Preserve them for the
        # same field-level masking as json.loads, while still skipping private subtrees.
        parser = python_json if re.search(rb"\\u[dD][89a-fA-F]", raw) else ijson
        events = parser.basic_parse(io.BytesIO(raw))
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
    """Read a bounded window of complete rows without moving the import position."""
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


class CodexRollouts:
    def __init__(self) -> None:
        self.root = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex"))).resolve()
        self.reads = HistoryReaders()

    @contextmanager
    def open_verified(self, path: Path, session_id: str) -> Iterator[BinaryIO]:
        with open_history_file(self.root, path) as file:
            self.read_metadata(file, session_id)
            yield file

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
                    if name.startswith("rollout-") and name.endswith(f"{session_id}.jsonl"):
                        return Path(parent) / name
        return None

    @staticmethod
    def _walk_error(error: OSError) -> None:
        raise error

    @staticmethod
    def read_metadata(file: BinaryIO, session_id: str) -> None:
        raw = file.readline(MAX_LINE + 1)
        if len(raw) > MAX_LINE or not raw.endswith(b"\n"):
            raise ConversationFailure("history_unreadable")
        match json.loads(raw):
            case {"type": "session_meta", "payload": {"id": sid}} if sid == session_id:
                return
        raise ConversationFailure("history_unreadable")

    def initial_model_settings(self, session_id: str) -> AgentModelSettings | None:
        """Read the actual first turn, including for sessions created before model pinning."""
        path = self.path(session_id)
        if path is None:
            return None
        with self.open_verified(path, session_id) as file:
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


def page_codex_history(
    query: HistoryQuery,
    rows: Generator[tuple[HistoryItem, bool]],
) -> HistoryPage:
    """Page recorded Codex history from a caller-supplied lazy row stream."""
    with closing(rows):
        if not query.attempt_id:
            return HistoryPage(session_id=query.session_id, status="not_found")
        offset, identity = query.position
        source = f"attempt:{query.attempt_id}"
        if identity is not None and identity != source:
            raise ConversationFailure("cursor_invalid")
        secrets = credential_values(os.environ)
        page = HistoryPageBuilder(query, MAX_PAGE)
        has_more = False
        try:
            for item, has_more in rows:
                had_attachments = bool(item._attachments)
                item.id = f"{query.session_id or query.attempt_id}:recorded:{offset + 1}"
                item = redact_history_item(item, secrets)
                if query.read_only:
                    item = read_only_item(item, codex=True)
                if not page.try_append(item):
                    if offset == query.position[0]:
                        raise ConversationFailure("history_limit")
                    return page.finish(offset, source, has_more=True)
                if item.truncated and had_attachments:
                    # The legacy page preview can end in the middle of a private file ID.
                    item.content.text = CLIPPED_ID.sub(lambda m: "*" * len(m.group()), item.content.text)
                offset += 1
        except (OSError, ValueError, TypeError, OverflowError) as error:
            raise ConversationFailure("history_unreadable") from error
        if not offset and identity is None:
            return HistoryPage(session_id=query.session_id, status="not_found")
        return page.finish(offset, source, has_more=has_more)


def read_usage(rollouts: CodexRollouts, session_id: str) -> AgentUsage | None:
    with rollouts.reads.reader():
        path = rollouts.path(session_id)
        if path is None:
            return None
        with rollouts.open_verified(path, session_id) as file:
            return _latest_usage(file)


def _latest_usage(file: BinaryIO) -> AgentUsage | None:
    """Read only complete rows in a bounded tail of a verified rollout."""
    end = file.seek(0, os.SEEK_END)
    file.seek(max(0, end - MAX_SCAN))
    tail = file.read(MAX_SCAN)
    # Search backwards without allocating every row. Require both newline boundaries.
    tokens = None
    windows: list[UsageWindow] = []
    stop = tail.rfind(b"\n")
    while stop > 0:
        start = tail.rfind(b"\n", 0, stop)
        if start < 0:
            break
        begin, end = start + 1, stop
        stop = start
        if end - begin > MAX_LINE or tail.find(b'"token_count"', begin, end) < 0:
            continue
        raw = tail[begin:end]
        try:
            row = json.loads(raw)
            payload = row["payload"]
            if row["type"] != "event_msg" or payload["type"] != "token_count":
                continue
        except (ValueError, KeyError, TypeError, RecursionError):
            continue
        info = payload.get("info")
        if tokens is None and isinstance(info, dict):
            try:
                tokens = TokenUsage.model_validate(info.get("total_token_usage"), extra="ignore")
            except ValidationError:
                pass
        limits = payload.get("rate_limits")
        if not windows and isinstance(limits, dict) and limits.get("limit_id") in (None, "codex"):
            for name in ("primary", "secondary"):
                try:
                    windows.append(UsageWindow.model_validate(limits.get(name), extra="ignore"))
                except ValidationError:
                    continue
        if windows and tokens:
            break
    return AgentUsage(quota_group="codex", windows=windows, tokens=tokens) if windows or tokens else None


class CodexHistory:
    """Import a verified rollout into HistoryStore without serving online queries."""

    def __init__(self, rollouts: CodexRollouts, *, secrets: tuple[str, ...] = ()) -> None:
        self.converter = CodexHistoryConverter(secrets)
        self._rollouts = rollouts

    def from_file(self, path: Path) -> Iterator[HistoryItem]:
        """Import complete events from one verified rollout, preserving byte offsets."""
        if not path.match("rollout-*.jsonl"):
            raise ConversationFailure("history_unreadable")
        session_id = path.stem[-36:]
        if ".." in path.parts or not any(path.is_relative_to(self._rollouts.root / folder)
                                         for folder in ("sessions", "archived_sessions")):
            raise ConversationFailure("history_unreadable")
        try:
            with self._rollouts.reads.reader(), self._rollouts.open_verified(path, session_id) as file:
                while raw := file.readline(MAX_SCAN + 1):
                    offset = file.tell() - len(raw)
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
