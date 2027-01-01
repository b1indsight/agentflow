"""Worker-owned, append-only public Amp transcript and atomic native snapshot repair."""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import uuid
from collections.abc import Callable, Iterable, Sequence
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, BinaryIO, Literal

import ijson
from ijson.backends import python as json_backend
from loguru import logger
from pydantic import JsonValue

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
)
from app.worker.agents.history_file import (
    MAX_PAGE,
    HistoryPageBuilder,
    HistoryReaders,
    assistant_text,
    check_boundary,
    fit_history_item,
    masked_message,
    open_history_file,
)
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.state.database import write_private_record
from app.worker.workspace.credentials import credential_values, redact_agent_text

MAX_RECOVERY = 64 * 1024 * 1024
Export = Callable[[str, Callable[[bytes], None]], bool]


def record_key(item: HistoryItem) -> str:
    """Tool identity is shared across formats; only visible text participates in text alignment."""
    if item.call_id is None:
        return f"{item.role}:{item.content.text}"
    call = item.call_id
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,38}", call):
        # Keep unusual call IDs inside the wire ID length/alphabet without truncating them.
        call = "~" + uuid.uuid5(uuid.NAMESPACE_OID, call).hex
    return ("c-" if item.kind == "tool_call" else "r-") + call


class RecordIds:
    """Allocate new IDs without renumbering text already published in this segment."""

    def __init__(self, sid: str, anchors: list[tuple[str, str]], *, resume: bool) -> None:
        self.sid = sid
        self.used = {published for _, published in anchors}
        self.anchor = "start"
        if resume:
            self.anchor = next((k for k, _ in reversed(anchors) if k.startswith(("c-", "r-"))), "start")
        self.offset = 0

    def assign(self, item: HistoryItem, key: str, published: str | None = None) -> None:
        if item.call_id is not None:
            self.anchor, self.offset = key, 0
            new = f"{self.sid}:{key}"
        else:
            while (new := f"{self.sid}:{self.anchor}/{self.offset}") in self.used:
                self.offset += 1
        if published is None and new in self.used:
            raise ConversationFailure("history_unreadable")
        item.id = published or new
        self.used.add(item.id)


@dataclass
class Checkpoint:
    generation: str = field(default_factory=lambda: uuid.uuid4().hex)
    size: int = 0
    modified: int = 0
    complete: bool = False
    unsupported: bool = False  # Older captures omitted unknown blocks. Keep their coverage status.
    # Ordered evidence of turns, independent of whether the JSONL survives.
    anchors: list[tuple[str, str]] = field(default_factory=list)
    # A later export cannot redact an expired assignment secret. Keep its public replacement.
    protected: dict[str, str] = field(default_factory=dict)

    def remember(self, key: str, item: HistoryItem) -> None:
        self.anchors.append((key, item.id))
        if item.truncated or "[REDACTED]" in item.content.text or "[REDACTED]" in (item.content.arguments or ""):
            self.protected[item.id] = item.model_dump_json()

    def matches(self, path: Path) -> bool:
        try:
            info = path.stat()
        except FileNotFoundError:
            return False
        return (info.st_size, info.st_mtime_ns) == (self.size, self.modified)

    def stamp(self, path: Path) -> None:
        info = path.stat()
        self.size, self.modified = info.st_size, info.st_mtime_ns


def align_text(
    known: Sequence[tuple[str, str]],
    segment: Sequence[tuple[str, HistoryItem, str | None]],
) -> dict[int, str]:
    """A subsequence is unique iff its leftmost and rightmost placements are identical."""
    def locate(indices: range, reverse: bool) -> dict[int, str]:
        matches = {}
        cursor = iter(indices)
        for key, published in reversed(known) if reverse else known:
            for i in cursor:
                if key in (segment[i][0], segment[i][1].id):
                    matches[i] = published
                    break
            else:
                raise ConversationFailure("history_unreadable")
        return matches

    first = locate(range(len(segment)), False)
    if first != locate(range(len(segment) - 1, -1, -1), True):
        raise ConversationFailure("history_unreadable")
    return first


def redact_amp_json(value: JsonValue, secrets: Iterable[str] = ()) -> str:
    """Redact parsed tool payloads and serialize once for public history."""
    secrets = tuple(secret for secret in secrets if secret)

    def walk(item: JsonValue) -> JsonValue:
        if isinstance(item, str):
            return redact_agent_text(item, secrets)
        if isinstance(item, list):
            return [walk(child) for child in item]
        if isinstance(item, dict):
            return {redact_agent_text(key, secrets): walk(child) for key, child in item.items()}
        return item

    return json.dumps(walk(value), separators=(",", ":"))


def _project_block(
    block: object,
    *,
    item_id: str,
    role: Literal["user", "assistant", "system", "developer"],
    timestamp: str | None,
    automated: bool,
    secrets: tuple[str, ...],
) -> HistoryItem | None:
    """Project one native or streaming content block, returning None for hidden thinking blocks."""
    kind = block.get("type") if isinstance(block, dict) else None
    if kind == "thinking":
        return None
    if kind == "text" and isinstance(block, dict) and isinstance(block.get("text"), str):
        text = block["text"]
        if role == "assistant" and not automated:
            text = assistant_text(text)
        text = redact_agent_text(text, secrets)
        return HistoryItem(
            id=item_id, timestamp=timestamp, role="system" if automated else role,
            kind="message", content=ConversationContent(text=text),
        )
    if (
        kind == "tool_use"
        and isinstance(block, dict)
        and isinstance(block.get("name"), str)
        and isinstance(block.get("id"), str)
    ):
        arguments = redact_amp_json(block.get("input", {}), secrets)
        return HistoryItem(
            id=item_id, timestamp=timestamp, role="assistant", kind="tool_call",
            call_id=block["id"], content=ConversationContent(name=block["name"], arguments=arguments),
        )
    if (
        kind == "tool_result"
        and isinstance(block, dict)
        and isinstance(block.get("toolUseID"), str)
        and isinstance(block.get("run"), dict)
    ):
        text = redact_amp_json(block["run"].get("result", {}), secrets)
        return HistoryItem(
            id=item_id, timestamp=timestamp, role="tool", kind="tool_result",
            call_id=block["toolUseID"], content=ConversationContent(text=text),
        )
    return masked_message(item_id, timestamp)


def _export_items(
    message: dict[str, Any], session_id: str, secrets: tuple[str, ...],
) -> list[tuple[HistoryItem, str | None]]:
    """Project one exported message into ``(item, native_id)`` pairs."""
    role = message.get("role")
    message_id = message.get("protocolMessageID")
    blocks = message.get("content")
    timestamp = message.get("createdAt") if isinstance(message.get("createdAt"), str) else None
    if not isinstance(message_id, str):
        # Records without a native message ID receive an offset-based ID during alignment.
        return [(masked_message(session_id, timestamp), None)]
    if role not in ("user", "assistant", "system", "developer") or not isinstance(blocks, list):
        item_id = f"{session_id}:{message_id}:0"
        return [(masked_message(item_id, timestamp), item_id)]
    # Amp delivers automated events as user messages, but they are not human input.
    meta = message.get("meta")
    automated = role == "user" and isinstance(meta, dict) and meta.get("fromAutomation") is True
    items: list[tuple[HistoryItem, str | None]] = []
    for block_index, block in enumerate(blocks):
        item_id = f"{session_id}:{message_id}:{block_index}"
        item = _project_block(
            block, item_id=item_id, role=role, timestamp=timestamp, automated=automated, secrets=secrets,
        )
        if item is not None:
            items.append((item, item_id))
    return items


def _append_record(file: IO[bytes], item: HistoryItem, state: Checkpoint, *, anchor_key: str) -> None:
    """Fit one record to the JSONL row budget, record its checkpoint anchor, and append it."""
    fit_history_item(item, MAX_PAGE - 1)  # The stored JSONL row includes a newline.
    state.remember(anchor_key, item)
    file.write(item.model_dump_json().encode() + b"\n")


class _RepairBuilder:
    """Rebuild one public Amp transcript from a streamed native export while preserving anchors."""

    def __init__(self, sid: str, state: Checkpoint, candidate: IO[bytes]) -> None:
        self.sid = sid
        self.state = state
        self.candidate = candidate
        self.replacement = Checkpoint(complete=True)
        self.ids = RecordIds(sid, state.anchors, resume=False)
        self.known_tools = {k for k, _ in state.anchors if k.startswith(("c-", "r-"))}
        self.seen_tools: set[str] = set()
        self.position = 0
        self.byte_count = 0
        self.segment: list[tuple[str, HistoryItem, str | None]] = []
        self.secrets = credential_values(os.environ)

    def _save_item(
        self, key: str, item: HistoryItem, native_id: str | None, published: str | None,
    ) -> None:
        self.ids.assign(item, key, published or (native_id if not self.state.anchors else None))
        if protected := self.state.protected.get(item.id):
            item = HistoryItem.model_validate_json(protected)
        anchor_key = native_id if native_id and item.call_id is None else key
        _append_record(self.candidate, item, self.replacement, anchor_key=anchor_key)
        if self.candidate.tell() > MAX_RECOVERY:
            raise ConversationFailure("history_limit")

    def flush(self, boundary: str | None) -> None:
        """Between common tool anchors, earliest and latest ordered matches must agree."""
        end = self.position
        while end < len(self.state.anchors) and self.state.anchors[end][0] not in self.known_tools:
            end += 1
        expected = self.state.anchors[end][0] if end < len(self.state.anchors) else None
        if boundary != expected:
            raise ConversationFailure("history_unreadable")
        first = align_text(self.state.anchors[self.position:end], self.segment)
        for i, (key, item, native_id) in enumerate(self.segment):
            self._save_item(key, item, native_id, first.get(i))
        self.segment.clear()
        self.position = end

    def consume_message(self, row: dict[str, Any]) -> None:
        for item, native_id in _export_items(row, self.sid, self.secrets):
            key = record_key(item)
            self.byte_count += len(item.model_dump_json().encode())
            if self.byte_count > MAX_RECOVERY:
                raise ConversationFailure("history_limit")
            if item.call_id is not None:
                if key in self.seen_tools:
                    raise ConversationFailure("history_unreadable")
                self.seen_tools.add(key)
            if key in self.known_tools:
                self.flush(key)
                self._save_item(key, item, native_id, self.state.anchors[self.position][1])
                self.position += 1
            elif self.position == len(self.state.anchors):
                self._save_item(key, item, native_id, None)
            else:
                self.segment.append((key, item, native_id))


class AmpHistory:
    """One store per locked worker root. Only known gaps trigger a native export."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self._reads = HistoryReaders()
        self.lock = threading.RLock()
        self.active: dict[str, Checkpoint] = {}
        self.repairing: set[str] = set()

    def path(self, session: str) -> Path:
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.root / f"{session}.jsonl"
        if self.root.is_symlink() or path.is_symlink() or path.with_suffix(".json").is_symlink():
            raise ConversationFailure("history_unreadable")
        return path

    def _read_checkpoint_bytes(self, path: Path) -> bytes | None:
        try:
            with open_history_file(self.root, path.with_suffix(".json")) as file:
                return file.read()
        except FileNotFoundError:
            return None

    def load(self, path: Path) -> Checkpoint:
        raw = self._read_checkpoint_bytes(path)
        state = Checkpoint(**json.loads(raw)) if raw is not None else Checkpoint()
        if not state.complete:
            # A killed process may have exposed whole records beyond its last checkpoint.
            with suppress(FileNotFoundError), open_history_file(self.root, path) as data:
                data.seek(state.size)
                while row := data.readline(MAX_PAGE + 1):
                    if not row.endswith(b"\n"):
                        break
                    try:
                        item = HistoryItem.model_validate_json(row)
                    except ValueError:
                        break
                    state.remember(record_key(item), item)
                state.size = data.tell()
        return state

    @staticmethod
    def save(path: Path, state: Checkpoint) -> None:
        write_private_record(path.with_suffix(".json"), json.dumps(asdict(state)))

    def capture(self, session_id: str | None, prompt: str, secrets: tuple[str, ...]) -> Capture:
        return Capture(self, session_id, prompt, secrets)

    def query(self, query: HistoryQuery, export: Export) -> HistoryPage:
        with self._reads.reader():
            try:
                return self._page_or_repair(query, export)
            except ConversationFailure:
                raise
            except (OSError, ValueError, TypeError, KeyError, RecursionError) as exc:
                raise ConversationFailure("history_unreadable") from exc

    def _page_or_repair(self, query: HistoryQuery, export: Export) -> HistoryPage:
        sid = query.session_id
        if not sid or (query.read_only and not self.root.exists()):
            return HistoryPage(session_id=sid, status="not_found")
        path = self.path(sid)
        with self.lock:
            state = self.active.get(sid) or self.load(path)
            if sid in self.active and not state.complete:
                raise ConversationFailure("query_busy")
            if sid in self.active or (state.complete and state.matches(path)):
                return self.page(query, path, state)
            if query.read_only:
                return HistoryPage(session_id=sid, status="not_found")
            if sid in self.repairing:
                raise ConversationFailure("query_busy")
            stamp = self._read_checkpoint_bytes(path)
            self.repairing.add(sid)
        try:
            with (
                tempfile.TemporaryDirectory(dir=self.root) as directory,
                tempfile.NamedTemporaryFile(dir=directory, delete=False) as candidate,
            ):
                builder = _RepairBuilder(sid, state, candidate)
                if not read_export(sid, export, builder.consume_message):
                    if stamp is not None or path.exists():
                        raise ConversationFailure("history_unreadable")
                    if query.cursor:
                        raise ConversationFailure("cursor_invalid")
                    return HistoryPage(session_id=sid, status="not_found")
                builder.flush(None)
                candidate.flush()
                os.fsync(candidate.fileno())
                candidate.close()
                with self.lock:
                    if sid in self.active or self._read_checkpoint_bytes(path) != stamp:
                        raise ConversationFailure("query_busy")
                    os.replace(candidate.name, path)
                    builder.replacement.stamp(path)
                    self.save(path, builder.replacement)
                    return self.page(query, path, builder.replacement)
        finally:
            with self.lock:
                self.repairing.remove(sid)

    def page(self, query: HistoryQuery, path: Path, state: Checkpoint) -> HistoryPage:
        offset, generation = query.position
        if generation is not None and (generation != state.generation or offset > state.size):
            raise ConversationFailure("cursor_invalid")
        page = HistoryPageBuilder(query, MAX_PAGE)
        with open_history_file(self.root, path) as data:
            if offset:
                data.seek(offset - 1)
                check_boundary(offset, data.read(1))
            while offset < state.size and not page.at_limit:
                row = data.readline(MAX_PAGE + 1)
                if not row.endswith(b"\n") or len(row) > MAX_PAGE:
                    raise ConversationFailure("history_unreadable")
                if not page.try_append(row):
                    break
                offset += len(row)
        result = page.finish(offset, state.generation, has_more=offset < state.size)
        if state.unsupported:
            result.status = "unsupported"
        return result


def read_export(session: str, export: Export, message: Callable[[dict], None]) -> bool:
    """Parse one native message at a time. Raw export bytes never touch disk."""
    events = ijson.sendable_list()
    # The C backend silently rewrites escaped unpaired surrogates in tool arguments.
    parser = json_backend.parse_coro(events, use_float=True)
    found_id = found_messages = False
    builder = None

    def consume(chunk: bytes) -> None:
        nonlocal found_id, found_messages, builder
        parser.send(chunk)
        for prefix, kind, value in events:
            if prefix == "id":
                if found_id or kind != "string" or value != session:
                    raise ValueError("invalid export session")
                found_id = True
            elif prefix == "messages" and kind == "start_array":
                if found_messages:
                    raise ValueError("duplicate export messages")
                found_messages = True
            elif prefix == "messages.item" and kind == "start_map":
                builder = ijson.ObjectBuilder()
            elif prefix == "messages.item" and kind not in ("end_map", "map_key", "end_array"):
                message({})  # A non-object member has no public fields or native ID.
            if builder is not None:
                builder.event(kind, value)
                if prefix == "messages.item" and kind == "end_map":
                    message(builder.value)
                    builder = None
        events.clear()

    try:
        if not export(session, consume):
            return False
        parser.close()
        if not (found_id and found_messages):
            raise ValueError("incomplete export")
        return True
    except ijson.JSONError:
        raise ConversationFailure("history_unreadable") from None
    finally:
        with suppress(ijson.JSONError):
            parser.close()


class Capture:
    """Append complete public events while a coding process owns its thread."""

    def __init__(
        self, store: AmpHistory, expected: str | None, prompt: str, secrets: tuple[str, ...]
    ):
        self.store = store
        self.resumed = expected is not None
        self.prompt = prompt
        self.secrets = (*secrets, *credential_values(os.environ))
        self.sid = ""
        self.file: BinaryIO | None = None
        self.clean = False
        self.failed = False
        self.echo = True
        self.last = ""
        self.ids: RecordIds

    def fail(self) -> None:
        if not self.failed:
            self.failed = True
            logger.warning("Amp history capture interrupted; native repair required")

    def event(self, event: dict[str, Any]) -> None:
        """Consume one pre-validated stream event, isolating capture errors from execution."""
        if self.failed:
            return
        try:
            self._consume(event)
        except (
            ValueError,
            TypeError,
            AttributeError,
            KeyError,
            OSError,
            RecursionError,
            ConversationFailure,
        ):
            self.fail()

    def _consume(self, event: dict[str, Any]) -> None:
        with self.store.lock:
            kind = event.get("type")
            if not self.sid:
                sid = event.get("session_id")
                if not isinstance(sid, str):
                    raise ValueError("invalid capture init")
                path = self.store.path(sid)
                if sid in self.store.active:
                    raise ValueError("duplicate active thread")
                state = self.store.load(path)
                self.clean = (
                    (state.complete and state.matches(path)) if self.resumed else not path.exists()
                )
                state.complete = False
                self.store.save(path, state)
                state.complete = self.clean
                fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                self.file = os.fdopen(fd, "ab", buffering=0)
                self.sid = sid
                self.store.active[sid] = state
                self.ids = RecordIds(sid, state.anchors, resume=True)
                self._write("user", {"type": "text", "text": self.prompt})
            elif kind in ("user", "assistant"):
                message = event.get("message")
                blocks = message.get("content") if isinstance(message, dict) else None
                if isinstance(blocks, str):
                    blocks = [{"type": "text", "text": blocks}]
                elif not isinstance(blocks, list):
                    blocks = [None]
                for block in blocks:
                    if not isinstance(block, dict):
                        self._write(kind, block)
                        continue
                    if (
                        kind == "user"
                        and self.echo
                        and block.get("type") == "text"
                        and block.get("text") == self.prompt
                    ):
                        self.echo = False
                        continue
                    self.echo = False
                    if block.get("type") == "tool_result":
                        content = block.get("content")
                        # The CLI serializes native run.result as JSON inside the stream block.
                        if isinstance(content, str):
                            with suppress(ValueError):
                                content = json.loads(content)
                        block = {
                            "type": "tool_result",
                            "toolUseID": block.get("tool_use_id"),
                            "run": {"result": content},
                        }
                    self._write(kind, block)
                    if kind == "assistant" and block.get("type") == "text" and isinstance(block.get("text"), str):
                        self.last = block["text"]
            elif kind == "result" and isinstance(answer := event.get("result"), str):
                if answer != self.last:
                    self._write("assistant", {"type": "text", "text": answer})

    def _write(self, role: Literal["user", "assistant"], block: object) -> None:
        assert self.file is not None
        state = self.store.active[self.sid]
        item = _project_block(
            block, item_id=self.sid, role=role, timestamp=datetime.now(UTC).isoformat(),
            automated=False, secrets=self.secrets,
        )
        if item is None:
            return
        key = record_key(item)
        self.ids.assign(item, key)
        _append_record(self.file, item, state, anchor_key=key)
        state.size = self.file.tell()

    def close(self, success: bool) -> None:
        with self.store.lock:
            if self.file is not None:
                self.file.close()
                path = self.store.path(self.sid)
                state = self.store.active.pop(self.sid)
                try:
                    state.stamp(path)
                    state.complete = self.clean and success and not self.failed
                    self.store.save(path, state)
                except OSError:
                    # The begin checkpoint is still dirty; don't turn an otherwise valid job into a failure.
                    logger.warning("Amp history checkpoint unavailable; native repair required")
