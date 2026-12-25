"""Worker-owned, append-only public Amp transcript and atomic native snapshot repair."""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import uuid
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO

import ijson
from ijson.backends import python as json_backend
from loguru import logger
from pydantic import JsonValue

from app.contracts.conversation import (
    AMP_THREAD_PATTERN,
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
)
from app.worker.agents.history_file import (
    MAX_PAGE,
    HistoryPageBuilder,
    HistoryReaders,
    check_boundary,
    fit_history_item,
    masked_message,
)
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


def align_text(known: list[tuple[str, str]], segment: list[tuple[str, HistoryItem]]) -> dict[int, str]:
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


def _items(message: dict[str, Any], session_id: str,
           secrets: tuple[str, ...] = ()) -> list[HistoryItem]:
    role = message.get("role")
    message_id = message.get("protocolMessageID")
    blocks = message.get("content")
    timestamp = message.get("createdAt") if isinstance(message.get("createdAt"), str) else None
    if not isinstance(message_id, str):
        # The transcript assigns an offset-based ID to records without a native identity.
        return [masked_message(session_id, timestamp)]
    if role not in ("user", "assistant", "system", "developer") or not isinstance(blocks, list):
        return [masked_message(f"{session_id}:{message_id}:0", timestamp)]
    # Amp delivers automated events as user messages, but they are not human input.
    meta = message.get("meta")
    automated = role == "user" and isinstance(meta, dict) and meta.get("fromAutomation") is True
    items: list[HistoryItem] = []
    secrets += credential_values(os.environ)
    for block_index, block in enumerate(blocks):
        kind = block.get("type") if isinstance(block, dict) else None
        if kind == "thinking":
            continue
        item_id = f"{session_id}:{message_id}:{block_index}"
        if kind == "text" and isinstance(block.get("text"), str):
            text = redact_agent_text(block["text"], secrets)
            items.append(HistoryItem(id=item_id, timestamp=timestamp,
                                     role="system" if automated else role, kind="message",
                                     content=ConversationContent(text=text)))
        elif (kind == "tool_use" and isinstance(block.get("name"), str)
              and isinstance(block.get("id"), str)):
            arguments = redact_amp_json(block.get("input", {}), secrets)
            items.append(HistoryItem(id=item_id, timestamp=timestamp, role="assistant", kind="tool_call",
                                     call_id=block["id"], content=ConversationContent(
                                         name=block["name"], arguments=arguments)))
        elif (kind == "tool_result" and isinstance(block.get("toolUseID"), str)
              and isinstance(block.get("run"), dict)):
            text = redact_amp_json(block["run"].get("result", {}), secrets)
            items.append(HistoryItem(id=item_id, timestamp=timestamp, role="tool", kind="tool_result",
                                     call_id=block["toolUseID"], content=ConversationContent(text=text)))
        else:
            items.append(masked_message(item_id, timestamp))
    return items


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

    @staticmethod
    def load(path: Path) -> Checkpoint:
        try:
            state = Checkpoint(**json.loads(path.with_suffix(".json").read_bytes()))
        except FileNotFoundError:
            state = Checkpoint()
        if not state.complete and path.exists():
            # A killed process may have exposed whole records beyond its last checkpoint.
            with path.open("rb") as data:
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
        if query.read_only and not self.root.exists():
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
            self.repairing.add(sid)
            prior = path.with_suffix(".json")
            stamp = prior.read_bytes() if prior.exists() else None
        try:
            with (
                tempfile.TemporaryDirectory(dir=self.root) as directory,
                tempfile.NamedTemporaryFile(dir=directory, delete=False) as candidate,
            ):
                replacement = Checkpoint(complete=True)
                ids = RecordIds(sid, state.anchors, resume=False)
                known_tools = {k for k, _ in state.anchors if k.startswith(("c-", "r-"))}
                seen_tools: set[str] = set()
                position = byte_count = 0
                segment: list[tuple[str, HistoryItem]] = []

                def save_item(key: str, item: HistoryItem, published: str | None) -> None:
                    # Without a protocol message ID the projection only has the session
                    # prefix. Allocate a public ID just as we do for live captures.
                    native = item.id if item.id != sid else None
                    ids.assign(item, key, published or (native if not state.anchors else None))
                    if protected := state.protected.get(item.id):
                        item = HistoryItem.model_validate_json(protected)
                    fit_history_item(item, MAX_PAGE - 1)  # The stored JSONL row includes a newline.
                    replacement.remember(native if native and item.call_id is None else key, item)
                    candidate.write(item.model_dump_json().encode() + b"\n")
                    if candidate.tell() > MAX_RECOVERY:
                        raise ConversationFailure("history_limit")

                def flush(boundary: str | None) -> None:
                    """Between common tool anchors, earliest and latest ordered matches must agree."""
                    nonlocal position
                    end = position
                    while end < len(state.anchors) and state.anchors[end][0] not in known_tools:
                        end += 1
                    expected = state.anchors[end][0] if end < len(state.anchors) else None
                    if boundary != expected:
                        raise ConversationFailure("history_unreadable")
                    first = align_text(state.anchors[position:end], segment)
                    for i, (key, item) in enumerate(segment):
                        save_item(key, item, first.get(i))
                    segment.clear()
                    position = end

                def message(row: dict) -> None:
                    nonlocal position, byte_count
                    for item in _items(row, sid, ()):
                        key = record_key(item)
                        byte_count += len(item.model_dump_json().encode())
                        if byte_count > MAX_RECOVERY:
                            raise ConversationFailure("history_limit")
                        if item.call_id is not None:
                            if key in seen_tools:
                                raise ConversationFailure("history_unreadable")
                            seen_tools.add(key)
                        if key in known_tools:
                            flush(key)
                            save_item(key, item, state.anchors[position][1])
                            position += 1
                        elif position == len(state.anchors):
                            save_item(key, item, None)
                        else:
                            segment.append((key, item))

                if not read_export(sid, export, message):
                    if stamp is not None or path.exists():
                        raise ConversationFailure("history_unreadable")
                    if query.cursor:
                        raise ConversationFailure("cursor_invalid")
                    return HistoryPage(session_id=sid, status="not_found")
                flush(None)
                candidate.flush()
                os.fsync(candidate.fileno())
                candidate.close()
                with self.lock:
                    if (
                        sid in self.active
                        or (prior.read_bytes() if prior.exists() else None) != stamp
                    ):
                        raise ConversationFailure("query_busy")
                    os.replace(candidate.name, path)
                    replacement.stamp(path)
                    self.save(path, replacement)
                    return self.page(query, path, replacement)
        finally:
            with self.lock:
                self.repairing.remove(sid)

    @staticmethod
    def page(query: HistoryQuery, path: Path, state: Checkpoint) -> HistoryPage:
        offset, generation = query.position
        if generation is not None and (generation != state.generation or offset > state.size):
            raise ConversationFailure("cursor_invalid")
        page = HistoryPageBuilder(query, MAX_PAGE)
        with path.open("rb") as data:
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
        self.store, self.expected, self.prompt, self.secrets = store, expected, prompt, secrets
        self.sid = ""
        self.pending = bytearray()
        self.file: BinaryIO | None = None
        self.clean = False
        self.failed = False
        self.echo = True
        self.last = ""
        self.ids: RecordIds

    def feed(self, chunk: bytes) -> None:
        if self.failed:
            return
        # Only scan new bytes; a multi-megabyte tool event may span many pipe reads.
        try:
            parts = chunk.split(b"\n")
            for part in parts[:-1]:
                self.pending.extend(part)
                if self.pending.strip():
                    self.event(json.loads(self.pending))
                self.pending.clear()
            self.pending.extend(parts[-1])
        except (
            ValueError,
            TypeError,
            AttributeError,
            KeyError,
            OSError,
            RecursionError,
            ConversationFailure,
        ):
            self.failed = True
            logger.warning("Amp history capture interrupted; native repair required")

    def event(self, event: dict) -> None:
        with self.store.lock:
            kind = event.get("type")
            if not self.sid:
                sid = event.get("session_id")
                if (
                    kind != "system"
                    or event.get("subtype") != "init"
                    or not isinstance(sid, str)
                    or not re.fullmatch(AMP_THREAD_PATTERN, sid)
                    or self.expected not in (None, sid)
                ):
                    raise ValueError("invalid capture init")
                path = self.store.path(sid)
                if sid in self.store.active:
                    raise ValueError("duplicate active thread")
                state = self.store.load(path)
                self.clean = (
                    (state.complete and state.matches(path)) if self.expected else not path.exists()
                )
                state.complete = False
                self.store.save(path, state)
                state.complete = self.clean
                fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                self.file = os.fdopen(fd, "ab", buffering=0)
                self.sid = sid
                self.store.active[sid] = state
                self.ids = RecordIds(sid, state.anchors, resume=True)
                self.write("user", [{"type": "text", "text": self.prompt}])
            elif kind in ("user", "assistant"):
                message = event.get("message")
                blocks = message.get("content") if isinstance(message, dict) else None
                if isinstance(blocks, str):
                    blocks = [{"type": "text", "text": blocks}]
                elif not isinstance(blocks, list):
                    blocks = [None]
                for block in blocks:
                    if not isinstance(block, dict):
                        self.write(kind, [block])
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
                    self.write(kind, [block])
                    if kind == "assistant" and block.get("type") == "text" and isinstance(block.get("text"), str):
                        self.last = block["text"]
            elif kind == "result" and isinstance(answer := event.get("result"), str):
                if answer != self.last:
                    self.write("assistant", [{"type": "text", "text": answer}])

    def write(self, role: str, blocks: list) -> None:
        assert self.file is not None
        state = self.store.active[self.sid]
        items = _items(
            {
                "role": role,
                "createdAt": datetime.now(UTC).isoformat(),
                "protocolMessageID": "stream",  # projection only; stream events have no native message ID
                "content": blocks,
            },
            self.sid,
            self.secrets,
        )
        for item in items:
            key = record_key(item)
            self.ids.assign(item, key)
            fit_history_item(item, MAX_PAGE - 1)
            state.remember(key, item)
            self.file.write(item.model_dump_json().encode() + b"\n")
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
