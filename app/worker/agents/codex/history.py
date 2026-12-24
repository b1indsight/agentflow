"""Read-only native Codex rollout history."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import wave
from collections.abc import Callable, Iterator
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO

import ijson

from app.contracts.conversation import (
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
    native_history_id,
)
from app.contracts.files import MAX_FILE_BASE64, MAX_FILE_BYTES, FileFailure
from app.contracts.input_images import decode_image
from app.domain.models import AgentModelSettings
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_file import (
    MASKED,
    MAX_LINE,
    MAX_LOCAL_FILES,
    MAX_PAGE,
    MAX_SCAN,
    HistoryPageBuilder,
    LiveScan,
    LocalFileItem,
    check_boundary,
    masked_message,
    open_history_file,
    redact_history_field,
    tool_summary,
    unsafe_call_id,
)
from app.worker.state.history import import_key
from app.worker.transfer import InlineMedia, save_history_file
from app.worker.workspace.credentials import credential_values, redact_agent_text

_METADATA_ROWS = ("event_msg", "turn_context", "session_meta", "token_usage_record", "world_state")
_MESSAGE_ROLES = ("user", "assistant", "system", "developer")
_IGNORED_RESPONSE_ITEMS = frozenset({
    "reasoning",
    "additional_tools",
    "compaction",
    "context_compaction",
    "compaction_trigger",
    "configuration_update",
})

_NON_TEXT_BLOCK_PLACEHOLDERS = {
    "input_image": "[image]",
    "input_audio": "[audio]",
    "encrypted_content": "[encrypted_content]",
}


_IMAGE_HEADERS = tuple(f"data:image/{kind};base64," for kind in ("png", "jpeg", "webp"))


def _image_url(block: object) -> str:
    if isinstance(block, dict) and block.get("type") == "input_image":
        url = block.get("image_url")
        if isinstance(url, str) and url.startswith(_IMAGE_HEADERS):
            return url
    return ""


def _audio_url(block: object) -> str:
    if isinstance(block, dict) and block.get("type") == "input_audio":
        url = block.get("audio_url")
        if isinstance(url, str) and url.startswith(("data:audio/wav;base64,", "data:audio/mpeg;base64,",
                                                    "data:audio/mp3;base64,")):
            return url
    return ""


def _decode_audio(url: str) -> tuple[str, bytes]:
    """Check the container before exposing an inline recording as a local file."""
    header, _, encoded = url.partition(",")
    data = base64.b64decode(encoded, validate=True)
    if len(data) > MAX_FILE_BYTES:
        raise ValueError("oversized recording")
    if header == "data:audio/wav;base64":
        if len(data) < 12 or int.from_bytes(data[4:8], "little") + 8 != len(data):
            raise ValueError("invalid WAV length")
        with wave.open(io.BytesIO(data)) as audio:
            frames = audio.getnframes()
            if not frames or len(audio.readframes(frames)) != frames * audio.getnchannels() * audio.getsampwidth():
                raise ValueError("empty or truncated WAV")
        return "wav", data

    # An ID3 tag alone does not establish that the file contains Layer III audio.
    start = 0
    if data.startswith(b"ID3"):
        if len(data) < 10 or any(byte >= 128 for byte in data[6:10]):
            raise ValueError("invalid ID3 size")
        for byte in data[6:10]:
            start = start * 128 + byte
        start += 10
    frame = data[start:start + 4]
    if (len(frame) < 4 or frame[0] != 255 or frame[1] & 0xFE not in (0xFA, 0xF2, 0xE2)
            or frame[2] >> 4 in (0, 15) or frame[2] & 12 == 12):
        raise ValueError("invalid MP3 frame")
    # Layer III uses 1152 samples per frame in MPEG-1 and 576 in MPEG-2/2.5.
    version = (frame[1] >> 3) & 3
    rates = ((0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320) if version == 3
             else (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160))
    sample_rate = (44100, 48000, 32000)[(frame[2] >> 2) & 3] // {3: 1, 2: 2, 0: 4}[version]
    length = (144000 if version == 3 else 72000) * rates[frame[2] >> 4] // sample_rate
    if start + length + ((frame[2] >> 1) & 1) > len(data):
        raise ValueError("truncated MP3 frame")
    return "mp3", data


def _media(directory: Path | None, url: str, selected: dict[str, Path | InlineMedia]) -> Path | InlineMedia | None:
    """Defer persistent media until registration. Native console queries still use their local cache."""
    if len(url) > len("data:image/jpeg;base64,") + MAX_FILE_BASE64:
        return None
    try:
        kind, data = _decode_audio(url) if url.startswith("data:audio/") else decode_image(url, max_bytes=MAX_FILE_BYTES)
        name = f"{hashlib.sha256(data).hexdigest()}.{kind}"
        if name in selected:
            return selected[name]
        if len(selected) >= MAX_LOCAL_FILES:
            return None
        if directory is None:
            selected[name] = InlineMedia(name, data)
        else:
            save_history_file(directory / name, data)
            selected[name] = directory / name
        return selected[name]
    except (FileFailure, ValueError, OSError, wave.Error, EOFError, RuntimeError):
        return None  # Preserve the media placeholder and the rest of the conversation.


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

    Positional reads leave pagination unchanged even when a page starts at the checkpoint.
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


def _call_id(payload: dict) -> str | None:
    for key in ("call_id", "id"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _tool_name(entry: object) -> str | None:
    if isinstance(entry, str) and entry:
        return entry
    if isinstance(entry, dict):
        if isinstance(entry.get("name"), str) and entry["name"]:
            return entry["name"]
        function = entry.get("function")
        if isinstance(function, dict) and isinstance(function.get("name"), str) and function["name"]:
            return function["name"]
    return None


def _block_text(block: object) -> str | None:
    if not isinstance(block, dict):
        return None
    kind = block.get("type")
    if kind in ("input_text", "output_text") and isinstance(value := block.get("text"), str):
        return value
    return _NON_TEXT_BLOCK_PLACEHOLDERS.get(kind) if isinstance(kind, str) else None


def _content_blocks(blocks: list) -> str:
    """Keep known siblings, never echo a native block's unknown type or payload."""
    return "\n".join(MASKED if (value := _block_text(block)) is None else value for block in blocks)


class CodexHistory:
    """Read only explicit session IDs under the same CODEX_HOME used by Codex exec.

    Rollout response_item records are canonical; event_msg duplicates, reasoning,
    tool catalog metadata (additional_tools), and internal compaction/configuration
    controls are deliberately excluded. Non-text blocks and unknown records map to
    explicit placeholders. Each page scans at most 8 MiB of complete lines.
    """

    def __init__(self, rollouts: CodexRollouts, *, history_files: Path | None = None,
                 secrets: tuple[str, ...] = (), recording: bool = False) -> None:
        self._recording = recording
        self._secrets = secrets
        self._rollouts = rollouts
        self.history_files = history_files.absolute() if history_files is not None else None

    def for_recording(self, secrets: tuple[str, ...]) -> CodexHistory:
        """Share the rollout reader while keeping invocation credentials local to this conversion."""
        return CodexHistory(self._rollouts, recording=True, secrets=(*self._secrets, *secrets))

    def query(self, query: HistoryQuery) -> HistoryPage:
        """Read one validated session query without blocking the event loop's caller."""
        with self._rollouts.reader():
            try:
                if query.read_only and self.history_files is not None:
                    return CodexHistory(self._rollouts, secrets=self._secrets)._read(query)
                return self._read(query)
            except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                raise ConversationFailure("history_unreadable") from exc

    def working_directory(self, session_id: str) -> Path:
        path = self._rollouts.path(session_id)
        if path is None:
            raise FileFailure("file_not_found")
        with open_history_file(self._rollouts.root, path) as file:
            _, payload = self._rollouts.read_metadata(file, session_id)
        cwd = payload.get("cwd")
        if not isinstance(cwd, str) or not Path(cwd).is_absolute():
            raise FileFailure("file_unreadable")
        return Path(cwd)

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

    def from_file(self, session_id: str, path: Path) -> Iterator[HistoryItem]:
        """Project complete records from a verified rollout without changing native query IDs."""
        query = HistoryQuery(session_id=session_id)
        if ".." in path.parts or not any(path.is_relative_to(self._rollouts.root / folder)
                                         for folder in ("sessions", "archived_sessions")):
            raise ConversationFailure("history_unreadable")
        while True:
            with self._rollouts.reader(), open_history_file(self._rollouts.root, path) as file:
                identity = self._seek_history(file, query)
                page = self._read_page(file, query, identity)
                query = HistoryQuery(session_id=session_id, cursor=page.next_cursor)
                # A live query can wait for the last newline. A replacement must reach EOF.
                if not page.has_more and query.position[0] != os.fstat(file.fileno()).st_size:
                    raise ConversationFailure("history_unavailable")
            for item in page.items:
                item.id = import_key(int(item.id.rsplit(":", 1)[-1]))
                yield item
            if not page.has_more:
                return

    def _read(self, query: HistoryQuery) -> HistoryPage:
        """Locate the source, validate its position, and read one bounded page."""
        path = self._rollouts.path(query.session_id)
        if path is None:
            if query.cursor is not None:
                raise ConversationFailure("cursor_invalid")
            return HistoryPage(session_id=query.session_id, status="not_found")
        with open_history_file(self._rollouts.root, path) as file:
            identity = self._seek_history(file, query)
            return self._read_page(file, query, identity)

    @staticmethod
    def _seek_history(file: BinaryIO, query: HistoryQuery) -> str:
        """Validate the source and cursor, seek to the first record, and return its identity."""
        offset, previous_identity = query.position
        file_stat = os.fstat(file.fileno())
        # Report a stale cursor before parsing metadata, even if the file was emptied.
        if previous_identity is not None and offset > file_stat.st_size:
            raise ConversationFailure("cursor_invalid")
        meta_line, _ = CodexRollouts.read_metadata(file, query.session_id)
        identity = f"{file_stat.st_dev}:{file_stat.st_ino}:{hashlib.sha256(meta_line).hexdigest()}"
        if previous_identity is None:
            return identity
        # Query validation cannot detect file replacement or a cursor inside a record.
        if identity != previous_identity or offset < len(meta_line):
            raise ConversationFailure("cursor_invalid")
        file.seek(offset - 1)
        check_boundary(offset, file.read(1))
        return identity

    def _read_page(self, file: BinaryIO, query: HistoryQuery, identity: str) -> HistoryPage:
        """Scan complete records, retaining the offset of any unconsumed record."""
        page = HistoryPageBuilder(query, MAX_PAGE)
        scan = LiveScan(file, MAX_SCAN)
        for raw in scan.rows(max(MAX_LINE, MAX_SCAN), limit_by_remaining=True):
            # Raw bytes bound I/O. Only the public projection below counts toward the line limit.
            row = _large_record(raw) if len(raw) > MAX_LINE else json.loads(raw)
            try:
                item = self._item(row, query.session_id, scan.offset, file)
                if item is not None:
                    content = item.content
                    if sum(len(field.encode()) for field in (content.text, content.name, content.arguments)
                           if field) > MAX_LINE:
                        raise ConversationFailure("history_limit")
                accepted = item is None or page.try_append(item)
            except (AttributeError, KeyError, RecursionError, TypeError, ValueError):
                # The JSONL boundary and JSON are valid, but this record has an unfamiliar shape.
                accepted = page.try_append(masked_message(native_history_id(query.session_id, scan.offset)))
            if not accepted:
                return page.finish(scan.offset, identity, has_more=True)
        return page.finish(scan.offset, identity, has_more=scan.has_more)

    def _media_blocks(self, blocks: list, redact: Callable[[str], str], *,
                      images: bool = True) -> tuple[str, dict[tuple[int, int], Path | InlineMedia]]:
        """Render text between attachments normally; record spans only for files we wrote."""
        parts: list[str] = []
        spans: dict[tuple[int, int], Path | InlineMedia] = {}
        selected: dict[str, Path | InlineMedia] = {}
        start = position = 0
        for i, block in enumerate(blocks):
            url = _audio_url(block) or (_image_url(block) if images else "")
            if ((self.history_files is None and not self._recording) or not url
                    or (path := _media(self.history_files, url, selected)) is None):
                continue
            if start < i:
                body = _content_blocks(blocks[start:i])
                parts.append(redact(body))
                position += len(parts[-1]) + 1
            placeholder = "[audio]" if url.startswith("data:audio/") else "[image]"
            parts.append(placeholder)
            spans[position, position + len(placeholder)] = path
            position += len(placeholder) + 1
            start = i + 1
        if start < len(blocks):
            body = _content_blocks(blocks[start:])
            parts.append(redact(body))
        return "\n".join(parts), spans

    def _timestamp(self, row: dict) -> str | None:
        value = row.get("timestamp")
        if not isinstance(value, str):
            return None
        return redact_history_field(value, (*credential_values(os.environ), *self._secrets), MAX_HISTORY_TIMESTAMP)

    def _item(self, row: dict, session_id: str, offset: int, file: BinaryIO) -> HistoryItem | None:
        if row.get("type") == "compacted":
            # Only counters are public; a checkpoint may contain the entire private context.
            payload = row.get("payload", {})
            record = payload.get("latest_token_usage_record")
            usage = record.get("usage") if isinstance(record, dict) else None
            body = "Codex 已压缩上下文。"
            before = _adjacent_context_tokens(file, offset, before=True)
            after = _adjacent_context_tokens(file, file.tell(), before=False)
            if before is not None or after is not None:
                left = f"{before:,}" if before is not None else "未知"
                right = f"{after:,}" if after is not None else "未知"
                body += f"上下文估算：{left} → {right} tokens"
                if before and after is not None and after != before:
                    direction = "减少" if after < before else "增加"
                    body += f"（{direction} {abs(after - before) / before:.1%}）"
                body += "。"
            if isinstance(usage, dict):
                counts = [f"{label} {value:,}" for key, label in (
                    ("input_tokens", "输入"), ("output_tokens", "输出"), ("total_tokens", "合计"),
                ) if type(value := usage.get(key)) is int and value >= 0]
                if counts:
                    matched = payload.get("compaction_response_id") and payload["compaction_response_id"] == record.get("response_id")
                    body += ("本次压缩调用：" if matched else "最近一次用量：") + " · ".join(counts) + " tokens。"
            return HistoryItem(id=native_history_id(session_id, offset), timestamp=self._timestamp(row), role="system",
                               kind="message", content=ConversationContent(text=body))
        if row.get("type") in _METADATA_ROWS:
            return None
        if row.get("type") != "response_item":
            return masked_message(native_history_id(session_id, offset), self._timestamp(row))
        return self.response(row, native_history_id(session_id, offset))

    def response(self, row: dict, item_id: str) -> HistoryItem | None:
        """Apply the same display and redaction rules to native and adapted response items."""
        payload = row.get("payload", {})
        kind = payload.get("type")
        if (
            kind in _IGNORED_RESPONSE_ITEMS
            or payload.get("phase") == "analysis"
            or payload.get("channel") == "analysis"
        ):
            return None
        secrets = (*credential_values(os.environ), *self._secrets)

        def text(value: str) -> str:
            if not isinstance(value, str):
                raise TypeError("non-text history field")
            # Known runtime credentials and common token forms must not leak via tool text.
            return redact_agent_text(value, secrets)

        timestamp = self._timestamp(row)
        data: dict[str, object] = {"id": item_id, "timestamp": timestamp}
        call_id = _call_id(payload)
        if unsafe_call_id(call_id, secrets):
            if kind in {"function_call_output", "custom_tool_call_output", "tool_search_output"}:
                return tool_summary(item_id, timestamp, result=True)
            if kind in {"function_call", "custom_tool_call", "local_shell_call", "web_search_call",
                        "tool_search_call", "image_generation_call"}:
                return tool_summary(item_id, timestamp, result=False)

        if kind == "contextCompaction":
            return HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                               content=ConversationContent(text="Codex 已压缩上下文。"))
        if kind in ("message", "agent_message"):
            role = payload.get("role") if kind == "message" else "assistant"
            blocks = payload.get("content")
            if (role not in _MESSAGE_ROLES or not isinstance(blocks, list)
                    or not any(_block_text(b) is not None for b in blocks)):
                return masked_message(item_id, timestamp)
            if kind == "agent_message":
                author = payload.get("author")
                recipient = payload.get("recipient")
                if isinstance(author, str) and author and isinstance(recipient, str) and recipient:
                    blocks = [{"type": "output_text", "text": f"[{author} -> {recipient}]"}, *blocks]
            # Composer references resolve to the original uploads on the controller.
            images = role == "user" and not re.search(r"^image:[a-f0-9]{64}$", _content_blocks(blocks), re.MULTILINE)
            body, files = self._media_blocks(blocks, text, images=images)
            data.update(role=role, kind="message", content=ConversationContent(text=body))
            if files:
                return LocalFileItem.model_validate({**data, "file_spans": files})
        elif kind in {"function_call", "custom_tool_call"}:
            if not isinstance(payload["name"], str) or not isinstance(payload["call_id"], str):
                raise TypeError("non-text tool metadata")
            tool_name = redact_history_field(payload["name"], secrets, MAX_HISTORY_TOOL_FIELD)
            content = ConversationContent(name=tool_name, arguments=text(
                payload["arguments"] if kind == "function_call" else payload["input"],
            ))
            data.update(role="assistant", kind="tool_call", call_id=call_id, content=content)
        elif kind in {"function_call_output", "custom_tool_call_output"}:
            output = payload["output"]
            spans: dict[tuple[int, int], Path | InlineMedia] = {}
            if isinstance(output, list):
                output, spans = self._media_blocks(output, text)
            else:
                output = text(output)
            data.update(role="tool", kind="tool_result", call_id=call_id,
                        content=ConversationContent(text=output))
            if spans:
                return LocalFileItem.model_validate({**data, "file_spans": spans})
        elif kind == "local_shell_call":
            action = payload.get("action")
            if isinstance(action, dict):
                cleaned = {
                    key: (
                        {env_key: "[REDACTED]" for env_key in value}
                        if key == "env" and isinstance(value, dict)
                        else value
                    )
                    for key, value in action.items()
                    if value is not None
                }
                raw_args = json.dumps(cleaned, ensure_ascii=False)
            elif action is None:
                raw_args = ""
            else:
                raw_args = json.dumps(action, ensure_ascii=False)
            data.update(
                role="assistant",
                kind="tool_call",
                call_id=call_id,
                content=ConversationContent(name="local_shell", arguments=text(raw_args)),
            )
        elif kind == "web_search_call":
            action = payload.get("action")
            if isinstance(action, dict):
                cleaned = {key: value for key, value in action.items() if value is not None}
                raw_args = json.dumps(cleaned, ensure_ascii=False)
            elif action is not None:
                raw_args = json.dumps(action, ensure_ascii=False)
            elif payload.get("status") is not None:
                raw_args = json.dumps({"status": payload["status"]}, ensure_ascii=False)
            else:
                raw_args = ""
            data.update(
                role="assistant",
                kind="tool_call",
                call_id=call_id,
                content=ConversationContent(name="web_search", arguments=text(raw_args)),
            )
        elif kind == "tool_search_call":
            arguments = payload.get("arguments")
            if isinstance(arguments, str):
                raw_args = arguments
            elif arguments is None:
                raw_args = ""
            else:
                raw_args = json.dumps(arguments, ensure_ascii=False)
            data.update(
                role="assistant",
                kind="tool_call",
                call_id=call_id,
                content=ConversationContent(name="tool_search", arguments=text(raw_args)),
            )
        elif kind == "tool_search_output":
            tools = payload.get("tools")
            summary: dict[str, object] = {}
            if payload.get("status") is not None:
                summary["status"] = payload["status"]
            if isinstance(tools, list):
                summary["tools"] = [
                    name if (name := _tool_name(entry)) is not None else entry
                    for entry in tools
                ]
                raw_output = json.dumps(summary, ensure_ascii=False)
            elif tools is not None:
                summary["tools"] = tools
                raw_output = json.dumps(summary, ensure_ascii=False)
            else:
                raw_output = json.dumps(summary, ensure_ascii=False) if summary else ""
            data.update(
                role="tool",
                kind="tool_result",
                call_id=call_id,
                content=ConversationContent(text=text(raw_output)),
            )
        elif kind == "image_generation_call":
            summary = {}
            if payload.get("status") is not None:
                summary["status"] = payload["status"]
            revised_prompt = payload.get("revised_prompt")
            if isinstance(revised_prompt, str) and revised_prompt:
                summary["revised_prompt"] = revised_prompt
            if payload.get("result"):
                summary["result"] = "[image]"
            raw_args = json.dumps(summary, ensure_ascii=False) if summary else "[image]"
            content = ConversationContent(name="image_generation", arguments=text(raw_args))
            data.update(role="assistant", kind="tool_call", call_id=call_id, content=content)
            result = payload.get("result")
            if self._recording and isinstance(result, str) and result:
                media = _media(None, "data:image/png;base64," + result, {})
                if media is not None:
                    content.text = "[image]"
                    return LocalFileItem.model_validate({**data, "file_spans": {(0, len(content.text)): media}})
        else:
            return masked_message(item_id, timestamp)
        return HistoryItem.model_validate(data)
