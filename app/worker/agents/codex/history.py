"""Read-only native Codex rollout history."""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
from collections.abc import Callable
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import BinaryIO

import ijson

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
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
    LocalFileItem,
    fit_history_item,
    masked_message,
    open_history_file,
)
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


def _large_record(raw: bytes) -> dict:
    """Project checkpoints and images, masking unfamiliar rows within the scan budget."""
    try:
        return _project_large_record(raw, checkpoint=True)
    except ConversationFailure as exc:
        if exc.code != "history_limit":
            raise
    row = _project_large_record(raw, checkpoint=False)
    payload = row.get("payload", {})
    kind = payload.get("type")
    if row["type"] == "event_msg" and kind == "user_message":
        # Only response_item is displayed. The event contains another copy of the same images.
        images = payload.get("images", [])
        if isinstance(images, list) and len(raw) - sum(map(len, images)) <= MAX_LINE:
            return {"type": "event_msg"}
    elif row["type"] == "response_item":
        if (kind in _IGNORED_RESPONSE_ITEMS or payload.get("phase") == "analysis"
                or payload.get("channel") == "analysis"):
            return row
        if kind == "agent_message" or (kind == "message" and payload.get("role") in _MESSAGE_ROLES):
            blocks = payload.get("content")
        elif kind in ("function_call_output", "custom_tool_call_output"):
            blocks = payload.get("output")
        elif kind in ("function_call", "custom_tool_call", "local_shell_call", "web_search_call",
                      "tool_search_call", "tool_search_output", "image_generation_call"):
            raise ConversationFailure("history_limit")
        else:
            # Never expose partial fields of an unprojectable oversized record.
            return {"type": "masked", "timestamp": row.get("timestamp")}
        if isinstance(blocks, list):
            if len(raw) - sum(len(_image_url(b)) for b in blocks) <= MAX_LINE:
                return row
            if any(_block_text(b) is None for b in blocks):
                return {"type": "masked", "timestamp": row.get("timestamp")}
    elif row["type"] not in _METADATA_ROWS:
        return {"type": "masked", "timestamp": row.get("timestamp")}
    raise ConversationFailure("history_limit")


def _save_image(directory: Path, url: str, selected: set[Path]) -> Path | None:
    """Publish complete files once: repeated and concurrent reads must preserve the registered inode."""
    if len(url) > len("data:image/jpeg;base64,") + MAX_FILE_BASE64:
        return None
    try:
        kind, data = decode_image(url)
        if len(data) > MAX_FILE_BYTES:
            return None
        path = directory / (hashlib.sha256(data).hexdigest() + f".{kind}")
        if path in selected:
            return path
        if len(selected) >= MAX_LOCAL_FILES:
            return None
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if directory.is_symlink() or path.is_symlink():
            return None
        if not path.exists():
            with NamedTemporaryFile(dir=directory) as tmp:
                tmp.write(data)
                tmp.flush()
                try:
                    os.link(tmp.name, path)
                except FileExistsError:
                    pass  # Another reader published the same bytes first.
        return path if path.is_file() else None
    except (ValueError, OSError):
        return None  # Preserve the image placeholder and the rest of the conversation.


def _project_large_record(raw: bytes, *, checkpoint: bool) -> dict:
    """Project only display fields from an oversized row, regardless of key order."""
    payload_fields: dict = {
        "compaction_response_id": None, "latest_token_usage_record": {
            "response_id": None, "usage": {"input_tokens": None, "output_tokens": None, "total_tokens": None},
        },
    } if checkpoint else dict.fromkeys((
        "type", "role", "phase", "channel", "id", "call_id", "output", "content", "images",
    ))
    fields = {"type": None, "timestamp": None, "payload": payload_fields}
    block_fields = dict.fromkeys(("type", "text", "image_url"))
    stream = io.BytesIO(raw)
    chunk = 64 * 1024
    events = ijson.basic_parse(stream, buf_size=chunk)
    row: dict = {}

    def skip(kind: str) -> None:
        depth = int(kind in ("start_map", "start_array"))
        while depth:
            token, _ = next(events)
            depth += (token in ("start_map", "start_array")) - (token in ("end_map", "end_array"))

    def read_blocks(key: str) -> list:
        blocks: list = []
        image_chars = 0
        for kind, value in events:
            if kind == "end_array":
                break
            if key == "images":
                if kind == "string" and value.startswith(_IMAGE_HEADERS):
                    image_chars += len(value)
                    blocks.append(value)
                else:
                    skip(kind)
            elif kind == "start_map":
                block: dict = {}
                read_fields(block_fields, block)
                image_chars += len(_image_url(block))
                blocks.append(block)
            else:
                skip(kind)
                blocks.append(None)
            # The parser may have read ahead one chunk. Stop collecting dictionaries
            # at the ordinary limit, but finish validating the row and its discriminator.
            if stream.tell() - chunk - image_chars > MAX_LINE:
                skip("start_array")
                break
        return blocks

    def read_fields(allowed: dict, result: dict) -> None:
        for event, key in events:
            if event == "end_map":
                return
            kind, value = next(events)
            if result is row and key == "type" and (kind != "string" or (checkpoint and value != "compacted")):
                raise ConversationFailure("history_limit")
            if key in allowed:
                if allowed is payload_fields and key in ("output", "content", "images") and kind == "start_array":
                    result[key] = read_blocks(key)
                    continue
                if kind == "start_map" and isinstance(allowed[key], dict):
                    child: dict = {}
                    result[key] = child
                    read_fields(allowed[key], child)
                    continue
                if allowed[key] is None and kind in ("string", "number"):
                    result[key] = value
            skip(kind)

    try:
        if next(events)[0] != "start_map":
            raise ConversationFailure("history_limit")
        read_fields(fields, row)
        if next(events, None) is not None:
            raise ValueError("trailing checkpoint data")
    except (ijson.JSONError, StopIteration, ValueError):
        raise ConversationFailure("history_unreadable" if row.get("type") == "compacted" else "history_limit") from None
    if "type" not in row or (checkpoint and row["type"] != "compacted"):
        raise ConversationFailure("history_limit")
    return row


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

    def __init__(self, rollouts: CodexRollouts, *, history_files: Path | None = None) -> None:
        self._rollouts = rollouts
        self.history_files = history_files.absolute() if history_files is not None else None

    def query(self, query: HistoryQuery) -> HistoryPage:
        """Read one validated session query without blocking the event loop's caller."""
        with self._rollouts.reader():
            try:
                if query.read_only and self.history_files is not None:
                    return CodexHistory(self._rollouts)._read(query)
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
        if file.read(1) != b"\n":
            raise ConversationFailure("cursor_invalid")
        return identity

    def _read_page(self, file: BinaryIO, query: HistoryQuery, identity: str) -> HistoryPage:
        """Scan complete records, retaining the offset of any unconsumed record."""
        page = HistoryPage(session_id=query.session_id)
        offset = file.tell()
        scanned = size = 0
        while True:
            budget = max(MAX_LINE, MAX_SCAN - scanned)
            raw = file.readline(budget + 1)
            if len(raw) > budget:
                if scanned:
                    page.has_more = True
                    break
                raise ConversationFailure("history_limit")
            if not raw.endswith(b"\n"):
                # Leave a partially written final record for the next poll.
                break
            row = _large_record(raw) if len(raw) > MAX_LINE else json.loads(raw)
            scanned += len(raw)
            try:
                item = self._item(row, query.session_id, offset, file)
                if item is not None:
                    item_size = fit_history_item(item)
            except (AttributeError, KeyError, TypeError, ValueError):
                # The JSONL boundary and JSON are valid, but this record has an unfamiliar shape.
                item = masked_message(f"{query.session_id}:{offset}")
                item_size = fit_history_item(item)
            if item is not None:
                if len(page.items) >= query.limit or size + item_size > MAX_PAGE:
                    # Keep offset before this record: it belongs to the next page.
                    page.has_more = True
                    break
                page.items.append(item)
                size += item_size
            offset = file.tell()
            if scanned >= MAX_SCAN:
                page.has_more = self._has_complete_line(file)
                break
        page.next_cursor = query.cursor_at(offset, identity)
        return page

    @staticmethod
    def _has_complete_line(file: BinaryIO) -> bool:
        limit = max(MAX_LINE, MAX_SCAN)
        preview = file.readline(limit + 1)
        return len(preview) > limit or preview.endswith(b"\n")

    def _image_blocks(self, blocks: list, redact: Callable[[str], str]) -> tuple[str, dict[tuple[int, int], Path]]:
        """Render text between screenshots normally; record spans only for files we wrote."""
        parts: list[str] = []
        spans: dict[tuple[int, int], Path] = {}
        selected: set[Path] = set()
        start = position = 0
        for i, block in enumerate(blocks):
            if (self.history_files is None or not (url := _image_url(block))
                    or (path := _save_image(self.history_files, url, selected)) is None):
                continue
            selected.add(path)
            if start < i:
                body = _content_blocks(blocks[start:i])
                parts.append(redact(body))
                position += len(parts[-1]) + 1
            placeholder = "[image]"
            parts.append(placeholder)
            spans[position, position + len(placeholder)] = path
            position += len(placeholder) + 1
            start = i + 1
        if start < len(blocks):
            body = _content_blocks(blocks[start:])
            parts.append(redact(body))
        return "\n".join(parts), spans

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
            return HistoryItem(id=f"{session_id}:{offset}", timestamp=row.get("timestamp"), role="system",
                               kind="message", content=ConversationContent(text=body))
        if row.get("type") in _METADATA_ROWS:
            return None
        if row.get("type") != "response_item":
            return masked_message(f"{session_id}:{offset}", row.get("timestamp"))
        payload = row.get("payload", {})
        kind = payload.get("type")
        if (
            kind in _IGNORED_RESPONSE_ITEMS
            or payload.get("phase") == "analysis"
            or payload.get("channel") == "analysis"
        ):
            return None
        item_id = f"{session_id}:{offset}"
        data = {"id": item_id, "timestamp": row.get("timestamp")}

        def text(value: str) -> str:
            if not isinstance(value, str):
                raise TypeError("non-text history field")
            # Known runtime credentials and common token forms must not leak via tool text.
            return redact_agent_text(value, credential_values(os.environ))

        if kind == "message":
            # Codex records generated AGENTS.md context as user-role messages too.
            # Preserve the rollout role without inferring who authored the content.
            role = payload.get("role")
            if role not in _MESSAGE_ROLES:
                return masked_message(item_id, row.get("timestamp"))
            blocks = payload.get("content")
            if not isinstance(blocks, list) or not any(_block_text(b) is not None for b in blocks):
                return masked_message(item_id, row.get("timestamp"))
            body = _content_blocks(blocks)
            # Composer references resolve to the original uploads on the controller.
            # Native messages without them can still use the Worker's file channel.
            if (role == "user" and any(_image_url(b) for b in blocks)
                    and not re.search(r"^image:[a-f0-9]{64}$", body, re.MULTILINE)):
                body, files = self._image_blocks(blocks, text)
                if files:
                    data.update(role=role, kind="message", content=ConversationContent(text=body))
                    return LocalFileItem.model_validate({**data, "file_spans": files})
            else:
                body = text(body)
            data.update(role=role, kind="message", content=ConversationContent(text=body))
        elif kind == "agent_message":
            blocks = payload.get("content")
            if not isinstance(blocks, list) or not any(_block_text(b) is not None for b in blocks):
                return masked_message(item_id, row.get("timestamp"))
            body = _content_blocks(blocks)
            author = payload.get("author")
            recipient = payload.get("recipient")
            if isinstance(author, str) and author and isinstance(recipient, str) and recipient:
                header = f"[{author} -> {recipient}]"
                body = f"{header}\n{body}" if body else header
            data.update(role="assistant", kind="message", content=ConversationContent(text=text(body)))
        elif kind in {"function_call", "custom_tool_call"}:
            content = ConversationContent(name=payload["name"], arguments=text(
                payload["arguments"] if kind == "function_call" else payload["input"],
            ))
            data.update(role="assistant", kind="tool_call", call_id=payload["call_id"], content=content)
        elif kind in {"function_call_output", "custom_tool_call_output"}:
            output = payload["output"]
            spans: dict[tuple[int, int], Path] = {}
            if isinstance(output, list):
                output, spans = self._image_blocks(output, text)
            else:
                output = text(output)
            data.update(role="tool", kind="tool_result", call_id=_call_id(payload),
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
                call_id=_call_id(payload),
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
                call_id=_call_id(payload),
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
                call_id=_call_id(payload),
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
                call_id=_call_id(payload),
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
            data.update(
                role="assistant",
                kind="tool_call",
                call_id=_call_id(payload),
                content=ConversationContent(name="image_generation", arguments=text(raw_args)),
            )
        else:
            return masked_message(item_id, row.get("timestamp"))
        return HistoryItem.model_validate(data)
