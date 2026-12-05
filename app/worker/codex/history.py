"""Read-only native Codex rollout history."""

from __future__ import annotations

import hashlib
import io
import json
import os
import threading
from pathlib import Path
from typing import BinaryIO, Literal

import ijson
from pydantic import BaseModel, ConfigDict, Field

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
    SessionId,
)
from app.contracts.files import MAX_FILE_BASE64, MAX_FILE_BYTES, FileFailure
from app.contracts.input_images import decode_image
from app.domain.models import AgentModelSettings
from app.worker.execution.credentials import credential_values, redact_agent_text
from app.worker.execution.history_file import (
    MAX_LINE,
    MAX_PAGE,
    MAX_SCAN,
    fit_history_item,
    open_history_file,
)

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
_TOOL_RESULTS = frozenset({"function_call_output", "custom_tool_call_output"})
_MAX_VIEW_IMAGES = 16


class CodexHistoryImage(BaseModel):
    """A worker-private file identity for one raster block and its original digest."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    kind: Literal["codex_history_image"] = "codex_history_image"
    session_id: SessionId
    offset: int = Field(ge=0)
    block: int = Field(ge=0)
    name: str
    digest: str


class ViewImageResult(HistoryItem):
    """Internal references are available to file registration, never to the history wire."""

    images: tuple[CodexHistoryImage, ...] = Field(exclude=True)


def _image_url(block: object) -> str | None:
    if isinstance(block, dict) and block.get("type") == "input_image":
        url = block.get("image_url")
        if isinstance(url, str) and url.startswith("data:image/"):
            return url
    return None


def _decode_view_image(url: str) -> tuple[str, bytes]:
    if len(url.partition(",")[2]) > MAX_FILE_BASE64:
        raise ValueError("image exceeds file limit")
    kind, data = decode_image(url)
    if len(data) > MAX_FILE_BYTES:
        raise ValueError("image exceeds file limit")
    return kind, data


def _large_checkpoint(raw: bytes) -> dict:
    """Project only display fields from an oversized row, regardless of key order."""
    fields = {"type": None, "timestamp": None, "payload": {
        "compaction_response_id": None, "latest_token_usage_record": {
            "response_id": None, "usage": {"input_tokens": None, "output_tokens": None, "total_tokens": None},
        },
    }}
    events = ijson.basic_parse(io.BytesIO(raw))
    row: dict = {}

    def read_fields(allowed: dict, result: dict) -> None:
        for event, key in events:
            if event == "end_map":
                return
            kind, value = next(events)
            if result is row and key == "type" and (kind != "string" or value != "compacted"):
                raise ConversationFailure("history_limit")
            if key in allowed:
                if kind == "start_map" and isinstance(allowed[key], dict):
                    child: dict = {}
                    result[key] = child
                    read_fields(allowed[key], child)
                    continue
                if allowed[key] is None and kind in ("string", "number"):
                    result[key] = value
            if kind in ("start_map", "start_array"):
                # Consume private subtrees as events, without constructing their arrays or objects.
                depth = 1
                while depth:
                    token, _ = next(events)
                    depth += (token in ("start_map", "start_array")) - (token in ("end_map", "end_array"))

    try:
        if next(events)[0] != "start_map":
            raise ConversationFailure("history_limit")
        read_fields(fields, row)
        if next(events, None) is not None:
            raise ValueError("trailing checkpoint data")
    except (ijson.JSONError, StopIteration, ValueError):
        raise ConversationFailure("history_unreadable" if row.get("type") == "compacted" else "history_limit") from None
    if row.get("type") != "compacted":
        raise ConversationFailure("history_limit")
    return row


def _large_record(raw: bytes) -> dict:
    try:
        return _large_checkpoint(raw)
    except ConversationFailure as error:
        if (error.code != "history_limit" or b'"input_image"' not in raw
                or not any(f'"{tool}"'.encode() in raw for tool in _TOOL_RESULTS)):
            raise
        # Checkpoints never materialize private history. Only a bounded tool result with
        # structured raster blocks may take the other path above the ordinary row limit.
        row = json.loads(raw)
        payload = row.get("payload", {}) if isinstance(row, dict) else {}
        if (isinstance(payload, dict) and row.get("type") == "response_item"
                and payload.get("type") in _TOOL_RESULTS
                and isinstance(output := payload.get("output"), list)
                and any(_image_url(block) for block in output)):
            return row
        raise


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


def _content_blocks(blocks: list) -> tuple[str, bool]:
    parts: list[str] = []
    unsupported = False
    for block in blocks:
        if not isinstance(block, dict):
            parts.append("[unsupported]")
            unsupported = True
            continue
        block_type = block.get("type")
        if block_type in {"input_text", "output_text"}:
            value = block["text"]
            if not isinstance(value, str):
                raise TypeError("non-text history field")
            parts.append(value)
        elif isinstance(block_type, str) and block_type in _NON_TEXT_BLOCK_PLACEHOLDERS:
            parts.append(_NON_TEXT_BLOCK_PLACEHOLDERS[block_type])
        else:
            label = block_type if isinstance(block_type, str) and block_type else None
            parts.append(f"[unsupported: {label}]" if label else "[unsupported]")
            unsupported = True
    return "\n".join(parts), unsupported


class CodexHistory:
    """Read only explicit session IDs under the same CODEX_HOME used by Codex exec.

    Rollout response_item records are canonical; event_msg duplicates, reasoning,
    tool catalog metadata (additional_tools), and internal compaction/configuration
    controls are deliberately excluded. Non-text blocks and unknown records map to
    explicit placeholders. Each page scans at most 8 MiB of complete lines.
    """

    def __init__(self, root: Path | None = None) -> None:
        self.root = (root or Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex")))).resolve()
        self._reads = threading.BoundedSemaphore(2)

    def query(self, query: HistoryQuery) -> HistoryPage:
        """Read one validated session query without blocking the event loop's caller."""
        # Hold the permit in the thread: cancelling to_thread cannot stop file I/O.
        if not self._reads.acquire(blocking=False):
            raise ConversationFailure("query_busy")
        try:
            return self._read(query)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            raise ConversationFailure("history_unreadable") from exc
        finally:
            self._reads.release()

    def _path(self, session_id: str) -> Path | None:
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

    def working_directory(self, session_id: str) -> Path:
        path = self._path(session_id)
        if path is None:
            raise FileFailure("file_not_found")
        with open_history_file(self.root, path) as file:
            _, payload = self._read_metadata(file, session_id)
        cwd = payload.get("cwd")
        if not isinstance(cwd, str) or not Path(cwd).is_absolute():
            raise FileFailure("file_unreadable")
        return Path(cwd)

    def read_image(self, image: CodexHistoryImage) -> bytes:
        """Serve registered original bytes on demand, even if the workspace file changed."""
        try:
            path = self._path(image.session_id)
            if path is None:
                raise FileFailure("file_not_found")
            with open_history_file(self.root, path) as file:
                self._read_metadata(file, image.session_id)
                if image.offset < file.tell():
                    raise FileFailure("file_changed")
                file.seek(image.offset - 1)
                if file.read(1) != b"\n":
                    raise FileFailure("file_changed")
                raw = file.readline(MAX_SCAN + 1)
            if len(raw) > MAX_SCAN or not raw.endswith(b"\n"):
                raise FileFailure("file_changed")
            row = json.loads(raw)
            payload = row["payload"]
            if row["type"] != "response_item" or payload["type"] not in _TOOL_RESULTS:
                raise FileFailure("file_changed")
            url = _image_url(payload["output"][image.block])
            if url is None:
                raise FileFailure("file_changed")
            _, data = _decode_view_image(url)
        except FileNotFoundError:
            raise FileFailure("file_not_found") from None
        except (ConversationFailure, OSError, ValueError, TypeError, IndexError, KeyError):
            raise FileFailure("file_unreadable") from None
        if hashlib.sha256(data).hexdigest() != image.digest:
            raise FileFailure("file_changed")
        return data

    def initial_model_settings(self, session_id: str) -> AgentModelSettings | None:
        """Read the actual first turn, including for sessions created before model pinning."""
        path = self._path(session_id)
        if path is None:
            return None
        with open_history_file(self.root, path) as file:
            self._read_metadata(file, session_id)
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

    @staticmethod
    def _read_metadata(file: BinaryIO, session_id: str) -> tuple[bytes, dict]:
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

    def _read(self, query: HistoryQuery) -> HistoryPage:
        """Locate the source, validate its position, and read one bounded page."""
        path = self._path(query.session_id)
        if path is None:
            if query.cursor is not None:
                raise ConversationFailure("cursor_invalid")
            return HistoryPage(session_id=query.session_id, status="not_found")
        with open_history_file(self.root, path) as file:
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
        meta_line, _ = CodexHistory._read_metadata(file, query.session_id)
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
            item, unsupported = self._item(row, query.session_id, offset, file)
            if item is not None:
                item_size = fit_history_item(item)
                if len(page.items) >= query.limit or size + item_size > MAX_PAGE:
                    # Keep offset before this record: it belongs to the next page.
                    page.has_more = True
                    break
                page.items.append(item)
                size += item_size
            if unsupported:
                page.status = "unsupported"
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

    @staticmethod
    def _item(row: dict, session_id: str, offset: int, file: BinaryIO) -> tuple[HistoryItem | None, bool]:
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
                               kind="message", content=ConversationContent(text=body)), False
        if row.get("type") != "response_item":
            return None, False
        payload = row.get("payload", {})
        kind = payload.get("type")
        if (
            kind in _IGNORED_RESPONSE_ITEMS
            or payload.get("phase") == "analysis"
            or payload.get("channel") == "analysis"
        ):
            return None, False
        data = {"id": f"{session_id}:{offset}", "timestamp": row.get("timestamp")}

        def text(value: str) -> str:
            if not isinstance(value, str):
                raise TypeError("non-text history field")
            # Known runtime credentials and common token forms must not leak via tool text.
            return redact_agent_text(value, credential_values(os.environ))

        if kind == "message":
            # Codex records generated AGENTS.md context as user-role messages too.
            # Preserve the rollout role without inferring who authored the content.
            role = payload.get("role")
            if role not in {"user", "assistant", "system", "developer"}:
                label = f"role={role}" if isinstance(role, str) and role else "role"
                data.update(
                    role="system",
                    kind="message",
                    content=ConversationContent(text=text(f"[unsupported: {label}]")),
                )
                unsupported = True
            else:
                blocks = payload.get("content", [])
                if not isinstance(blocks, list):
                    raise TypeError("non-list content blocks")
                body, unsupported = _content_blocks(blocks)
                data.update(role=role, kind="message", content=ConversationContent(text=text(body)))
        elif kind == "agent_message":
            blocks = payload.get("content", [])
            if not isinstance(blocks, list):
                raise TypeError("non-list content blocks")
            body, unsupported = _content_blocks(blocks)
            author = payload.get("author")
            recipient = payload.get("recipient")
            if isinstance(author, str) and author and isinstance(recipient, str) and recipient:
                header = f"[{author} -> {recipient}]"
                body = f"{header}\n{body}" if body else header
            data.update(role="assistant", kind="message", content=ConversationContent(text=text(body)))
        elif kind in {"function_call", "custom_tool_call"}:
            unsupported = False
            content = ConversationContent(name=payload["name"], arguments=text(
                payload["arguments"] if kind == "function_call" else payload["input"],
            ))
            data.update(role="assistant", kind="tool_call", call_id=payload["call_id"], content=content)
        elif kind in _TOOL_RESULTS:
            unsupported = False
            output = payload["output"]
            if isinstance(output, list):
                images: list[CodexHistoryImage] = []
                blocks = []
                for index, block in enumerate(output):
                    url = _image_url(block)
                    if url is not None and len(images) < _MAX_VIEW_IMAGES:
                        try:
                            extension, image = _decode_view_image(url)
                        except ValueError:
                            pass  # Leave the existing placeholder for unreadable images.
                        else:
                            images.append(CodexHistoryImage(
                                session_id=session_id, offset=offset, block=index,
                                name=f"image-{len(images) + 1}.{extension}",
                                digest=hashlib.sha256(image).hexdigest(),
                            ))
                            continue
                    blocks.append(block)
                output, unsupported = _content_blocks(blocks)
                if images:
                    return ViewImageResult.model_validate({
                        **data, "role": "tool", "kind": "tool_result", "call_id": _call_id(payload),
                        "content": ConversationContent(name="view_image", text=text(output)), "images": tuple(images),
                    }), unsupported
            data.update(role="tool", kind="tool_result", call_id=_call_id(payload),
                        content=ConversationContent(text=text(output)))
        elif kind == "local_shell_call":
            unsupported = False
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
            unsupported = False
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
            unsupported = False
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
            unsupported = False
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
            unsupported = False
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
            placeholder = f"[unsupported: {kind}]" if isinstance(kind, str) and kind else "[unsupported]"
            data.update(
                role="system",
                kind="message",
                content=ConversationContent(text=text(placeholder)),
            )
            unsupported = True
        return HistoryItem.model_validate(data), unsupported
