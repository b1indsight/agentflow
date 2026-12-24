"""Read-only native Codex rollout history."""

from __future__ import annotations

import hashlib
import io
import json
import os
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO

import ijson

from app.contracts.conversation import (
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
    native_history_id,
)
from app.contracts.files import FileFailure
from app.domain.models import AgentModelSettings
from app.worker.agents.codex.converter import (
    MediaTarget,
    generated_image,
    hidden,
    redact_blocks,
    redact_text,
    redact_timestamp,
    redact_tool_name,
    visible_message,
)
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_file import (
    MAX_LINE,
    MAX_PAGE,
    MAX_SCAN,
    HistoryPageBuilder,
    LiveScan,
    LocalFileItem,
    check_boundary,
    masked_message,
    open_history_file,
    tool_summary,
    unsafe_call_id,
)
from app.worker.state.history import import_key
from app.worker.transfer import InlineMedia
from app.worker.workspace.credentials import credential_values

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


class CodexHistory:
    """Read only explicit session IDs under the same CODEX_HOME used by Codex exec.

    Rollout response_item records are canonical; event_msg duplicates, reasoning,
    tool catalog metadata (additional_tools), and internal compaction/configuration
    controls are deliberately excluded. Non-text blocks and unknown records map to
    explicit placeholders. Each page scans at most 8 MiB of complete lines.
    """

    def __init__(self, rollouts: CodexRollouts, *, history_files: Path | None = None,
                 secrets: tuple[str, ...] = ()) -> None:
        self._secrets = secrets
        self._rollouts = rollouts
        self.history_files = history_files.absolute() if history_files is not None else None

    def query(self, query: HistoryQuery) -> HistoryPage:
        """Read one validated session query without blocking the event loop's caller."""
        with self._rollouts.reader():
            try:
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

    def from_file(self, path: Path) -> Iterator[HistoryItem]:
        """Project complete records from a verified rollout without changing native query IDs."""
        if not path.match("rollout-*.jsonl"):
            raise ConversationFailure("history_unreadable")
        session_id = path.stem[-36:]
        query = HistoryQuery(session_id=session_id)
        if ".." in path.parts or not any(path.is_relative_to(self._rollouts.root / folder)
                                         for folder in ("sessions", "archived_sessions")):
            raise ConversationFailure("history_unreadable")
        while True:
            with self._rollouts.reader(), open_history_file(self._rollouts.root, path) as file:
                identity = self._seek_history(file, query)
                page = self._read_page(file, query, identity, media="inline")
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
            return self._read_page(file, query, identity, media=None if query.read_only else self.history_files)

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

    def _read_page(self, file: BinaryIO, query: HistoryQuery, identity: str, *, media: MediaTarget) -> HistoryPage:
        """Scan complete records, retaining the offset of any unconsumed record."""
        page = HistoryPageBuilder(query, MAX_PAGE)
        scan = LiveScan(file, MAX_SCAN)
        for raw in scan.rows(max(MAX_LINE, MAX_SCAN), limit_by_remaining=True):
            # Raw bytes bound I/O. Only the public projection below counts toward the line limit.
            row = _large_record(raw) if len(raw) > MAX_LINE else json.loads(raw)
            try:
                item = self._item(row, query.session_id, scan.offset, file, media=media)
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

    def _item(self, row: dict, session_id: str, offset: int, file: BinaryIO, *, media: MediaTarget) -> HistoryItem | None:
        if row.get("type") in _METADATA_ROWS:
            return None
        item_id = native_history_id(session_id, offset)
        secrets = (*credential_values(os.environ), *self._secrets)
        timestamp = redact_timestamp(row.get("timestamp"), secrets)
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
            return HistoryItem(id=item_id, timestamp=timestamp, role="system",
                               kind="message", content=ConversationContent(text=body))
        if row.get("type") != "response_item":
            return masked_message(item_id, timestamp)
        payload = row.get("payload", {})
        if hidden(payload):
            return None
        kind = payload.get("type")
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
            if not isinstance(blocks, list) or not visible_message(role, blocks):
                return masked_message(item_id, timestamp)
            if kind == "agent_message":
                author = payload.get("author")
                recipient = payload.get("recipient")
                if isinstance(author, str) and author and isinstance(recipient, str) and recipient:
                    blocks = [{"type": "output_text", "text": f"[{author} -> {recipient}]"}, *blocks]
            body, files = redact_blocks(
                blocks, secrets, role=role, media=media,
            )
            data.update(role=role, kind="message", content=ConversationContent(text=body))
            if files:
                return LocalFileItem.model_validate({**data, "file_spans": files})
        elif kind in {"function_call", "custom_tool_call"}:
            if not isinstance(payload["name"], str) or not isinstance(payload["call_id"], str):
                raise TypeError("non-text tool metadata")
            tool_name = redact_tool_name(payload["name"], secrets)
            content = ConversationContent(name=tool_name, arguments=redact_text(
                payload["arguments"] if kind == "function_call" else payload["input"], secrets,
            ))
            data.update(role="assistant", kind="tool_call", call_id=call_id, content=content)
        elif kind in {"function_call_output", "custom_tool_call_output"}:
            output = payload["output"]
            spans: dict[tuple[int, int], Path | InlineMedia] = {}
            if isinstance(output, list):
                output, spans = redact_blocks(
                    output, secrets, media=media,
                )
            else:
                output = redact_text(output, secrets)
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
                content=ConversationContent(name="local_shell", arguments=redact_text(raw_args, secrets)),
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
                content=ConversationContent(name="web_search", arguments=redact_text(raw_args, secrets)),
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
                content=ConversationContent(name="tool_search", arguments=redact_text(raw_args, secrets)),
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
                content=ConversationContent(text=redact_text(raw_output, secrets)),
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
            content = ConversationContent(name="image_generation", arguments=redact_text(raw_args, secrets))
            data.update(role="assistant", kind="tool_call", call_id=call_id, content=content)
            result = payload.get("result")
            if media == "inline" and isinstance(result, str) and result:
                image = generated_image(result)
                if image is not None:
                    content.text = "[image]"
                    return LocalFileItem.model_validate({**data, "file_spans": {(0, len(content.text)): image}})
        else:
            return masked_message(item_id, timestamp)
        return HistoryItem.model_validate(data)
