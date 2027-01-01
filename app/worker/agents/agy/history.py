"""Page one agy conversation from its native transcript without launching the CLI."""

import hashlib
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import BinaryIO
from urllib.parse import unquote, urlsplit
from uuid import UUID

from app.contracts.conversation import (
    ConversationFailure,
    HistoryItem,
)
from app.contracts.files import FileFailure
from app.worker.agents.history_file import (
    MAX_LINE,
    MAX_PAGE,
    MAX_SCAN,
    HistoryPageBuilder,
    HistoryReaders,
    assistant_text,
    check_boundary,
    masked_message,
    open_history_file,
)
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.workspace.credentials import credential_values, redact_agent_text

# Other native steps can contain model context, summaries or internal instructions.
_TOOL_STEPS = {
    "GENERIC", "RUN_COMMAND", "COMMAND_STATUS", "SEND_COMMAND_INPUT", "VIEW_FILE",
    "LIST_DIR", "GREP_SEARCH", "FIND_BY_NAME", "WRITE_TO_FILE", "REPLACE_FILE_CONTENT",
    "MULTI_REPLACE_FILE_CONTENT", "INVOKE_SUBAGENT", "ASK_QUESTION", "MCP_TOOL",
}
_PUBLIC_STEPS = _TOOL_STEPS | {"USER_INPUT", "PLANNER_RESPONSE"}
# Cancelling an asyncio.to_thread caller cannot interrupt an in-progress file read.
_READS = HistoryReaders()


def parse_agy_session_id(session_id: str) -> str | None:
    """Return the canonical lowercase UUID from an ``agy-<uuid>`` session ID, or None."""
    prefix, sep, native = session_id.partition("-")
    if prefix != "agy" or not sep:
        return None
    try:
        return native if str(UUID(native)) == native else None
    except ValueError:
        return None


def data_directory() -> Path:
    gemini = Path(os.environ.get("ANTIGRAVITY_GEMINI_DIR") or Path.home() / ".gemini")
    return Path(os.environ.get("ANTIGRAVITY_APP_DATA_DIR") or gemini / "antigravity-cli")


def open_transcript(native_id: str, *, prefer_compact: bool) -> tuple[BinaryIO, bool]:
    root = data_directory()
    logs = root / "brain" / native_id / ".system_generated" / "logs"
    compact = logs / "transcript.jsonl"
    full = logs / "transcript_full.jsonl"
    try:
        return open_history_file(root, compact if prefer_compact else full), prefer_compact
    except FileNotFoundError:
        return open_history_file(root, full if prefer_compact else compact), not prefer_compact


def _items(row: dict, sid: str, offset: int, secrets: tuple[str, ...], *, compact: bool) -> Iterator[HistoryItem]:
    """Project only the public message or tool fields, never the entire native step."""
    if not isinstance(row, dict):
        yield masked_message(f"{sid}:{offset}:masked")
        return
    kind = row.get("type")
    source = row.get("source")
    content = row.get("content", "")
    step = row.get("step_index")

    def item(suffix: str, role: str, kind: str, value: str, *, name: str | None = None,
             call: str | None = None) -> HistoryItem:
        if role == "assistant" and kind == "message":
            value = assistant_text(value)
        preview = redact_agent_text(value, secrets)
        clipped = bool(row.get("truncated_fields"))
        fields = {"text": preview}
        if name is not None:
            safe_name = redact_agent_text(name, secrets)
            fields = {"name": safe_name[:256], "arguments": preview}
            clipped |= len(safe_name) > 256
        return HistoryItem.model_validate({
            "id": f"{sid}:{offset}:{suffix}", "timestamp": row.get("created_at"),
            "role": role, "kind": kind, "call_id": call, "content": fields,
            "truncated": clipped,
        })

    def call_id(index: int = 0) -> str | None:
        # agy places each tool's result immediately after its planner step, in call order.
        return f"{sid}:step:{step + index}" if type(step) is int and step >= 0 else None

    if source in (None, "MODEL", "USER_EXPLICIT") and (
        not isinstance(kind, str) or kind not in _PUBLIC_STEPS or not isinstance(content, str)
    ):
        yield masked_message(f"{sid}:{offset}:masked", row.get("created_at"))
    elif kind == "USER_INPUT" and source in (None, "USER_EXPLICIT"):
        if content.startswith("<USER_REQUEST>"):
            request = content.removeprefix("<USER_REQUEST>")
            content = request.partition("</USER_REQUEST>")[0].strip("\n")
        yield item("user", "user", "message", content)
    elif kind == "PLANNER_RESPONSE" and source in (None, "MODEL"):
        if content:
            yield item("reply", "assistant", "message", content)
        calls = row.get("tool_calls", [])
        if not isinstance(calls, list):
            yield masked_message(f"{sid}:{offset}:masked", row.get("created_at"))
            return
        for i, tool in enumerate(calls):
            if not isinstance(tool, dict) or not isinstance(tool.get("name"), str):
                yield masked_message(f"{sid}:{offset}:call:{i}", row.get("created_at"))
                continue
            args = tool.get("args", {})
            args_text = args if isinstance(args, str) else json.dumps(args, ensure_ascii=False)
            yield item(f"call:{i}", "assistant", "tool_call", args_text, name=tool["name"], call=call_id(i + 1))
            if tool["name"] == "finish" and isinstance(args, dict):
                summary = args.get("summary")
                if compact and isinstance(summary, str):
                    # Compact transcripts JSON-encode each argument separately.
                    try:
                        summary = json.loads(summary)
                    except ValueError:
                        pass  # A clipped argument can still have readable text.
                if isinstance(summary, str) and summary.strip() and summary != content:
                    yield item(f"summary:{i}", "assistant", "message", summary)
    elif (source == "TOOL" or (kind in _TOOL_STEPS and source == "MODEL")) and (content or row.get("error")):
        yield item("result", "tool", "tool_result", content or row["error"], call=call_id())


def _anchor(file: BinaryIO, offset: int, part: int) -> str:
    """Bind a cursor to its file, the preceding boundary and any partly consumed row."""
    info = os.fstat(file.fileno())
    if offset > info.st_size:
        raise ConversationFailure("cursor_invalid")
    start = max(0, offset - 4096)
    file.seek(start)
    prefix = file.read(offset - start)
    check_boundary(offset, prefix)
    digest = hashlib.sha256(prefix)
    if part:
        digest.update(file.readline(MAX_LINE + 1))
    file.seek(offset)
    return f"{info.st_dev}:{info.st_ino}:{digest.hexdigest()}:{part}"


def _page(file: BinaryIO, query: HistoryQuery, *, compact: bool) -> HistoryPage:
    """Resume at a JSONL byte offset and, for a split planner step, its item index."""
    assert query.session_id is not None
    offset, identity = query.position
    part = 0
    if identity is not None:
        try:
            part = int(identity.rsplit(":", 1)[-1])
        except ValueError:
            raise ConversationFailure("cursor_invalid") from None
        if part < 0 or identity != _anchor(file, offset, part):
            raise ConversationFailure("cursor_invalid")
    stop = file.tell() + MAX_SCAN
    secrets = credential_values(os.environ)
    page = HistoryPageBuilder(query, MAX_PAGE)
    while offset < stop:
        raw = file.readline(MAX_LINE + 1)
        if len(raw) > MAX_LINE:
            raise ConversationFailure("history_limit")
        if not raw.endswith(b"\n"):
            break
        row = json.loads(raw)
        count = 0
        for count, item in enumerate(_items(row, query.session_id, offset, secrets, compact=compact), start=1):
            if count <= part:
                continue
            if not page.try_append(item):
                return page.finish(offset, _anchor(file, offset, count - 1), has_more=True)
        if part > count:
            raise ConversationFailure("cursor_invalid")
        part = 0
        offset = file.tell()
    if part:  # A split row cannot resume at EOF or on an incomplete record.
        raise ConversationFailure("cursor_invalid")
    more = offset >= stop and file.readline(MAX_LINE + 1).endswith(b"\n")
    return page.finish(offset, _anchor(file, offset, 0), has_more=more)


def agy_working_directory(session_id: str) -> Path:
    """Read only the requested conversation's primary workspace; --add-dir roots follow it."""
    native = parse_agy_session_id(session_id)
    if native is None:
        raise FileFailure("file_unreadable")
    db = data_directory() / "conversation_summaries.db"
    try:
        with closing(sqlite3.connect(db.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.25)) as conn:
            conn.execute("PRAGMA trusted_schema=OFF")
            row = conn.execute(
                "SELECT workspace_uris FROM conversation_summaries "
                "WHERE conversation_id=? AND length(workspace_uris)<=65536", (native,),
            ).fetchone()
        uris = json.loads(row[0]) if row else None
        if not isinstance(uris, list) or not uris or not isinstance(uris[0], str):
            raise FileFailure("file_unreadable")
        uri = urlsplit(uris[0])
        root = Path(unquote(uri.path, errors="strict"))
        if (uri.scheme == "file" and uri.netloc in ("", "localhost") and not uri.query
                and not uri.fragment and root.is_absolute()):
            return root
    except (OSError, sqlite3.Error, ValueError, RecursionError):
        pass
    raise FileFailure("file_unreadable")


def read_agy_history(query: HistoryQuery) -> HistoryPage:
    """Read the requested agy UUID using the worker account's CLI data directory."""
    native = parse_agy_session_id(query.session_id or "")
    if native is None:
        return HistoryPage(session_id=query.session_id, status="unsupported")
    try:
        with _READS.reader():
            file, compact = open_transcript(native, prefer_compact=False)
            with file:
                return _page(file, query, compact=compact)
    except FileNotFoundError:
        if query.cursor is not None:
            raise ConversationFailure("cursor_invalid") from None
        return HistoryPage(session_id=query.session_id, status="not_found")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError):
        raise ConversationFailure("history_unreadable") from None
