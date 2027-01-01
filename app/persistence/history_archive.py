"""Append-only Worker history. Published byte ranges never move, even on a rescan."""

import hashlib
import json
import os
import re
from bisect import bisect_right
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

from app.contracts.console import ConsoleFailure
from app.contracts.conversation import (
    MAX_HISTORY_CONTENT,
    ConversationContent,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
)

Reference = dict[str, int | str]
# JSON escapes a single control byte as six bytes. Allow room for the record envelope.
_MAX_LINE = 6 * MAX_HISTORY_CONTENT + 4096


class HistoryWriteError(Exception):
    """Leave the durable source checkpoint in place for retry."""


def display_history(item: HistoryItem) -> str:
    """Project a Worker record for previews, content paging and version comparisons."""
    text = item.content.text
    if item.kind != "message":
        text = text or item.content.arguments or ""
    text = text.replace("\0", "\\u0000")
    if item.kind != "message" or item.role != "assistant":
        return text
    try:
        result = json.loads(text)
        if not isinstance(result, dict) or not isinstance(result.get("summary"), str):
            return text
        if result.get("vcs_backend_used") not in ("git", "jj") and not (
            isinstance(result.get("addressed"), list) and isinstance(result.get("deferred"), list)
        ):
            return text
        body: str = result["summary"]
        # Older Workers archived the full result. Historical replies can exceed today's turn limits.
        if isinstance(finish := result.get("finish"), dict):
            message = finish.get("message")
            if isinstance(message, str) and message.strip() and message != body:
                body = f"{message}\n\n{body}"
        questions = result.get("needs_clarification")
        if isinstance(questions, list):
            points = [f"- {q}" for q in questions if isinstance(q, str) and q.strip(" ")]
            if points:
                body += "\n\n待澄清：\n\n" + "\n".join(points)
        if isinstance(request := result.get("input_request"), str):
            body += "\n\n" + request
        body.encode()
        return text if "\0" in body else body
    except (ValueError, RecursionError):
        return text


class HistoryWriter:
    """Buffer one page under the Flow publication lock, then fsync before committing its index."""

    def __init__(self, root: Path, flow_id: int, attempt_id: int, checkpoint: str | None):
        self.path = root / str(flow_id) / f"{attempt_id}.jsonl"
        self.data = bytearray()
        self.offset = int(checkpoint or 0)

    @staticmethod
    def _reference(offset: int, line: bytes, record: HistoryItem) -> Reference:
        visible = _public_item(record, record.id, record.anonymous_id)
        return {
            "public": hashlib.sha256(visible.model_dump_json().encode()).hexdigest(),
            "pair": record.anonymous_id or "",
            "offset": offset, "size": len(line), "sha256": hashlib.sha256(line).hexdigest(),
            "display": hashlib.sha256(display_history(record).encode()).hexdigest(),
        }

    @staticmethod
    def encode(record: HistoryItem) -> bytes:
        return record.model_dump_json().encode() + b"\n"

    def add(self, record: HistoryItem) -> Reference:
        line = self.encode(record)
        if len(line) > _MAX_LINE:
            raise HistoryWriteError
        ref = self._reference(self.offset + len(self.data), line, record)
        self.data.extend(line)
        return ref

    def flush(self) -> str:
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with self.path.open("r+b" if self.offset else "wb") as stream:
                size = stream.seek(0, os.SEEK_END)
                if size < self.offset:
                    raise HistoryWriteError
                if size != self.offset:
                    # A crash between fsync and PostgreSQL commit left unpublished bytes.
                    stream.truncate(self.offset)
                    stream.seek(self.offset)
                if self.data or size != self.offset or not self.offset:
                    stream.write(self.data)
                    stream.flush()
                    os.fsync(stream.fileno())
                end = stream.tell()
            if not self.offset:
                # Publish the file and Flow directory before committing their first index.
                for path in (self.path.parent, self.path.parent.parent):
                    directory = os.open(path, os.O_RDONLY)
                    try:
                        os.fsync(directory)
                    finally:
                        os.close(directory)
            return str(end)
        except OSError as exc:
            raise HistoryWriteError from exc


def read_history_body(root: Path | None, flow_id: int, row: dict[str, Any]) -> str:
    """Read only the selected immutable version. Never expose the internal index in the API."""
    with open_archive(root, flow_id, row["attempt_id"]) as stream:
        return display_history(read_record(stream, row["metadata"].pop("_history", {})))


@contextmanager
def open_archive(root: Path | None, flow_id: int, attempt_id: int) -> Iterator[BinaryIO]:
    if root is None or not attempt_id:
        raise ConsoleFailure("history_unavailable", 503)
    try:
        with (root / str(flow_id) / f"{attempt_id}.jsonl").open("rb") as stream:
            yield stream
    except OSError as exc:
        raise ConsoleFailure("history_unavailable", 503) from exc


def read_record(stream: BinaryIO, ref: dict[str, Any]) -> HistoryItem:
    try:
        if type(ref["size"]) is not int or not 0 < ref["size"] <= _MAX_LINE:
            raise ValueError
        stream.seek(ref["offset"])
        line = stream.read(ref["size"])
        if hashlib.sha256(line).hexdigest() != ref["sha256"]:
            raise ValueError
        return HistoryItem.model_validate_json(line)
    except (ValueError, KeyError, TypeError, OverflowError) as exc:
        raise ConsoleFailure("history_unavailable", 503) from exc


_FILE_LINK = re.compile(r"/api/files/[0-9a-f]{32}(?:#name=[A-Za-z0-9%_.~-]*)?")


def _public_item(record: HistoryItem, record_id: str, pairing: str | None) -> HistoryItem:
    text = record.content.text if record.public_role else ""
    text = _FILE_LINK.sub(lambda match: "*" * len(match.group()), text)
    return HistoryItem(
        id=record_id, kind=record.kind, role=record.role, call_id=pairing or None,
        content=ConversationContent(text=text), truncated=record.truncated, timestamp=record.timestamp,
    )


# Bound the per-request index to the existing 64-page, 500-record scan budget.
MAX_HISTORY_SLOTS = 64 * 500


@dataclass(frozen=True, slots=True)
class HistorySlot:
    first: int
    latest: int
    record_id: str | None
    ref: dict[str, Any]
    indexed: bool
    changed: bool


@dataclass(frozen=True)
class ArchivedHistory:
    """The ordered references for a single committed snapshot. No database or bodies retained."""

    root: Path
    flow_id: int
    attempt_id: int
    version: int
    slots: tuple[HistorySlot, ...]

    def page(self, cursor: str | None, limit: int) -> HistoryPage:
        after = int(cursor or 0)
        start = bisect_right(self.slots, after, key=lambda slot: slot.first)
        items: list[HistoryItem] = []
        size = 0
        try:
            with open_archive(self.root, self.flow_id, self.attempt_id) as stream:
                for slot in self.slots[start:start + limit]:
                    record = read_record(stream, slot.ref)
                    items.append(_public_item(
                        record, slot.record_id or record.id, slot.ref.get("pair", record.anonymous_id),
                    ))
                    after = slot.first
                    size += slot.ref["size"]
                    if size >= MAX_HISTORY_CONTENT:
                        break
        except ConsoleFailure as exc:
            raise ConversationFailure("history_unavailable") from exc
        return HistoryPage(
            attempt_id=self.attempt_id, items=items, next_cursor=str(after), has_more=start + len(items) < len(self.slots),
        )
