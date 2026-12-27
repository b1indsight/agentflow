"""Append-only Worker history. Published byte ranges never move, even on a rescan."""

import hashlib
import json
import os
import re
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
from app.persistence.database import Database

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
        summary: str = result["summary"]
        questions = result.get("needs_clarification")
        if isinstance(questions, list):
            points = [f"- {q}" for q in questions if isinstance(q, str) and q.strip(" ")]
            if points:
                summary += "\n\n待澄清：\n\n" + "\n".join(points)
        if isinstance(request := result.get("input_request"), str):
            summary += "\n\n" + request
        summary.encode()
        return text if "\0" in summary else summary
    except (ValueError, RecursionError):
        return text


class HistoryWriter:
    """Buffer one page under the Flow publication lock, then fsync before committing its index."""

    def __init__(self, root: Path, flow_id: int, attempt_id: int, checkpoint: str | None):
        self.path = root / str(flow_id) / f"{attempt_id}.jsonl"
        self.data = bytearray()
        # Old full scans wrote to a separate .partial file. Preserve the published file.
        if checkpoint and checkpoint.startswith("rebuild:"):
            try:
                self.offset = self.path.stat().st_size
            except OSError as exc:
                raise HistoryWriteError from exc
        else:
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

    def add(self, record: HistoryItem) -> Reference:
        line = record.model_dump_json().encode() + b"\n"
        if len(line) > _MAX_LINE:
            raise HistoryWriteError
        ref = self._reference(self.offset + len(self.data), line, record)
        self.data.extend(line)
        return ref

    def existing(self) -> dict[tuple[str, str], Reference]:
        """Index the committed prefix once when moving a legacy Attempt out of PostgreSQL."""
        refs: dict[tuple[str, str], Reference] = {}
        ambiguous: set[tuple[str, str]] = set()
        if not self.offset:
            return refs
        try:
            with self.path.open("rb") as stream:
                while (start := stream.tell()) < self.offset:
                    line = stream.readline(min(self.offset - start, _MAX_LINE))
                    if not line.endswith(b"\n"):
                        raise HistoryWriteError
                    record = HistoryItem.model_validate_json(line)
                    body = record.content.text or record.content.arguments or ""
                    if record.kind != "message":
                        body = body[:2000]
                    digest = hashlib.sha256(body.replace("\0", "\\u0000").encode()).hexdigest()
                    key = (record.id, digest)
                    ref = self._reference(start, line, record)
                    if key in refs and refs[key]["sha256"] != ref["sha256"]:
                        # Two tool versions may share an old, truncated preview.
                        ambiguous.add(key)
                    refs[key] = ref
        except (OSError, ValueError) as exc:
            raise HistoryWriteError from exc
        for key in ambiguous:
            del refs[key]
        return refs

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


def read_history_body(root: Path | None, flow_id: int, row: dict[str, Any]) -> str | None:
    """Read only the selected immutable version. Never expose the internal index in the API."""
    if row["source"] != "worker" or "_history" not in row["metadata"]:
        return None
    with _open_archive(root, flow_id, row["attempt_id"]) as stream:
        return display_history(_record(stream, row["metadata"].pop("_history")))


@contextmanager
def _open_archive(root: Path | None, flow_id: int, attempt_id: int) -> Iterator[BinaryIO]:
    if root is None or not attempt_id:
        raise ConsoleFailure("history_unavailable", 503)
    try:
        with (root / str(flow_id) / f"{attempt_id}.jsonl").open("rb") as stream:
            yield stream
    except OSError as exc:
        raise ConsoleFailure("history_unavailable", 503) from exc


def _record(stream: BinaryIO, ref: dict[str, Any]) -> HistoryItem:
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


@dataclass(frozen=True)
class ArchivedHistory:
    """One committed Attempt snapshot. Never interpret a Worker cursor as an archive position."""

    db: Database
    root: Path
    flow_id: int
    attempt_id: int
    session_id: str
    generation: int
    version: int

    def page(self, cursor: str | None, limit: int) -> HistoryPage:
        # Revisions replace their original slot. Raw JSONL order includes superseded versions.
        after = int(cursor or 0)
        rows = self.db.all(
            "WITH slots AS (SELECT min(version) AS first,max(version) AS latest FROM console_activity"
            " WHERE flow_id=%s AND attempt_id=%s AND source='worker' AND version<=%s"
            " AND metadata->>'session_id'=%s AND metadata->>'session_generation'=%s"
            " GROUP BY key HAVING min(version)>%s ORDER BY first LIMIT %s)"
            " SELECT first,metadata->>'record_id' AS record_id,metadata->'_history' AS ref FROM slots JOIN console_activity"
            " ON flow_id=%s AND version=latest ORDER BY first",
            (self.flow_id, self.attempt_id, self.version, self.session_id, str(self.generation),
             after, limit + 1, self.flow_id),
        )
        items: list[HistoryItem] = []
        size = 0
        try:
            with _open_archive(self.root, self.flow_id, self.attempt_id) as stream:
                for row in rows[:limit]:
                    record = _record(stream, row["ref"])
                    items.append(_public_item(
                        record, row["record_id"] or record.id, row["ref"].get("pair", record.anonymous_id),
                    ))
                    after = row["first"]
                    size += row["ref"]["size"]
                    if size >= MAX_HISTORY_CONTENT:
                        break
        except ConsoleFailure as exc:
            raise ConversationFailure("history_unavailable") from exc
        return HistoryPage(
            session_id=self.session_id, items=items, next_cursor=str(after), has_more=len(rows) > len(items),
        )
