"""Append-only Worker history. Published byte ranges never move, even on a rescan."""

import hashlib
import json
import os
from pathlib import Path
from typing import Any

from app.contracts.console import ConsoleFailure
from app.contracts.conversation import MAX_HISTORY_CONTENT, HistoryItem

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
        return {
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
    ref = row["metadata"].pop("_history")
    try:
        if root is None or not row["attempt_id"]:
            raise ValueError
        if type(ref["size"]) is not int or not 0 < ref["size"] <= _MAX_LINE:
            raise ValueError
        path = root / str(flow_id) / f"{row['attempt_id']}.jsonl"
        with path.open("rb") as stream:
            stream.seek(ref["offset"])
            line = stream.read(ref["size"])
        if hashlib.sha256(line).hexdigest() != ref["sha256"]:
            raise ValueError
        return display_history(HistoryItem.model_validate_json(line))
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        raise ConsoleFailure("history_unavailable", 503) from exc
