"""One controller-local JSONL stream per Flow Attempt."""

import os
from pathlib import Path

from app.contracts.conversation import ConversationFailure, ConversationPage


class HistoryWriteError(Exception):
    """Leave the durable source checkpoint in place for retry."""


_REBUILD = "rebuild:"


def save_history(root: Path, page: ConversationPage, checkpoint: str | None) -> str | None:
    """Return the byte checkpoint for the same transaction as the Worker cursor."""
    (session,) = page.sessions
    if session.status != "available":
        return checkpoint
    path = root / str(page.flow_id) / f"{session.attempt_id}.jsonl"
    # Record IDs are scoped to a backend session. The Attempt already supplies that scope.
    prefix = session.session_id + ":"
    data = b"".join(
        item.model_copy(update={"id": item.id.removeprefix(prefix)}).model_dump_json().encode() + b"\n"
        for item in page.items
    )
    try:
        if session.starts_at_beginning:
            # A refresh can span pages. Keep the last copy until the entire replacement is ready.
            rebuilding = path.exists()
            offset = 0
        else:
            if checkpoint is None:
                raise ConversationFailure("cursor_invalid")
            rebuilding = checkpoint.startswith(_REBUILD)
            offset = int(checkpoint.removeprefix(_REBUILD))
        target = path.with_suffix(".partial") if rebuilding else path
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if offset and not target.exists():
            raise ConversationFailure("cursor_invalid")
        with target.open("r+b" if offset else "wb") as stream:
            size = stream.seek(0, os.SEEK_END)
            if size < offset:
                raise ConversationFailure("cursor_invalid")
            if size != offset:
                # A crash after fsync but before PostgreSQL commit left an uncommitted suffix.
                stream.truncate(offset)
                stream.seek(offset)
            if data or size != offset or not offset:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            end = stream.tell()
        if rebuilding:
            if not session.reached_end:
                return f"{_REBUILD}{end}"
            target.replace(path)
        return str(end)
    except OSError as exc:
        raise HistoryWriteError from exc
