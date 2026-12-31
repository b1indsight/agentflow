"""Durable native session bindings, private to the Worker that ran the Attempt."""

from pathlib import Path

from app.worker.state.database import ExecutionStateError, KeyValue, transaction


def attempt_session(root: Path, attempt_id: int) -> str | None:
    return KeyValue(root, f"attempt/{attempt_id}/session").get()


def bind_session(root: Path, attempt_id: int, session_id: str) -> None:
    """Pin the first native identity across reconnects, retries and Worker restarts."""
    if attempt_id <= 0 or not session_id:
        raise ValueError("missing Attempt binding")
    key = f"attempt/{attempt_id}/session"
    with transaction(root, write=True) as db:
        db.execute("INSERT OR IGNORE INTO kv(key,value) VALUES(?,?)", (key, session_id))
        if db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()[0] != session_id:
            raise ExecutionStateError("agent changed the session of a bound Attempt")
