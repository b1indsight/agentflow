"""Controller-local copies of worker records, partitioned by Flow and Attempt."""

import sqlite3
from contextlib import closing
from pathlib import Path

from app.contracts.conversation import ConversationPage


class HistoryWriteError(Exception):
    """Leave the durable source checkpoint in place for retry."""


def save_history(root: Path, page: ConversationPage) -> None:
    """Replay safely if the process stops between SQLite commit and PostgreSQL commit."""
    if not page.items:
        return
    session, = page.sessions
    directory = root / str(page.flow_id)
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = directory / f"{session.attempt_id}.sqlite3"
        with closing(sqlite3.connect(path, timeout=1)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS history (seq INTEGER PRIMARY KEY, session_id TEXT NOT NULL,"
                " session_generation INTEGER NOT NULL, record_id TEXT NOT NULL, item TEXT NOT NULL,"
                " UNIQUE(session_id, session_generation, record_id))"
            )
            db.executemany(
                "INSERT INTO history(session_id, session_generation, record_id, item) VALUES (?,?,?,?)"
                " ON CONFLICT(session_id, session_generation, record_id) DO UPDATE SET item=excluded.item"
                " WHERE history.item<>excluded.item",
                ((session.session_id, session.session_generation, item.id, item.model_dump_json())
                 for item in page.items),
            )
    except (OSError, sqlite3.Error) as exc:
        raise HistoryWriteError from exc
