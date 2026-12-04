"""Worker-private file identities; paths and remote credentials stay on the worker."""

import json
import sqlite3
from pathlib import Path
from uuid import uuid4

from pydantic import JsonValue, TypeAdapter

from app.contracts.files import FileFailure
from app.worker.state.database import transaction

_SOURCE = TypeAdapter(dict[str, JsonValue])


class FileLinks:
    """Persist explicit registrations independently of the current assignment."""

    def __init__(self, worker_root: Path) -> None:
        self.root = worker_root

    def register(self, backend: str, source: dict[str, JsonValue]) -> str:
        """Reuse the original handle across backends, including imported registrations."""
        key = json.dumps(source, sort_keys=True)
        try:
            with transaction(self.root, write=True) as db:
                row = db.execute("SELECT handle FROM file_links WHERE source=? LIMIT 1", (key,)).fetchone()
                if row:
                    return row[0]
                handle = uuid4().hex
                db.execute("INSERT INTO file_links VALUES (?, ?, ?)", (handle, backend, key))
                return handle
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            raise FileFailure("file_unreadable") from None

    def lookup(self, handle: str) -> tuple[str | None, dict[str, JsonValue]]:
        try:
            with transaction(self.root) as db:
                row = db.execute("SELECT backend, source FROM file_links WHERE handle=?", (handle,)).fetchone()
                if row is None:
                    raise FileFailure("file_not_found")
                backend, source = row
                if backend is not None and not isinstance(backend, str):
                    raise FileFailure("file_unreadable")
                return backend, _SOURCE.validate_json(source)
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            raise FileFailure("file_unreadable") from None
