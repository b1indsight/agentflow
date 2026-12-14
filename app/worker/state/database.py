"""Private worker SQLite storage. Version zero is imported in a single transaction."""

import json
import os
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4

from pydantic import JsonValue, TypeAdapter

from app.contracts.files import FileFailure
from app.worker.state.record import ExecutionRecord, host_boot_id

_FILE_SOURCE = TypeAdapter(dict[str, JsonValue])


class ExecutionStateError(RuntimeError):
    """The persisted execution evidence cannot be interpreted safely."""


class WorkerRootMismatch(ExecutionStateError):
    """An execution record belongs to a different worker root."""


# Compound protocol values retain their typed JSON representation. Scalar fields
# are ordinary SQL values so recovery queries can filter without decoding a journal.
_COMPOUND = {"terminal", "acknowledged_terminal", "invocations", "archive_task", "root_identity", "workspace", "stopped"}
_COLUMNS = """
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, acknowledged_terminal TEXT, revision_phase TEXT,
    fallback_consumed INTEGER NOT NULL, invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL, retire_after_ack INTEGER NOT NULL,
    cleanup_verified INTEGER NOT NULL, workspace TEXT, selected_repository TEXT,
    selected_workspace TEXT, selected_generation INTEGER, execution_nonce TEXT, stopped TEXT, writer_boot TEXT,
    version INTEGER NOT NULL, coding_agent TEXT, deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1))
"""


def save_execution(db: sqlite3.Connection, record: ExecutionRecord) -> None:
    values = record.model_dump(mode="json")
    for key in _COMPOUND:
        if values[key] is not None:
            values[key] = json.dumps(values[key])
    db.execute(
        f"INSERT OR REPLACE INTO executions ({', '.join(values)}) "
        f"VALUES ({', '.join('?' for _ in values)})", tuple(values.values()),
    )


def read_execution(row: sqlite3.Row, root: Path) -> ExecutionRecord:
    data = dict(row)
    del data["deleted"]  # Storage metadata is separate from execution evidence.
    try:
        for key in _COMPOUND:
            if data[key] is not None:
                data[key] = json.loads(data[key])
        record = ExecutionRecord.model_validate(data)
    except (TypeError, ValueError) as error:
        raise ExecutionStateError("invalid worker journal in SQLite") from error
    stat = root.stat()
    if record.root_identity != (str(root.resolve()), stat.st_dev, stat.st_ino):
        raise WorkerRootMismatch("worker journal belongs to another worker root")
    return record


def _initialize(db: sqlite3.Connection) -> None:
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == 5:
        return
    if version == 3:
        # Retain settled evidence and the assignment fence outside the replayable terminal.
        db.execute("ALTER TABLE executions ADD COLUMN acknowledged_terminal TEXT")
        db.execute(
            "UPDATE executions SET acknowledged_terminal=terminal, terminal=NULL"
            " WHERE deleted=0 AND acknowledged=1 AND state='succeeded' AND archive_task IS NULL"
            " AND json_extract(terminal,'$.result.kind') IN ('coding','revision')"
        )
        version = 4
    if version == 4:
        db.execute("ALTER TABLE executions ADD COLUMN writer_boot TEXT")
        # v50 failures could already have been acknowledged without exit evidence.
        db.execute(
            "UPDATE executions SET writer_boot=? WHERE deleted=0 AND stopped IS NULL"
            " AND (state='started' OR (state='failed' AND json_extract(terminal,'$.error')=?))",
            (host_boot_id() or "unknown", "Worker lost the executor before it returned a result"),
        )
        db.execute("PRAGMA user_version=5")
        return
    if version != 0:
        raise RuntimeError("unsupported worker database version")
    db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    db.execute("CREATE INDEX executions_active ON executions(flow_id) WHERE deleted=0")
    db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT NOT NULL, source TEXT NOT NULL)")
    db.execute("CREATE INDEX file_links_source ON file_links(source)")
    db.execute("PRAGMA user_version=5")


WORKER_ID = "worker/id"
POOL_ROOT = "workspace/root"
INFERENCE = "workspace/inference"
SLOTS = "workspace/slot/"


@contextmanager
def transaction(root: Path, *, write: bool = False) -> Iterator[sqlite3.Connection]:
    """Open one short transaction. Create the current schema on first use."""
    if root.is_symlink():
        raise ExecutionStateError("worker journal root is a symlink")
    root.mkdir(parents=True, exist_ok=True)
    path = root / "worker.sqlite3"
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        if path.is_symlink() or not path.is_file():
            raise ValueError("invalid worker database path")
    else:
        os.close(fd)
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        initialize = db.execute("PRAGMA user_version").fetchone()[0] != 5
        db.execute("BEGIN IMMEDIATE" if initialize or write else "BEGIN")
        if initialize:
            _initialize(db)
        yield db


class KeyValue:
    """One independently replaceable worker record addressed by a semantic key."""

    def __init__(self, root: Path, key: str) -> None:
        self.root, self.key = root, key

    def get(self) -> str | None:
        with transaction(self.root) as db:
            row = db.execute("SELECT value FROM kv WHERE key=?", (self.key,)).fetchone()
            return row[0] if row else None

    def set(self, value: str) -> None:
        with transaction(self.root, write=True) as db:
            self.set_many(db, {self.key: value})

    @staticmethod
    def set_many(db: sqlite3.Connection, values: dict[str, str]) -> None:
        """Write keys in the caller's transaction, preserving existing row order."""
        db.executemany(
            "INSERT INTO kv(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE "
            "SET value=excluded.value WHERE kv.value<>excluded.value",
            values.items(),
        )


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

    def lookup(self, handle: str) -> tuple[str, dict[str, JsonValue]]:
        try:
            with transaction(self.root) as db:
                row = db.execute("SELECT backend, source FROM file_links WHERE handle=?", (handle,)).fetchone()
                if row is None:
                    raise FileFailure("file_not_found")
                backend, source = row
                if not isinstance(backend, str):
                    raise FileFailure("file_unreadable")
                return backend, _FILE_SOURCE.validate_json(source)
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            raise FileFailure("file_unreadable") from None


def sync_directory(path: Path) -> None:
    """Persist directory entries after publishing, moving or removing private records."""
    directory = os.open(path, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def write_private_record(path: Path, payload: str) -> None:
    """Fsync both the replacement file and its parent before returning."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=f".{path.name}.",
                                         delete=False) as handle:
            temporary = handle.name
            os.fchmod(handle.fileno(), 0o600)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if temporary is not None and os.path.exists(temporary):
            os.unlink(temporary)
