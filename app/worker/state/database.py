"""Private worker SQLite storage. Version zero is imported in a single transaction."""

import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from app.worker.state.inventory import SKILL_LINKS
from app.worker.state.record import ExecutionRecord


class ExecutionStateError(RuntimeError):
    """The persisted execution evidence cannot be interpreted safely."""


class WorkerRootMismatch(ExecutionStateError):
    """An execution record belongs to a different worker root."""


# Compound protocol values retain their typed JSON representation. Scalar fields
# are ordinary SQL values so recovery queries can filter without decoding a journal.
_COMPOUND = {"terminal", "invocations", "archive_task", "root_identity", "workspace", "stopped"}
_COLUMNS = """
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, revision_phase TEXT,
    fallback_consumed INTEGER NOT NULL, invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL, retire_after_ack INTEGER NOT NULL,
    cleanup_verified INTEGER NOT NULL, workspace TEXT, selected_repository TEXT,
    selected_workspace TEXT, selected_generation INTEGER, execution_nonce TEXT, stopped TEXT,
    version INTEGER NOT NULL, coding_agent TEXT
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
    if version == 2:
        return
    if version != 0:
        raise RuntimeError("unsupported worker database version")
    db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT, source TEXT NOT NULL)")
    db.execute("CREATE INDEX file_links_source ON file_links(source)")
    db.execute("PRAGMA user_version=2")


WORKER_ID = "worker/id"
POOL_ROOT = "workspace/root"
INFERENCE = "workspace/inference"
SLOTS = "workspace/slot/"
# Preserve allocation order on updates. Replacing the row changes its rowid.
_PUT = ("INSERT INTO kv(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE "
        "SET value=excluded.value WHERE kv.value<>excluded.value")


def save_values(db: sqlite3.Connection, values: dict[str, str]) -> None:
    db.executemany(_PUT, values.items())


def version_key(slot: str, repository: str) -> str:
    return f"skill/version/{slot}/{repository}"


def latest_key(slot: str) -> str:
    return f"skill/latest/{slot}"


def link_prefix(slot: str) -> str:
    return f"skill/link/{slot}/"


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
        initialize = db.execute("PRAGMA user_version").fetchone()[0] != 2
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
            db.execute(_PUT, (self.key, value))

    def delete(self) -> None:
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key=?", (self.key,))

class SkillLinks:
    """Installed link targets for one workspace. Persist only newly installed names."""

    def __init__(self, root: Path, slot: str) -> None:
        self.root = root
        self.prefix = link_prefix(slot)
        # Bound the indexed prefix literally, even for names containing SQL wildcards.
        self.bounds = (self.prefix, self.prefix[:-1] + "0")

    def entries(self) -> dict[str, str]:
        with transaction(self.root) as db:
            rows = db.execute("SELECT key,value FROM kv WHERE key>=? AND key<? ORDER BY rowid",
                              self.bounds)
            return SKILL_LINKS.validate_python({key[len(self.prefix):]: value for key, value in rows})

    def update(self, entries: dict[str, str]) -> None:
        with transaction(self.root, write=True) as db:
            save_values(db, {self.prefix + name: target for name, target in entries.items()})

    def delete(self) -> None:
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key>=? AND key<?", self.bounds)
