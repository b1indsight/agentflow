"""Private worker SQLite storage. Version zero is imported in a single transaction."""

import json
import os
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from app.worker.errors import VcsVerificationError
from app.worker.state.history import migrate_history
from app.worker.state.inventory import Workspace, decode_inference, index_workspaces
from app.worker.state.legacy import (
    normalize_execution,
    normalize_slot,
    validate_retirement,
    workspace_name,
)
from app.worker.state.record import ExecutionRecord


class ExecutionStateError(RuntimeError):
    """The persisted execution evidence cannot be interpreted safely."""


_SCHEMA_VERSION = 11

# Compound protocol values retain their typed JSON representation. Scalar fields
# are ordinary SQL values so recovery queries can filter without decoding a journal.
_COMPOUND = {"terminal", "acknowledged_terminal", "invocations", "archive_task", "root_identity", "workspace", "stopped"}
_COLUMNS = """
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, acknowledged_terminal TEXT,
    invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL,
    workspace TEXT, workspace_bound INTEGER NOT NULL DEFAULT 0,
    execution_nonce TEXT, stopped TEXT,
    version INTEGER NOT NULL, coding_agent TEXT
"""


def _execution_values(record: ExecutionRecord) -> dict[str, Any]:
    values = record.model_dump(mode="json")
    values.setdefault("coding_agent", None)
    for key in _COMPOUND:
        if values[key] is not None:
            values[key] = json.dumps(values[key])
    return values


def save_execution(db: sqlite3.Connection, record: ExecutionRecord) -> None:
    values = _execution_values(record)
    db.execute(
        f"INSERT OR REPLACE INTO executions ({', '.join(values)}) "
        f"VALUES ({', '.join('?' for _ in values)})", tuple(values.values()),
    )


def _decode(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    for key in _COMPOUND:
        if data[key] is not None:
            data[key] = json.loads(data[key])
    return data


def read_execution(row: sqlite3.Row) -> ExecutionRecord:
    """Read the original evidence, including the root location at assignment time."""
    try:
        return ExecutionRecord.model_validate(_decode(row))
    except (TypeError, ValueError) as error:
        raise ExecutionStateError("invalid worker journal in SQLite") from error


def load_execution(
    db: sqlite3.Connection, flow_id: int, snapshot: ExecutionRecord | None = None,
) -> ExecutionRecord | None:
    row = db.execute("SELECT * FROM executions WHERE flow_id=?", (flow_id,)).fetchone()
    if snapshot is None:
        return read_execution(row) if row else None
    # Reuse a decoded snapshot only when all persisted evidence still matches.
    if row is None or dict(row) != _execution_values(snapshot):
        raise ExecutionStateError("execution journal changed during transition")
    return snapshot.model_copy(deep=True)


def _create_tables(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT NOT NULL, source TEXT NOT NULL)")
    db.execute("CREATE INDEX file_links_source ON file_links(source)")


def _initialize_v8(db: sqlite3.Connection, version: int) -> None:
    # The Ask branch also used version 6, with the v5 tables and no history yet.
    if version == 6 and not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name IN ('history_items','history_attachments')"
    ).fetchone():
        version = 5
    if version == 7:
        db.execute("DROP VIEW IF EXISTS session_items")
        db.execute("DROP INDEX IF EXISTS history_sessions")
        db.execute("DELETE FROM kv WHERE key GLOB 'attempt/[[]*,*]'")
    elif version == 6:
        for table in ("history_items", "history_attachments"):
            db.execute(f"ALTER TABLE {table} RENAME TO old_{table}")
    _create_history(db)
    if version in (6, 7):
        db.execute("DELETE FROM kv WHERE key GLOB 'history/recorded/*'")
    if version == 6:
        if db.execute("SELECT 1 FROM old_history_items GROUP BY flow_id,attempt_id "
                      "HAVING count(DISTINCT session_id)>1 LIMIT 1").fetchone():
            raise ExecutionStateError("conflicting history attempt")
        db.execute("INSERT INTO history_items SELECT flow_id,attempt_id,seq,source_key,item FROM old_history_items")
        db.execute("""INSERT INTO history_attachments SELECT flow_id,attempt_id,seq,position,name,media_type,handle,link
                      FROM old_history_attachments LEFT JOIN old_history_items USING(session_id,seq)""")
        db.execute("DROP TABLE old_history_attachments")
        db.execute("DROP TABLE old_history_items")


def _create_history(db: sqlite3.Connection) -> None:
    db.execute("""CREATE TABLE IF NOT EXISTS history_items (
        flow_id INTEGER NOT NULL, attempt_id INTEGER NOT NULL, seq INTEGER NOT NULL,
        source_key TEXT NOT NULL, item TEXT NOT NULL,
        PRIMARY KEY(flow_id, attempt_id, seq), UNIQUE(flow_id, attempt_id, source_key))""")
    db.execute("""CREATE TABLE IF NOT EXISTS history_attachments (
        flow_id INTEGER NOT NULL, attempt_id INTEGER NOT NULL, seq INTEGER NOT NULL,
        position INTEGER NOT NULL, name TEXT NOT NULL, media_type TEXT NOT NULL, handle TEXT NOT NULL, link TEXT NOT NULL,
        PRIMARY KEY(flow_id, attempt_id, seq, position),
        FOREIGN KEY(flow_id, attempt_id, seq) REFERENCES history_items ON DELETE CASCADE)""")
    db.execute("CREATE INDEX IF NOT EXISTS history_items_attempt_seq ON history_items(attempt_id,seq)")


def _upgrade_execution_storage(db: sqlite3.Connection) -> None:
    # Rebuild once, including pre-v5 selected_* fields, before discarding old evidence.
    try:
        for retire, acknowledged, archive in db.execute(
            "SELECT retire_after_ack, acknowledged, archive_task FROM executions WHERE retire_after_ack != 0"
        ):
            validate_retirement(retire, acknowledged, json.loads(archive) if archive is not None else None)
    except (TypeError, ValueError) as error:
        raise ExecutionStateError("journal retirement has no acknowledged archive") from error
    db.execute("DELETE FROM executions WHERE deleted!=0")
    db.execute("DROP INDEX IF EXISTS executions_active")
    db.execute("ALTER TABLE executions RENAME TO old_executions")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    try:
        for row in db.execute("SELECT * FROM old_executions"):
            data = _decode(row)
            del data["deleted"]
            save_execution(db, ExecutionRecord.model_validate(normalize_execution(data)))
    except (TypeError, ValueError) as error:
        raise ExecutionStateError("invalid worker journal in SQLite") from error
    db.execute("DROP TABLE old_executions")


_ROOT_IDENTITY = TypeAdapter(tuple[str, int, int])


def validate_worker_id(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise VcsVerificationError("workspace", "empty worker identity")
    return value


def read_inventory(
    rows: dict[str, str], owner: sqlite3.Row | None,
) -> tuple[tuple[str, bool] | None, dict[str, Workspace]]:
    """Consume the full workspace manifest using the same checks at upgrade and startup."""
    try:
        if owner is not None:
            validate_worker_id(owner[0])
        if not rows:
            return None, {}
        if owner is None:
            raise ValueError("missing worker identity")
        _ROOT_IDENTITY.validate_json(rows.pop(POOL_ROOT))
        raw = rows.pop(INFERENCE, None)
        name, identity = decode_inference(json.loads(raw)) if raw is not None else (None, None)
        entries = []
        for key, raw in rows.items():
            workspace = Workspace.model_validate_json(raw)
            if key != SLOTS + workspace.id:
                raise ValueError("workspace identity differs from its key")
            entries.append(workspace)
    except (KeyError, ValueError) as error:
        raise VcsVerificationError("workspace", "invalid workspace manifest") from error
    inference = (name, identity is not None) if name is not None else None
    return inference, index_workspaces(name, entries)


def _upgrade_inventory(db: sqlite3.Connection) -> None:
    rows = dict(db.execute("SELECT key,value FROM kv WHERE key GLOB 'workspace/*'"))
    owner = db.execute("SELECT value FROM kv WHERE key=?", (WORKER_ID,)).fetchone()
    try:
        for key, value in rows.items():
            if key == POOL_ROOT:
                continue
            raw = json.loads(value)
            entry = workspace_name(raw) if key == INFERENCE else normalize_slot(raw)
            if entry != raw:
                rows[key] = json.dumps(entry)
                db.execute("UPDATE kv SET value=? WHERE key=?", (rows[key], key))
        read_inventory(rows, owner)
    except (TypeError, ValueError, VcsVerificationError) as error:
        raise ExecutionStateError("invalid workspace manifest") from error


def _initialize(db: sqlite3.Connection) -> None:
    # Another connection may have finished migration while we waited for BEGIN IMMEDIATE.
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == _SCHEMA_VERSION:
        return
    if version == 0:
        _create_tables(db)
        _create_history(db)
    elif 3 <= version <= 10:
        if version == 3:
            # Preserve settled evidence outside the replayable terminal.
            db.execute("ALTER TABLE executions ADD COLUMN acknowledged_terminal TEXT")
            db.execute(
                "UPDATE executions SET acknowledged_terminal=terminal, terminal=NULL"
                " WHERE deleted=0 AND acknowledged=1 AND state='succeeded' AND archive_task IS NULL"
                " AND json_extract(terminal,'$.result.kind') IN ('coding','revision')"
            )
        if version < 8:
            _initialize_v8(db, version)
        if version < 9:
            # A settled pre-v70 Ask can still be the last journal entry at startup.
            db.execute(
                "UPDATE executions SET acknowledged_terminal=terminal, terminal=NULL"
                " WHERE deleted=0 AND acknowledged=1 AND state='succeeded' AND archive_task IS NULL"
                " AND acknowledged_terminal IS NULL AND json_extract(terminal,'$.result.kind')='ask'"
                " AND json_type(terminal,'$.result.output') IS NULL"
            )
        if 6 <= version < 10:
            migrate_history(db)
        _upgrade_execution_storage(db)
        _upgrade_inventory(db)
    else:
        raise RuntimeError("unsupported worker database version")
    db.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")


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
        db.execute("PRAGMA foreign_keys=ON")
        initialize = db.execute("PRAGMA user_version").fetchone()[0] != _SCHEMA_VERSION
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
