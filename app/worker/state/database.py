"""Private worker SQLite storage. Version zero is imported in a single transaction."""

import json
import os
import re
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from pydantic_core import to_json

from app.contracts.conversation import (
    MAX_HISTORY_CONTENT,
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    Attachment,
    ConversationContent,
    HistoryItem,
)
from app.worker.history_redaction import (
    FILE_URL,
    local_attachment,
    redact_history_field,
    redact_history_text,
    unsafe_call_id,
)
from app.worker.state.record import ExecutionRecord


class ExecutionStateError(RuntimeError):
    """The persisted execution evidence cannot be interpreted safely."""


_SCHEMA_VERSION = 10

# Compound protocol values retain their typed JSON representation. Scalar fields
# are ordinary SQL values so recovery queries can filter without decoding a journal.
_COMPOUND = {"terminal", "acknowledged_terminal", "invocations", "archive_task", "root_identity", "workspace", "stopped"}
_COLUMNS = """
    flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
    state TEXT NOT NULL, result_digest TEXT, terminal TEXT, acknowledged_terminal TEXT, revision_phase TEXT,
    fallback_consumed INTEGER NOT NULL, invocations TEXT NOT NULL, archive_task TEXT,
    root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL, retire_after_ack INTEGER NOT NULL,
    cleanup_verified INTEGER NOT NULL, workspace TEXT, workspace_bound INTEGER NOT NULL DEFAULT 0,
    execution_nonce TEXT, stopped TEXT,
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


def read_execution(row: sqlite3.Row) -> ExecutionRecord:
    """Read the original evidence, including the root location at assignment time."""
    data = dict(row)
    del data["deleted"]  # Storage metadata is separate from execution evidence.
    try:
        for key in _COMPOUND:
            if data[key] is not None:
                data[key] = json.loads(data[key])
        return ExecutionRecord.model_validate(data)
    except (TypeError, ValueError) as error:
        raise ExecutionStateError("invalid worker journal in SQLite") from error


def _migrate_v4_to_v5(db: sqlite3.Connection) -> None:
    columns = {row["name"] for row in db.execute("PRAGMA table_info(executions)")}
    if "workspace_bound" not in columns:
        db.execute("ALTER TABLE executions ADD COLUMN workspace_bound INTEGER NOT NULL DEFAULT 0")
    if "selected_workspace" in columns:
        for row in db.execute(
            "SELECT flow_id, workspace, selected_repository, selected_workspace, selected_generation FROM executions"
        ).fetchall():
            raw = json.loads(row["workspace"]) if row["workspace"] is not None else None
            if raw is not None:
                if "slot_id" in raw and "workspace" not in raw:
                    raw["workspace"] = raw.pop("slot_id")
                db.execute(
                    "UPDATE executions SET workspace=?, workspace_bound=1 WHERE flow_id=?",
                    (json.dumps(raw), row["flow_id"]),
                )
            elif (
                row["selected_workspace"] is not None
                and row["selected_repository"] is not None
                and row["selected_generation"] is not None
            ):
                normalized = {
                    "workspace": row["selected_workspace"],
                    "repository": row["selected_repository"],
                    "generation": row["selected_generation"],
                    "flow_id": row["flow_id"],
                }
                db.execute(
                    "UPDATE executions SET workspace=?, workspace_bound=0 WHERE flow_id=?",
                    (json.dumps(normalized), row["flow_id"]),
                )
        for column in ("selected_repository", "selected_workspace", "selected_generation"):
            if column in columns:
                db.execute(f"ALTER TABLE executions DROP COLUMN {column}")
    db.execute("PRAGMA user_version=5")


def _initialize_v5(db: sqlite3.Connection) -> None:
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
        db.execute("PRAGMA user_version=4")
        version = 4
    if version == 4:
        _migrate_v4_to_v5(db)
        return
    if version != 0:
        raise RuntimeError("unsupported worker database version")
    db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    db.execute("CREATE INDEX executions_active ON executions(flow_id) WHERE deleted=0")
    db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT NOT NULL, source TEXT NOT NULL)")
    db.execute("CREATE INDEX file_links_source ON file_links(source)")
    db.execute("PRAGMA user_version=5")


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
    elif version != 5:
        _initialize_v5(db)
    db.execute("""CREATE TABLE IF NOT EXISTS history_items (
        flow_id INTEGER NOT NULL, attempt_id INTEGER NOT NULL, seq INTEGER NOT NULL,
        source_key TEXT NOT NULL, item TEXT NOT NULL,
        PRIMARY KEY(flow_id, attempt_id, seq), UNIQUE(flow_id, attempt_id, source_key))""")
    db.execute("""CREATE TABLE IF NOT EXISTS history_attachments (
        flow_id INTEGER NOT NULL, attempt_id INTEGER NOT NULL, seq INTEGER NOT NULL,
        position INTEGER NOT NULL, name TEXT NOT NULL, media_type TEXT NOT NULL, handle TEXT NOT NULL, link TEXT NOT NULL,
        PRIMARY KEY(flow_id, attempt_id, seq, position),
        FOREIGN KEY(flow_id, attempt_id, seq) REFERENCES history_items ON DELETE CASCADE)""")
    db.execute("CREATE INDEX history_items_attempt_seq ON history_items(attempt_id,seq)")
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


_LEGACY_LINK = re.compile(r"attachment:[0-9]+|" + FILE_URL.pattern)


def decode_history_item(raw: bytes) -> HistoryItem:
    """Separate SQLite-only metadata before validating the public history contract."""
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise TypeError("invalid history item")
    anonymous = data.pop("anonymous_id", None)
    if anonymous is not None and (not isinstance(anonymous, str) or not re.fullmatch("[0-9a-f]{64}", anonymous)):
        raise ValueError("invalid anonymous call ID")
    item = HistoryItem.model_validate(data)
    item._anonymous_id = anonymous
    return item


def encode_history_item(item: HistoryItem, *, original: str | None = None) -> tuple[bytes, list[Attachment]]:
    """Serialize once before the write lock. Only persisted links keep private associations."""
    item.content.check_history_limit()
    refs = item._attachments
    if refs:
        used = {match.group() for match in FILE_URL.finditer(item.content.text)}
        refs = [ref for ref in refs if ref.link in used]
    if anonymous := item.anonymous_id:
        return to_json(dict(item.model_dump(), anonymous_id=anonymous)), refs
    return (original or item.model_dump_json()).encode(), refs


def _upgrade_record(raw: str, refs: list[Attachment]) -> tuple[bytes, list[Attachment]]:
    """Adapt legacy fields to the converter's rules, preserving unchanged JSON bytes."""
    data = json.loads(raw)
    if "content" not in data:
        return raw.encode(), refs
    item = HistoryItem.model_validate(data)
    converted = item.model_copy(deep=True)
    if converted.timestamp:
        converted.timestamp = redact_history_field(converted.timestamp, limit=MAX_HISTORY_TIMESTAMP)
    if unsafe_call_id(converted.call_id):
        converted.call_id = None
        converted.content = ConversationContent(text=converted.kind)
    else:
        content = converted.content
        if content.name:
            content.name = redact_history_field(content.name, limit=MAX_HISTORY_TOOL_FIELD)
        if content.arguments:
            content.arguments = redact_history_field(content.arguments)
        content.text = redact_history_text(content.text)
    text = converted.content.text
    links = {ref.link: local_attachment(ref.handle, ref.name, ref.media_type, text)
             for ref in refs if _LEGACY_LINK.fullmatch(ref.link)}

    # One compact marker can occur thousands of times in a valid old row.
    remaining = MAX_HISTORY_CONTENT - converted.content.byte_size()

    def resolve(match: re.Match[str]) -> str:
        nonlocal remaining
        marker = match.group()
        if marker in links:
            url = links[marker].link
            growth = len(url) - len(marker)  # Both representations are ASCII.
            if growth <= remaining:
                remaining -= growth
                return url
            return "[file]"
        return marker if marker.startswith("attachment:") else "[file]"

    converted.content.text = _LEGACY_LINK.sub(resolve, text)
    converted._attachments = list(links.values())
    return encode_history_item(converted, original=raw if converted == item else None)


def insert_history_row(db: sqlite3.Connection, flow: int, attempt: int, offset: int,
                       key: str, raw: bytes, refs: list[Attachment]) -> int:
    """Store the measured UTF-8 bytes as SQLite text, with the same offset for every attachment."""
    db.execute("INSERT INTO history_items VALUES (?,?,?,?,CAST(? AS TEXT))", (flow, attempt, offset, key, raw))
    for position, ref in enumerate(refs):
        db.execute("INSERT INTO history_attachments VALUES (?,?,?,?,?,?,?,?)",
                   (flow, attempt, offset, position, ref.name, ref.media_type, ref.handle, ref.link))
    return offset + len(raw) + 1


def _index_jsonl(db: sqlite3.Connection, version: int) -> None:
    """Rebuild both keys from finalized JSON, staging old keys to avoid collisions."""
    # Both writers used v9. Main appended at previous seq + 1 (first row 1).
    # The byte writer used the previous *original* JSONL end (first row 0).
    # A revision can switch writers inside an attempt. Classify before rewriting.
    db.execute("""
        CREATE TEMP TABLE old_items AS
        WITH positions AS (
            SELECT flow_id, attempt_id, seq,
                   ? = 9 AND seq = lag(seq + length(CAST(item AS BLOB)) + 1, 1, 0)
                       OVER (PARTITION BY flow_id, attempt_id ORDER BY seq) AS finalized
            FROM history_items
        )
        SELECT h.*, p.finalized FROM history_items h JOIN positions p USING(flow_id,attempt_id,seq)
        WHERE (flow_id,attempt_id) IN (SELECT flow_id,attempt_id FROM positions WHERE NOT finalized)
    """, (version,))
    db.execute("CREATE TEMP TABLE old_refs AS SELECT * FROM history_attachments "
               "WHERE (flow_id,attempt_id) IN (SELECT flow_id,attempt_id FROM old_items)")
    db.execute("CREATE INDEX old_refs_lookup ON old_refs(flow_id,attempt_id,seq,position)")
    db.execute("DELETE FROM history_attachments WHERE (flow_id,attempt_id) IN (SELECT flow_id,attempt_id FROM old_items)")
    db.execute("DELETE FROM history_items WHERE (flow_id,attempt_id) IN (SELECT flow_id,attempt_id FROM old_items)")
    previous = None
    offset = 0
    rows = db.execute("SELECT * FROM old_items ORDER BY flow_id,attempt_id,seq")
    for flow, attempt, seq, key, raw, finalized in rows:
        if previous != (flow, attempt):
            previous = flow, attempt
            offset = 0
        refs = [Attachment(*row) for row in db.execute(
            "SELECT handle,name,media_type,link FROM old_refs WHERE flow_id=? AND attempt_id=? AND seq=? "
            "ORDER BY position", (flow, attempt, seq),
        )]
        record = (raw.encode(), refs) if finalized else _upgrade_record(raw, refs)
        offset = insert_history_row(db, flow, attempt, offset, key, *record)
    db.execute("DROP TABLE old_refs")
    db.execute("DROP TABLE old_items")


def _initialize(db: sqlite3.Connection) -> None:
    # Another connection may have finished migration while we waited for BEGIN IMMEDIATE.
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == _SCHEMA_VERSION:
        return
    if version not in (8, 9):
        _initialize_v8(db, version)
    # A settled pre-v70 Ask can still be the last journal entry at startup.
    db.execute(
        "UPDATE executions SET acknowledged_terminal=terminal, terminal=NULL"
        " WHERE deleted=0 AND acknowledged=1 AND state='succeeded' AND archive_task IS NULL"
        " AND acknowledged_terminal IS NULL AND json_extract(terminal,'$.result.kind')='ask'"
        " AND json_type(terminal,'$.result.output') IS NULL"
    )
    if version in (6, 7, 8, 9):
        _index_jsonl(db, version)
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
