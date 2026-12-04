"""Private worker SQLite storage. Version zero is imported in a single transaction."""

import json
import os
import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from pydantic import JsonValue, TypeAdapter

from app.contracts.files import FileId
from app.worker.state.inventory import SKILL_LINKS, SKILL_VERSIONS, WorkspaceManifest
from app.worker.state.record import ExecutionRecord, JournalSelection, decode_journal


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
_LINKS = TypeAdapter(dict[FileId, dict[str, JsonValue]])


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


def _import_journals(db: sqlite3.Connection, root: Path) -> None:
    directory = root / "journals"
    legacy = root / "assignment-journal.json"
    if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
        raise ExecutionStateError("invalid worker journal directory")
    stat = root.stat()
    identity = str(root.resolve()), stat.st_dev, stat.st_ino
    selected = None
    paths = sorted(directory.iterdir()) if directory.exists() else []
    if legacy.exists() or legacy.is_symlink():
        paths.append(legacy)
    for path in paths:
        try:
            if path.is_symlink() or not path.is_file():
                raise ValueError("invalid journal file")
            if path.name == "current.json":
                selected = JournalSelection.model_validate_json(path.read_bytes()).flow_id
                continue
            if re.fullmatch(r"\.(?:flow-[1-9][0-9]*|current)\.json\.[a-z0-9_]{8}", path.name):
                continue
            record = decode_journal(path.read_text(), root_identity=identity)
            if path == legacy:
                if (selected is not None and selected != record.flow_id) or db.execute(
                    "SELECT 1 FROM executions WHERE flow_id=?", (record.flow_id,)
                ).fetchone():
                    raise ExecutionStateError("legacy worker journal conflicts with journals directory")
            elif path.name != f"flow-{record.flow_id}.json":
                raise ValueError("invalid journal filename")
            save_execution(db, record)
        except (OSError, ValueError) as error:
            raise ExecutionStateError(f"invalid worker journal at {path}") from error


def _initialize(db: sqlite3.Connection, root: Path) -> None:
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version == 2:
        return
    if version == 1:
        old = dict(db.execute("SELECT key,value FROM kv"))
        values = _split_legacy_keys(root, old)
        db.execute("DELETE FROM kv")
        save_values(db, values)
        db.execute("PRAGMA user_version=2")
        return
    if version != 0:
        raise RuntimeError("unsupported worker database version")
    db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    db.execute(f"CREATE TABLE executions ({_COLUMNS})")
    db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT, source TEXT NOT NULL)")
    db.execute("CREATE INDEX file_links_source ON file_links(source)")
    _import_journals(db, root)
    save_values(db, _split_legacy_keys(root, _read_legacy_kv(root)))
    _import_file_links(db, root)
    db.execute("PRAGMA user_version=2")


def _read_legacy_kv(root: Path) -> dict[str, str]:
    inference = root / "inference"
    if inference.is_symlink():
        raise ValueError("invalid inference directory")
    paths = [root / ".worker-id", root / "workspace-pool.json", *root.glob("skill-links-*.json")]
    if inference.is_dir():
        for slot in inference.iterdir():
            if slot.is_symlink():
                raise ValueError("invalid inference workspace")
            paths.append(slot / "skill-versions.json")
    records = {}
    for path in paths:
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise ValueError(f"invalid worker record at {path}")
        if path.exists():
            records[str(path.relative_to(root))] = path.read_text()
    return records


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


def _split_legacy_keys(root: Path, old: dict[str, str]) -> dict[str, str]:
    """Upgrade the authoritative v1 rows, including the implicit last-published skill pin."""
    values: dict[str, str] = {}
    if ".worker-id" in old:
        values[WORKER_ID] = old[".worker-id"].strip()
    for key, raw in old.items():
        if key == ".worker-id":
            continue
        if key == "workspace-pool.json":
            stat = root.stat()
            manifest = WorkspaceManifest.decode(
                raw, (str(root.resolve()), stat.st_dev, stat.st_ino), values.get(WORKER_ID)
            )
            values[WORKER_ID] = manifest.worker_id
            values[POOL_ROOT] = json.dumps(manifest.root_identity)
            if manifest.inference is not None:
                values[INFERENCE] = manifest.inference.model_dump_json()
            for slot in manifest.slots:
                values[SLOTS + slot.slot_id] = slot.model_dump_json()
        elif match := re.fullmatch(r"inference/([^/]+)/skill-versions\.json", key):
            for repo, sha in SKILL_VERSIONS.validate_json(raw).items():
                values[version_key(match[1], repo)] = sha
                values[latest_key(match[1])] = sha
        elif match := re.fullmatch(r"skill-links-([^/]+)\.json", key):
            for name, target in SKILL_LINKS.validate_json(raw).items():
                values[link_prefix(match[1]) + name] = target
        else:
            raise ValueError(f"unrecognized v1 worker key: {key}")
    return values


def _import_file_links(db: sqlite3.Connection, root: Path) -> None:
    links = root / "file-links.json"
    if links.is_symlink() or (links.exists() and not links.is_file()):
        raise ValueError("invalid file links")
    if links.exists():
        for handle, item in _LINKS.validate_json(links.read_bytes()).items():
            source = item.get("source", item)
            backend = item.get("backend") if "source" in item else None
            if not isinstance(source, dict) or ("source" in item and not isinstance(backend, str)):
                raise ValueError("invalid file registration")
            db.execute("INSERT INTO file_links VALUES (?, ?, ?)", (handle, backend, json.dumps(source, sort_keys=True)))


@contextmanager
def transaction(root: Path, *, write: bool = False) -> Iterator[sqlite3.Connection]:
    """Open one short transaction. A failed initial import is retried from preserved sources."""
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
            _initialize(db, root)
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
