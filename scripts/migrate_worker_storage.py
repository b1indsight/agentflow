"""Offline import of a stopped worker's file-backed state into worker.sqlite3."""

import argparse
import json
import os
import re
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, Field, JsonValue, TypeAdapter

from app.contracts.files import FileId
from app.domain.vcs import CommitSha
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import (
    INFERENCE,
    POOL_ROOT,
    SLOTS,
    WORKER_ID,
    ExecutionStateError,
    KeyValue,
    save_execution,
    transaction,
    validate_worker_id,
)
from app.worker.state.inventory import Workspace, decode_inference, index_workspaces
from app.worker.state.legacy import normalize_execution, normalize_slot, workspace_name
from app.worker.state.record import ExecutionRecord
from app.worker.workspace.skill import (
    SKILL_LINKS,
    latest_key,
    link_prefix,
    version_key,
)
from app.worker.workspace.vcs import VcsVerificationError


class _LegacyManifest(BaseModel, extra="forbid"):
    version: Literal[3] = 3
    worker_id: str
    root_identity: tuple[str, int, int]
    inference: dict[str, JsonValue] | None = None
    slots: list[Annotated[Workspace, BeforeValidator(normalize_slot)]] = Field(default_factory=list)


class FileRegistration(BaseModel, extra="forbid"):
    backend: str
    source: dict[str, JsonValue]


_LINKS = TypeAdapter(dict[FileId, FileRegistration])
_SKILL_VERSIONS = TypeAdapter(dict[str, CommitSha])


def _import_journals(db: sqlite3.Connection, root: Path) -> None:
    directory = root / "journals"
    legacy = root / "assignment-journal.json"
    if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
        raise ExecutionStateError("invalid worker journal directory")
    stat = root.stat()
    identity = str(root.resolve()), stat.st_dev, stat.st_ino
    paths = sorted(directory.iterdir()) if directory.exists() else []
    if legacy.exists() or legacy.is_symlink():
        raise ExecutionStateError(f"unsupported single-file worker journal at {legacy}")
    for path in paths:
        try:
            if path.is_symlink() or not path.is_file():
                raise ValueError("invalid journal file")
            if re.fullmatch(r"\.flow-[1-9][0-9]*\.json\.[a-z0-9_]{8}", path.name):
                continue
            record = ExecutionRecord.model_validate(normalize_execution(json.loads(path.read_bytes())))
            if "version" not in record.model_fields_set or record.root_identity != identity:
                raise ValueError("missing journal version or incorrect root identity")
            if path.name != f"flow-{record.flow_id}.json":
                raise ValueError("invalid journal filename")
            save_execution(db, record)
        except (OSError, ValueError) as error:
            raise ExecutionStateError(f"invalid worker journal at {path}") from error


def _read_file(path: Path) -> str | None:
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError(f"invalid worker record at {path}")
    return path.read_text() if path.exists() else None


def _import_kv(db: sqlite3.Connection, root: Path) -> None:
    values: dict[str, str] = {}
    worker_id = _read_file(root / ".worker-id")
    if worker_id is not None:
        values[WORKER_ID] = validate_worker_id(worker_id.strip())
    raw = _read_file(root / "workspace-pool.json")
    if raw is not None:
        stat = root.stat()
        try:
            manifest = _LegacyManifest.model_validate_json(raw)
            inference_id = None
            if manifest.inference is not None:
                inference_id, identity = decode_inference(workspace_name(manifest.inference))
                values[INFERENCE] = json.dumps({"workspace": inference_id, "directory_identity": identity})
        except ValueError as error:
            raise VcsVerificationError("workspace", "invalid workspace manifest") from error
        if manifest.root_identity != (str(root.resolve()), stat.st_dev, stat.st_ino):
            raise VcsVerificationError("workspace", "workspace manifest belongs to another root")
        if WORKER_ID in values and values[WORKER_ID] != manifest.worker_id:
            raise VcsVerificationError("workspace", "workspace manifest belongs to another worker")
        values[WORKER_ID] = validate_worker_id(manifest.worker_id)
        values[POOL_ROOT] = json.dumps(manifest.root_identity)
        for workspace in index_workspaces(inference_id, manifest.slots).values():
            values[SLOTS + workspace.id] = workspace.model_dump_json()

    inference = root / "inference"
    if inference.is_symlink() or (inference.exists() and not inference.is_dir()):
        raise ValueError("invalid inference directory")
    if inference.is_dir():
        for directory in inference.iterdir():
            if directory.is_symlink():
                raise ValueError("invalid inference workspace")
            versions = _read_file(directory / "skill-versions.json")
            if versions is not None:
                for repo, sha in _SKILL_VERSIONS.validate_json(versions).items():
                    values[version_key(directory.name, repo)] = sha
                    values[latest_key(directory.name)] = sha

    for path in root.glob("skill-links-*.json"):
        links = _read_file(path)
        slot_id = path.stem.removeprefix("skill-links-")
        if links is not None:
            for name, target in SKILL_LINKS.validate_json(links).items():
                values[link_prefix(slot_id) + name] = target
    KeyValue.set_many(db, values)


def _import_file_links(db: sqlite3.Connection, root: Path) -> None:
    links = root / "file-links.json"
    if links.is_symlink() or (links.exists() and not links.is_file()):
        raise ValueError("invalid file links")
    if links.exists():
        for handle, item in _LINKS.validate_json(links.read_bytes()).items():
            db.execute("INSERT INTO file_links VALUES (?, ?, ?)",
                       (handle, item.backend, json.dumps(item.source, sort_keys=True)))


def migrate(root: Path) -> None:
    """Import the original root in place and publish the complete database exactly once."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError("expected an existing worker root directory")
    lock = WorkerRootLock(root)
    lock.acquire()
    try:
        target = root / "worker.sqlite3"
        if target.exists() or target.is_symlink():
            raise FileExistsError(f"database already exists: {target}")
        with TemporaryDirectory(dir=root) as staging:
            with transaction(Path(staging), write=True) as db:
                _import_journals(db, root)
                _import_kv(db, root)
                _import_file_links(db, root)
            # Publish only after commit. A concurrent creator can never be overwritten.
            os.link(Path(staging) / target.name, target)
    finally:
        lock.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker_root", type=Path, help="original directory used by the stopped worker")
    try:
        migrate(parser.parse_args().worker_root)
    except (OSError, RuntimeError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
