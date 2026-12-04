"""Offline import of a stopped worker's file-backed state into worker.sqlite3."""

import argparse
import json
import os
import re
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Literal, Self

from pydantic import BeforeValidator, Field, JsonValue, StrictInt, TypeAdapter, model_validator

from app.contracts.files import FileId
from app.contracts.protocol import ExecutionStopped, ProtocolModel
from app.contracts.receipts import LegacyTerminal, _LegacyHeader
from app.worker.execution.vcs import VcsVerificationError
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import (
    INFERENCE,
    POOL_ROOT,
    SLOTS,
    WORKER_ID,
    ExecutionStateError,
    latest_key,
    link_prefix,
    save_execution,
    save_values,
    transaction,
    version_key,
)
from app.worker.state.inventory import SKILL_COMMIT, SKILL_LINKS, WorkspaceManifest
from app.worker.state.record import ExecutionRecord, _RecordFields

_LINKS = TypeAdapter(dict[FileId, dict[str, JsonValue]])
_SKILL_VERSIONS = TypeAdapter(dict[str, Annotated[str, Field(pattern=rf"^{SKILL_COMMIT.pattern}$")]])
_JSON = TypeAdapter(dict[str, JsonValue])
_INTEGER = TypeAdapter(StrictInt)


class JournalSelection(ProtocolModel):
    """Legacy selection evidence, validated only during locked layout migration."""

    flow_id: StrictInt = Field(gt=0)


class LegacyStopped(ExecutionStopped, _LegacyHeader):
    type: Literal["execution_stopped"]

    def receipt(self) -> ExecutionStopped:
        return ExecutionStopped(
            request_id=self.request_id,
            flow_id=self.flow_id,
            job_id=self.job_id,
            assignment_token=self.assignment_token,
            execution_nonce=self.execution_nonce,
        )


class _LegacyRecord(_RecordFields):
    version: Annotated[Literal[4], BeforeValidator(_INTEGER.validate_python)]
    terminal: LegacyTerminal | None = None
    stopped: LegacyStopped | None = None

    @model_validator(mode="after")
    def _receipt_versions(self) -> Self:
        if (
            self.terminal is not None
            and self.stopped is not None
            and self.terminal.protocol_version != self.stopped.protocol_version
        ):
            raise ValueError("mixed journal receipt versions")
        return self

    def current(self) -> ExecutionRecord:
        # Explicit projection preserves every execution field and strips only the validated
        # historical receipt header. No unknown data is discarded to make validation pass.
        return ExecutionRecord(
            job_id=self.job_id,
            flow_id=self.flow_id,
            assignment_token=self.assignment_token,
            state=self.state,
            result_digest=self.result_digest,
            terminal=self.terminal.terminal() if self.terminal is not None else None,
            revision_phase=self.revision_phase,
            fallback_consumed=self.fallback_consumed,
            invocations=self.invocations,
            archive_task=self.archive_task,
            root_identity=self.root_identity,
            acknowledged=self.acknowledged,
            retire_after_ack=self.retire_after_ack,
            cleanup_verified=self.cleanup_verified,
            workspace=self.workspace,
            selected_repository=self.selected_repository,
            selected_workspace=self.selected_workspace,
            selected_generation=self.selected_generation,
            execution_nonce=self.execution_nonce,
            stopped=self.stopped.receipt() if self.stopped is not None else None,
        )


def decode_journal(raw: str, *, root_identity: tuple[str, int, int]) -> ExecutionRecord:
    """Validate an existing v4/v5 record without changing its bytes or retirement state."""
    data = _JSON.validate_json(raw)
    version = data.get("version")
    if type(version) is not int:
        raise ValueError("journal version must be an explicit integer")
    if version == 5:
        record = ExecutionRecord.model_validate(data)
    elif version == 4:
        record = _LegacyRecord.model_validate(data).current()
    else:
        raise ValueError("unsupported worker journal version")
    if record.root_identity != root_identity:
        raise ValueError("worker journal belongs to another worker root")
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


def _read_file(path: Path) -> str | None:
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError(f"invalid worker record at {path}")
    return path.read_text() if path.exists() else None


def _import_kv(db: sqlite3.Connection, root: Path) -> None:
    values: dict[str, str] = {}
    worker_id = _read_file(root / ".worker-id")
    if worker_id is not None:
        values[WORKER_ID] = worker_id.strip()
    raw = _read_file(root / "workspace-pool.json")
    if raw is not None:
        stat = root.stat()
        try:
            manifest = WorkspaceManifest.model_validate_json(raw)
        except ValueError as error:
            raise VcsVerificationError("workspace", "invalid workspace manifest") from error
        manifest.validate_owner((str(root.resolve()), stat.st_dev, stat.st_ino), values.get(WORKER_ID))
        values[WORKER_ID] = manifest.worker_id
        values[POOL_ROOT] = json.dumps(manifest.root_identity)
        if manifest.inference is not None:
            values[INFERENCE] = manifest.inference.model_dump_json()
        for slot in manifest.slots:
            values[SLOTS + slot.slot_id] = slot.model_dump_json()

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
    save_values(db, values)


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
