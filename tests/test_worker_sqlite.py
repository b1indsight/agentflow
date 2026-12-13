import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from app.contracts.protocol import (
    Failed,
    HistoricalArchiveResult,
    Succeeded,
)
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import ExecutionStateError, KeyValue, transaction
from app.worker.state.execution import ExecutionState
from app.worker.state.file_links import FileLinks
from scripts.migrate_worker_storage import migrate
from tests.test_worker_session import _assignment


def test_mixed_worker_directory_imports_atomically_and_only_once(tmp_path: Path) -> None:
    # A bad last input must roll back even the journal and KV rows already imported.
    slot = "a" * 32
    inference = tmp_path / "inference" / slot
    inference.mkdir(parents=True)
    (tmp_path / ".worker-id").write_text("old-worker\n")
    receipt = f"skill-links-{slot}.json"
    (tmp_path / receipt).write_text('{"review": "/skills/review"}')
    versions = json.dumps({"org/skills": "b" * 40})
    (inference / "skill-versions.json").write_text(versions)
    repository_slot = "c" * 32
    binding = {"slot_id": repository_slot, "repository": "org/code", "flow_id": 3, "generation": 2}
    stat = tmp_path.stat()
    identity = [str(tmp_path.resolve()), stat.st_dev, stat.st_ino]
    journal = {
        "version": 5, "flow_id": 3, "job_id": 5, "assignment_token": "token", "state": "started",
        "root_identity": identity, "selected_repository": "org/code", "selected_workspace": repository_slot,
        "selected_generation": 2, "workspace": binding, "execution_nonce": "nonce",
        "stopped": {"request_id": "stop-1", "flow_id": 3, "job_id": 5, "assignment_token": "token",
                    "execution_nonce": "nonce"},
    }
    directory = tmp_path / "journals"
    directory.mkdir()
    (directory / "flow-3.json").write_text(json.dumps(journal))
    manifest = {
        "version": 3, "worker_id": "old-worker", "root_identity": journal["root_identity"],
        "inference": {"slot_id": slot},
        "slots": [{"slot_id": repository_slot, "repository": "org/code", "generation": 2, "binding": binding,
                   "relative_path": f"workspaces/org/code/{repository_slot}", "kind": "copy"}],
    }
    (tmp_path / "workspace-pool.json").write_text(json.dumps(manifest))
    links = tmp_path / "file-links.json"
    links.write_text("{")
    lock = WorkerRootLock(tmp_path, "old-worker")
    with pytest.raises(ValueError):
        migrate(tmp_path)
    assert not (tmp_path / "worker.sqlite3").exists()
    links.write_text(json.dumps({slot: {"backend": "codex", "source": {"path": "/old"}}}))
    migrate(tmp_path)
    lock.acquire()
    try:
        with pytest.raises(RuntimeError, match="already in use"):
            migrate(tmp_path)
        assert json.loads(KeyValue(tmp_path, f"workspace/slot/{repository_slot}").get() or "{}")["binding"] == binding
        assert json.loads(KeyValue(tmp_path, "workspace/inference").get() or "{}")["slot_id"] == slot
        assert json.loads(KeyValue(tmp_path, "workspace/root").get() or "null") == manifest["root_identity"]
        assert KeyValue(tmp_path, f"skill/version/{slot}/org/skills").get() == "b" * 40
        assert KeyValue(tmp_path, f"skill/link/{slot}/review").get() == "/skills/review"
        assert FileLinks(tmp_path).lookup(slot) == ("codex", {"path": "/old"})
        with transaction(tmp_path) as db:
            row = db.execute("SELECT * FROM executions WHERE flow_id=3").fetchone()
            assert row["job_id"] == journal["job_id"]
            assert json.loads(row["stopped"])["request_id"] == "stop-1"
            assert db.execute("PRAGMA user_version").fetchone()[0] == 5
        assert ExecutionState.scan(tmp_path) == [3]
        links.write_text("{}")
    finally:
        lock.release()
    with pytest.raises(FileExistsError):
        migrate(tmp_path)
    assert FileLinks(tmp_path).lookup(slot) == ("codex", {"path": "/old"})


@pytest.mark.parametrize("kind", ["coding", "revision"])
@pytest.mark.parametrize("acknowledged", [True, False])
def test_upgrade_only_retires_acknowledged_v42_receipts(tmp_path, kind, acknowledged):
    # The old worker retained its last result even after the controller archived the Flow.
    state = ExecutionState(tmp_path, 3)
    assignment = _assignment()
    state.record_received(assignment)
    receipt = {"type": "succeeded", "job_id": assignment.job_id, "assignment_token": assignment.assignment_token,
               "result": {"kind": kind, "session_id": "s", "last_message": "done", "exit_code": 0}}
    legacy_content = {"type": "succeeded", "result": receipt["result"]}
    digest = hashlib.sha256(json.dumps(legacy_content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    with transaction(tmp_path, write=True) as db:
        db.execute("ALTER TABLE executions DROP COLUMN acknowledged_terminal")
        db.execute("ALTER TABLE executions DROP COLUMN writer_boot")
        db.execute("PRAGMA user_version=3")
        db.execute("UPDATE executions SET state='succeeded',terminal=?,result_digest=?,acknowledged=?",
                   (json.dumps(receipt), digest, acknowledged))
    if not acknowledged:
        with pytest.raises(ExecutionStateError, match="invalid worker journal"):
            ExecutionState.scan(tmp_path)
        return
    assert ExecutionState.scan(tmp_path) == [3]
    record = state.load()
    assert record.terminal is None and record.acknowledged_terminal == receipt and record.result_digest == digest
    with pytest.raises(ExecutionStateError, match="settled assignment"):
        state.record_received(assignment)
    assert state.record_received(_assignment(job_id=6)).job_id == 6


def test_migrate_finished_archive_preserves_its_original_receipt(tmp_path: Path) -> None:
    archive = {"flow_id": 3, "attempt_id": 1, "repo": "org/code", "worker_id": "w",
               "delivery_version": 1, "repo_identity": "w:org/code"}
    terminal = Succeeded(job_id=5, assignment_token="token",
                         result=HistoricalArchiveResult.model_validate({**archive, "cleanup": "released"}))
    # SHA-256 stored by the pre-v41 journal for this archive result.
    digest = "0281e2e309adf751def7d0a519754be49b77eb98b04fe4ac89f2876f8175364a"
    stat = tmp_path.stat()
    directory = tmp_path / "journals"
    directory.mkdir()
    (directory / "flow-3.json").write_text(json.dumps({
        "version": 5, "flow_id": 3, "job_id": 5, "assignment_token": "token", "state": "succeeded",
        "root_identity": [str(tmp_path.resolve()), stat.st_dev, stat.st_ino], "archive_task": archive,
        "terminal": terminal.model_dump(mode="json"), "result_digest": digest,
    }))
    migrate(tmp_path)
    record = ExecutionState(tmp_path, 3).load()
    assert record is not None and record.terminal == terminal
    assert record.result_digest == digest


def test_concurrent_first_registrations_share_a_handle(tmp_path: Path) -> None:
    # Concurrent connections may both encounter a new database and the same source.
    with ThreadPoolExecutor(max_workers=4) as threads:
        handles = list(threads.map(
            lambda _: FileLinks(tmp_path).register("codex", {"inode": 123, "device": 42}), range(12)
        ))
    assert len(set(handles)) == 1


async def test_claim_writes_only_the_selected_slot(tmp_path: Path) -> None:
    # Once inventory exists, claiming one slot must never publish another slot
    # or rewrite shared pool metadata, even at intermediate filesystem checkpoints.
    from app.worker.execution.workspaces import RepositoryWorkspaces
    from tests.test_worker_workspaces import managed_seed

    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker", limit=2)
    _, target, sibling = await pool.provision("owner/repo")
    with transaction(root, write=True) as db:
        db.execute("CREATE TABLE writes (key TEXT)")
        for operation in ("INSERT", "UPDATE", "DELETE"):
            row = "old" if operation == "DELETE" else "new"
            db.execute(f"CREATE TRIGGER log_{operation} AFTER {operation} ON kv "
                       f"BEGIN INSERT INTO writes VALUES ({row}.key); END")
    await pool.claim("owner/repo", 1, target.workspace, target.generation,
                     base_branch="main", remote="origin", push_token=None)
    with transaction(root) as db:
        assert {row[0] for row in db.execute("SELECT key FROM writes")} == {
            "workspace/slot/" + target.workspace
        }
    assert pool.inventory()[-1] == sibling


def test_upgrade_keeps_acknowledged_lost_writer_until_host_reboot(tmp_path, monkeypatch):
    # v4 stored a normal Failed receipt even when children might still own the checkout.
    from app.domain.models import JobState

    state = ExecutionState(tmp_path, 3)
    state.record_received(_assignment())
    state.record_started()
    state.record_terminal(Failed(
        job_id=5, assignment_token="assignment-1", error="Worker lost the executor before it returned a result",
    ))
    state.acknowledge(5, JobState.FAILED)
    with transaction(tmp_path, write=True) as db:
        db.execute("ALTER TABLE executions DROP COLUMN writer_boot")
        db.execute("PRAGMA user_version=4")
    monkeypatch.setattr("app.worker.state.database.host_boot_id", lambda: "a" * 32)
    monkeypatch.setattr("app.worker.state.record.host_boot_id", lambda: None)
    assert state.load().writer_unconfirmed
    monkeypatch.setattr("app.worker.state.record.host_boot_id", lambda: "a" * 32)
    assert state.load().writer_unconfirmed
    monkeypatch.setattr("app.worker.state.record.host_boot_id", lambda: "b" * 32)
    assert not state.load().writer_unconfirmed
    assert state.record_received(_assignment(job_id=6)).job_id == 6


def test_imported_started_journal_can_prove_exit_after_reboot(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    state = ExecutionState(source, 3)
    state.record_received(_assignment())
    journal = state.record_started().model_dump(mode="json", exclude={"writer_boot"})
    stat = tmp_path.stat()
    journal["root_identity"] = [str(tmp_path.resolve()), stat.st_dev, stat.st_ino]
    (tmp_path / "journals").mkdir()
    (tmp_path / "journals/flow-3.json").write_text(json.dumps(journal))
    monkeypatch.setattr("app.worker.state.execution.host_boot_id", lambda: "a" * 32)
    monkeypatch.setattr("app.worker.state.record.host_boot_id", lambda: "a" * 32)
    migrate(tmp_path)
    imported = ExecutionState(tmp_path, 3)
    imported.record_lost_executor()
    assert imported.load().writer_unconfirmed
    monkeypatch.setattr("app.worker.state.record.host_boot_id", lambda: "b" * 32)
    assert not imported.load().writer_unconfirmed
