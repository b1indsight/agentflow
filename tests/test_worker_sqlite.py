import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from app.worker.runtime import WorkerRootLock
from app.worker.state.database import KeyValue, transaction
from app.worker.state.execution import ExecutionState
from app.worker.state.file_links import FileLinks
from tests.test_worker_session import _previous_journal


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
    journal = _previous_journal(tmp_path, stopped=True)
    (tmp_path / "assignment-journal.json").write_text(json.dumps(journal))
    manifest = {"version": 3, "worker_id": "old-worker", "root_identity": journal["root_identity"]}
    (tmp_path / "workspace-pool.json").write_text(json.dumps(manifest))
    links = tmp_path / "file-links.json"
    links.write_text("{")
    lock = WorkerRootLock(tmp_path, "old-worker")
    with pytest.raises(ValueError):
        lock.acquire()
    links.write_text(json.dumps({slot: {"path": "/old"}}))
    lock.acquire()
    try:
        assert json.loads(KeyValue(tmp_path, "workspace-pool.json").get() or "{}") == manifest
        assert KeyValue(tmp_path, f"inference/{slot}/skill-versions.json").get() == versions
        assert KeyValue(tmp_path, receipt).get() == '{"review": "/skills/review"}'
        assert FileLinks(tmp_path).lookup(slot) == (None, {"path": "/old"})
        with transaction(tmp_path) as db:
            row = db.execute("SELECT * FROM executions WHERE flow_id=3").fetchone()
            assert row["job_id"] == journal["job_id"]
            assert json.loads(row["stopped"])["request_id"] == "stop-1"
            assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        assert ExecutionState.scan(tmp_path) == [3]
        KeyValue(tmp_path, receipt).delete()
        links.write_text("{}")
    finally:
        lock.release()
    assert KeyValue(tmp_path, receipt).get() is None
    assert FileLinks(tmp_path).lookup(slot) == (None, {"path": "/old"})


def test_concurrent_first_registrations_share_a_handle(tmp_path: Path) -> None:
    # Concurrent connections may both encounter a new database and the same source.
    with ThreadPoolExecutor(max_workers=4) as threads:
        handles = list(threads.map(
            lambda _: FileLinks(tmp_path).register("codex", {"inode": 123, "device": 42}), range(12)
        ))
    assert len(set(handles)) == 1
    assert not (tmp_path / "file-links.json").exists()
