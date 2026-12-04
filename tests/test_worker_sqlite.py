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
        assert json.loads(KeyValue(tmp_path, "workspace/root").get() or "null") == manifest["root_identity"]
        assert KeyValue(tmp_path, f"skill/version/{slot}/org/skills").get() == "b" * 40
        assert KeyValue(tmp_path, f"skill/link/{slot}/review").get() == "/skills/review"
        assert FileLinks(tmp_path).lookup(slot) == (None, {"path": "/old"})
        with transaction(tmp_path) as db:
            row = db.execute("SELECT * FROM executions WHERE flow_id=3").fetchone()
            assert row["job_id"] == journal["job_id"]
            assert json.loads(row["stopped"])["request_id"] == "stop-1"
            assert db.execute("PRAGMA user_version").fetchone()[0] == 2
        assert ExecutionState.scan(tmp_path) == [3]
        KeyValue(tmp_path, f"skill/link/{slot}/review").delete()
        links.write_text("{}")
    finally:
        lock.release()
    assert KeyValue(tmp_path, f"skill/link/{slot}/review").get() is None
    assert FileLinks(tmp_path).lookup(slot) == (None, {"path": "/old"})


def test_concurrent_first_registrations_share_a_handle(tmp_path: Path) -> None:
    # Concurrent connections may both encounter a new database and the same source.
    with ThreadPoolExecutor(max_workers=4) as threads:
        handles = list(threads.map(
            lambda _: FileLinks(tmp_path).register("codex", {"inode": 123, "device": 42}), range(12)
        ))
    assert len(set(handles)) == 1
    assert not (tmp_path / "file-links.json").exists()


def test_v1_upgrade_rolls_back_and_keeps_authoritative_rows(tmp_path: Path) -> None:
    # A v1 worker can have newer pins than its legacy files. Interrupt the actual
    # rewrite after deletion, then retry from the same authoritative SQLite rows.
    import sqlite3
    from contextlib import closing

    from app.worker.state.database import SkillLinks

    handle = FileLinks(tmp_path).register("codex", {"path": "/kept"})
    slot = "a" * 32
    versions = {"org/z": "e" * 40, "org/a": "f" * 40}
    repository_slot = "b" * 32
    binding = {"slot_id": repository_slot, "repository": "org/code", "flow_id": 9, "generation": 2}
    repo = {"slot_id": repository_slot, "repository": "org/code", "generation": 2, "binding": binding,
            "relative_path": "workspaces/org/code/" + repository_slot, "kind": "copy",
            "release_job_id": 7, "release_assignment_token": "release-token"}
    stat = tmp_path.stat()
    pool = {"version": 3, "worker_id": "live-worker", "root_identity": [str(tmp_path.resolve()), stat.st_dev, stat.st_ino],
            "inference": {"slot_id": slot}, "slots": [repo]}
    old = {
        "workspace-pool.json": json.dumps(pool),
        ".worker-id": "live-worker\n",
        f"inference/{slot}/skill-versions.json": json.dumps(versions),
        f"skill-links-{slot}.json": '{"lint":"/lint","review":"/review"}',
    }
    (tmp_path / ".worker-id").write_text("obsolete-worker")
    with closing(sqlite3.connect(tmp_path / "worker.sqlite3")) as db, db:
        db.executemany("INSERT INTO kv VALUES (?,?)", old.items())
        db.execute("PRAGMA user_version=1")
        db.execute("""CREATE TRIGGER interrupt BEFORE INSERT ON kv WHEN new.key='worker/id'
                      BEGIN SELECT RAISE(ABORT,'interrupted'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="interrupted"):
        KeyValue(tmp_path, "worker/id").get()
    with closing(sqlite3.connect(tmp_path / "worker.sqlite3")) as db, db:
        assert dict(db.execute("SELECT key,value FROM kv")) == old
        assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        db.execute("DROP TRIGGER interrupt")
    assert KeyValue(tmp_path, "worker/id").get() == "live-worker"
    saved = json.loads(KeyValue(tmp_path, f"workspace/slot/{repository_slot}").get() or "{}")
    assert saved["binding"] == binding and saved["release_assignment_token"] == "release-token"
    assert json.loads(KeyValue(tmp_path, "workspace/inference").get() or "{}")["slot_id"] == slot
    assert KeyValue(tmp_path, f"skill/latest/{slot}").get() == versions["org/a"]
    assert KeyValue(tmp_path, f"skill/version/{slot}/org/z").get() == versions["org/z"]
    links = SkillLinks(tmp_path, slot)
    links.update({"lint": "/new-lint"})
    assert links.entries() == {"lint": "/new-lint", "review": "/review"}
    assert FileLinks(tmp_path).lookup(handle) == ("codex", {"path": "/kept"})
    with transaction(tmp_path) as db:
        assert not (old.keys() & dict(db.execute("SELECT key,value FROM kv")).keys())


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
