import asyncio
import hashlib
import json
from pathlib import Path

import pytest

from app.contracts.protocol.execution import HistoricalArchiveResult, Succeeded, terminal_digest
from app.worker.errors import VcsVerificationError
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import ExecutionStateError, KeyValue, transaction
from app.worker.state.execution import ExecutionState
from app.worker.transfer import WorkerFileService
from scripts.migrate_worker_storage import migrate
from tests.wire import assignment_args
from tests.worker_storage import prepare_workspace


def test_mixed_worker_directory_imports_atomically_and_only_once(tmp_path: Path) -> None:
    # A bad last input must roll back even the journal and KV rows already imported.
    files = WorkerFileService(tmp_path, lambda: pytest.fail("workspace accessed"))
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
        migrated_slot = json.loads(KeyValue(tmp_path, f"workspace/slot/{repository_slot}").get() or "{}")
        assert migrated_slot["workspace"] == repository_slot and migrated_slot["flow_id"] == 3
        assert "binding" not in migrated_slot and "slot_id" not in migrated_slot
        assert json.loads(KeyValue(tmp_path, "workspace/inference").get() or "{}")["workspace"] == slot
        assert json.loads(KeyValue(tmp_path, "workspace/root").get() or "null") == manifest["root_identity"]
        assert KeyValue(tmp_path, f"skill/version/{slot}/org/skills").get() == "b" * 40
        assert KeyValue(tmp_path, f"skill/link/{slot}/review").get() == "/skills/review"
        assert files._lookup(slot) == ("codex", {"path": "/old"})
        with transaction(tmp_path) as db:
            row = db.execute("SELECT * FROM executions WHERE flow_id=3").fetchone()
            assert row["job_id"] == journal["job_id"]
            assert json.loads(row["stopped"])["request_id"] == "stop-1"
            assert db.execute("PRAGMA user_version").fetchone()[0] == 10
        assert ExecutionState.scan(tmp_path) == [3]
        links.write_text("{}")
    finally:
        lock.release()
    with pytest.raises(FileExistsError):
        migrate(tmp_path)
    assert files._lookup(slot) == ("codex", {"path": "/old"})


@pytest.mark.parametrize(("conflict", "message"), [
    ("inference", "duplicate workspace"),
    ("repository", "duplicate workspace"),
    ("flow", "multiple workspace bindings"),
    ("path", "invalid workspace manifest path"),
])
def test_legacy_inventory_conflicts_prevent_publication(tmp_path: Path, conflict: str, message: str) -> None:
    stat = tmp_path.stat()
    slots = [
        {"workspace": key, "repository": "org/code", "kind": "copy", "generation": 1,
         "flow_id": i, "relative_path": f"workspaces/org/code/{key}"}
        for i, key in enumerate(("a" * 32, "b" * 32), 1)
    ]
    if conflict == "flow":
        slots[1]["flow_id"] = slots[0]["flow_id"]
    if conflict == "repository":
        slots[1].update(workspace=slots[0]["workspace"], relative_path=slots[0]["relative_path"], generation=2)
    if conflict == "path":
        slots[1]["relative_path"] = slots[0]["relative_path"]
    (tmp_path / "workspace-pool.json").write_text(json.dumps({
        "version": 3, "worker_id": "worker", "slots": slots,
        "root_identity": [str(tmp_path.resolve()), stat.st_dev, stat.st_ino],
        "inference": {"slot_id": ("a" if conflict == "inference" else "c") * 32},
    }))
    with pytest.raises(VcsVerificationError, match=message):
        migrate(tmp_path)
    assert not (tmp_path / "worker.sqlite3").exists()


@pytest.mark.parametrize("kind", ["coding", "revision"])
@pytest.mark.parametrize("acknowledged", [True, False])
def test_upgrade_only_retires_acknowledged_v42_receipts(tmp_path, kind, acknowledged):
    # The old worker retained its last result even after the controller archived the Flow.
    state = ExecutionState(tmp_path, 3)
    assignment = assignment_args()
    state.record_received(assignment)
    receipt = {"type": "succeeded", "job_id": assignment.job_id, "assignment_token": assignment.assignment_token,
               "result": {"kind": kind, "session_id": "s", "last_message": "done", "exit_code": 0}}
    legacy_content = {"type": "succeeded", "result": receipt["result"]}
    digest = hashlib.sha256(json.dumps(legacy_content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    with transaction(tmp_path, write=True) as db:
        db.execute("ALTER TABLE executions DROP COLUMN acknowledged_terminal")
        db.execute("DROP TABLE history_attachments")
        db.execute("DROP TABLE history_items")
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
    assert state.record_received(assignment_args(job_id=6)).job_id == 6


@pytest.mark.parametrize("acknowledged", [True, False])
@pytest.mark.parametrize("version", [5, 8, 9])
def test_worker_startup_with_pre_v70_ask_receipt(tmp_path, acknowledged, version):
    # A restart before the next assignment leaves the last Ask in the startup scan.
    state = ExecutionState(tmp_path, 3)
    assignment = assignment_args()
    state.record_received(assignment)
    receipt = {
        "type": "succeeded", "job_id": assignment.job_id, "assignment_token": assignment.assignment_token,
        "result": {"kind": "ask", "title": "Review", "branch_slug": "fix/review", "session_id": "s"},
    }
    digest = terminal_digest(receipt)
    with transaction(tmp_path, write=True) as db:
        if version == 5:
            db.execute("DROP TABLE history_attachments")
            db.execute("DROP TABLE history_items")
        db.execute(f"PRAGMA user_version={version}")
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
    assert state.record_received(assignment_args(job_id=6)).job_id == 6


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
    assert ExecutionState.scan(tmp_path) == []


async def test_concurrent_first_registrations_share_a_handle(tmp_path: Path) -> None:
    # Concurrent connections may both encounter a new database and the same source.
    path = tmp_path / "report"
    path.write_bytes(b"report")
    files = WorkerFileService(tmp_path, lambda: pytest.fail("workspace accessed"))
    handles = await asyncio.gather(*(files.register(path, "codex") for _ in range(12)))
    assert len(set(handles)) == 1
    restarted = WorkerFileService(tmp_path, lambda: pytest.fail("workspace accessed"))
    assert await restarted.register(path, "amp") == handles[0]
    assert await restarted.read(handles[0]) == b"report"


async def test_claim_writes_only_the_selected_slot(tmp_path: Path) -> None:
    # Once inventory exists, claiming one slot must never publish another slot
    # or rewrite shared pool metadata, even at intermediate filesystem checkpoints.
    from app.domain.models import WorkspaceBinding
    from app.worker.workspace.workspaces import RepositoryWorkspaces
    from tests.test_worker_workspaces import managed_seed

    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker", limit=2)
    await pool.provision("owner/repo")
    _, target, sibling = pool.inventory()
    with transaction(root, write=True) as db:
        db.execute("CREATE TABLE writes (key TEXT)")
        for operation in ("INSERT", "UPDATE", "DELETE"):
            row = "old" if operation == "DELETE" else "new"
            db.execute(f"CREATE TRIGGER log_{operation} AFTER {operation} ON kv "
                       f"BEGIN INSERT INTO writes VALUES ({row}.key); END")
    binding = WorkspaceBinding(repository="owner/repo", flow_id=1, workspace=target.workspace,
                               generation=target.generation)
    await prepare_workspace(pool, binding)
    with transaction(root) as db:
        assert {row[0] for row in db.execute("SELECT key FROM writes")} == {
            "workspace/slot/" + target.workspace
        }
    assert pool.inventory()[-1] == sibling


def test_upgrade_v4_to_v5_merges_selected_workspace_columns(tmp_path: Path) -> None:
    import sqlite3

    stat = tmp_path.stat()
    identity = json.dumps([str(tmp_path.resolve()), stat.st_dev, stat.st_ino])
    slot_a, slot_b = "a" * 32, "b" * 32
    db_path = tmp_path / "worker.sqlite3"
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.execute("""
            CREATE TABLE executions (
                flow_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, assignment_token TEXT NOT NULL,
                state TEXT NOT NULL, result_digest TEXT, terminal TEXT, acknowledged_terminal TEXT,
                revision_phase TEXT, fallback_consumed INTEGER NOT NULL, invocations TEXT NOT NULL,
                archive_task TEXT, root_identity TEXT NOT NULL, acknowledged INTEGER NOT NULL,
                retire_after_ack INTEGER NOT NULL, cleanup_verified INTEGER NOT NULL, workspace TEXT,
                selected_repository TEXT, selected_workspace TEXT, selected_generation INTEGER,
                execution_nonce TEXT, stopped TEXT, version INTEGER NOT NULL, coding_agent TEXT,
                deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1))
            )
        """)
        db.execute("CREATE INDEX executions_active ON executions(flow_id) WHERE deleted=0")
        db.execute("CREATE TABLE file_links (handle TEXT PRIMARY KEY, backend TEXT NOT NULL, source TEXT NOT NULL)")
        db.execute("CREATE INDEX file_links_source ON file_links(source)")
        db.execute(
            "INSERT INTO executions VALUES (1, 10, 'tok1', 'started', NULL, NULL, NULL, NULL, 0, '[]', NULL,"
            " ?, 0, 0, 0, ?, 'org/repo', ?, 2, 'n1', NULL, 5, 'codex', 0)",
            (identity, json.dumps({"slot_id": slot_a, "repository": "org/repo", "flow_id": 1, "generation": 2}), slot_a),
        )
        db.execute(
            "INSERT INTO executions VALUES (2, 11, 'tok2', 'received', NULL, NULL, NULL, NULL, 0, '[]', NULL,"
            " ?, 0, 0, 0, NULL, 'org/repo', ?, 1, 'n2', NULL, 5, 'codex', 0)",
            (identity, slot_b),
        )
        db.execute("PRAGMA user_version=4")
    assert ExecutionState.scan(tmp_path) == [1, 2]
    bound = ExecutionState(tmp_path, 1).load()
    unbound = ExecutionState(tmp_path, 2).load()
    assert bound is not None and bound.workspace_bound and bound.workspace is not None
    assert (bound.workspace.workspace, bound.workspace.generation) == (slot_a, 2)
    assert unbound is not None and not unbound.workspace_bound and unbound.workspace is not None
    assert (unbound.workspace.workspace, unbound.workspace.generation) == (slot_b, 1)
    with transaction(tmp_path) as db:
        columns = {row["name"] for row in db.execute("PRAGMA table_info(executions)")}
        assert "workspace_bound" in columns and not (columns & {"selected_repository", "selected_workspace", "selected_generation"})
        assert db.execute("PRAGMA user_version").fetchone()[0] == 10


def test_upgrade_ask_only_v6_creates_history_tables(tmp_path):
    # The Ask branch shipped v6 without the session-based history tables of main's v6.
    with transaction(tmp_path, write=True) as db:
        db.execute("DROP TABLE history_attachments")
        db.execute("DROP TABLE history_items")
        db.execute("PRAGMA user_version=6")
    with transaction(tmp_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 10
        assert not db.execute("SELECT * FROM history_items").fetchall()
        assert not db.execute("SELECT * FROM history_attachments").fetchall()


def test_v7_drops_session_lookup_without_removing_attempt_history_or_vcs(tmp_path):
    with transaction(tmp_path, write=True) as db:
        db.execute("DROP INDEX history_items_attempt_seq")
        db.execute("CREATE VIEW session_items AS SELECT * FROM history_items")
        db.execute("CREATE INDEX history_sessions ON kv(value) WHERE key GLOB 'attempt/*'")
        db.execute("INSERT INTO kv VALUES ('attempt/[42,1]','sid'),('history/recorded/sid','1'),('attempt/1/vcs','git')")
        db.execute("INSERT INTO history_items VALUES (42,1,7,'key','{}')")
        db.execute("PRAGMA user_version=7")
    with transaction(tmp_path) as db:
        assert [tuple(row) for row in db.execute("SELECT * FROM kv")] == [("attempt/1/vcs", "git")]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('session_items','history_sessions')").fetchone()
        assert tuple(db.execute("SELECT * FROM history_items").fetchone()) == (42, 1, 0, "key", "{}")


def test_v8_rekeys_history_and_attachments_by_exported_bytes(tmp_path):
    # New offsets can collide with old ordinals. Preserve exact stored JSON, including spaces.
    raw = '{"text": "界\\n"}'
    end = len(raw.encode()) + 1
    with transaction(tmp_path, write=True) as db:
        for attempt, seq in ((1, 1), (1, 2), (1, end), (2, 1)):
            db.execute("INSERT INTO history_items VALUES (42,?,?,?,?)", (attempt, seq, str(seq), raw))
            db.execute("INSERT INTO history_attachments VALUES (42,?,?,0,'a','text/plain',?,'link')",
                       (attempt, seq, str(seq)))
        db.execute("PRAGMA user_version=8")
    with transaction(tmp_path) as db:
        rows = db.execute("SELECT attempt_id,seq,item,handle FROM history_items JOIN history_attachments "
                          "USING(flow_id,attempt_id,seq) ORDER BY attempt_id,seq")
        assert list(map(tuple, rows)) == [(1, 0, raw, "1"), (1, end, raw, "2"),
                                         (1, 2 * end, raw, str(end)), (2, 0, raw, "1")]
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


def test_v8_finalizes_links_and_anonymous_ids_before_assigning_offsets(tmp_path):
    handle = "b" * 32
    old = {"id": "file:1", "role": "tool", "kind": "tool_result", "call_id": "c",
           "content": {"text": "attachment:1\nattachment:10"}}
    with transaction(tmp_path, write=True) as db:
        db.execute("INSERT INTO history_items VALUES (42,1,1,'file:1',?)", (json.dumps(old),))
        db.execute("INSERT INTO history_items VALUES (42,1,2,'file:2',?)", (json.dumps(dict(old, id="file:2")),))
        for i, name in enumerate(("图.png", "thumb.png")):
            db.execute("INSERT INTO history_attachments VALUES (42,1,1,?,?,'image/png',?,?)",
                       (i, name, handle, f"attachment:{10**i}"))
        # A stale association must not survive when its marker is absent from the final body.
        db.execute("INSERT INTO history_attachments VALUES (42,1,2,0,'old','image/png',?,'attachment:2')",
                   (handle,))
        db.execute("PRAGMA user_version=8")
    with transaction(tmp_path) as db:
        first, tail = db.execute("SELECT seq,item FROM history_items ORDER BY seq")
        assert not db.execute("SELECT 1 FROM history_attachments WHERE seq=?", (tail[0],)).fetchone()
        assert first[0] == 0 and tail[0] == len(first[1].encode()) + 1
        stored = json.loads(first[1])
        assert stored["anonymous_id"] == hashlib.sha256(b"c").hexdigest()
        links = [f"/api/files/{handle}#name={name}" for name in ("%E5%9B%BE.png", "thumb.png")]
        assert stored["content"]["text"].splitlines() == links
        assert [row[0] for row in db.execute(
            "SELECT link FROM history_attachments WHERE seq=0 ORDER BY position",
        )] == links
        assert json.loads(tail[1])["content"]["text"] == old["content"]["text"]


def test_v8_repeated_marker_growth_cannot_block_upgrade(tmp_path, monkeypatch):
    # A previously valid row can expand past the new limit when every link includes the filename.
    monkeypatch.setattr("app.worker.state.database.MAX_HISTORY_CONTENT", 100)
    raw = json.dumps({"id": "file:1", "role": "assistant", "kind": "message",
                      "content": {"text": "attachment:0 attachment:0 end"}})
    with transaction(tmp_path, write=True) as db:
        db.execute("INSERT INTO history_items VALUES (42,1,1,'file:1',?)", (raw,))
        db.execute("INSERT INTO history_attachments VALUES (42,1,1,0,'a.png','image/png',?,'attachment:0')",
                   ("b" * 32,))
        db.execute("PRAGMA user_version=8")
    with transaction(tmp_path) as db:
        item, = db.execute("SELECT item FROM history_items").fetchone()
        assert json.loads(item)["content"]["text"] == f"/api/files/{'b' * 32}#name=a.png [file] end"


@pytest.mark.parametrize("ordinal_first", [True, False])
def test_v9_switching_writers_within_an_attempt(tmp_path, ordinal_first):
    # A revision can resume the same attempt after switching between the two v9 builds.
    handle = "b" * 32
    old = json.dumps({"id": "file:1", "role": "assistant", "kind": "message",
                      "content": {"text": "[图](attachment:0)"}}, ensure_ascii=False)
    ready = json.dumps({"id": "file:2", "role": "tool", "kind": "tool_result", "call_id": "c",
                        "anonymous_id": "a" * 64, "content": {"text": "done"}})
    old_seq = 1
    ready_seq = old_seq + len(old.encode()) + 1 if ordinal_first else 0
    with transaction(tmp_path, write=True) as db:
        db.execute("INSERT INTO history_items VALUES (42,1,?,'old',?)", (old_seq, old))
        db.execute("INSERT INTO history_items VALUES (42,1,?,'ready',?)", (ready_seq, ready))
        db.execute("INSERT INTO history_attachments VALUES (42,1,?,0,'a.png','image/png',?,'attachment:0')",
                   (old_seq, handle))
        # Another attempt already has byte offsets and must not be staged or rewritten.
        db.execute("INSERT INTO history_items VALUES (42,2,0,'ready',?)", (ready,))
        db.execute("""CREATE TRIGGER preserve_finalized BEFORE DELETE ON history_items WHEN OLD.attempt_id=2
                      BEGIN SELECT RAISE(ABORT,'rewrote finalized history'); END""")
        db.execute("PRAGMA user_version=9")
    with transaction(tmp_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 10
        assert db.execute("SELECT item FROM history_items WHERE attempt_id=2").fetchone()[0] == ready
        rows = list(db.execute("SELECT seq,item FROM history_items WHERE attempt_id=1 ORDER BY seq"))
        assert [row[0] for row in rows] == [0, len(rows[0][1].encode()) + 1]
        converted, preserved = rows if ordinal_first else rows[::-1]
        assert preserved[1] == ready
        link = f"/api/files/{handle}#name=a.png"
        assert json.loads(converted[1])["content"]["text"] == f"[图]({link})"
        assert tuple(db.execute("SELECT seq,link FROM history_attachments").fetchone()) == (converted[0], link)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
