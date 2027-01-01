import asyncio
import hashlib
import json
import sqlite3
from pathlib import Path

import pytest

from app.contracts.protocol.execution import (
    CodingResult,
    HistoricalArchiveResult,
    Succeeded,
    terminal_digest,
)
from app.worker.errors import VcsVerificationError
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import ExecutionStateError, KeyValue, load_execution, transaction
from app.worker.state.execution import ExecutionState
from app.worker.state.record import AgentInvocationRecord
from app.worker.transfer import WorkerFileService
from scripts.migrate_worker_storage import migrate
from tests.wire import assignment_args
from tests.worker_storage import legacy_executions, prepare_workspace


@pytest.mark.parametrize("worker_id", ["", " \t\n"])
@pytest.mark.parametrize("source", [".worker-id", "workspace-pool.json"])
def test_blank_import_identity_allows_retry(tmp_path: Path, source: str, worker_id: str) -> None:
    stat = tmp_path.stat()

    def write_identity(value: str) -> None:
        (tmp_path / source).write_text(value if source == ".worker-id" else json.dumps({
            "worker_id": value, "root_identity": [str(tmp_path.resolve()), stat.st_dev, stat.st_ino],
        }))

    write_identity(worker_id)
    with pytest.raises(VcsVerificationError, match="empty worker identity"):
        migrate(tmp_path)
    assert not (tmp_path / "worker.sqlite3").exists()
    write_identity("worker")
    migrate(tmp_path)
    assert KeyValue(tmp_path, "worker/id").get() == "worker"


def test_editing_invocations_does_not_mutate_validated_snapshot(tmp_path: Path) -> None:
    state = ExecutionState(tmp_path, 3)
    snapshot = state.record_received(assignment_args())
    with transaction(tmp_path, write=True) as db:
        current = load_execution(db, 3, snapshot)
        assert current is not None
        current.invocations.append(AgentInvocationRecord(mode="start", session_id="s", exit_code=0))
        assert current != snapshot and not snapshot.invocations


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
        "invocations": [{"mode": "fallback", "session_id": "s", "exit_code": 0, "after_push_expiry": True}],
        "stopped": {"request_id": "stop-1", "flow_id": 3, "job_id": 5, "assignment_token": "token",
                    "execution_nonce": "nonce"},
    }
    directory = tmp_path / "journals"
    directory.mkdir()
    (directory / "flow-3.json").write_text(json.dumps(journal))
    manifest = {
        "version": 3, "worker_id": "old-worker", "root_identity": journal["root_identity"],
        "inference": {"slot_id": slot},
        "slots": [{"slot_id": repository_slot, "repository": "org/code", "generation": "2",
                   "binding": {**binding, "generation": "2"},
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
            assert json.loads(row["invocations"]) == [
                {"mode": "start", "session_id": "s", "exit_code": 0, "failure": None}
            ]
            assert json.loads(row["stopped"])["request_id"] == "stop-1"
            assert db.execute("PRAGMA user_version").fetchone()[0] == 13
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


def assert_receipt_upgrade(tmp_path, state, assignment, receipt, digest, acknowledged):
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


def test_v12_upgrade_keeps_pending_result_without_inventing_a_trace(tmp_path):
    state = ExecutionState(tmp_path, 3)
    state.record_received(assignment_args())
    state.record_started()
    pending = state.complete(CodingResult(last_message="done", exit_code=0))
    with transaction(tmp_path, write=True) as db:
        db.execute("ALTER TABLE executions DROP COLUMN trace_id")
        db.execute("ALTER TABLE executions DROP COLUMN attempt_id")
        db.execute("PRAGMA user_version=12")
    restored = state.load()
    assert restored is not None and not restored.acknowledged
    assert restored.trace_id is None and restored.attempt_id is None
    assert restored.terminal == pending.terminal and restored.result_digest == pending.result_digest


def test_v11_upgrade_preserves_settled_coding_receipt(tmp_path):
    state = ExecutionState(tmp_path, 3)
    assignment = assignment_args()
    state.record_received(assignment)
    receipt = {"type": "succeeded", "job_id": assignment.job_id, "assignment_token": assignment.assignment_token,
               "result": {"kind": "coding", "session_id": "s", "exit_code": 0}}
    digest = terminal_digest(receipt)
    with transaction(tmp_path, write=True) as db:
        db.execute("ALTER TABLE executions DROP COLUMN trace_id")
        db.execute("ALTER TABLE executions DROP COLUMN attempt_id")
        db.execute("PRAGMA user_version=11")
        db.execute("UPDATE executions SET state='succeeded',terminal=?,result_digest=?,acknowledged=1",
                   (json.dumps(receipt), digest))
    assert state.load().trace_id is None and state.load().attempt_id is None
    assert_receipt_upgrade(tmp_path, state, assignment, receipt, digest, True)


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
        legacy_executions(db)
        db.execute("PRAGMA user_version=3")
        db.execute("UPDATE executions SET state='succeeded',terminal=?,result_digest=?,acknowledged=?",
                   (json.dumps(receipt), digest, acknowledged))
    assert_receipt_upgrade(tmp_path, state, assignment, receipt, digest, acknowledged)


@pytest.mark.parametrize("acknowledged", [True, False])
@pytest.mark.parametrize("version", [5, 8])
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
        legacy_executions(db)
        db.execute(f"PRAGMA user_version={version}")
        db.execute("UPDATE executions SET state='succeeded',terminal=?,result_digest=?,acknowledged=?",
                   (json.dumps(receipt), digest, acknowledged))

    assert_receipt_upgrade(tmp_path, state, assignment, receipt, digest, acknowledged)


def test_import_repository_before_slot_selection(tmp_path: Path) -> None:
    stat = tmp_path.stat()
    directory = tmp_path / "journals"
    directory.mkdir()
    (directory / "flow-3.json").write_text(json.dumps({
        "version": 5, "flow_id": 3, "job_id": 5, "assignment_token": "token", "state": "received",
        "root_identity": [str(tmp_path.resolve()), stat.st_dev, stat.st_ino], "selected_repository": "org/code",
    }))
    migrate(tmp_path)
    record = ExecutionState(tmp_path, 3).load()
    assert record is not None and record.workspace is None and not record.workspace_bound


@pytest.mark.parametrize("retired", [False, True])
def test_migrate_finished_archive_preserves_its_original_receipt(tmp_path: Path, retired: bool) -> None:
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
        "acknowledged": retired, "retire_after_ack": retired,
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
    handles = await asyncio.gather(*(files.register_console(path, "codex") for _ in range(12)))
    assert len(set(handles)) == 1
    restarted = WorkerFileService(tmp_path, lambda: pytest.fail("workspace accessed"))
    assert await restarted.register_console(path, "amp") == handles[0]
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
            "workspace/slot/" + target.workspace,
            f"skill/link/{target.workspace}/agentflow-artifact",
            f"skill/link/{target.workspace}/agentflow-style-guide",
        }
    assert pool.inventory()[-1] == sibling


@pytest.mark.parametrize("selection", ["full", "none", "repository", "conflict"])
def test_upgrade_v4_to_v5_merges_selected_workspace_columns(tmp_path: Path, selection: str) -> None:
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
        db.execute(
            "INSERT INTO executions VALUES (3, 12, 'tok3', 'received', NULL, NULL, NULL, NULL, 0, '[]', NULL,"
            " ?, 0, 0, 0, NULL, 'org/repo', NULL, NULL, 'n3', NULL, 5, 'codex', 0)",
            (identity,),
        )
        if selection != "full":
            repository = {"none": None, "repository": "org/repo", "conflict": "other/repo"}[selection]
            db.execute("UPDATE executions SET selected_repository=?, selected_workspace=NULL, "
                       "selected_generation=NULL WHERE flow_id=1", (repository,))
        db.execute("PRAGMA user_version=4")
    if selection == "conflict":
        with pytest.raises(ExecutionStateError, match="invalid worker journal") as caught:
            ExecutionState.scan(tmp_path)
        assert "workspace belongs to another selected repository" in str(caught.value.__cause__)
        with sqlite3.connect(db_path) as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 4
        return
    assert ExecutionState.scan(tmp_path) == [1, 2, 3]
    pending = ExecutionState(tmp_path, 3).load()
    assert pending is not None and pending.workspace is None and not pending.workspace_bound
    bound = ExecutionState(tmp_path, 1).load()
    unbound = ExecutionState(tmp_path, 2).load()
    assert bound is not None and bound.workspace_bound and bound.workspace is not None
    assert (bound.workspace.workspace, bound.workspace.generation) == (slot_a, 2)
    assert unbound is not None and not unbound.workspace_bound and unbound.workspace is not None
    assert (unbound.workspace.workspace, unbound.workspace.generation) == (slot_b, 1)
    with transaction(tmp_path) as db:
        columns = {row["name"] for row in db.execute("PRAGMA table_info(executions)")}
        assert "workspace_bound" in columns and not (columns & {"selected_repository", "selected_workspace", "selected_generation"})
        assert db.execute("PRAGMA user_version").fetchone()[0] == 13


def test_upgrade_ask_only_v6_creates_history_tables(tmp_path):
    # The Ask branch shipped v6 without the session-based history tables of main's v6.
    with transaction(tmp_path, write=True) as db:
        db.execute("DROP TABLE history_attachments")
        db.execute("DROP TABLE history_items")
        legacy_executions(db)
        db.execute("PRAGMA user_version=6")
    with transaction(tmp_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 13
        assert not db.execute("SELECT * FROM history_items").fetchall()
        assert not db.execute("SELECT * FROM history_attachments").fetchall()


@pytest.mark.parametrize("has_index", [False, True])
def test_v7_drops_session_lookup_without_removing_attempt_history_or_vcs(tmp_path, has_index):
    with transaction(tmp_path, write=True) as db:
        if not has_index:
            db.execute("DROP INDEX history_items_attempt_seq")
        db.execute("CREATE VIEW session_items AS SELECT * FROM history_items")
        db.execute("CREATE INDEX history_sessions ON kv(value) WHERE key GLOB 'attempt/*'")
        db.execute("INSERT INTO kv VALUES ('attempt/[42,1]','sid'),('history/recorded/sid','1'),('attempt/1/vcs','git')")
        db.execute("INSERT INTO history_items VALUES (42,1,7,'key','{}')")
        legacy_executions(db)
        db.execute("PRAGMA user_version=7")
    with transaction(tmp_path) as db:
        assert [tuple(row) for row in db.execute("SELECT * FROM kv")] == [("attempt/1/vcs", "git")]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('session_items','history_sessions')").fetchone()
        assert tuple(db.execute("SELECT * FROM history_items").fetchone()) == (42, 1, 0, "key", "{}")


@pytest.mark.parametrize("version", [8, 9])
def test_rekeys_history_and_attachments_by_exported_bytes(tmp_path, version):
    # New offsets can collide with old ordinals. Preserve exact stored JSON, including spaces.
    raw = '{"text": "界\\n"}'
    end = len(raw.encode()) + 1
    with transaction(tmp_path, write=True) as db:
        for attempt, seq in ((1, 1), (1, 2), (1, end), (2, 1)):
            db.execute("INSERT INTO history_items VALUES (42,?,?,?,?)", (attempt, seq, str(seq), raw))
            db.execute("INSERT INTO history_attachments VALUES (42,?,?,0,'a','text/plain',?,'link')",
                       (attempt, seq, str(seq)))
        legacy_executions(db)
        db.execute(f"PRAGMA user_version={version}")
    with transaction(tmp_path) as db:
        rows = db.execute("SELECT attempt_id,seq,item,handle FROM history_items JOIN history_attachments "
                          "USING(flow_id,attempt_id,seq) ORDER BY attempt_id,seq")
        assert list(map(tuple, rows)) == [(1, 0, raw, "1"), (1, end, raw, "2"),
                                         (1, 2 * end, raw, str(end)), (2, 0, raw, "1")]
        assert not db.execute("PRAGMA foreign_key_check").fetchall()


@pytest.mark.parametrize("version", [8, 9])
def test_finalizes_links_and_anonymous_ids_before_assigning_offsets(tmp_path, version):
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
        legacy_executions(db)
        db.execute(f"PRAGMA user_version={version}")
    with transaction(tmp_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 13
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
    monkeypatch.setattr("app.worker.state.history.MAX_HISTORY_CONTENT", 100)
    raw = json.dumps({"id": "file:1", "role": "assistant", "kind": "message",
                      "content": {"text": "attachment:0 attachment:0 end"}})
    with transaction(tmp_path, write=True) as db:
        db.execute("INSERT INTO history_items VALUES (42,1,1,'file:1',?)", (raw,))
        db.execute("INSERT INTO history_attachments VALUES (42,1,1,0,'a.png','image/png',?,'attachment:0')",
                   ("b" * 32,))
        legacy_executions(db)
        db.execute("PRAGMA user_version=8")
    with transaction(tmp_path) as db:
        item, = db.execute("SELECT item FROM history_items").fetchone()
        assert json.loads(item)["content"]["text"] == f"/api/files/{'b' * 32}#name=a.png [file] end"


def _prepare_v10(tmp_path, invalid=None):
    # The old partial index, tombstone, legacy bindings and live journal must migrate together.
    state = ExecutionState(tmp_path, 3)
    state.record_received(assignment_args())
    state.record_started()
    ExecutionState(tmp_path, 4).record_received(assignment_args(job_id=6, flow_id=4))
    slot = "a" * 32
    binding = {"slot_id": slot, "repository": "owner/repo", "flow_id": 3, "generation": 1}
    inventory = {"slot_id": slot, "repository": "owner/repo", "generation": 1,
                 "binding": binding.copy(), "kind": "copy", "relative_path": f"workspaces/owner/repo/{slot}"}
    inference = {"slot_id": "b" * 32, "directory_identity": [1, 2]}
    if invalid == "path":
        inventory["relative_path"] = f"workspaces/other/repo/{slot}"
    if invalid == "traversal":
        inventory["repository"] = inventory["binding"]["repository"] = "../repo"
        inventory["relative_path"] = f"workspaces/../repo/{slot}"
    if invalid == "release_job":
        inventory["release_job_id"] = 5
    if invalid == "release_token":
        inventory["release_assignment_token"] = "old"
    if invalid == "preparing":
        inventory.update(preparing=True, release_job_id=5, release_assignment_token="old")
    if invalid == "previous_generation":
        inventory.update(preparing=True, previous_generation=1)
    if invalid == "generation":
        inventory["binding"]["generation"] = 2
    if invalid == "flow":
        del inventory["binding"]["flow_id"]
    if invalid == "workspace":
        binding["flow_id"] = 4
    if invalid == "inference":
        inference["slot_id"] = slot
    with transaction(tmp_path, write=True) as db:
        legacy_executions(db)
        db.execute("UPDATE executions SET deleted=1 WHERE flow_id=4")
        if invalid in {"null_archive", "bad_archive"}:
            db.execute("UPDATE executions SET retire_after_ack=1, acknowledged=1, archive_task=? WHERE flow_id=4",
                       ("null" if invalid == "null_archive" else "{}",))
        db.execute("UPDATE executions SET workspace=?, invocations=?, retire_after_ack=? WHERE flow_id=3", (
            json.dumps(binding), json.dumps([{"mode": "fallback", "session_id": "original", "exit_code": 1,
                                               "after_push_expiry": True}]), invalid == "retirement",
        ))
        db.execute("INSERT INTO history_items VALUES (3,1,99,'source','{}')")
        db.execute("INSERT INTO history_attachments VALUES (3,1,99,0,'name','text/plain','handle','link')")
        if invalid != "missing_owner":
            owner = {"empty_owner": "", "blank_owner": " \t\n"}.get(invalid, "worker")
            db.execute("INSERT INTO kv VALUES ('worker/id',?)", (owner,))
        if invalid != "missing_root":
            root = {} if invalid == "root" else [str(tmp_path), 1, 2]
            db.execute("INSERT INTO kv VALUES ('workspace/root',?)", (json.dumps(root),))
        db.execute("INSERT INTO kv VALUES ('workspace/inference',?)", (json.dumps(inference),))
        db.execute("INSERT INTO kv VALUES (?,?)", ("workspace/slot/" + slot, json.dumps(inventory)))
        db.execute("INSERT INTO kv VALUES ('job/5/invocation/1','old')")
        db.execute("PRAGMA user_version=10")
    return slot


@pytest.mark.parametrize(("invalid", "reason"), [
    ("retirement", "journal retirement has no acknowledged archive"),
    ("bad_archive", "ArchiveIdentity"),
    ("null_archive", "journal retirement has no acknowledged archive"),
    ("generation", "workspace binding does not match inventory"),
    ("flow", "flow_id\n  Field required"),
    ("workspace", "workspace belongs to another Flow"),
    ("inference", "duplicate workspace manifest locations"),
    ("root", "Input should be a valid array"),
    ("missing_root", "workspace/root"),
    ("missing_owner", "missing worker identity"),
    ("empty_owner", "empty worker identity"),
    ("blank_owner", "empty worker identity"),
    ("path", "invalid workspace manifest path"),
    ("traversal", "invalid repository identity"),
    ("release_job", "incomplete release receipt fence"),
    ("release_token", "incomplete release receipt fence"),
    ("preparing", "preparation requires an active binding"),
    ("previous_generation", "previous generation requires a newer preparation"),
])
def test_v10_invalid_evidence_rolls_back(tmp_path, invalid, reason):
    _prepare_v10(tmp_path, invalid)
    path = tmp_path / "worker.sqlite3"
    with sqlite3.connect(path) as db:
        original = list(db.iterdump())
    with pytest.raises(ExecutionStateError) as caught:
        ExecutionState(tmp_path, 3).load()
    cause = caught.value
    while cause.__cause__ is not None:
        cause = cause.__cause__
    assert reason in str(cause)
    with sqlite3.connect(path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 10
        assert list(db.iterdump()) == original


def test_v10_upgrade_keeps_history_offsets(tmp_path):
    slot = _prepare_v10(tmp_path)
    state = ExecutionState(tmp_path, 3)
    assert ExecutionState.scan(tmp_path) == [3]
    state.record_invocation(AgentInvocationRecord(mode="resume", session_id="second", exit_code=0))
    record = state.load()
    assert record.workspace.workspace == slot
    assert [(v.mode, v.session_id) for v in record.invocations] == [("start", "original"), ("resume", "second")]
    with transaction(tmp_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 13
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='executions_active'").fetchone()
        assert not {row["name"] for row in db.execute("PRAGMA table_info(executions)")} & {
            "deleted", "revision_phase", "fallback_consumed", "retire_after_ack", "cleanup_verified",
        }
        assert db.execute("SELECT count(*) FROM executions").fetchone()[0] == 1
        assert db.execute("SELECT seq FROM history_items").fetchone()[0] == 99
        assert tuple(db.execute("SELECT seq,handle FROM history_attachments").fetchone()) == (99, "handle")
        kv = dict(db.execute("SELECT key,value FROM kv"))
        assert {k: v for k, v in kv.items() if k.startswith("job/")} == {"job/5/invocation/1": "old"}
        assert json.loads(kv["workspace/inference"]) == {"workspace": "b" * 32, "directory_identity": [1, 2]}
        saved = json.loads(kv["workspace/slot/" + slot])
        assert saved["workspace"] == slot and saved["flow_id"] == 3
        assert "binding" not in saved and "slot_id" not in saved


@pytest.mark.parametrize("bound", [True, False])
def test_string_generation_survives_upgrade_and_workspace_load(tmp_path, bound):
    # JSON written by older workers used a string generation for both inventory and binding.
    from app.worker.workspace.workspaces import RepositoryWorkspaces

    slot = "a" * 32
    identity = {"slot_id": slot, "repository": "org/repo", "generation": "1"}
    entry = dict(identity, relative_path=f"workspaces/org/repo/{slot}", kind="copy",
                 directory_identity=[1, 2], binding=dict(identity, flow_id=3) if bound else None)
    with transaction(tmp_path, write=True) as db:
        legacy_executions(db)
        db.execute("INSERT INTO kv VALUES ('worker/id','worker')")
        db.execute("INSERT INTO kv VALUES ('workspace/root',?)", (json.dumps([str(tmp_path), 1, 2]),))
        db.execute("INSERT INTO kv VALUES (?,?)", ("workspace/slot/" + slot, json.dumps(entry)))
        db.execute("PRAGMA user_version=10")
    pool = RepositoryWorkspaces(tmp_path, "worker")
    pool.initialize()
    saved = next(item for item in pool.inventory() if item.workspace == slot)
    assert saved.generation == 1 and saved.flow_id == (3 if bound else None)
