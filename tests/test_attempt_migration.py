"""A controller restart upgrades published v72 history without opening Worker storage."""

import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from psycopg.types.json import Jsonb

from app.contracts.conversation import ConversationContent, HistoryItem
from app.contracts.protocol.execution import terminal_digest
from app.contracts.receipts import decode_result_inbox
from app.domain.models import JobKind
from app.domain.tracing import valid_trace_id
from app.persistence.activity import ActivityStore
from app.persistence.attempt_archives import AttemptArchiveStore
from app.persistence.console_schema import CONSOLE_FACTS_VIEW
from app.persistence.history_archive import HistoryWriter
from tests.flow_fixtures import activity_record, enqueue_job
from tests.test_conversation_history import SESSION


@pytest.mark.isolated_schema
async def test_controller_startup_preserves_published_history_and_receipts(store, completed_open_initial, tmp_path):
    flow, _, _, request, _ = completed_open_initial
    attempt, job = flow.required_attempt_id, request.arguments.job_id
    record = HistoryItem(id="recorded:1", role="assistant", kind="message", content=ConversationContent(text="hello"))
    writer = HistoryWriter(tmp_path, flow.id, attempt, None)
    ref = writer.add(record)
    offset = writer.flush()
    with store.database.connection() as c:
        c.execute("""
            ALTER TABLE jobs DROP COLUMN trace_id;
            ALTER TABLE flows DROP COLUMN trace_id;
            ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity;
            ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields;
            ALTER TABLE jobs ADD CONSTRAINT ck_jobs_kind_fields CHECK(
                (target_worker_id IS NOT NULL) = (kind='session_archive')
            );
        """)
        # The retired columns are preserved even when they disagree with the old receipt.
        c.execute("UPDATE attempts SET codex_session_id='legacy',session_generation=7 WHERE id=%s", (attempt,))
        c.execute("UPDATE jobs SET observed_session_id='legacy-observation' WHERE id=%s", (job,))
        payload = c.execute("SELECT result_payload FROM jobs WHERE id=%s", (job,)).fetchone()["result_payload"]
        payload["terminal"]["result"]["session_id"] = SESSION
        old = terminal_digest(payload["terminal"])
        c.execute("UPDATE jobs SET result_payload=%s,result_digest=%s,"
                  "payload=jsonb_set(payload,'{coding,resume_session_id}',to_jsonb(%s::text)) WHERE id=%s",
                  (Jsonb(payload), old, SESSION, job))
        c.execute("UPDATE result_applications SET digest=%s,plan=jsonb_set(jsonb_set(plan,"
                  "'{run,session_id}',to_jsonb(%s::text)),'{digest}',to_jsonb(%s::text)) WHERE job_id=%s",
                  (old, SESSION, old, job))
        c.execute("INSERT INTO jobs(kind,state,target_worker_id,payload,created_at,updated_at)"
                  " VALUES ('session_archive','queued','worker-a',%s,now(),now())",
                  (Jsonb({"flow_id": flow.id, "attempt_id": attempt, "session_id": None}),))
        c.execute("INSERT INTO jobs(kind,state,target_worker_id,payload,created_at,updated_at)"
                  " VALUES ('session_archive','done','worker-a',%s,now(),now())",
                  (Jsonb({"flow_id": flow.id, "attempt_id": attempt, "session_id": SESSION}),))
        c.execute("INSERT INTO console_activity(flow_id,version,key,attempt_id,source,kind,occurred_at,updated_at,"
                  "author,title,body,metadata,digest) VALUES(%s,100,%s,%s,'worker','message',now(),now(),"
                  "'assistant','test','',%s,'old')",
                  (flow.id, f"worker:{attempt}:0:{SESSION}:recorded:0000000000000000001", attempt, Jsonb({
                      "session_id": SESSION, "session_generation": 0, "record_id": f"{SESSION}:recorded:1", "_history": ref,
                  })))
        c.execute("UPDATE console_flows SET activity_version=100 WHERE flow_id=%s", (flow.id,))
        c.execute("UPDATE console_sync SET pending=false,status='available',cursor='old-page'"
                  " WHERE flow_id=%s AND source='worker'", (flow.id,))
        c.execute("INSERT INTO console_sync(flow_id,source,pending,status,cursor,last_success_at)"
                  " VALUES (%s,%s,false,'available',%s,now())", (flow.id, f"worker:{attempt}:0:{SESSION}", offset))
        # Older sessions can coexist with the published Attempt checkpoint, even after a later scan.
        c.execute("INSERT INTO console_sync(flow_id,source,pending,status,last_success_at)"
                  " VALUES (%s,%s,false,'available',now()+interval '1 day')",
                  (flow.id, f"worker:{attempt}:0:older"))
        c.execute("INSERT INTO console_sync(flow_id,source,pending,status,cursor)"
                  " VALUES (%s,%s,false,'available','9')", (flow.id, f"worker:{attempt}"))
        c.execute("UPDATE jobs SET result_digest='corrupt' WHERE id=%s", (job,))
    with pytest.raises(ValueError, match="checksum mismatch"):
        store.init_db()
    # A late failure rolls back the index, view, history keys and Job updates together.
    with store.database.connection() as c:
        assert c.execute("SELECT kind FROM jobs WHERE kind='session_archive'").fetchone()
        assert c.execute("SELECT metadata FROM console_activity WHERE version=100").fetchone()["metadata"]["session_id"] == SESSION
        c.execute("UPDATE jobs SET result_digest=%s WHERE id=%s", (old, job))
    with ThreadPoolExecutor(max_workers=2) as pool:
        starts = [pool.submit(store.init_db) for _ in range(2)]
        for start in starts:
            start.result(timeout=10)
    store.init_db()
    selected = store.attempts.get_current_attempt(flow)
    assert "legacy" not in selected.model_dump_json()
    store.attempts.update_attempt(selected)
    with store.database.connection() as c:
        assert c.execute("SELECT codex_session_id,session_generation FROM attempts WHERE id=%s", (attempt,)).fetchone() == {
            "codex_session_id": "legacy", "session_generation": 7,
        }
        assert c.execute("SELECT observed_session_id FROM jobs WHERE id=%s", (job,)).fetchone() == {
            "observed_session_id": "legacy-observation",
        }
    current = store.jobs.get_job(job)
    assert store.jobs.frozen_coding(current).continue_attempt
    assert SESSION not in current.model_dump_json()
    assert store.results.get_plan(job).digest == current.result_digest
    decode_result_inbox(current.result_payload, job_id=job, assignment_token=current.assignment_token,
                        result_digest=current.result_digest)
    cleanup, = AttemptArchiveStore(store.database).pending("worker-a")
    assert cleanup.trace_id == current.trace_id == store.database.scalar("SELECT trace_id FROM flows WHERE id=%s", (flow.id,))
    assert cleanup.payload == {"attempt_id": attempt, "flow_id": flow.id}
    row = store.database.one("SELECT key,metadata FROM console_activity WHERE version=100")
    assert row["key"] == f"worker:{attempt}:recorded:0000000000000000001"
    assert row["metadata"]["record_id"] == f"{attempt}:recorded:1"
    assert SESSION not in json.dumps(row)
    reader = ActivityStore(store.database, tmp_path)
    assert any(item.key == row["key"] and item.body == "hello" for item in reader.page(flow.id).items)
    assert reader.content(flow.id, row["key"], 100, 0).text == "hello"
    page = reader.archived_history(flow.id, attempt).page(None, 20)
    assert [(item.id, item.content.text) for item in page.items] == [(f"{attempt}:recorded:1", "hello")]
    assert store.database.scalar("SELECT cursor FROM console_sync WHERE flow_id=%s AND source='worker'", (flow.id,)) is None
    assert store.database.scalar("SELECT cursor FROM console_sync WHERE flow_id=%s AND source=%s",
                                 (flow.id, f"worker:{attempt}")) == offset
    assert not store.database.scalar("SELECT count(*) FROM console_sync WHERE source LIKE %s", ("worker:%:%",))
    # The first refresh after cutover starts on page one. Existing bytes must stay published only once.
    writer = HistoryWriter(tmp_path, flow.id, attempt, offset)
    item = activity_record(flow, row["key"], "worker", "message", "assistant", attempt_id=attempt, body="hello")
    assert not ActivityStore(store.database).append_worker(flow.id, item, writer, record)
    assert writer.flush() == offset


@pytest.mark.isolated_schema
@pytest.mark.parametrize("kind", ["revision", "coding"])
async def test_upgrade_preserves_retired_coding_receipts(store, completed_open_initial, kind):
    # Pre-unification results carried an explicit kind and revision plans copied the full result.
    flow, _, _, request, _ = completed_open_initial
    job = request.arguments.job_id
    result = {
        "kind": kind, "session_id": SESSION, "last_message": "published", "exit_code": 0,
        "failure_stage": None, "failure_detail": None, "vcs_backend": "git", "branch": "topic",
        "commit_sha": None, "remote_sha": None,
    }
    if kind == "revision":
        result.update(flow_id=flow.id, attempt_id=flow.required_attempt_id, batch_id=3, feedback_refs=[],
                      previous_session_id=SESSION, session_generation=1, mode="resume", clean_worktree=True,
                      invocations=[{"mode": "resume", "session_id": SESSION, "exit_code": 0, "failure": None}],
                      output={"summary": "fixed", "vcs_backend_used": "git", "addressed": [], "deferred": [],
                              "needs_clarification": []})
    else:
        result.update(pushed=True, open_pr_call_id=None, delivery_receipt=None)
    with store.database.connection() as c:
        c.execute("ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity")
        payload = c.execute("SELECT result_payload FROM jobs WHERE id=%s", (job,)).fetchone()["result_payload"]
        payload["terminal"]["result"] = result
        old = terminal_digest(payload["terminal"])
        c.execute("UPDATE jobs SET result_payload=%s,result_digest=%s WHERE id=%s", (Jsonb(payload), old, job))
        plan = {"job_id": job, "digest": old, "revision": result if kind == "revision" else None}
        c.execute("UPDATE result_applications SET plan=%s,digest=%s WHERE job_id=%s", (Jsonb(plan), old, job))
    store.init_db()
    current = store.jobs.get_job(job)
    inbox = decode_result_inbox(current.result_payload, job_id=job, assignment_token=current.assignment_token,
                                result_digest=current.result_digest)
    migrated = inbox.terminal.model_dump(mode="json")["result"]
    assert migrated["kind"] == kind and migrated["last_message"] == "published"
    plan = store.database.scalar("SELECT plan FROM result_applications WHERE job_id=%s", (job,))
    assert plan["digest"] == current.result_digest != old
    assert SESSION not in json.dumps([current.result_payload, plan])
    if kind == "revision":
        assert migrated == plan["revision"]
        assert migrated["output"]["summary"] == "fixed"
        assert migrated["invocations"][0]["exit_code"] == 0
    else:
        assert migrated["pushed"]


@pytest.mark.isolated_schema
@pytest.mark.parametrize("flat", [True, False], ids=["pre-v69", "nested"])
async def test_upgrade_preserves_ask_preparation(store, completed_open_initial, flat):
    # A v72 database can still contain settled Ask receipts from before output was nested.
    job = completed_open_initial[3].arguments.job_id
    output = {"title": "Repair history", "branch_slug": "fix-history"}
    previous = {**output, "session_id": SESSION}
    with store.database.connection() as c:
        c.execute("ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity")
        payload = c.execute("SELECT result_payload FROM jobs WHERE id=%s", (job,)).fetchone()["result_payload"]
        payload["terminal"]["result"] = {"kind": "ask", **(previous if flat else {"output": previous})}
        old = terminal_digest(payload["terminal"])
        c.execute("UPDATE jobs SET result_payload=%s,result_digest=%s WHERE id=%s", (Jsonb(payload), old, job))
        c.execute("UPDATE result_applications SET digest=%s,plan=jsonb_set(plan,'{digest}',to_jsonb(%s::text))"
                  " WHERE job_id=%s", (old, old, job))
    store.init_db()
    current = store.jobs.get_job(job)
    assert current.result_payload["terminal"]["result"] == {"kind": "ask", "output": output}
    assert store.results.get_plan(job).digest == current.result_digest != old
    decode_result_inbox(current.result_payload, job_id=job, assignment_token=current.assignment_token,
                        result_digest=current.result_digest)


@pytest.mark.isolated_schema
def test_settled_session_archives_keep_real_ownership_or_get_an_independent_trace(store, issue_flow):
    # The v45 Amp queue migration carried only the worker and session for outstanding cleanups.
    with store.database.connection() as c:
        c.execute("""
            ALTER TABLE jobs DROP COLUMN trace_id;
            ALTER TABLE flows DROP COLUMN trace_id;
            ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity;
            ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields;
            ALTER TABLE jobs ADD CONSTRAINT ck_jobs_kind_fields CHECK (
                (target_worker_id IS NOT NULL) = (kind='session_archive')
            );
        """)
        # The archive cutover installs the view before applying pending startup additions.
        c.execute(CONSOLE_FACTS_VIEW.replace("a.finish_job_id", "NULL::bigint"))
        c.execute("ALTER TABLE attempts DROP COLUMN finish_job_id")
        for worker, state, attempt in [
            ("a", "done", None), ("b", "failed", None), ("c", "done", issue_flow.required_attempt_id),
        ]:
            c.execute("INSERT INTO jobs(kind,state,target_worker_id,payload,created_at,updated_at)"
                      " VALUES ('session_archive',%s,%s,%s,now(),now())",
                      (state, worker, Jsonb({"flow_id": None, "attempt_id": attempt, "session_id": SESSION})))
    store.init_db()
    query = "SELECT flow_id,payload,trace_id FROM jobs WHERE kind='attempt_archive' ORDER BY target_worker_id"
    rows = store.database.all(query)
    assert all(row["flow_id"] is None and row["payload"]["flow_id"] is None for row in rows)
    ids = [row["trace_id"] for row in rows]
    assert len(set(ids)) == 3 and all(map(valid_trace_id, ids))
    assert ids[2] == store.flows.get_flow(issue_flow.id).trace_id
    store.init_db()
    assert store.database.all(query) == rows


@pytest.mark.isolated_schema
def test_trace_backfill_skips_console_refresh_only_during_upgrade(store, issue_flow):
    # Each refresh ranks the Attempt's Jobs, even when only tracing metadata changed.
    job = enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    with store.database.connection() as c:
        c.execute("""
            ALTER TABLE flows DROP COLUMN trace_id;
            ALTER TABLE jobs DROP COLUMN trace_id;
            ALTER TABLE jobs ENABLE ALWAYS TRIGGER console_fact_changed;
            CREATE TABLE refresh_calls (flow_id BIGINT);
            CREATE OR REPLACE FUNCTION console_refresh(identity BIGINT, baseline BOOLEAN DEFAULT FALSE)
            RETURNS VOID LANGUAGE SQL AS $$ INSERT INTO refresh_calls VALUES ($1) $$;
        """)
    store.init_db()
    assert store.jobs.get_job(job.id).trace_id == store.flows.get_flow(issue_flow.id).trace_id
    assert store.database.scalar("SELECT count(*) FROM refresh_calls") == 0
    assert store.database.scalar("SELECT tgenabled FROM pg_trigger WHERE tgrelid='jobs'::regclass"
                                 " AND tgname='console_fact_changed'") == "A"
    with store.database.connection() as c:
        c.execute("UPDATE flows SET updated_at=updated_at WHERE id=%s", (issue_flow.id,))
        c.execute("UPDATE jobs SET updated_at=updated_at WHERE id=%s", (job.id,))
    assert store.database.scalar("SELECT count(*) FROM refresh_calls") == 2


@pytest.mark.isolated_schema
def test_controller_upgrade_requires_settled_work(store):
    with store.database.connection() as c:
        c.execute("ALTER TABLE jobs DROP COLUMN trace_id")
        c.execute("ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity")
        c.execute("INSERT INTO jobs(kind,state,target_worker_id,payload,created_at,updated_at)"
                  " VALUES ('attempt_archive','running','worker-a','{}',now(),now())")
    with pytest.raises(ValueError, match="finish running jobs"):
        store.init_db()
    with store.database.connection() as c:
        c.execute("DELETE FROM jobs WHERE state='running'")
        c.execute("INSERT INTO amp_thread_archives VALUES ('worker-a','pending')")
    with pytest.raises(ValueError, match="archive queues"):
        store.init_db()
    with store.database.connection() as c:
        c.execute("DELETE FROM amp_thread_archives")
    store.init_db()
