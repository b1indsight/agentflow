"""Offline v72 identities move to the original Worker without changing the Attempt."""

import json

import pytest
from psycopg.types.json import Jsonb

from app.contracts.conversation import ConversationContent, HistoryItem
from app.contracts.protocol.execution import terminal_digest
from app.contracts.receipts import decode_result_inbox
from app.persistence.activity import ActivityStore
from app.persistence.attempt_archives import AttemptArchiveStore
from app.persistence.history_archive import HistoryWriter
from app.worker.state.database import WORKER_ID, KeyValue
from app.worker.state.sessions import attempt_session
from scripts.migrate_attempt_sessions import migrate
from tests.flow_fixtures import activity_record
from tests.test_conversation_history import SESSION


@pytest.mark.isolated_schema
async def test_attempt_cutover_preserves_owner_archive_and_receipts(store, completed_open_initial, tmp_path):
    flow, _, _, request, _ = completed_open_initial
    attempt, job = flow.required_attempt_id, request.arguments.job_id
    url = store.database.database_url
    KeyValue(tmp_path, WORKER_ID).set("worker-a")
    record = HistoryItem(id="recorded:1", role="assistant", kind="message", content=ConversationContent(text="hello"))
    writer = HistoryWriter(tmp_path, flow.id, attempt, None)
    ref = writer.add(record)
    offset = writer.flush()
    with store.connection() as c:
        c.execute("""
            ALTER INDEX attempt_archive_job_identity RENAME TO worker_archive_job_identity;
            ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields;
            ALTER TABLE jobs ADD CONSTRAINT ck_jobs_kind_fields CHECK(
                (target_worker_id IS NOT NULL) = (kind='session_archive')
            );
        """)
        # The retired columns deliberately disagree with the verified coding receipt.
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
                  "'assistant','test','hello',%s,'old')",
                  (flow.id, f"worker:{attempt}:0:{SESSION}:recorded:0000000000000000001", attempt, Jsonb({
                      "session_id": SESSION, "session_generation": 0, "record_id": f"{SESSION}:recorded:1", "_history": ref,
                  })))
    with pytest.raises(ValueError, match="migrate_attempt_sessions"):
        store.init_db()
    with pytest.raises(ValueError, match="missing Worker"):
        migrate(url, [], apply=True)
    with store.connection() as c:
        c.execute("INSERT INTO amp_thread_archives VALUES ('worker-a','pending')")
    with pytest.raises(ValueError, match="archive queues"):
        migrate(url, [tmp_path], apply=True)
    with store.connection() as c:
        c.execute("DELETE FROM amp_thread_archives")
    assert migrate(url, [tmp_path]) == 1
    assert attempt_session(tmp_path, attempt) is None
    assert migrate(url, [tmp_path], apply=True) == 1
    assert migrate(url, [tmp_path], apply=True) == 0
    store.init_db()
    assert attempt_session(tmp_path, attempt) == SESSION
    selected = store.attempts.get_current_attempt(flow)
    assert "legacy" not in selected.model_dump_json()
    store.attempts.update_attempt(selected)
    with store.connection() as c:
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
    assert cleanup.payload == {"attempt_id": attempt, "flow_id": flow.id}
    row = store.database.one("SELECT key,metadata FROM console_activity WHERE version=100")
    assert row["key"] == f"worker:{attempt}:recorded:0000000000000000001"
    assert row["metadata"]["record_id"] == f"{attempt}:recorded:1"
    assert SESSION not in json.dumps(row)
    # The first refresh after cutover starts on page one. Existing bytes must stay published only once.
    writer = HistoryWriter(tmp_path, flow.id, attempt, offset)
    item = activity_record(flow, row["key"], "worker", "message", "assistant", attempt_id=attempt, body="hello")
    assert not ActivityStore(store.database).append_worker(flow.id, item, writer, record)
    assert writer.flush() == offset
