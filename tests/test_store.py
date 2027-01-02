import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.errors import CheckViolation, ForeignKeyViolation, UniqueViolation
from psycopg.types.json import Jsonb

from app.contracts.protocol import execution as execution_rpc
from app.contracts.receipts import ResultInbox, decode_result_inbox, stop_receipt_digest
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.delivery_models import OpenedDelivery
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.github.webhooks import Audit
from app.persistence.console import ConsoleStore
from app.persistence.database import Database
from app.persistence.store import Store
from tests.database_fixtures import reset_schema, reset_sql, temporary_schema
from tests.flow_fixtures import apply_flow_event, commit_result, enqueue_job, sql_exec, sql_one
from tests.workspace_fixtures import register_worker, report_settled


@pytest.mark.parametrize("url", [
    "postgresql://reader:public-test-marker%xx@localhost/test",
    "postgresql://reader:public@public-test-marker@localhost/test",
    "postgres://reader:public@public-test-marker@localhost/test",
    "postgresql://reader:public?test@public-test-marker@localhost/test",
    "postgres://reader:public?test@public-test-marker@localhost/test",
    "host=localhost password='public-test-marker",
])
def test_database_rejects_unsafe_conninfo_before_startup(url, caplog):
    # libpq can quote malformed values or misread a password suffix as a hostname.
    with (
        patch("app.persistence.database.ControllerListener") as listener,
        patch("app.persistence.database.ConnectionPool", side_effect=AssertionError("pool started")),
        pytest.raises(ValueError, match="invalid database connection string") as error,
    ):
        Database(url)
    listener.assert_not_called()
    assert error.value.__cause__ is None and error.value.__context__ is None
    assert "public-test-marker" not in str(error.value) + caplog.text


@pytest.mark.parametrize("conninfo", [
    "postgresql://reader:public%40test@localhost/db@name?application_name=a@b",
    "postgres://reader:public%40test@localhost?application_name=a@b",
    "postgresql://reader:public%3Ftest%40marker@localhost?application_name=a@b@c",
    "postgres://reader:public%3Ftest%40marker@localhost/test?password=public@a@b",
    "postgresql://localhost/test?application_name=a@b@c",
    "host=localhost user=reader password='public@test@example'",
    "host=localhost user=reader password='public?test@public-test-marker@localhost'",
])
def test_database_preserves_valid_conninfo(conninfo):
    with patch("app.persistence.database.ConnectionPool") as pool, closing(Database(conninfo)) as db:
        assert db.database_url == db.listener.database_url == conninfo
        assert pool.call_args.kwargs["conninfo"] == conninfo


@pytest.mark.isolated_schema
def test_startup_leaves_pre185_receipts_for_manual_upgrade(postgresql_url):
    # Even a partial old schema may contain unprocessed receipts; don't initialize around them.
    with closing(Store(postgresql_url)) as store:
        sql_exec(store, "CREATE TABLE webhook_inbox AS SELECT 'pending'::text AS state")
        with pytest.raises(ValueError, match="offline"):
            store.init_db()
        with store.database.connection() as connection:
            assert connection.execute("SELECT state FROM webhook_inbox").fetchall() == [{"state": "pending"}]
            assert connection.execute("SELECT to_regclass('events') AS name").fetchone() == {"name": None}


@pytest.mark.isolated_schema
def test_startup_does_not_repair_an_incomplete_current_schema(store):
    sql_exec(store, "DROP TABLE github_sync_state")
    with pytest.raises(ValueError, match="offline"):
        store.init_db()
    assert sql_one(store, "SELECT to_regclass('github_sync_state') AS name") == {"name": None}


@pytest.mark.isolated_schema
def test_webhook_index_upgrade_preserves_unfinished_receipts(store):
    def indexes():
        return {row["indexname"] for row in store.database.all(
            "SELECT indexname FROM pg_indexes WHERE schemaname=current_schema() AND tablename='events'"
        )}

    expected = {"events_pkey", "ux_events_inbox_position", "ix_webhook_active", "ix_webhook_retention"}
    assert indexes() == expected
    store.webhooks.receive("pending", "issues", {}, "digest")
    # Old schemas allowed a pending receipt with a completion time. Switching the
    # lookup predicate without validation would silently hide it from consumers.
    sql_exec(store, """
        ALTER TABLE events DROP CONSTRAINT ck_event_completion;
        DROP INDEX ix_webhook_active, ix_webhook_retention;
        CREATE INDEX ix_webhook_pending ON events(state,next_at,received_at) WHERE state IS NOT NULL;
        CREATE INDEX ix_webhook_order ON events ((payload #>> '{repository,full_name}'),inbox_position)
          WHERE state!='done';
        UPDATE events SET processed_at=now()
    """)
    old = indexes()
    with pytest.raises(CheckViolation, match="ck_event_completion"):
        store.init_db()
    assert indexes() == old
    sql_exec(store, "UPDATE events SET processed_at=NULL")
    store.init_db()
    assert indexes() == expected
    assert store.webhooks.claim().delivery_id == "pending"
    with pytest.raises(CheckViolation, match="ck_event_completion"):
        sql_exec(store, "UPDATE events SET state='done'")


@pytest.mark.isolated_schema
def test_activity_indexes_on_bootstrap_and_upgrade(store):
    def indexes():
        return {row["indexname"] for row in store.database.all(
            "SELECT indexname FROM pg_indexes WHERE schemaname=current_schema() AND tablename='console_activity'"
        )}

    expected = {
        "console_activity_pkey", "ix_console_activity_attempt", "ix_console_activity_attempt_key",
        "ix_console_digest", "ux_console_flow_evidence", "ux_console_archived_pr", "ux_console_flow_origin",
    }
    assert indexes() == expected

    # Existing databases must get the same unrestricted index as fresh installs.
    definition = (
        "SELECT NOT indisunique AND indpred IS NULL AND indnkeyatts=3"
        " AND pg_get_indexdef(indexrelid,1,true)='flow_id' AND pg_get_indexdef(indexrelid,2,true)='attempt_id'"
        " AND pg_get_indexdef(indexrelid) LIKE '%%(flow_id, attempt_id, key text_pattern_ops)'"
        " FROM pg_index WHERE indrelid='console_activity'::regclass"
        " AND indexrelid=to_regclass('ix_console_activity_attempt_key')"
    )
    assert store.database.scalar(definition)
    flow = store.flows.create_flow("owner/repo", 1, None)
    versions = "SELECT version,key,digest FROM console_activity WHERE flow_id=%s ORDER BY version"
    before = store.database.all(versions, (flow.id,))

    # The old evidence index would silently survive CREATE INDEX IF NOT EXISTS.
    sql_exec(store, """
        DROP INDEX ix_console_activity_attempt_key, ux_console_flow_evidence;
        CREATE UNIQUE INDEX ux_console_flow_evidence ON console_activity(flow_id,attempt_id,kind)
            WHERE source='flow' AND kind IN ('archive','merge','archive_correction');
        CREATE UNIQUE INDEX ux_console_flow_attempt_start ON console_activity(flow_id,attempt_id)
            WHERE source='flow' AND kind='attempt_started';
        CREATE INDEX ix_console_pending_agent ON console_activity(flow_id,attempt_id,version) WHERE awaiting_agent;
        CREATE INDEX ix_console_parent ON console_activity(flow_id,parent_key,occurred_at,key);
        CREATE INDEX ix_console_object ON console_activity(flow_id,key,deleted DESC,updated_at DESC,version DESC);
    """)
    store.init_db()
    assert indexes() == expected
    assert store.database.scalar(definition)

    # A partially upgraded database may already have the Job index.
    sql_exec(store, "CREATE INDEX ix_console_parent ON console_activity(flow_id,parent_key,occurred_at,key)")
    store.init_db()
    assert indexes() == expected

    assert store.database.all(versions, (flow.id,)) == before
    insert = (
        "INSERT INTO console_activity(flow_id,attempt_id,version,key,source,kind,occurred_at,updated_at,"
        "author,title,body,digest) VALUES (%s,%s,%s,%s,'flow',%s,now(),now(),'','','','')"
    )
    with store.database.connection() as connection, connection.transaction(force_rollback=True):
        for i, kind in enumerate(("attempt_started", "archive", "merge", "archive_correction")):
            connection.execute(insert, (flow.id, flow.required_attempt_id, -1 - i, kind, kind))
            with pytest.raises(UniqueViolation) as error, connection.transaction():
                connection.execute(insert, (flow.id, flow.required_attempt_id, -10 - i, kind, kind))
            assert error.value.diag.constraint_name == "ux_console_flow_evidence"


@pytest.mark.isolated_schema
def test_child_flow_ids_survive_upgrade_and_restart(store):
    flow_kind_index = (
        "SELECT NOT indisunique AND indpred IS NULL AND indnkeyatts=2"
        " AND pg_get_indexdef(indexrelid,1,true)='flow_id' AND pg_get_indexdef(indexrelid,2,true)='kind'"
        " FROM pg_index WHERE indrelid='jobs'::regclass AND indexrelid=to_regclass('ix_jobs_flow_kind')"
    )
    assert store.database.scalar(flow_kind_index)
    # A legacy link must migrate once without overwriting later changes on startup.
    parent, first, second = [store.flows.create_flow("owner/repo", n, 42) for n in range(1, 4)]
    initial = enqueue_job(store, first.id, JobKind.INITIAL)
    sql_exec(store, "UPDATE flows SET child_flow_id=%s WHERE id=%s", (first.id, parent.id))
    sql_exec(store, "CREATE OR REPLACE FUNCTION console_refresh(identity bigint, baseline boolean DEFAULT false)"
                    " RETURNS void AS $$ BEGIN RETURN; END; $$ LANGUAGE plpgsql")
    sql_exec(store, "ALTER TABLE flows DROP COLUMN child_flow_ids, DROP COLUMN depends_on")
    sql_exec(store, "DROP INDEX ix_jobs_flow_kind")
    store.init_db()
    assert store.database.scalar(flow_kind_index)
    assert [job.id for job in store.jobs.list_jobs(first.id)] == [initial.id]
    assert store.flows.get_flow(parent.id).depends_on == []
    assert store.flows.get_flow(parent.id).child_flow_ids == [first.id]
    assert store.flows.get_flow(first.id).child_flow_ids == [first.id]
    console = ConsoleStore(store.database)
    assert console.detail(parent.id).child_flow_ids == [first.id]
    assert console.detail(first.id).child_flow_ids == []

    store.flows.set_child_flow_ids(parent.id, [second.id, first.id])
    with pytest.raises(ValueError, match="Unknown"):
        store.flows.set_child_flow_ids(parent.id, [first.id, -1])
    store.init_db()
    assert store.flows.get_flow(parent.id).child_flow_ids == [second.id, first.id]
    assert store.flows.set_child_flow_ids(parent.id, []).child_flow_ids == []


def test_historical_flow_rejects_child_changes(store, service):
    # Imported history remains read-only even when all child IDs are valid.
    parent = store.flows.create_flow("owner/repo", 1, 42)
    service.cancel(parent)
    sql_exec(store, "UPDATE flows SET history_only=true WHERE id=%s", (parent.id,))
    with pytest.raises(ValueError, match="read-only"):
        store.flows.set_child_flow_ids(parent.id, [])
    assert store.flows.get_flow(parent.id).child_flow_ids == [parent.id]


@pytest.mark.isolated_schema
def test_startup_preserves_legacy_binding_identity(store, service):
    flow = store.flows.create_flow("owner/repo", 18, installation_id=42)
    snapshot = {"coding": {"repo_identity": "w:owner/repo"}}
    job = enqueue_job(store, flow.id, JobKind.CODING, snapshot)
    service.cancel(flow)
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    with store.database.connection() as connection:
        connection.execute("ALTER TABLE flow_executions ALTER COLUMN repo_identity SET NOT NULL")
        connection.execute(
            "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at,released_at,repo_identity)"
            " VALUES (%s,'w','slot',1,now(),now(),'historical value')", (flow.id,),
        )

    store.init_db()
    store.init_db()

    assert store.jobs.get_job(job.id).payload == snapshot
    assert sql_one(store, 
        "SELECT repo_identity FROM flow_executions WHERE flow_id=%s", (flow.id,),
    ) == {"repo_identity": "historical value"}

    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    other = store.flows.create_flow(flow.repo, 19, installation_id=42)
    initial = enqueue_job(store, other.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch").id == initial.id
    with store.database.connection() as connection:
        assert connection.execute(
            "SELECT repo_identity FROM flow_executions WHERE flow_id=%s", (other.id,),
        ).fetchone() == {"repo_identity": ""}
        assert connection.execute(
            "SELECT attnotnull FROM pg_attribute WHERE attrelid='flow_executions'::regclass AND attname='repo_identity'"
        ).fetchone()["attnotnull"]


@pytest.mark.isolated_schema
def test_upgrade_preserves_attempts_without_model_overrides(store, service):
    flow = service.create_flow("owner/repo", 7, 42, coding_agent="amp")
    sql_exec(store, "ALTER TABLE attempts DROP COLUMN coding_model")
    store.init_db()
    attempt = store.attempts.get_current_attempt(flow)
    assert (attempt.coding_agent, attempt.coding_model) == ("amp", None)


@pytest.mark.isolated_schema
def test_upgrade_fills_missing_flow_base(store, service):
    flow = service.create_flow("owner/repo", 7, 42)
    with store.database.connection() as conn:
        conn.execute("ALTER TABLE flows ALTER COLUMN base_branch DROP NOT NULL, ALTER COLUMN base_branch DROP DEFAULT")
        conn.execute("UPDATE flows SET base_branch=NULL WHERE id=%s", (flow.id,))

    store.init_db()
    assert store.flows.get_flow(flow.id).base_branch == "main"


@pytest.mark.isolated_schema
def test_startup_adds_missing_columns_to_existing_v3_settings(store):
    from app.domain.models import AgentModelSettings
    from app.persistence.workers import SettingsStore

    # An older installation already has live model settings and a revision used by open tabs.
    with store.database.connection() as connection:
        connection.execute("ALTER TABLE runtime_settings DROP COLUMN skill_repository, DROP COLUMN agy_model,"
                           " DROP COLUMN agy_effort, DROP COLUMN models")
        connection.execute("UPDATE runtime_settings SET codex_model='existing', revision=7 WHERE id=1")
    store.init_db()
    settings = SettingsStore(store.database)
    assert settings.get().model_dump() == {"models": {}, "revision": 7}
    # Legacy JSONB rows without utility_model/utility_effort fill defaults on read and persist them on save.
    sql_exec(store, 
        "UPDATE runtime_settings SET models='{\"codex\":{\"model\":\"legacy\",\"effort\":\"high\"}}'::jsonb WHERE id=1"
    )
    assert settings.get().models["codex"] == AgentModelSettings(
        model="legacy", effort="high", utility_model=None, utility_effort=None,
    )
    settings.update(
        {"codex": AgentModelSettings(model="new", effort=None, utility_model="fast", utility_effort="low")},
        expected_revision=7,
    )
    store.init_db()
    assert settings.get().models["codex"] == AgentModelSettings(
        model="new", effort=None, utility_model="fast", utility_effort="low",
    )
    assert sql_one(store, 
        "SELECT models, codex_model, revision, skill_repository, agy_model, agy_effort FROM runtime_settings WHERE id=1"
    ) == {
        "models": {"codex": {"model": "new", "effort": None, "utility_model": "fast", "utility_effort": "low"}},
        "codex_model": "existing", "revision": 8, "skill_repository": None, "agy_model": None, "agy_effort": None,
    }


@pytest.mark.isolated_schema
def test_startup_repairs_waiting_actions_on_existing_v3(store):
    # An older view keeps publishing unknown after the worker starts supporting pauses.
    with store.database.connection() as connection:
        definition = connection.execute("SELECT pg_get_viewdef('console_facts'::regclass) AS sql").fetchone()["sql"]
        connection.execute("CREATE OR REPLACE VIEW console_facts AS " + definition.replace("'awaiting_input'", "'unknown'"))
    flow = store.flows.create_flow("owner/paused", 1, None)
    store.attempts.bind_delivery(flow.current_attempt_id, "fix/paused")
    sql_exec(store, "UPDATE attempts SET delivery_state='waiting' WHERE id=%s", (flow.current_attempt_id,))
    console = ConsoleStore(store.database)
    assert console.detail(flow.id).action == "unknown"
    store.init_db()
    assert console.detail(flow.id).action == "awaiting_input"
    migrated = store.attempts.get_current_attempt(flow)
    assert migrated.awaiting_input and migrated.delivery is not None and migrated.delivery.state is DeliveryState.NONE


def test_current_schema_restarts_in_a_read_only_transaction(store):
    with store.database.transaction() as db:
        with db.connection() as connection:
            connection.execute("SET TRANSACTION READ ONLY")
        db.init_db()


@pytest.mark.isolated_schema
def test_upgrade_refreshes_legacy_job_error_codes_without_activity(store):
    flow = store.flows.create_flow("owner/repo", 1, None)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    with store.database.connection() as conn:
        old = conn.execute("SELECT pg_get_viewdef('console_facts'::regclass) AS definition").fetchone()["definition"]
        conn.execute("CREATE OR REPLACE VIEW console_facts AS " + old.replace("verification_error", "execution_error"))
        conn.execute("UPDATE jobs SET verify_last_error='private' WHERE id=%s", (job.id,))
    query = "SELECT facts->>'error_code' AS code,activity_version FROM console_flows WHERE flow_id=%s"
    before = sql_one(store, query, (flow.id,))
    assert before["code"] == "execution_error"
    store.init_db()
    assert sql_one(store, query, (flow.id,)) == {
        "code": "verification_error", "activity_version": before["activity_version"],
    }


@pytest.mark.isolated_schema
def test_v3_upgrade_backfills_diagnostics_without_creating_activity(store):
    flow = store.flows.create_flow("owner/repo", 1, None)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    # Reproduce the old view's column signature and stored card, including its real job.
    with store.database.connection() as conn:
        old_columns = conn.execute(
            "SELECT string_agg(quote_ident(attname),',' ORDER BY attnum) AS names FROM pg_attribute"
            " WHERE attrelid='console_facts'::regclass AND attnum BETWEEN 1 AND"
            " (SELECT attnum FROM pg_attribute WHERE attrelid='console_facts'::regclass AND attname='history_only')"
        ).fetchone()["names"]
        conn.execute("ALTER VIEW console_facts RENAME TO original_facts")
        conn.execute("CREATE VIEW console_facts AS SELECT " + old_columns + " FROM original_facts")
        conn.execute("CREATE OR REPLACE FUNCTION console_refresh(identity bigint, baseline boolean DEFAULT false)"
                     " RETURNS void AS $$ BEGIN RETURN; END; $$ LANGUAGE plpgsql")
        conn.execute("DROP TRIGGER console_notify_detail ON console_flows")
        before = conn.execute(
            "UPDATE console_flows c SET facts=to_jsonb(f) FROM console_facts f WHERE f.id=c.flow_id"
            " RETURNING state_version,activity_version"
        ).fetchone()
    store.init_db()
    detail = ConsoleStore(store.database).detail(flow.id)
    assert f"任务 #{job.id}" in detail.reason and detail.state_version == before["state_version"] + 1
    with store.database.connection() as conn:
        after = conn.execute("SELECT activity_version FROM console_flows").fetchone()
        assert after["activity_version"] == before["activity_version"]
    with store.database.transaction() as tx:
        with tx.connection() as conn:
            conn.execute("SET TRANSACTION READ ONLY")
        tx.init_db()


@pytest.mark.isolated_schema
def test_unknown_version_rejected_even_when_all_tables_are_current(store):
    with store.database.connection() as connection:
        connection.execute("DROP TABLE flowtool_schema_version; CREATE TABLE flowtool_schema_version(version integer);")
        connection.execute("INSERT INTO flowtool_schema_version VALUES(4)")
    with pytest.raises(ValueError, match="offline"):
        store.init_db()


def test_persisted_timestamps_follow_the_injected_clock(postgresql_url):
    # Recovery simulations inject a clock; newly created work must share their timeline.
    now = datetime(2026, 9, 1, tzinfo=UTC)
    with closing(Store(postgresql_url, clock=lambda: now)) as store:
        flow = store.flows.create_flow("owner/clock", 1, None)
        attempt = store.attempts.get_current_attempt(flow)
        job = enqueue_job(store, flow.id, JobKind.INITIAL)
        assert flow.created_at == attempt.created_at == job.created_at == now

        now += timedelta(seconds=10)
        store.attempts.update_attempt(attempt)
        store.webhooks.reserve(Audit("clock-event", "issues", {}), flow.id)
        event = sql_one(store, 
            "SELECT recorded_at FROM events WHERE delivery_id='clock-event'"
        )
        assert attempt.updated_at == now
        assert event is not None and event["recorded_at"] == now


@pytest.mark.parametrize("state", [FlowState.QUEUED, FlowState.BLOCKED])
def test_only_one_active_flow_exists_per_issue(store: Store, service, state: FlowState) -> None:
    flow = store.flows.create_flow("owner/repo", 7, installation_id=11)
    if state is FlowState.BLOCKED:
        flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)

    with pytest.raises(UniqueViolation):
        store.flows.create_flow("owner/repo", 7, installation_id=11)
    assert service.create_flow(flow.repo, flow.issue_number, 11) is None

    service.cancel(flow)
    archived = store.flows.get_flow(flow.id)
    assert archived is not None and archived.archive_reason is ArchiveReason.ABANDONED
    replacement = service.create_flow(flow.repo, flow.issue_number, 11)

    assert replacement is not None
    assert replacement.id != flow.id
    assert store.flows.get_active_flow("owner/repo", 7) == replacement
    with pytest.raises(ValueError, match="already active"):
        service.resume(flow, expected_attempt_id=flow.required_attempt_id)


@pytest.mark.parametrize("kind", [JobKind.INITIAL, JobKind.ARCHIVE])
def test_enqueue_requires_a_workflow_transaction(store: Store, kind: JobKind) -> None:
    # Even ARCHIVE (which skips the state event) must not commit outside its caller's unit.
    flow = store.flows.create_flow("owner/repo", 8, installation_id=12)
    with pytest.raises(ValueError, match="workflow transaction"):
        store.jobs.enqueue_job(flow, kind)
    assert store.jobs.list_jobs(flow.id) == []
    assert store.flows.get_flow(flow.id) == flow


def test_stale_reopen_after_second_archive_cannot_start_a_third_attempt(store: Store, service) -> None:
    # A delayed duplicate would pass a state-only check once the second execution also ends.
    stale = service.create_flow("owner/repo", 8, installation_id=12)
    assert stale is not None
    service.cancel(stale)
    flow = service.resume(stale, expected_attempt_id=stale.required_attempt_id)
    with pytest.raises(ValueError, match="no longer current"):
        service.cancel(stale)
    service.cancel(flow)
    with pytest.raises(ValueError, match="no longer current"):
        service.resume(stale, expected_attempt_id=stale.required_attempt_id)
    owners = [stale.current_attempt_id, flow.current_attempt_id]
    assert owners[0] != owners[1]
    assert [a.id for a in store.attempts.list_attempts(flow.id)] == owners
    assert [j.attempt_id for j in store.jobs.list_jobs(flow.id)] == owners


def test_concurrent_reopen_selects_one_attempt_and_initial(store, service):
    # Two submissions from the same archived page must never create separate successors.
    flow = service.create_flow("owner/repo", None, 42, task_content="do it")
    service.cancel(flow)
    ready = Barrier(2)

    def reopen():
        ready.wait(timeout=5)
        try:
            return service.resume(flow, expected_attempt_id=flow.required_attempt_id)
        except ValueError as exc:
            assert "no longer current" in str(exc)
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(reopen) for _ in range(2)]
        results = [f.result(timeout=5) for f in futures]
    assert results.count(None) == 1
    winner = next(result for result in results if result is not None)
    assert store.flows.get_flow(flow.id) == winner
    assert [a.id for a in store.attempts.list_attempts(flow.id)] == [flow.current_attempt_id, winner.current_attempt_id]
    assert [j.attempt_id for j in store.jobs.list_jobs(flow.id)] == [flow.current_attempt_id] + [winner.current_attempt_id]


def test_superseded_job_cannot_be_reowned_or_enqueue_work_for_new_attempt(store, service):
    # A delayed derived job must not adopt the pointer it finds on the Flow after reopen.
    old = service.create_flow("owner/repo", 4, 42)
    original, = store.jobs.list_jobs(old.id)
    service.cancel(old)
    new = service.resume(old, expected_attempt_id=old.required_attempt_id)
    with pytest.raises(ValueError, match="current Attempt"), store.flows.locked(new.id) as context:
        store.jobs.using(context.database).enqueue_job(old, JobKind.INITIAL)
    with pytest.raises(ValueError, match="current Attempt"), store.flows.locked(new.id) as context:
        store.jobs.using(context.database).enqueue_job(
            context.flow, JobKind.CODING, source_job_id=original.id, source_key="delayed",
        )
    with pytest.raises(CheckViolation, match="immutable"), store.database.connection() as connection:
        connection.execute("UPDATE jobs SET attempt_id=%s WHERE id=%s", (new.current_attempt_id, original.id))
    other = store.flows.create_flow("owner/other", 4, 42)
    with pytest.raises(ForeignKeyViolation), store.database.connection() as connection:
        connection.execute("UPDATE flows SET current_attempt_id=%s WHERE id=%s", (other.current_attempt_id, new.id))
    with pytest.raises(CheckViolation, match="selected Attempt"), store.database.connection() as connection:
        connection.execute("UPDATE flows SET current_attempt_id=NULL WHERE id=%s", (new.id,))
    assert [j.attempt_id for j in store.jobs.list_jobs(old.id)] == [old.current_attempt_id] + [new.current_attempt_id]


def test_attempt_and_job_lifecycle_round_trip(store: Store, monkeypatch) -> None:
    # Pydantic ignores extra fields. Check the actual PostgreSQL results, including RETURNING.
    execute = psycopg.Cursor.execute

    def check_columns(cursor, *args, **kwargs):
        result = execute(cursor, *args, **kwargs)
        assert {"codex_session_id", "session_generation", "observed_session_id"}.isdisjoint(
            column.name for column in cursor.description or ()
        )
        return result

    monkeypatch.setattr(psycopg.Cursor, "execute", check_columns)

    flow = store.flows.create_flow("owner/repo", 8, installation_id=12, coding_agent="codex")
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt.delivery is None
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, f"flow/{flow.id}")
    attempt = attempt.model_copy(update={"delivery": delivery})
    register_worker(store, "worker-1", repo=flow.repo)

    job = enqueue_job(store, flow.id, JobKind.INITIAL, payload={"issue_number": 8})
    claimed = JobSchedulingService(store.database).assign_job("worker-1", "assignment-1")

    assert store.attempts.get_current_attempt(flow) == attempt
    assert delivery.branch == f"flow/{flow.id}"
    assert claimed is not None
    assert claimed.id == job.id
    assert claimed.state is JobState.RUNNING
    assert claimed.attempt == 1
    assert claimed.payload is not None and claimed.payload == job.payload
    assert claimed.payload["issue_number"] == 8
    assert claimed.payload["workspace_init"]["base_branch"] == "main"
    assert claimed.assigned_worker_id == "worker-1"
    assert claimed.assignment_token == "assignment-1"

    assert store.assignments.start_assignment(claimed.id, attempt.id, "worker-1", "wrong") is False
    assert store.assignments.start_assignment(
        claimed.id, attempt.id, "worker-1", "assignment-1"
    ) is True
    assert store.flows.get_flow_execution(flow.id).worker_id == "worker-1"  # type: ignore[union-attr]
    assert store.assignments.heartbeat_assignment(claimed.id, "worker-1", "assignment-1") is True
    assert store.assignments.finish_assignment(
        claimed.id, "worker-1", "assignment-1", JobState.DONE
    ) is True
    finished = store.jobs.get_job(claimed.id)
    assert finished is not None
    assert finished.state is JobState.DONE

    current = store.flows.get_flow(flow.id)
    assert current is not None and current.state is FlowState.RUNNING
    store.init_db()
    assert store.flows.get_flow(flow.id) == current
    assert store.attempts.get_current_attempt(flow) == attempt
    assert store.jobs.get_job(claimed.id) == finished
    assert store.attempts.get_current_attempt(flow).delivery == delivery
    assert store.attempts.get_delivery(flow.id) == delivery


def test_bind_delivery_fills_base_once_and_preserves_existing_delivery(store: Store) -> None:
    # Reopened attempts reserve a branch before coding learns the default branch.
    flow = store.flows.create_flow("owner/repo", 18, installation_id=42)
    attempt_id = flow.required_attempt_id
    reserved = store.attempts.bind_delivery(attempt_id, "topic")
    reserved.head_sha = "abc"
    store.attempts.update_delivery(reserved)
    bound = store.attempts.bind_delivery(attempt_id, "topic", base_branch="trunk")
    assert bound.base_branch == "trunk" and bound.head_sha == "abc"
    assert store.attempts.bind_delivery(attempt_id, "topic", base_branch="new-default") == bound
    with pytest.raises(ValueError, match="already bound to branch topic"):
        store.attempts.bind_delivery(attempt_id, "another")
    assert store.attempts.get_current_attempt(flow).delivery == bound


def test_flow_binding_delivery_and_tool_ledger_round_trip(store: Store) -> None:
    register_worker(store, "worker-a", repo="owner/repo", epoch="epoch-a")
    flow = store.flows.create_flow("owner/repo", 18, installation_id=42)
    attempt = store.attempts.get_current_attempt(flow)

    job = enqueue_job(store, flow.id, JobKind.INITIAL)

    claimed = JobSchedulingService(store.database).assign_job("worker-a", "token-a", "epoch-a")
    assert claimed is not None and claimed.id == job.id
    execution = store.flows.get_flow_execution(flow.id)
    assert execution is not None
    assert execution.worker_id == "worker-a"

    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/1")
    delivery.base_branch = "trunk"
    store.attempts.update_delivery(delivery)
    assert store.attempts.get_delivery(flow.id).state is DeliveryState.NONE  # type: ignore[union-attr]

    def reserve():
        return store.tool_calls.reserve(
            call_id="call-a",
            flow_id=flow.id,
            attempt_id=attempt.id,
            job_id=job.id,
            name="flow.open_pr",
            arguments={"title": "Fix", "body": "Done"},
        )

    call, created = reserve()
    assert created is True
    assert call.response is None
    store.tool_calls.complete("call-a", OpenedDelivery(pr_number=7, url="https://github.com/owner/repo/pull/17", head_sha="abc", delivery_version=1))
    replay, created = reserve()
    assert created is False
    assert replay.response == OpenedDelivery(pr_number=7, url="https://github.com/owner/repo/pull/17", head_sha="abc", delivery_version=1)


def test_pr_numbers_are_scoped_by_repository(store: Store) -> None:
    first = store.flows.create_flow("owner/first", 1, installation_id=42)
    second = store.flows.create_flow("owner/second", 1, installation_id=42)
    first_delivery = store.attempts.bind_delivery(first.required_attempt_id, f"flow/{first.id}")
    second_delivery = store.attempts.bind_delivery(second.required_attempt_id, f"flow/{second.id}")
    first_delivery.pr_number = 7
    second_delivery.pr_number = 7

    store.attempts.update_delivery(first_delivery)
    store.attempts.update_delivery(second_delivery)

    assert store.flows.get_flow_by_pr("owner/first", 7) == first
    assert store.flows.get_flow_by_pr("owner/second", 7) == second


def test_only_unstarted_remote_assignments_can_be_requeued(store: Store) -> None:
    flow = store.flows.create_flow("owner/repo", 9, installation_id=None)
    attempt = store.attempts.get_current_attempt(flow)

    register_worker(store, "worker-1", repo=flow.repo)
    first = enqueue_job(store, flow.id, JobKind.INITIAL)
    assigned = JobSchedulingService(store.database).assign_job("worker-1", "assignment-1")
    assert assigned is not None
    assert store.assignments.requeue_assignment(first.id, "worker-1", "assignment-1") is True
    requeued = store.jobs.get_job(first.id)
    assert requeued is not None
    assert requeued.state is JobState.QUEUED

    assigned = JobSchedulingService(store.database).assign_job("worker-1", "assignment-2")
    assert assigned is not None
    assert store.assignments.start_assignment(
        first.id, attempt.id, "worker-1", "assignment-2"
    ) is True
    # Once the remote executor starts, replay may duplicate external effects; fail closed instead.
    assert store.assignments.requeue_assignment(first.id, "worker-1", "assignment-2") is False
    current = store.jobs.get_job(first.id)
    assert current is not None and current.state is JobState.RUNNING


def test_result_inbox_deduplicates_and_rejects_conflicting_payloads(store: Store) -> None:
    flow = store.flows.create_flow("owner/results", 33, installation_id=None)
    attempt = store.attempts.get_current_attempt(flow)

    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-1")
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-1", "token-1", "epoch-1") is not None
    assert store.assignments.start_assignment(
        job.id, attempt.id, "worker-1", "token-1", "epoch-1"
    )
    terminal = execution_rpc.Succeeded(
        job_id=job.id,
        assignment_token="token-1",
        result=execution_rpc.WorkspaceInitResult(),
    )

    record = partial(store.assignments.record_assignment_result, job.id, "worker-1", "token-1")
    # A coding receipt cannot complete the workspace job or enqueue its successor.
    wrong = terminal.model_copy(update={"result": execution_rpc.InitialTaskResult(last_message="", exit_code=0)})
    assert record("epoch-1", wrong) == "rejected"
    assert record("epoch-1", terminal) == "pending"
    assert record("epoch-1", terminal) == "pending"
    persisted = store.jobs.get_job(job.id)
    assert persisted is not None
    assert persisted.result_payload == ResultInbox(source="worker", terminal=terminal).model_dump(
        mode="json"
    )
    assert persisted.result_digest == execution_rpc.terminal_digest(terminal)
    conflict = execution_rpc.Failed(job_id=job.id, assignment_token="token-1", error="different outcome")
    assert record("epoch-1", conflict) == "conflict"
    with pytest.raises(ValueError, match="assignment"):
        record("epoch-1", terminal.model_copy(update={"job_id": job.id + 1}))
    assert [pending.id for pending in store.jobs.list_unapplied_results()] == [job.id]
    assert commit_result(store, job.id, JobState.DONE)
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-2")
    assert record("epoch-1", terminal) == "rejected"
    assert record("epoch-2", terminal) == "applied"


def test_startup_preserves_assignments_for_lease_recovery(store: Store, service) -> None:
    register_worker(store, "worker-1", repo="owner/unstarted")
    register_worker(store, "worker-2", repo="owner/started")
    unstarted_flow = store.flows.create_flow("owner/unstarted", 1, installation_id=None)
    unstarted_job = enqueue_job(store, unstarted_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-1", "unstarted-token") is not None

    started_flow = store.flows.create_flow("owner/started", 2, installation_id=None)
    started_attempt = store.attempts.get_current_attempt(started_flow)

    started_job = enqueue_job(store, started_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-2", "started-token") is not None
    assert store.assignments.start_assignment(
        started_job.id, started_attempt.id, "worker-2", "started-token"
    ) is True

    store.workers.recover_abandoned_assignments()

    recovered_unstarted = store.jobs.get_job(unstarted_job.id)
    recovered_started = store.jobs.get_job(started_job.id)
    recovered_flow = store.flows.get_flow(started_flow.id)
    assert recovered_unstarted is not None
    assert recovered_unstarted.state is JobState.RUNNING
    assert recovered_started is not None
    assert recovered_started.state is JobState.RUNNING
    assert recovered_started.recovery_deadline is not None
    worker = next(w for w in service.list_workers() if w.worker_id == "worker-2")
    (binding,) = worker.executions
    assert "recovery_deadline" not in worker.model_dump()
    assert "recovery_deadline" not in binding.model_dump()
    assert recovered_flow is not None
    assert recovered_flow.state is FlowState.RUNNING


@pytest.fixture
def lease_store(postgresql_url):
    from types import SimpleNamespace

    clock = SimpleNamespace(now=datetime(2026, 9, 1, tzinfo=UTC))
    with closing(Store(
        postgresql_url, clock=lambda: clock.now,
        lease_duration=timedelta(seconds=30), recovery_grace=timedelta(seconds=90),
    )) as store:
        yield store, clock


def test_epoch_fencing_and_started_recovery_grace(lease_store):
    store, clock = lease_store
    flow = store.flows.create_flow("owner/recovery", 31, installation_id=None)
    attempt = store.attempts.get_current_attempt(flow)

    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-1")
    queued = enqueue_job(store, flow.id, JobKind.INITIAL)
    assigned = JobSchedulingService(store.database).assign_job("worker-1", "token-1", "epoch-1")
    assert assigned is not None and assigned.id == queued.id
    assert assigned.lease_expires_at == clock.now + timedelta(seconds=30)
    assert store.assignments.start_assignment(
        queued.id, attempt.id, "worker-1", "token-1", "epoch-1"
    )

    clock.now += timedelta(seconds=10)
    store.workers.worker_disconnected(
        "worker-1", "network lost", connection_epoch="epoch-1"
    )
    recovering = store.jobs.get_job(queued.id)
    assert recovering is not None
    assert recovering.recovery_deadline == clock.now + timedelta(seconds=90)

    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-2")
    assert not store.assignments.heartbeat_assignment(
        queued.id, "worker-1", "token-1", "epoch-1"
    )
    assert store.assignments.resume_assignment(
        queued.id, "worker-1", "token-1", "epoch-2"
    )
    assert store.assignments.heartbeat_assignment(
        queued.id, "worker-1", "token-1", "epoch-2"
    )

    clock.now += timedelta(seconds=91)
    store.workers.worker_disconnected(
        "worker-1", "network lost again", connection_epoch="epoch-2"
    )
    # A lost worker can still be writing after its recovery window closes.
    clock.now += timedelta(seconds=89)
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    assert store.jobs.get_job(queued.id).state is JobState.RUNNING  # type: ignore[union-attr]
    clock.now += timedelta(seconds=1)
    assert store.assignments.sweep_expired_assignments() == (0, 1)
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    assert store.jobs.get_job(queued.id).state is JobState.FAILED  # type: ignore[union-attr]
    stop, = store.stops.pending_for_worker("worker-1")
    assert stop.job_id == queued.id
    assert store.flows.get_flow(flow.id).state is FlowState.BLOCKED  # type: ignore[union-attr]
    assert store.flows.get_flow_execution(flow.id).released_at is None  # type: ignore[union-attr]

    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-3")
    receipt = execution_rpc.ExecutionStopped(
        request_id=stop.request_id, flow_id=flow.id, job_id=queued.id,
        assignment_token="token-1", execution_nonce="executor",
    )
    assert store.stops.confirm("worker-1", receipt, "epoch-3")
    assert not store.stops.has_pending(flow.id)
    failed = store.jobs.get_job(queued.id)
    assert failed is not None and "timed out" in (failed.last_error or "")


def test_idle_flow_binding_is_not_released_by_recovery_timeout(lease_store):
    store, clock = lease_store
    register_worker(store, "worker-a", repo="owner/idle", epoch="epoch-a")
    flow = store.flows.create_flow("owner/idle", 51, installation_id=42)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "token-a", "epoch-a") is not None
    assert store.assignments.finish_assignment(
        job.id, "worker-a", "token-a", JobState.DONE, "epoch-a"
    )
    report_settled(store, job.id, epoch="epoch-a")

    execution = store.flows.get_flow_execution(flow.id)
    assert execution is not None and execution.released_at is None

    store.workers.worker_disconnected("worker-a", "lost", "epoch-a")
    clock.now += timedelta(seconds=91)
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    assert store.flows.get_flow_execution(flow.id) == execution


def test_startup_backfills_only_unpublished_workspace_leases(lease_store):
    # Old controllers could leave a claim without a lease. No worker may ever reconnect
    # to release it, but dispatch authorization alone means execution was possible.
    store, clock = lease_store

    def claim(worker):
        flow = store.flows.create_flow(f"owner/{worker}", 1, installation_id=None)
        enqueue_job(store, flow.id, JobKind.INITIAL)
        register_worker(store, worker, repo=flow.repo, epoch="old")
        job = JobSchedulingService(store.database).assign_job(worker, "token", "old")
        assert job is not None
        return job

    legacy = claim("legacy")
    valid = claim("valid")
    authorized = claim("authorized")
    assert store.assignments.authorize_dispatch(authorized.id, "authorized", "token", "old")
    started = claim("started")
    assert store.assignments.start_assignment(started.id, started.attempt_id, "started", "token", "old")
    pending = claim("pending")
    terminal = execution_rpc.Failed(job_id=pending.id, assignment_token="token", error="preparation failed")
    with store.transaction() as tx:
        tx.database.lock_workflow(pending.flow_id)
        tx.jobs.record_control_result(tx.database.lock_job(pending.id), terminal, terminal.error)
    sql_exec(store, "UPDATE jobs SET lease_expires_at=NULL WHERE id<>%s", (valid.id,))

    store.init_db()
    startup = clock.now
    store.workers.recover_abandoned_assignments()
    assert store.jobs.get_job(legacy.id).lease_expires_at == startup
    clock.now += timedelta(seconds=1)
    store.workers.recover_abandoned_assignments()
    assert store.jobs.get_job(legacy.id).lease_expires_at == startup
    assert store.assignments.sweep_expired_assignments() == (1, 0)
    restored = store.jobs.get_job(legacy.id)
    assert restored.state is JobState.QUEUED
    assert restored.assignment_token is None and restored.assigned_worker_id is None
    assert all(w.current_job_id is None for w in store.workers.list_workspaces("legacy"))
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    for job in (authorized, started):
        retained = store.jobs.get_job(job.id)
        assert retained.state is JobState.RUNNING and retained.recovery_deadline is not None
        assert retained.lease_expires_at is None
    pending = store.jobs.get_job(pending.id)
    assert pending.state is JobState.RUNNING and pending.lease_expires_at is None
    assert pending.result_received_at is not None and pending.result_applied_at is None
    assert store.jobs.get_job(valid.id).lease_expires_at == valid.lease_expires_at
    register_worker(store, "legacy", repo="owner/legacy", epoch="new")
    assert not store.assignments.start_assignment(legacy.id, legacy.attempt_id, "legacy", "token", "new")
    assert JobSchedulingService(store.database).assign_job("legacy", "fresh", "new").id == legacy.id


def test_unstarted_assignment_is_requeued_only_after_lease_expiry(lease_store):
    store, clock = lease_store
    flow = store.flows.create_flow("owner/unstarted-lease", 32, installation_id=None)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch-1")
    assert JobSchedulingService(store.database).assign_job("worker-1", "token-1", "epoch-1") is not None
    store.workers.worker_disconnected(
        "worker-1", "network lost", connection_epoch="epoch-1"
    )
    assert store.assignments.sweep_expired_assignments() == (0, 0)

    clock.now += timedelta(seconds=31)
    assert store.assignments.sweep_expired_assignments() == (1, 0)
    assert store.jobs.get_job(job.id).state is JobState.QUEUED  # type: ignore[union-attr]


@pytest.mark.parametrize("contender_id", ["worker-2", "worker-1"])
def test_concurrent_stores_do_not_claim_the_same_job(
    store: Store, postgresql_url: str, contender_id
) -> None:
    # Both independent stores race for one Flow; its revision cannot overlap the
    # winning initial job, even when another worker has a suitable idle directory.
    flow = store.flows.create_flow("owner/queue", 12, installation_id=None)
    queued = enqueue_job(store, flow.id, JobKind.INITIAL)
    following = enqueue_job(store, flow.id, JobKind.CODING)
    other = Store(postgresql_url)
    register_worker(store, "worker-1", repo=flow.repo)
    register_worker(store, "worker-2", repo=flow.repo)
    ready = Barrier(2)

    def assign(instance, worker, token):
        ready.wait(timeout=5)
        return JobSchedulingService(instance.database).assign_job(worker, token)

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(assign, store, "worker-1", "assignment-1")
            second = executor.submit(assign, other, contender_id, "assignment-2")
            outcomes = [first.result(timeout=5), second.result(timeout=5)]
    finally:
        other.close()

    winner = next(job for job in outcomes if job is not None)
    assert winner is not None and winner.id == queued.id
    assert outcomes.count(None) == 1
    persisted = store.jobs.get_job(queued.id)
    pending = store.jobs.get_job(following.id)
    assert persisted is not None and persisted.assigned_worker_id == winner.assigned_worker_id
    assert persisted.attempt == 1
    assert pending is not None and pending.state is JobState.QUEUED


def test_assignment_rechecks_epoch_under_worker_lock(store, postgresql_url, monkeypatch):
    # Reconnect commits immediately before the assignment acquires worker locks.
    flow = store.flows.create_flow("owner/changed-worker", 13, installation_id=None)
    queued = enqueue_job(store, flow.id, JobKind.INITIAL)
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch")
    other = Store(postgresql_url)
    execute = psycopg.Connection.execute
    replaced = False

    def observed(connection, query, *args, **kwargs):
        nonlocal replaced
        if not replaced and query == "SELECT worker_id,workspace FROM workers ORDER BY worker_id,workspace FOR UPDATE":
            replaced = True
            register_worker(other, "worker-1", repo=flow.repo, epoch="new-epoch")
        return execute(connection, query, *args, **kwargs)

    monkeypatch.setattr(psycopg.Connection, "execute", observed)
    try:
        assert JobSchedulingService(store.database).assign_job("worker-1", "token", "epoch") is None
    finally:
        other.close()
    assert store.jobs.get_job(queued.id).state is JobState.QUEUED
    assert store.flows.get_flow_execution(flow.id) is None


def test_registered_slot_and_attempt_affinity_is_enforced(store: Store) -> None:
    register_worker(store, "worker-a", repo="owner/first")
    register_worker(store, "worker-b", repo="owner/second")
    first_flow = store.flows.create_flow("owner/first", 21, installation_id=None)
    second_flow = store.flows.create_flow("owner/second", 22, installation_id=None)
    first_attempt = store.attempts.get_current_attempt(first_flow)

    first = enqueue_job(store, first_flow.id, JobKind.INITIAL)
    second = enqueue_job(store, second_flow.id, JobKind.INITIAL)

    first_claim = JobSchedulingService(store.database).assign_job("worker-a", "token-a")
    assert first_claim is not None and first_claim.id == first.id
    assert JobSchedulingService(store.database).assign_job("worker-a", "another-token") is None
    second_claim = JobSchedulingService(store.database).assign_job("worker-b", "token-b")
    assert second_claim is not None and second_claim.id == second.id
    assert store.assignments.start_assignment(
        first.id, first_attempt.id, "worker-a", "token-a"
    ) is True
    assert store.assignments.finish_assignment(first.id, "worker-a", "token-a", JobState.DONE)
    report_settled(store, first.id)

    revision = enqueue_job(store, first_flow.id, JobKind.CODING)
    assert store.assignments.finish_assignment(second.id, "worker-b", "token-b", JobState.DONE)
    assert JobSchedulingService(store.database).assign_job("worker-b", "wrong-worker") is None
    affinity_claim = JobSchedulingService(store.database).assign_job("worker-a", "right-worker")
    assert affinity_claim is not None and affinity_claim.id == revision.id


def test_failed_flow_retry_reactivates_its_released_execution(store: Store, service) -> None:
    # A failed Flow keeps its execution history row; retry must reactivate that row instead of
    # inserting the same flow_id again and making the queued retry permanently unassignable.
    register_worker(store, "worker-a", repo="owner/retry")
    flow = store.flows.create_flow("owner/retry", 23, installation_id=None)
    failed = enqueue_job(store, flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "token-a") is not None
    assert store.assignments.finish_assignment(failed.id, "worker-a", "token-a", JobState.FAILED)
    flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
    assert store.flows.release_flow_execution(flow.id)
    original = store.flows.get_flow_execution(flow.id)
    assert original is not None

    service.retry(flow)

    retried = JobSchedulingService(store.database).assign_job("worker-a", "token-b")
    assert retried is not None
    assert retried.kind is JobKind.INITIAL
    assert retried.attempt_id == failed.attempt_id == flow.current_attempt_id
    execution = store.flows.get_flow_execution(flow.id)
    assert execution is not None
    assert execution.worker_id == "worker-a"
    assert execution.released_at is None


def test_worker_presence_round_trip(store: Store) -> None:
    online = register_worker(store, "worker-a")

    assert online.status == "online"
    assert online.current_job_id is None
    store.workers.worker_disconnected("worker-a", "connection closed")

    worker = store.workers.list_workers()[0]
    assert worker.worker_id == "worker-a"
    assert worker.status == "offline"
    assert worker.last_error == "connection closed"


def test_concurrent_stores_reserve_a_delivery_once(
    store: Store, postgresql_url: str
) -> None:
    other = Store(postgresql_url)

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            recorded = list(
                executor.map(
                    lambda current: current.webhooks.reserve(
                        Audit("shared-delivery", "issues", {"action": "labeled"}), None
                    ),
                    (store, other),
                )
            )
    finally:
        other.close()

    assert sorted(recorded) == [False, True]
    assert store.webhooks.event_seen("shared-delivery") is True


@pytest.mark.parametrize("token", [None, "assignment"])
def test_control_inbox_validates_ownership_and_keeps_only_business_data(store, token):
    flow = store.flows.create_flow("owner/control", 1, None)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    sql_exec(store, 
        "UPDATE jobs SET state='running',assignment_token=%s WHERE id=%s", (token, job.id)
    )
    terminal = execution_rpc.Failed(
        job_id=job.id, assignment_token=token or "control", error="preparation failed"
    )
    with store.transaction() as tx:
        tx.database.lock_workflow(flow.id)
        locked = tx.database.lock_job(job.id)
        assert locked is not None
        with pytest.raises(ValueError, match="assignment"):
            tx.jobs.record_control_result(
                locked, terminal.model_copy(update={"assignment_token": "wrong"}), terminal.error
            )
        tx.jobs.record_control_result(locked, terminal, terminal.error)
    persisted = store.jobs.get_job(job.id)
    inbox = decode_result_inbox(
        persisted.result_payload,
        job_id=job.id,
        assignment_token=token,
        result_digest=persisted.result_digest,
    )
    assert inbox == ResultInbox(source="control", terminal=terminal)
    assert persisted.result_payload == inbox.model_dump(mode="json")
    assert persisted.last_error == terminal.error


@pytest.mark.parametrize(
    "payload,started,selected",
    [
        (None, False, True),
        ({"version": 1, "source": "worker"}, False, True),
        ({"version": 1, "source": "control"}, False, False),
        ({"version": 1, "source": "control"}, True, True),
        ({"protocol_version": 14, "connection_epoch": "control"}, False, False),
        ({"protocol_version": 15, "connection_epoch": "control"}, False, False),
        ({"protocol_version": 15, "connection_epoch": "control"}, True, True),
        ({"protocol_version": 14, "connection_epoch": "worker"}, False, True),
        ({"protocol_version": 15, "connection_epoch": "worker"}, False, True),
        ({"version": 1}, False, True),
        ({"protocol_version": 15}, False, True),
        ({"connection_epoch": "control"}, False, True),
        ({"protocol_version": 16, "connection_epoch": "control"}, False, True),
        ({"protocol_version": "15", "connection_epoch": "control"}, False, True),
        ({"protocol_version": 15.0, "connection_epoch": "control"}, False, True),
        ({"version": "1", "source": "control"}, False, True),
        ({"version": 1.0, "source": "control"}, False, True),
        ({"version": 2, "source": "control"}, False, True),
        ({"version": None, "protocol_version": 15, "connection_epoch": "control"}, False, True),
    ],
)
def test_lifecycle_source_filter_requires_known_versions_and_preserves_nulls(
    store, payload, started, selected
):
    # SQL only classifies known origins; unknown/corrupt payloads must reach the durable decoder.
    flow = store.flows.create_flow("owner/lifecycle", 1, None)
    job = enqueue_job(store, flow.id, JobKind.CODING)
    sql_exec(store, 
        "UPDATE jobs SET state='running',started_at=%s,result_payload=%s WHERE id=%s",
        (
            store.database.now() if started else None,
            Jsonb(payload) if payload is not None else None,
            job.id,
        ),
    )
    found = store.jobs.lifecycle_job(flow.id)
    assert (found is not None) is selected
    if found is not None:
        assert found.id == job.id


def test_retired_revision_kind_is_readable_in_job_history(store):
    flow = store.flows.create_flow("owner/history", 1, None)
    job = enqueue_job(store, flow.id, JobKind.CODING)
    # A settled job from before the upgrade still appears in CLI and console history.
    sql_exec(store, "UPDATE jobs SET kind='revision', state='done' WHERE id=%s", (job.id,))
    assert store.jobs.get_job(job.id).kind is JobKind.CODING
    assert store.jobs.list_jobs(flow.id)[0].kind is JobKind.CODING
    assert ConsoleStore(store.database).jobs(flow.id).items[0].kind == "coding"


@pytest.mark.parametrize("historical_version", [None, 14, 15])
def test_stop_confirmation_replays_real_receipt_without_rewriting_known_digest(
    store, service, historical_version
):
    # Reconnect changes the transport fence, never the already persisted cleanup evidence.
    flow = store.flows.create_flow("owner/stop", 1, None)
    attempt = store.attempts.get_current_attempt(flow)
    enqueue_job(store, flow.id, JobKind.INITIAL)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch-1")
    job = JobSchedulingService(store.database).assign_job("worker", "token", "epoch-1")
    assert store.assignments.start_assignment(job.id, attempt.id, "worker", "token", "epoch-1")
    service.cancel(flow)
    intent, = store.stops.pending_for_worker("worker")
    receipt = execution_rpc.ExecutionStopped(**intent.fence().model_dump(), execution_nonce="real-cleanup")
    expected = stop_receipt_digest(receipt)
    if historical_version is not None:
        projection = {
            "protocol_version": historical_version,
            "request_id": receipt.request_id,
            "flow_id": receipt.flow_id,
            "job_id": receipt.job_id,
            "assignment_token": receipt.assignment_token,
            "type": "execution_stopped",
            "execution_nonce": receipt.execution_nonce,
        }
        expected = hashlib.sha256(
            json.dumps(projection, separators=(",", ":")).encode()
        ).hexdigest()
        sql_exec(store, 
            "UPDATE execution_stops SET receipt_digest=%s WHERE request_id=%s",
            (expected, intent.request_id),
        )
        assert not store.stops.confirm(
            "worker", receipt.model_copy(update={"execution_nonce": "wrong"}), "epoch-1"
        )
    terminal = execution_rpc.Failed(job_id=job.id, assignment_token="token", error="stopped")
    assert (
        store.assignments.record_assignment_result(job.id, "worker", "token", "epoch-1", terminal)
        == "pending"
    )
    assert not store.stops.confirm("worker", receipt, "epoch-1")
    assert store.stops.receipt_request("worker", intent.request_id).receipt_digest == expected
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert commit_result(store, job.id, JobState.FAILED)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch-2")
    assert not store.stops.confirm("worker", receipt, "epoch-1")
    assert store.stops.confirm("worker", receipt, "epoch-2")
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert store.stops.confirm("worker", receipt, "epoch-2")
    assert not store.stops.confirm(
        "worker", receipt.model_copy(update={"execution_nonce": "wrong"}), "epoch-2"
    )
    assert not store.stops.confirm(
        "worker", receipt.model_copy(update={"assignment_token": "wrong"}), "epoch-2"
    )
    assert store.stops.receipt_request("worker", intent.request_id).receipt_digest == expected


@pytest.mark.isolated_schema
def test_upgrade_github_state_preserves_backoff_and_continuation(store, review_flow):
    flow_id = review_flow.id
    state = store.reconcile
    for source in ("reviews", "threads", "ci"):
        state.hint(flow_id, source)
    state.feedback_finish(state.feedback_get(flow_id, "threads"), "next-page", 5)
    state.feedback_failed(state.feedback_get(flow_id, "ci"), 600, "limited")
    previous = state.feedback_get(flow_id, "ci")
    sql_exec(store, """
        ALTER TABLE github_sync_state DROP COLUMN pending;
        ALTER TABLE github_sync_state RENAME TO reconcile_checks;
        CREATE INDEX ix_reconcile_checks_due ON reconcile_checks(next_at,flow_id);
        UPDATE reconcile_checks SET last_success_at=now(),next_at=now()+interval '5 minutes'
        WHERE source='reviews'
    """)
    store.init_db()
    store.init_db()
    assert state.feedback_get(flow_id, "ci") == previous
    assert state.feedback_get(flow_id, "threads").cursor == "next-page"
    assert state.feedback_get(flow_id, "reviews").pending
    assert sql_one(store, "SELECT to_regclass('reconcile_checks') AS old")["old"] is None


@contextmanager
def reset_test_database(admin, superuser):
    privileged = admin.scalar("SHOW is_superuser") == "on"
    if superuser and not privileged:
        pytest.skip("superuser cleanup requires a privileged test database")
    if privileged == superuser:
        with temporary_schema(admin) as db:
            yield db
        return

    # Exercise TRUNCATE under a real restricted owner even on the CI superuser connection.
    role = f"reset_{uuid4().hex}"
    name = sql.Identifier(role)
    admin.exec(sql.SQL("CREATE ROLE {} NOLOGIN").format(name))
    try:
        with temporary_schema(admin) as schema:
            path = schema.scalar("SELECT current_schema()")
            schema.exec(sql.SQL("GRANT USAGE, CREATE ON SCHEMA {} TO {}").format(sql.Identifier(path), name))
            url = make_conninfo(admin.database_url, options=f"-c search_path={path} -c role={role}")
            with closing(Database(url)) as db:
                yield db
    finally:
        admin.exec(sql.SQL("DROP ROLE {}").format(name))


@pytest.mark.parametrize("superuser", [True, False], ids=["delete", "truncate"])
def test_schema_reset_isolates_committed_state(schema_admin, superuser):
    with reset_test_database(schema_admin, superuser) as db:
        assert (db.scalar("SHOW is_superuser") == "on") is superuser
        db.init_db()
        reset = reset_sql(db)
        table = db.scalar("SELECT 'flows'::regclass::oid")
        storage = db.scalar("SELECT pg_relation_filenode('flows')")
        defaults = db.one("SELECT * FROM runtime_settings")
        with closing(Store(db.database_url)) as writer:
            flow = writer.flows.create_flow("owner/repo", 1, 42)
            writer.flows.set_quota(1234)
        assert db.scalar("SELECT id FROM flows") == flow.id
        assert db.one("SELECT * FROM runtime_settings") != defaults

        reset_schema(db, reset)

        assert db.scalar("SELECT 'flows'::regclass::oid") == table
        # TRUNCATE replaces physical storage while DELETE preserves it.
        assert (db.scalar("SELECT pg_relation_filenode('flows')") == storage) is superuser
        assert db.all("SELECT * FROM runtime_settings") == [defaults]
        assert not db.exists("SELECT 1 FROM flows")
        assert db.scalar("SHOW session_replication_role") == "origin"
        with closing(Store(db.database_url)) as reader:
            assert reader.flows.create_flow("owner/repo", 1, 42).id == flow.id
