"""Exercise diagnostic commands against the live PostgreSQL ledger and assignment path."""

import json
import logging
from contextlib import closing

import pytest
from typer.testing import CliRunner

from app import cli
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.flow_policy import LEDGER_COLUMNS
from app.persistence.database import Database
from app.persistence.diagnostics import open_diagnostic_database
from tests.flow_fixtures import activity_record, sql_exec
from tests.test_cancel_drain import queued_initial


@pytest.mark.parametrize("command", ["trace", "replay"])
@pytest.mark.parametrize("authority", ["public:PUBLIC_TEST_MARKER%ZZ@127.0.0.1", "127.0.0.1:PUBLIC_TEST_MARKER"])
def test_invalid_connection_config_stays_out_of_diagnostic_output(command, authority, monkeypatch, caplog):
    # libpq echoes bad password escapes at parse time and misparsed ports at connection time.
    marker = "PUBLIC_TEST_MARKER"
    caplog.set_level(logging.DEBUG, logger="psycopg")
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", f"postgresql://{authority}/diagnostics")
    result = CliRunner().invoke(cli.app, ["flow", command, "42"], catch_exceptions=False)
    assert result.exit_code == 1 and not result.stdout
    assert "invalid configuration" in result.stderr
    assert marker not in result.stderr + caplog.text


@pytest.fixture
def diagnose(postgresql_url, monkeypatch):
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", postgresql_url)
    runner = CliRunner()

    def invoke(command, flow_id, *args):
        return runner.invoke(cli.app, ["flow", command, str(flow_id), *map(str, args)], catch_exceptions=False)

    return invoke


@pytest.mark.parametrize("savepoint", [True, False])
def test_claim_span_waits_for_commit_and_reports_rollback(store, spans, savepoint):
    # A failed claim can reuse its version on retry. Never identify it as the committed fact.
    flow, job = queued_initial(store)

    def claims():
        return [s for s in spans() if s.attributes.get("agentflow.event") == "job_claimed"]

    def abort(db):
        with pytest.raises(RuntimeError, match="aborted"), db.transaction() as tx:
            assert JobSchedulingService(tx).assign_job("w", "token", "epoch").id == job.id
            assert not claims()
            raise RuntimeError("aborted")

    if not savepoint:
        abort(store.database)
    with store.database.transaction() as outer:
        if savepoint:
            abort(outer)
        assert JobSchedulingService(outer).assign_job("w", "token", "epoch").id == job.id
        failed, = claims()
        assert not failed.attributes["agentflow.committed"]
        assert failed.status.status_code.name == "ERROR"
    _, committed = claims()
    assert committed.context.trace_id == failed.context.trace_id == int(flow.trace_id, 16)
    assert committed.context.span_id != failed.context.span_id
    assert committed.attributes["agentflow.committed"]
    assert committed.attributes["agentflow.version"] == failed.attributes["agentflow.version"]
    assert committed.attributes["agentflow.attempt_id"] == flow.required_attempt_id


def test_claim_trace_and_bounded_replay(store, activity, diagnose, monkeypatch):
    flow, job = queued_initial(store)
    origin, = activity.versioned_flow_facts(flow.id)
    activity.append(flow.id, activity_record(flow, "note", "issue.comments", "comment", "owner", body="private"))
    gap = activity.activity_head(flow.id)
    assert JobSchedulingService(store.database).assign_job("w", "token", "epoch").id == job.id
    _, claim = activity.versioned_flow_facts(flow.id)
    assert origin.version < gap < claim.version
    assert diagnose("verify", flow.id).stdout.strip() == "1 flow(s) match their ledger"

    monkeypatch.setattr(Database, "init_db", lambda self: pytest.fail("diagnostics must never bootstrap"))
    with open_diagnostic_database() as db:
        assert db.scalar("SHOW transaction_read_only") == "on"
        assert db.scalar("SHOW transaction_isolation") == "repeatable read"

    trace = diagnose("trace", flow.id, "--after-version", origin.version, "--through-version", claim.version)
    assert trace.exit_code == 0, trace.output
    assert json.loads(trace.stdout) == {
        "flow_id": flow.id, "version": claim.version, "event": "job_claimed",
        "attempt_id": flow.required_attempt_id, "job_id": job.id, "source": "job",
        "occurred_at": claim.fact.occurred_at.isoformat(), "observed_at": claim.observed_at.isoformat(),
        "before": "queued", "after": "running", "before_archive_reason": None, "after_archive_reason": None,
    }
    prefix = diagnose("replay", flow.id, "--through-version", gap)
    assert prefix.exit_code == 0
    assert json.loads(prefix.stdout) == {
        "flow_id": flow.id, "version": origin.version, "through_version": gap,
        "current_attempt_id": flow.required_attempt_id, "state": "queued", "archive_reason": None,
        "differences": None,
    }
    head = diagnose("replay", flow.id)
    assert head.exit_code == 0
    assert json.loads(head.stdout)["state"] == "running"
    assert json.loads(head.stdout)["differences"] == []
    assert diagnose("trace", flow.id, "--after-version", claim.version, "--through-version", gap).exit_code != 0
    assert diagnose("replay", flow.id, "--through-version", activity.activity_head(flow.id) + 1).exit_code != 0


def test_reopen_preserves_the_archived_attempt_boundary(service, diagnose, spans):
    flow = service.create_flow("owner/repo", 7, 42)
    service.cancel(flow)
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    events = list(map(json.loads, diagnose("trace", flow.id).stdout.splitlines()))
    archive, = [e for e in events if e["event"] == "archive"]
    reopen, = [e for e in events if e["event"] == "attempt_started"]
    for event, owner in ((archive, flow), (reopen, resumed)):
        result = diagnose("replay", flow.id, "--through-version", event["version"])
        assert json.loads(result.stdout)["current_attempt_id"] == owner.required_attempt_id
        span, = [s for s in spans() if s.attributes.get("agentflow.event") == event["event"]]
        assert span.context.trace_id == int(flow.trace_id, 16)
        assert span.attributes["agentflow.trace_id"] == flow.trace_id
        assert span.attributes["agentflow.version"] == event["version"]
        assert span.attributes["agentflow.attempt_id"] == owner.required_attempt_id


@pytest.mark.ledger_unverified
@pytest.mark.parametrize("command", ["trace", "replay"])
@pytest.mark.parametrize("wrong_attempt", [True, False])
def test_bad_attempt_fails_at_first_affected_version(store, issue_flow, activity, diagnose, command, wrong_attempt):
    flow = issue_flow
    attempt_id = flow.required_attempt_id
    if wrong_attempt:
        attempt_id = store.database.scalar(
            "INSERT INTO attempts(flow_id,created_at,updated_at) VALUES(%s,now(),now()) RETURNING id", (flow.id,),
        )
    origin, = activity.versioned_flow_facts(flow.id)
    activity.append_flow(flow.id, attempt_id, "job_claimed", occurred_at=flow.created_at, metadata={"state": "running"})
    claim = activity.activity_head(flow.id)
    # A missing Attempt in an imported row must not mask a misattributed earlier claim.
    with store.database.transaction() as tx:
        malformed = tx.scalar(
            "UPDATE console_flows SET activity_version=activity_version+1 WHERE flow_id=%s RETURNING activity_version",
            (flow.id,),
        )
        tx.exec(
            "INSERT INTO console_activity(flow_id,version,key,source,kind,occurred_at,updated_at,author,title,body,digest)"
            " VALUES(%s,%s,'broken','flow','result_failed',now(),now(),'AgentFlow','','','fixture')",
            (flow.id, malformed),
        )
    prefix = diagnose(command, flow.id, "--through-version", origin.version)
    assert prefix.exit_code == 0 and json.loads(prefix.stdout)["version"] == origin.version
    args = ("--after-version", claim) if command == "trace" else ()
    result = diagnose(command, flow.id, *args)
    assert result.exit_code == 1
    assert not result.stdout
    failed = claim if wrong_attempt else malformed
    assert f"flow {flow.id} v{failed}:" in result.stderr
    assert ("unexpected Attempt" if wrong_attempt else "invalid ledger fact") in result.stderr


@pytest.mark.ledger_unverified
def test_verify_all_reaches_drift_in_last_batch(store, monkeypatch):
    # A display page must never cap the ledger audit. Leave an ID gap between batches.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    monkeypatch.setattr("app.persistence.flows._VERIFY_BATCH_SIZE", 2)
    for issue in (1, 2):
        store.flows.create_flow("owner/repo", issue, 42)
    sql_exec(store, "SELECT nextval(pg_get_serial_sequence('flows', 'id'))")
    last = store.flows.create_flow("owner/repo", 3, 42)
    runner = CliRunner()
    result = runner.invoke(cli.app, ["flow", "verify"])
    assert result.exit_code == 0 and result.stdout.strip() == "3 flow(s) match their ledger"
    sql_exec(store, "UPDATE flows SET title='drift' WHERE id=%s", (last.id,))
    result = runner.invoke(cli.app, ["flow", "verify"])
    assert result.exit_code == 1 and f"flow {last.id} title:" in result.stderr


@pytest.mark.ledger_unverified
def test_replay_reports_drift_and_digest_failure_without_content(store, activity, diagnose):
    flow = store.flows.create_flow("owner/repo", None, 1, task_content="private instruction")
    origin, = activity.versioned_flow_facts(flow.id)
    sql_exec(store, "UPDATE flows SET title='private title' WHERE id=%s", (flow.id,))
    drift = diagnose("replay", flow.id)
    assert drift.exit_code == 1 and json.loads(drift.stdout)["differences"] == ["title"]
    assert "private" not in drift.output
    sql_exec(store, "UPDATE flows SET task_content='private replacement' WHERE id=%s", (flow.id,))
    result = diagnose("replay", flow.id)
    assert result.exit_code == 1 and not result.stdout
    assert f"v{origin.version}" in result.stderr and "digest" in result.stderr
    assert "private" not in result.output


def test_snapshot_limits_and_frozen_history(store, activity, diagnose):
    # Legacy imports may retain an archived projection with only a snapshot as evidence.
    with store.transaction() as tx:
        flow = tx.flows.insert_flow("owner/repo", 7, 1, task_content=None)
        attempt = tx.attempts.create(flow.id, coding_agent=None, created_at=flow.created_at)
        tx.database.exec(
            "UPDATE flows SET current_attempt_id=%s,state='archived',archive_reason='abandoned',"
            " archived_at=created_at WHERE id=%s", (attempt.id, flow.id),
        )
    missing = diagnose("replay", flow.id)
    assert missing.exit_code == 1 and "no origin" in missing.stderr
    archived = store.flows.get_flow(flow.id)
    metadata = archived.model_dump(mode="json", include=set(LEDGER_COLUMNS) - {"task_content"})
    activity.append_flow(flow.id, attempt.id, "snapshot", occurred_at=flow.created_at,
                         metadata={**metadata, "task_digest": None})
    version = activity.activity_head(flow.id)
    unavailable = diagnose("replay", flow.id, "--through-version", version - 1)
    assert unavailable.exit_code == 1 and f"snapshot v{version}" in unavailable.stderr
    trace = diagnose("trace", flow.id)
    assert trace.exit_code == 0 and f"snapshot v{version}" in trace.stderr
    assert json.loads(trace.stdout)["source"] == "unknown"
    assert diagnose("replay", flow.id).exit_code == 0
    sql_exec(store, "UPDATE flows SET history_only=TRUE WHERE id=%s", (flow.id,))
    skipped = diagnose("replay", flow.id)
    assert skipped.exit_code == 0 and "history_only" in skipped.stdout


@pytest.mark.isolated_schema
def test_diagnostics_reject_an_empty_schema_without_initializing_it(diagnose, postgresql_url):
    result = diagnose("trace", 42)
    assert result.exit_code == 1 and "schema" in result.stderr
    with closing(Database(postgresql_url)) as db:
        assert db.scalar("SELECT to_regclass('flows')") is None
