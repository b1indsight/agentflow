"""Controller snapshot and offline diff acceptance cases."""

import json
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from app.cli import app
from app.contracts.protocol.execution import AskTask
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import ask
from app.persistence import snapshots
from app.persistence.attempt_archives import AttemptArchiveStore
from app.snapshots import diff_snapshots
from tests.flow_fixtures import activity_record
from tests.test_cancel_drain import queued_initial, running
from tests.workspace_fixtures import register_worker


def rows(file: Path, name: str) -> list[dict]:
    return [row["data"] for row in map(json.loads, file.read_bytes().splitlines()) if row["type"] == name]


@pytest.mark.parametrize("url", [
    "postgresql://reader:public-test-marker%xx@localhost/test",
    "postgresql://reader:public@public-test-marker@localhost/test",
    "postgresql://reader:public?test@public-test-marker@localhost/test",
    "postgres://reader:public?test@public-test-marker@localhost/test",
])
def test_malformed_database_url_is_rejected_without_logging_credentials(url, tmp_path, monkeypatch, caplog):
    # Pool retries could log a malformed password before the CLI handles the error.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", url)
    output = tmp_path / "snapshot"
    with patch("app.persistence.database.ConnectionPool", side_effect=AssertionError("pool started")):
        result = CliRunner().invoke(app, ["snapshot", "take", "--output", str(output)], catch_exceptions=False)
    assert result.exit_code == 1 and "Snapshot failed" in result.stderr
    assert "public-test-marker" not in result.stdout + result.stderr + caplog.text
    assert not output.exists()


def test_draining_default_slot_traces_standalone_ask_to_its_flow(store, issue_flow, tmp_path):
    # A Flow-owned standalone Ask occupies the default slot without a workspace binding.
    worker = register_worker(store, "w")
    capability = ask.InferenceCapability(adapter_version="test", formats=frozenset({"text"}))
    assert store.workers.worker_ready("w", "", capability)
    task = ask.StandaloneAskInput(messages=[ask.AskMessage(role="user", content="summarize")])
    job = store.jobs.enqueue_ask(AskTask(input=task), flow_id=issue_flow.id)
    claimed = JobSchedulingService(store.database).assign_job("w", "token", blocked_flows=frozenset())
    assert claimed and claimed.id == job.id and claimed.workspace == worker.workspace

    before, after = tmp_path / "before", tmp_path / "after"
    snapshots.take_snapshot(store.database, before)
    store.workers.drain("w", True)
    snapshots.take_snapshot(store.database, after)
    version = rows(before, "flows")[0]["fact_version"]
    changes = diff_snapshots(before, after)
    assert changes[0]["entity"] == "workers"
    assert changes[0]["fields"] == {"draining": {"before": False, "after": True}}
    assert changes[0]["flow_ids"] == [issue_flow.id]
    assert changes[1:] == [{"flow_id": issue_flow.id, "after_version": version,
                            "through_version": version, "interval": f"({version}, {version}]"}]


def test_claim_between_flow_and_job_reads_is_atomic_and_diff_is_offline(store, tmp_path, monkeypatch, spans):
    flow, job = queued_initial(store)
    db = store.database
    before, after = tmp_path / "before", tmp_path / "after"
    created = db.scalar("SELECT version FROM console_activity WHERE kind='created'")
    # Pause inside the open cursor. The scheduler commits through a second connection.
    with before.open("wb") as output, closing(snapshots.capture_snapshot(db)) as lines:
        output.write(next(lines))
        output.write(next(lines))
        assert JobSchedulingService(db).assign_job("w", "secret-token", "epoch")
        output.writelines(lines)
    claimed = db.scalar("SELECT version FROM console_activity WHERE kind='job_claimed'")
    assert rows(before, "flows")[0]["fact_version"] == created < rows(before, "flows")[0]["activity_version"] < claimed
    assert rows(before, "jobs")[0]["state"] == "queued"
    assert not rows(before, "flow_executions")
    assert all(w["current_job_id"] is None for w in rows(before, "workers"))

    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", db.database_url)
    runner = CliRunner()
    with patch("app.persistence.database.ConnectionPool", side_effect=AssertionError("pool started")):
        result = runner.invoke(app, ["snapshot", "take", "--output", str(after)], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert after.stat().st_mode & 0o777 == 0o600
    assert b"secret-token" not in after.read_bytes()
    binding, = rows(after, "flow_executions")
    workers = rows(after, "workers")
    assert len(workers) == 2
    assert any(w["workspace"] == binding["workspace"] and w["current_job_id"] == job.id for w in workers)
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", "invalid")
    result = runner.invoke(app, ["snapshot", "diff", str(before), str(after)])
    assert result.exit_code == 0, result.output
    *changes, interval = map(json.loads, result.stdout.splitlines())
    for entity, identifier in [("flows", flow.id), ("jobs", job.id)]:
        change, = [c for c in changes if c["entity"] == entity]
        assert change["key"] == {"id": identifier}
        assert change["fields"]["state"] == {"before": "queued", "after": "running"}
    assert interval == {"flow_id": flow.id, "after_version": created, "through_version": claimed,
                        "interval": f"({created}, {claimed}]"}
    # Follow the offline interval back to one persisted claim, even with display-only gaps.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", db.database_url)
    trace = runner.invoke(app, ["flow", "trace", str(flow.id), "--after-version", str(interval["after_version"]),
                                "--through-version", str(interval["through_version"])])
    event = json.loads(trace.stdout)
    span, = [s for s in spans() if s.name == "agentflow.transition"
             and s.attributes["agentflow.version"] == event["version"]]
    assert span.attributes["agentflow.committed"]
    assert span.attributes["agentflow.event"] == event["event"] == "job_claimed"
    assert span.attributes["agentflow.job_id"] == event["job_id"] == job.id
    assert span.attributes["agentflow.flow_id"] == event["flow_id"] == flow.id
    for bound, state in (("after_version", "queued"), ("through_version", "running")):
        replay = runner.invoke(app, ["flow", "replay", str(flow.id), "--through-version", str(interval[bound])])
        assert json.loads(replay.stdout)["state"] == state
    assert diff_snapshots(after, after) == []
    assert store.assignments.requeue_assignment(job.id, "w", "secret-token", "epoch")
    snapshots.take_snapshot(db, after)
    changes = diff_snapshots(before, after)
    flow_change, = [c for c in changes if c.get("entity") == "flows"]
    assert "state" not in flow_change["fields"]
    assert changes[-1]["through_version"] > claimed


def test_display_and_heartbeat_are_quiet_but_expiry_missing_inventory_and_status_are_visible(
    store, activity, tmp_path,
):
    flow, _ = running(store)
    db = store.database
    before, after = tmp_path / "before", tmp_path / "after"
    snapshots.take_snapshot(db, before)
    assert activity.append(flow.id, activity_record(flow, "comment", "github", "comment", "alice", body="private"))
    db.exec("UPDATE workers SET last_seen_at=now()")
    db.exec("UPDATE jobs SET heartbeat_at=now(),lease_expires_at=now()+interval '1 hour'")
    snapshots.take_snapshot(db, after)
    assert rows(after, "flows")[0]["activity_version"] > rows(before, "flows")[0]["activity_version"]
    assert diff_snapshots(before, after) == []
    db.exec("UPDATE jobs SET lease_expires_at=now()-interval '1 minute'")
    db.exec("UPDATE workers SET inventory_epoch=NULL,status='offline' WHERE repository IS NULL")
    snapshots.take_snapshot(db, after)
    changes = diff_snapshots(before, after)
    changed_job, = [c for c in changes if c.get("entity") == "jobs"]
    assert changed_job["fields"] == {"lease_expired": {"before": False, "after": True}}
    workers = [c for c in changes if c.get("entity") == "workers"]
    assert len(workers) == 2 and all(c["fields"]["status"]["after"] == "offline" for c in workers)
    assert all(c["fields"]["reported_generation"]["after"] is None for c in workers)
    db.exec("DELETE FROM workers WHERE repository IS NOT NULL")
    snapshots.take_snapshot(db, after)
    assert any(c.get("change") == "unknown" for c in diff_snapshots(before, after))


def test_attempt_only_job_only_and_equal_count_replacement(store, issue_flow, tmp_path):
    db = store.database
    before, after = tmp_path / "before", tmp_path / "after"
    attempt = issue_flow.required_attempt_id
    snapshots.take_snapshot(db, before)
    db.exec("UPDATE attempts SET awaiting_input=TRUE")
    snapshots.take_snapshot(db, after)
    changes = diff_snapshots(before, after)
    assert changes[0]["entity"] == "attempts" and changes[0]["key"] == {"id": attempt}
    assert changes[-1]["flow_id"] == issue_flow.id
    assert changes[-1]["after_version"] == changes[-1]["through_version"]
    jobs = AttemptArchiveStore(db)
    jobs.enqueue("w", issue_flow, attempt)
    snapshots.take_snapshot(db, before)
    db.exec("UPDATE jobs SET state='failed'")
    snapshots.take_snapshot(db, after)
    job, interval = diff_snapshots(before, after)
    assert job["entity"] == "jobs" and job["fields"]["state"]["after"] == "failed"
    assert interval["flow_id"] == issue_flow.id
    db.exec("DELETE FROM jobs")
    jobs.enqueue("other", issue_flow, attempt)
    snapshots.take_snapshot(db, after)
    removed, added, interval = diff_snapshots(before, after)
    assert (removed["change"], added["change"]) == ("removed", "added")
    assert added["key"] != removed["key"] and added["fields"]["target_worker_id"]["after"] == "other"


def test_full_scope_history_and_private_payloads(store, tmp_path, service, monkeypatch):
    monkeypatch.setattr(snapshots, "_BATCH_SIZE", 1)
    flow, job = running(store)
    service.cancel(flow)
    db = store.database
    store.flows.create_flow("another/repo", None, 42, task_content="PRIVATE task")
    with db.transaction() as tx:
        tx.exec("""
            INSERT INTO flows(id,trace_id,repo,issue_number,state,history_only,created_at,updated_at,archive_reason,archived_at)
            VALUES (99,repeat('a',32),'old/repo',5,'archived',true,now(),now(),'abandoned',now());
            INSERT INTO attempts(id,flow_id,created_at,updated_at) VALUES(99,99,now(),now());
            UPDATE flows SET current_attempt_id=99 WHERE id=99;
            INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at,released_at)
              VALUES(99,'former','/PRIVATE/old-slot',1,now(),now());
            INSERT INTO scheduling_edges VALUES(1,1,99);
            INSERT INTO scheduling_waits(flow_id,job_id,dispatch_attempt,since,evidence)
              VALUES(1,1,1,now(),'"PRIVATE wait"');
            INSERT INTO events(delivery_id,event_type,inbox_position,body_digest,received_at,state,attempts,next_at,
                               payload,claim_token) VALUES('delivery','pull_request',1,'digest',now(),'pending',0,now(),
                               '"PRIVATE webhook"','PRIVATE claim');
            INSERT INTO result_applications VALUES(1,'digest','"PRIVATE plan"',now());
            INSERT INTO result_effects(job_id,effect_key,position,payload,state,next_attempt_at,last_error)
              VALUES(1,'labels',1,'"PRIVATE effect"','pending',now(),'PRIVATE error');
            INSERT INTO review_versions(item_id,version,kind,github_id,observed_at,attempt_id,content)
              VALUES(1,2,'inline',1,now(),1,'"PRIVATE review"');
            INSERT INTO review_buffers VALUES(1,now());
            INSERT INTO review_batches(flow_id,attempt_id,state,trigger,feedback,open_points,created_at)
              VALUES(1,1,'ready','manual','"PRIVATE feedback"','[]',now());
            INSERT INTO notify(event_type,event_id,recipient,recipient_digest,target_attempt,request_id,payload)
              VALUES('coding_result','1','PRIVATE recipient','digest',1,gen_random_uuid(),'{"flow_id":1,"body":"PRIVATE"}');
            INSERT INTO task_schedules VALUES('reap',now());
            INSERT INTO github_sync_state(flow_id,source,next_at) VALUES(1,'ci',now());
            INSERT INTO console_installation_backoff VALUES(42,now());
            INSERT INTO project_destinations VALUES('owner/repo','P',now());
            INSERT INTO project_projections(repo,issue_number,project_id,flow_id,config_key,desired_status,next_at)
              VALUES('owner/repo',1,'P',1,'PRIVATE config','active',now());
            UPDATE workers SET resources='{"path":"/PRIVATE/local"}',last_error='PRIVATE worker';
            UPDATE jobs SET result_payload='"PRIVATE result"',assignment_token='PRIVATE token';
        """)
    path = tmp_path / "all"
    snapshots.take_snapshot(db, path)
    assert b"PRIVATE" not in path.read_bytes()
    assert diff_snapshots(path, path) == []
    counts = json.loads(path.read_bytes().splitlines()[-1])["counts"]
    assert all(counts.values())
    history = rows(path, "flows")[-1]
    assert history["history_only"] and history["state"] == "archived" and history["fact_version"] is None
    assert rows(path, "flow_executions")[-1]["workspace"].startswith("legacy-")
    assert rows(path, "execution_stops")[0]["job_id"] == job.id
    assert rows(path, "scheduling_edges")[0]["target_flow_id"] == 99
    assert rows(path, "notify")[0]["target_flow_id"] == flow.id


@pytest.mark.isolated_schema
def test_cli_rejects_pending_schema_without_upgrading(store, monkeypatch, tmp_path):
    db = store.database
    db.exec("DROP TABLE task_schedules")
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", db.database_url)
    result = CliRunner().invoke(app, ["snapshot", "take", "--output", str(tmp_path / "missing")])
    assert result.exit_code != 0 and not list(tmp_path.iterdir())
    assert db.scalar("SELECT to_regclass('task_schedules')") is None


def test_timeout_and_failed_publication_preserve_existing_file(store, monkeypatch, tmp_path):
    output = tmp_path / "before"
    output.write_bytes(b"previous")
    with monkeypatch.context() as patch:
        patch.setattr(snapshots, "_TIMEOUT_SECONDS", 0)
        with pytest.raises(TimeoutError):
            snapshots.take_snapshot(store.database, output)
    def fail(_):
        raise OSError("disk full")
    monkeypatch.setattr(snapshots.os, "fsync", fail)
    with pytest.raises(OSError):
        snapshots.take_snapshot(store.database, output)
    assert list(tmp_path.iterdir()) == [output] and output.read_bytes() == b"previous"


def test_offline_rejects_corruption_and_incompatibility_before_printing(store, tmp_path):
    before, after = tmp_path / "before", tmp_path / "after"
    snapshots.take_snapshot(store.database, before)
    queued_initial(store)
    snapshots.take_snapshot(store.database, after)
    header, *data, footer = map(json.loads, after.read_bytes().splitlines())
    runner = CliRunner()

    def rejected(content):
        after.write_bytes(content)
        result = runner.invoke(app, ["snapshot", "diff", str(before), str(after)])
        assert result.exit_code != 0 and result.stdout == "" and "PRIVATE" not in result.stderr

    raw = after.read_bytes()
    rejected(raw.rsplit(b'{"type":"footer"', 1)[0])
    rejected(raw + b"{}\n")
    rejected(raw.replace(b'"queued"', b'"running"'))
    # Even recomputed checksums cannot make duplicates or incompatible scopes valid.
    for metadata, records in [
        ({"source": "different"}, data), ({"format_version": 2}, data),
        ({"deployment": "0" * 64}, data), ({"scope": ["flows"]}, data),
        ({}, [data[0], *data]), ({}, data[::-1]),
        ({}, [{"type": "flows", "data": dict(data[0]["data"], body="PRIVATE")}, *data[1:]]),
        ({}, data[1:]),
    ]:
        prefix = b"".join(json.dumps(row).encode() + b"\n" for row in [header | metadata, *records])
        counts = footer["counts"].copy()
        if len(records) > len(data):
            counts["flows"] += 1
        rejected(prefix + json.dumps(dict(footer, counts=counts, sha256=sha256(prefix).hexdigest())).encode() + b"\n")
