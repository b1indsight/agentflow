"""Exercise the signed HTTP → durable local queue → deployment boundary, without PostgreSQL."""

import hashlib
import hmac
import importlib.util
import json
import multiprocessing
import sys
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).parents[1]
SHA = "a" * 40
SECRET = "test-only-webhook-secret"


@pytest.fixture
def events(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "image_event", ROOT / "scripts/server_update/image_event.py"
    )
    events = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, events)
    spec.loader.exec_module(events)
    return events


@pytest.fixture
def queue(events, tmp_path, monkeypatch):
    events.initialize(tmp_path / "target")
    queue = events.Queue(tmp_path / "target")
    monkeypatch.delenv("AGENTFLOW_DATABASE_URL", raising=False)
    return queue


def payload(run_id=2, sha=SHA):
    return {
        "action": "completed",
        "repository": {"full_name": "b1indsight/agentflow"},
        "workflow": {"path": ".github/workflows/images.yml"},
        "workflow_run": {
            "id": run_id,
            "run_attempt": 1,
            "head_sha": sha,
            "head_branch": "main",
            "event": "push",
            "status": "completed",
            "conclusion": "success",
        },
    }


def post(client, data, event="workflow_run", signature=None):
    raw = json.dumps(data).encode()
    return client.post(
        "/webhook",
        content=raw,
        headers={
            "content-type": "application/json",
            "x-github-event": event,
            "x-hub-signature-256": signature
            or "sha256=" + hmac.new(SECRET.encode(), raw, hashlib.sha256).hexdigest(),
        },
    )


def candidate(run_id, attempt, sha):
    return {
        "run_id": run_id,
        "attempt": attempt,
        "sha": sha,
        "run_number": run_id,
        "image": "ghcr.io/b1indsight/agentflow-serve@sha256:" + "b" * 64,
    }


def test_signed_delivery_is_durable_deduplicated_and_survives_restart(events, queue):
    client = TestClient(events.create_app(queue, SECRET))
    assert post(client, payload()).status_code == 202
    assert post(client, payload()).status_code == 202
    assert post(client, payload(sha="c" * 40)).status_code == 409
    files = list((queue.directory / "events").glob("*.json"))
    assert len(files) == 1
    assert files[0].stat().st_mode & 0o777 == 0o600
    reopened = events.Queue(queue.directory)
    assert [(row.run_id, row.state) for row in reopened.events()] == [(2, "queued")]
    assert SECRET not in files[0].read_text()


@pytest.mark.parametrize(
    "field,value",
    [("conclusion", "failure"), ("head_branch", "feature"), ("event", "pull_request")],
)
def test_unrelated_publications_do_not_enter_queue(events, queue, field, value):
    data = payload()
    data["workflow_run"][field] = value
    assert post(TestClient(events.create_app(queue, SECRET)), data).status_code == 204
    assert not queue.events()


def test_untrusted_inputs_are_rejected(events, queue):
    client = TestClient(events.create_app(queue, SECRET))
    assert post(client, payload(), signature="sha256=" + "0" * 64).status_code == 401
    data = payload()
    data["workflow_run"]["id"] = True
    assert post(client, data).status_code == 400
    assert post(client, {}, event="ping").status_code == 200
    assert post(client, payload(), event="issues").status_code == 204
    wrong = payload()
    wrong["repository"]["full_name"] = "other/repo"
    assert post(client, wrong).status_code == 204
    wrong["repository"]["full_name"] = "b1indsight/agentflow"
    wrong["workflow"]["path"] = ".github/workflows/other.yml"
    assert post(client, wrong).status_code == 204
    assert client.post("/webhook", content=b"x" * (65536 + 1)).status_code == 413
    assert not queue.events()


def test_corruption_is_not_erased_by_redelivery(events, queue):
    queue.enqueue(2, 1, SHA)
    file = queue.directory / "events/2-1.json"
    file.write_text("{broken")
    assert post(TestClient(events.create_app(queue, SECRET)), payload()).status_code == 503
    assert file.read_text() == "{broken"


def test_interrupted_authorized_event_resumes_before_newer_event_without_reresolving(
    events, queue, monkeypatch
):
    queue.enqueue(2, 1, SHA)
    row = queue.events()[0].model_copy(update={"state": "running", **candidate(2, 1, SHA)})
    queue.save(row)
    queue.enqueue(3, 1, "c" * 40)
    monkeypatch.setattr(events, "resolve", lambda *args: pytest.fail("must keep pinned image"))
    called = []
    consumer = events.Consumer(queue, lambda row: called.append(row.run_id))
    assert consumer.run(once=True)
    assert called == [2]
    assert [row.state for row in queue.events()] == ["deployed", "queued"]


def test_failed_delivery_can_retry_without_deleting_history(events, queue, monkeypatch):
    queue.enqueue(2, 1, SHA)
    monkeypatch.setattr(events, "resolve", candidate)
    consumer = events.Consumer(queue, lambda row: (_ for _ in ()).throw(RuntimeError("failed")))
    assert not consumer.run(once=True)
    assert queue.events()[0].state == "failed"
    assert post(TestClient(events.create_app(queue, SECRET)), payload()).status_code == 202
    consumer.deploy = lambda row: None
    assert consumer.run(once=True)
    assert queue.events()[0].state == "deployed"


def hold_lock(directory, ready, release):
    spec = importlib.util.spec_from_file_location(
        "image_event_process", ROOT / "scripts/server_update/image_event.py"
    )
    events = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = events
    spec.loader.exec_module(events)
    with events.Queue(Path(directory)).lock("consumer", timeout=0):
        ready.set()
        release.wait(10)


def test_consumer_exclusion_is_cross_process(events, queue):
    context = multiprocessing.get_context("spawn")
    ready, release = context.Event(), context.Event()
    process = context.Process(target=hold_lock, args=(str(queue.directory), ready, release))
    process.start()
    try:
        assert ready.wait(10)
        with pytest.raises(events.Rejected, match="lock"):
            events.Consumer(queue, lambda row: None).run(once=True)
    finally:
        release.set()
        process.join(10)
    assert process.exitcode == 0


def test_missing_authoritative_directory_and_empty_secret_fail_closed(events, queue, tmp_path):
    with pytest.raises(events.Rejected):
        events.Queue(tmp_path / "missing")
    with pytest.raises(events.Rejected):
        events.create_app(queue, "")


def test_listener_consumes_signed_request_while_next_request_remains_responsive(
    events, queue, monkeypatch
):
    monkeypatch.setattr(events, "resolve", candidate)
    started, release = threading.Event(), threading.Event()

    def deploy(row):
        assert row.image == candidate(2, 1, SHA)["image"]
        assert queue.events()[0].image == row.image
        started.set()
        assert release.wait(10)

    app = events.create_app(queue, SECRET, events.Consumer(queue, deploy))
    with TestClient(app) as client:
        try:
            assert post(client, payload()).status_code == 202
            assert started.wait(10)
            assert post(client, payload(3)).status_code == 202
            assert [r.state for r in queue.events()] == ["running", "queued"]
        finally:
            release.set()
    assert queue.events()[0].state == "deployed"


@pytest.mark.parametrize("newer_run,newer_attempt", [(3, 1), (2, 2)])
def test_pinned_failed_event_cannot_downgrade_a_newer_deployment(events, queue, newer_run, newer_attempt):
    # A preflight failure pins an image; redelivery after a newer success must still
    # obey the deployment history, even though it no longer resolves against main.
    queue.save(events.Event(**candidate(2, 1, SHA), state="failed"))
    queue.save(events.Event(**candidate(newer_run, newer_attempt, SHA), state="deployed"))
    queue.enqueue(2, 1, SHA)
    consumer = events.Consumer(queue, lambda *_: pytest.fail("must not downgrade"))
    assert consumer.run(once=True)
    assert [r.state for r in queue.events()] == ["skipped", "deployed"]


def save_journal(events, queue, state, status):
    publication = candidate(2, 1, SHA)
    queue.save(events.Event(**publication, state=state))
    operation = {
        "status": status, "stop_intent": True,
        "publication": publication, "new_image": publication["image"],
    }
    (queue.directory / "operation.json").write_text(json.dumps(operation))


def test_terminal_event_is_not_automatically_redeployed_from_completed_journal(events, queue):
    save_journal(events, queue, "deployed", "complete")
    assert post(TestClient(events.create_app(queue, SECRET)), payload()).status_code == 202
    assert events.Consumer(queue, lambda *_: pytest.fail("terminal event")).run(once=True)
    assert queue.events()[0].state == "deployed"


def test_stop_intent_resumes_failed_image_before_a_newer_queued_image(events, queue):
    save_journal(events, queue, "failed", "incomplete")
    queue.enqueue(3, 1, "c" * 40)
    called = []
    assert events.Consumer(queue, lambda row: called.append(row.run_id)).run(once=True)
    assert called == [2]
    assert [r.state for r in queue.events()] == ["deployed", "queued"]


@pytest.mark.parametrize("stage", ["replace", "directory"])
def test_failed_persistence_is_not_acknowledged_and_redelivery_recovers(events, queue, monkeypatch, stage):
    client = TestClient(events.create_app(queue, SECRET))
    sync = events.os.fsync
    calls = 0

    def fail_sync(fd):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("disk full")
        sync(fd)

    with monkeypatch.context() as failure:
        if stage == "replace":
            failure.setattr(Path, "replace", lambda *_: (_ for _ in ()).throw(OSError("disk")))
        else:
            failure.setattr(events.os, "fsync", fail_sync)
        assert post(client, payload()).status_code == 503
    assert post(client, payload()).status_code == 202
    assert len(queue.events()) == 1
