"""Durable receipt must survive a crash on either side of business deduplication."""

import asyncio
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from queue import Queue
from threading import Event
from time import monotonic
from types import SimpleNamespace

import pytest
from psycopg import OperationalError

from app.controler.github_sync import issues
from app.controler.workflow.service import ControlService
from app.domain.models import DeliveryState, FlowState
from app.github import GitHubApp, GitHubError, GitHubErrorKind
from app.github.webhooks import Audit
from app.persistence.metrics import read_snapshot
from app.persistence.store import Store
from app.persistence.webhooks import DeliveryConflict, WebhookStore
from app.persistence.workers import SettingsStore, TextSetting
from app.plugins import get_plugin_manager
from app.plugins.hookspecs import hookimpl
from tests.flow_fixtures import bind_open_pr, sql_all, sql_exec, sql_one
from tests.github import app_client, response, rest_client
from tests.github import github_settings as app_settings
from tests.webhook_fixtures import consumer, payload, receive

pytestmark = pytest.mark.usefixtures("current_issue_labels")


def test_pushes_that_do_not_change_skill_source_do_not_wake_workers(store):
    # The App also delivers pushes for unrelated installations, branches and tags.
    SettingsStore(store.database).set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    notifications = []
    worker = consumer(store, lambda: notifications.append(True))
    for number, (repo, ref, deleted) in enumerate([
        ("other/skills", "refs/heads/trunk", False),
        ("owner/skills", "refs/heads/main", False),
        ("owner/skills", "refs/tags/trunk", False),
        ("owner/skills", "refs/heads/trunk", True),
    ]):
        store.webhooks.receive(str(number), "push", {
            "repository": {"full_name": repo, "default_branch": "trunk"}, "ref": ref, "deleted": deleted,
        }, "digest")
    assert worker.sweep() == 4
    assert not notifications


def test_full_quota_blocks_issue_until_explicit_replay(store, service):
    store.flows.set_quota(1)
    existing = store.flows.create_flow("other/repo", 7, 99)
    receive(store.webhooks)
    worker = consumer(store)
    assert worker.sweep() == 0
    receipt, = store.webhooks.list()
    assert (receipt.state, receipt.error_code) == ("blocked", "FlowQuotaExceeded")
    # A full quota can block multiple targets. Only followers of the same target wait.
    receive(store.webhooks, "other", payload(8))
    receive(store.webhooks, "follower")
    assert worker.sweep() == 0
    service.cancel(existing)
    receive(store.webhooks)
    assert worker.sweep() == 0
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert store.webhooks.retry(receipt.delivery_id)
    assert worker.sweep() == 2
    assert store.flows.get_active_flow("owner/repo", 7) is not None
    assert [row.delivery_id for row in store.webhooks.list(blocked=True)] == ["other"]


def test_isolation_refusal_requires_explicit_replay_after_quota_change(store):
    receive(store.webhooks)
    with store.transaction() as stale:
        stale.database.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert stale.flows.quota() == (0, 20)
        store.flows.set_quota(1)
        assert consumer(stale).sweep() == 0

    receipt, = store.webhooks.list()
    assert (receipt.state, receipt.error_code) == ("blocked", "FlowQuotaIsolationError")
    worker = consumer(store)
    assert worker.sweep() == 0
    assert store.flows.quota() == (0, 1)
    assert store.webhooks.retry(receipt.delivery_id)
    assert worker.sweep() == 1
    assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_blocked_inbox_lookup_filters_before_limiting_recent_traffic(store, monkeypatch):
    from typer.testing import CliRunner

    from app import cli

    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    store.flows.set_quota(1)
    store.flows.create_flow("other/repo", 1, 99)
    receive(store.webhooks, "older")
    assert consumer(store).sweep() == 0
    receive(store.webhooks, "newer", payload(8))
    assert store.webhooks.list(limit=1)[0].delivery_id == "newer"
    result = CliRunner().invoke(cli.app, ["inbox", "status", "--blocked", "--limit", "1"])
    assert result.exit_code == 0, result.output
    assert "older event=issues state=blocked" in result.output
    assert "error=FlowQuotaExceeded" in result.output and "newer" not in result.output


def test_received_delivery_survives_new_consumer_and_duplicate(store):
    receive(store.webhooks)
    receive(store.webhooks)
    assert store.webhooks.list()[0].state == "pending"
    assert consumer(store).sweep() == 1
    flow = store.flows.get_active_flow("owner/repo", 7)
    assert flow is not None
    receive(store.webhooks)
    assert consumer(store).sweep() == 0
    assert store.flows.get_active_flow("owner/repo", 7).id == flow.id
    assert store.webhooks.list()[0].state == "done"


@pytest.mark.parametrize("kind,retry_after,delay,cancel", [
    (GitHubErrorKind.TRANSIENT, None, 2, False),
    (GitHubErrorKind.RATE_LIMITED, "600", 600, False),
    (GitHubErrorKind.RATE_LIMITED, "Fri, 13 Nov 2026 12:10:00 GMT", 600, False),
    (GitHubErrorKind.RATE_LIMITED, "600", 600, True),
])
async def test_bot_lookup_retries_without_claiming_receipts(
    store, tmp_path, monkeypatch, kind, retry_after, delay, cancel,
):
    # Cold-start throttling must survive webhook wakeups without consuming durable receipts.
    receive(store.webhooks)
    worker = consumer(store)
    worker.github = GitHubApp(app_settings(tmp_path))
    sleeping, release = asyncio.Event(), asyncio.Event()
    attempts = 0

    async def sleep(seconds):
        assert seconds == delay
        sleeping.set()
        await release.wait()

    # Replace this consumer's asyncio binding, not the shared module used by the test loop.
    monkeypatch.setattr("app.controler.events.webhooks.asyncio", SimpleNamespace(
        **(vars(asyncio) | {"sleep": sleep}),
    ))
    now = datetime(2026, 11, 13, 12, tzinfo=UTC)
    monkeypatch.setattr("app.controler.events.webhooks.datetime", SimpleNamespace(
        now=lambda _: now,
    ), raising=False)

    async def get_app():
        nonlocal attempts
        attempts += 1
        receipt = store.webhooks.list()[0]
        assert receipt.state == "pending" and receipt.attempts == 0
        if attempts == 1:
            worker.wakeup.set()
            raise GitHubError(kind, "get_app", retry_after=retry_after)
        return response(SimpleNamespace(id=123, slug="agentflow-bot"))

    app_client(monkeypatch, lambda **kwargs: rest_client(apps={"async_get_authenticated": get_app}))
    with pytest.raises(RuntimeError):
        worker.sweep()
    assert store.webhooks.list()[0].attempts == 0
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(sleeping.wait(), 1)
        for _ in range(3):
            worker.wakeup.set()
            await asyncio.sleep(0)
            receipt = store.webhooks.list()[0]
            assert attempts == 1 and receipt.state == "pending" and receipt.attempts == 0
        if not cancel:
            release.set()
            async with asyncio.timeout(5):
                while store.webhooks.list()[0].state != "done":
                    await asyncio.sleep(0.01)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
    if cancel:
        receipt = store.webhooks.list()[0]
        assert attempts == 1 and receipt.state == "pending" and receipt.attempts == 0
        assert store.flows.get_active_flow("owner/repo", 7) is None
    else:
        assert attempts == 2 and worker.github.bot_login == "agentflow-bot[bot]"
        assert store.webhooks.list()[0].state == "done"
        assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_failure_after_event_reservation_rolls_back_business_and_replays(store, monkeypatch):
    receive(store.webhooks)
    trigger = ControlService.create_flow

    def fail_after_trigger(self, *args, **kwargs):
        trigger(self, *args, **kwargs)
        raise RuntimeError("sensitive error must not persist")

    monkeypatch.setattr(ControlService, "create_flow", fail_after_trigger)
    consumer(store).sweep()
    assert not store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert store.webhooks.list()[0].error_code == "RuntimeError"
    monkeypatch.setattr(ControlService, "create_flow", trigger)
    sql_exec(store, "UPDATE events SET next_at=%s WHERE state='pending'", (store.database.now(),))
    consumer(store).sweep()
    assert store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_expired_claim_is_replayed_but_old_ack_cannot_complete_it(store, monkeypatch):
    now = store.database.now()
    store._db._clock = lambda: now
    store.flows.set_quota(50)
    for number in range(1, 51):
        receive(store.webhooks, str(number), payload(number))
    claim = WebhookStore.claim

    def pause_after_last_claim(self):
        nonlocal now
        item = claim(self)
        # A process suspension after the cycle's final claim expires its 60-second lease.
        if item is not None and item.delivery_id == "50" and item.attempts == 1:
            now += timedelta(seconds=61)
        return item

    monkeypatch.setattr(WebhookStore, "claim", pause_after_last_claim)
    worker = consumer(store)
    assert worker.sweep() == 49
    assert not store.webhooks.event_seen("50")
    assert worker.sweep() == 1
    assert store.webhooks.event_seen("50")
    assert all(item.state == "done" for item in store.webhooks.list())


def test_poison_delivery_does_not_block_following_event_and_can_retry(store, monkeypatch):
    trigger = ControlService.create_flow

    def unavailable(self, repo, number, installation, **kwargs):
        if repo == "owner/repo" and number == 7:
            raise OperationalError("write unavailable")
        return trigger(self, repo, number, installation, **kwargs)

    monkeypatch.setattr(ControlService, "create_flow", unavailable)
    receive(store.webhooks, "bad")
    receive(store.webhooks, "later", payload(9))
    following = payload(8)
    following["repository"]["full_name"] = "owner/other"
    receive(store.webhooks, "good", following)
    for _ in range(10):
        sql_exec(store, "UPDATE events SET next_at=%s WHERE delivery_id='bad'", (store.database.now(),))
        consumer(store).sweep()
    rows = {row.delivery_id: row for row in store.webhooks.list()}
    assert rows["bad"].state == "blocked" and rows["bad"].attempts == 10
    assert rows["later"].state == "done"
    assert rows["good"].state == "done"
    assert store.flows.get_active_flow("owner/other", 8) is not None
    later = store.flows.get_active_flow("owner/repo", 9)
    assert later is not None
    monkeypatch.setattr(ControlService, "create_flow", trigger)
    assert store.webhooks.retry("bad")
    assert not store.webhooks.retry("good")
    assert consumer(store).sweep() == 1
    assert store.flows.get_active_flow("owner/repo", 7) is not None
    assert store.flows.get_active_flow("owner/repo", 9) == later


def test_blocked_trigger_keeps_stop_order_without_stalling_other_issues(store):
    inbox = store.webhooks
    receive(inbox, "trigger")
    inbox.fail(inbox.claim(), "GitHubError", permanent=True)
    stop = payload() | {"action": "created", "comment": {
        "id": 77, "body": "/flow stop", "user": {"login": "alice"},
    }}
    inbox.receive("stop", "issue_comment", stop, "digest")
    receive(inbox, "later", payload(8))
    assert consumer(store).sweep() == 1
    assert store.flows.get_active_flow("owner/repo", 8) is not None
    assert not inbox.event_seen("stop")
    assert inbox.retry("trigger")
    assert consumer(store).sweep() == 2
    assert inbox.event_seen("stop")
    assert store.flows.get_active_flow("owner/repo", 7) is None


def test_blocked_unidentified_issue_does_not_hold_the_repository(store):
    broken = payload()
    del broken["issue"]["number"]
    receive(store.webhooks, "broken", broken)
    receive(store.webhooks, "valid", payload(8))
    assert consumer(store).sweep() == 1
    assert {row.delivery_id: row.state for row in store.webhooks.list()} == {"broken": "blocked", "valid": "done"}


def test_retry_does_not_preempt_inflight_delivery_or_reorder_pr_comments(store):
    inbox = store.webhooks
    repo = {"full_name": "owner/repo"}
    inbox.receive("pr", "pull_request", {"repository": repo, "pull_request": {"number": 17}}, "pr")
    inbox.fail(inbox.claim(), "ValueError", permanent=True)
    inbox.receive("comment", "issue_comment", {"repository": repo, "issue": {"number": 17}}, "comment")
    receive(inbox, "other", payload(8))
    other = inbox.claim()
    assert other.delivery_id == "other"
    assert inbox.retry("pr") and inbox.claim() is None
    assert inbox.complete(other)
    pr = inbox.claim()
    assert pr.delivery_id == "pr" and inbox.complete(pr)
    assert inbox.claim().delivery_id == "comment"


def test_failed_completion_rolls_back_business_and_notifications(store, service, monkeypatch):
    receive(store.webhooks)

    def unavailable(*args):
        raise OperationalError("connection lost at completion")

    monkeypatch.setattr(WebhookStore, "complete", unavailable)
    consumer(store, plugins=service.plugins).sweep()
    assert store.flows.get_active_flow("owner/repo", 7) is None


def test_webhook_transaction_does_not_rebind_the_root_service(store, service):
    worker = consumer(store, plugins=service.plugins)
    receive(store.webhooks)
    assert worker.sweep() == 1
    flow = service.create_flow("owner/repo", 8, 42)
    assert flow is not None and store.flows.get_flow(flow.id) is not None


def test_cleanup_preserves_pending_and_dedup_identity(store, postgresql_url):
    # Old unfinished receipts must retain their bodies even after the retention window.
    receive(store.webhooks)
    consumer(store).sweep()
    for state, number in (("blocked", 10), ("processing", 11)):
        body = payload(number)
        body["repository"]["full_name"] = f"owner/{state}"
        receive(store.webhooks, state, body)
        item = store.webhooks.claim()
        if state == "blocked":
            store.webhooks.fail(item, "ValueError", permanent=True)
    receive(store.webhooks, "pending", payload(8))
    sql_exec(store, "UPDATE events SET received_at=now()-interval '91 days', "
                    "processed_at=processed_at-interval '8 days'")
    store.webhooks.cleanup()
    rows = {row.delivery_id: row for row in store.webhooks.list()}
    assert rows["one"].payload is None
    for state in ("pending", "blocked", "processing"):
        assert rows[state].state == state and rows[state].payload is not None
    assert {s.labels[0]: s.value for s in read_snapshot(postgresql_url).samples if s.family == "inbox"} == {
        "pending": 1, "done": 1, "processing": 1, "blocked": 1,
    }
    receive(store.webhooks)
    assert consumer(store).sweep() == 1  # only the pending second Issue


def test_receipt_expiration_keeps_only_business_registrations(store, postgresql_url):
    # An ignored webhook and one registered directly both complete; only the latter
    # must suppress business processing if GitHub redelivers after receipt expiry.
    now = store.database.now()
    store._db._clock = lambda: now
    assert store.webhooks.reserve(Audit("registered", "issues", payload()), None)
    assert not store.webhooks.list() and store.webhooks.claim() is None
    assert not any(s.family == "inbox" for s in read_snapshot(postgresql_url).samples)
    receive(store.webhooks, "ignored")
    receive(store.webhooks, "registered")
    now += timedelta(days=91)  # An old receipt with recent completion is not expired.
    for name in ("ignored", "registered"):
        item = store.webhooks.claim()
        assert item.delivery_id == name and store.webhooks.complete(item)
    store.webhooks.cleanup()
    assert len(store.webhooks.list()) == 2
    assert not store.webhooks.event_seen("ignored")
    now += timedelta(days=7)
    store.webhooks.cleanup()
    assert all(row.payload is not None for row in store.webhooks.list())
    now += timedelta(seconds=1)
    store.webhooks.cleanup()
    assert all(row.payload is None for row in store.webhooks.list())
    with pytest.raises(DeliveryConflict):
        receive(store.webhooks, "registered", payload(9))
    with pytest.raises(DeliveryConflict):
        store.webhooks.receive("registered", "other", payload(), store.webhooks.list()[0].body_digest)
    now += timedelta(days=83) - timedelta(seconds=1)
    store.webhooks.cleanup()
    assert len(store.webhooks.list()) == 2
    now += timedelta(seconds=1)
    store.webhooks.cleanup()
    assert not store.webhooks.list()
    assert sql_all(store, "SELECT delivery_id, payload FROM events") == [
        {"delivery_id": "registered", "payload": None},
    ]
    receive(store.webhooks, "first")
    receive(store.webhooks, "registered")
    first = store.webhooks.claim()
    assert first.delivery_id == "first" and store.webhooks.complete(first)
    assert consumer(store).sweep() == 1 and store.webhooks.event_seen("registered")
    assert store.flows.get_active_flow("owner/repo", 7) is None


def test_cleanup_catches_up_in_two_bounded_passes(store):
    # After a long outage even receipts with intact payloads may already be over 90 days old.
    sql_exec(store, """
        INSERT INTO events(delivery_id,event_type,inbox_position,body_digest,received_at,state,
                           attempts,next_at,processed_at,payload,recorded_at)
        SELECT i::text,'issues',i,'digest',t,'done',1,t,t,
               CASE WHEN i>0 THEN '{}'::jsonb END, CASE WHEN i=1 THEN t END
        FROM (SELECT i,now()-interval '100 days'+i*interval '1 second' AS t
              FROM generate_series(0,502) i) receipts
    """)
    with store.database.transaction() as tx:
        tx.exec("SELECT 1 FROM events WHERE delivery_id='2' FOR UPDATE")
        store.webhooks.cleanup()
        # Both stages must skip the locked receipt and independently stop at 500.
        assert sql_all(store, "SELECT delivery_id, payload FROM events ORDER BY delivery_id") == [
            {"delivery_id": "1", "payload": None},
            {"delivery_id": "2", "payload": {}},
            {"delivery_id": "501", "payload": None},
            {"delivery_id": "502", "payload": {}},
        ]
    store.webhooks.cleanup()
    assert not store.webhooks.list()
    assert store.webhooks.event_seen("1")


def test_concurrent_claim_skips_locked_repository_not_just_locked_row(store):
    # A second consumer may pass an uncommitted claim to run an unrelated repo,
    # but may not skip that claim to take a later webhook in the same repo.
    now = store.database.now()
    store._db._clock = lambda: now
    receive(store.webhooks, "head")
    receive(store.webhooks, "tail")
    receive(store.webhooks, "other", {"repository": {"full_name": "owner/other"}})
    with store.transaction() as first:
        old = first.webhooks.claim()
        assert old.delivery_id == "head"
        other = store.webhooks.claim()
        assert other.delivery_id == "other" and store.webhooks.complete(other)
        assert store.webhooks.claim() is None
    now += timedelta(seconds=61)
    current = store.webhooks.claim()
    assert current.delivery_id == old.delivery_id and current.claim_token != old.claim_token
    assert not store.webhooks.lock(old) and not store.webhooks.complete(old)
    assert store.webhooks.complete(current) and store.webhooks.claim().delivery_id == "tail"


def test_concurrent_duplicate_receipts_are_consumed_once(store):
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: receive(store.webhooks), range(2)))
    assert consumer(store).sweep() == 1
    assert consumer(store).sweep() == 0
    assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_distinct_receipt_waits_for_older_repository_transaction(store: Store) -> None:
    backend: Queue[int] = Queue()

    def second_receipt():
        with store.transaction() as tx, tx.database.connection() as conn:
            backend.put(conn.info.backend_pid)
            receive(tx.webhooks, "second")

    # Hold the first insert uncommitted: sequence order alone cannot prevent a
    # concurrent, distinct receipt from becoming visible and claimable first.
    with ThreadPoolExecutor(max_workers=1) as pool:
        with store.transaction() as first:
            receive(first.webhooks, "first")
            pending = pool.submit(second_receipt)
            pid = backend.get(timeout=5)
            deadline = monotonic() + 1.5
            while True:
                blocked = sql_one(store, 
                    "SELECT 1 FROM pg_locks WHERE pid=%s AND locktype='advisory' AND NOT granted",
                    (pid,),
                )
                if blocked:
                    break
                assert not pending.done(), "later receipt committed before the older transaction"
                assert monotonic() < deadline, "later receipt never waited on the repository lock"
                Event().wait(0.01)
            assert store.webhooks.claim() is None
        pending.result(timeout=5)
    claim = store.webhooks.claim()
    assert claim is not None and claim.delivery_id == "first"
    assert store.webhooks.complete(claim)
    claim = store.webhooks.claim()
    assert claim is not None and claim.delivery_id == "second"


@pytest.mark.parametrize("event,action", [
    ("pull_request", "closed"), ("issues", "unlabeled"),
    ("pull_request_review_comment", "created"),
])
def test_all_business_routes_rollback_with_receipt(store, monkeypatch, event, action, current_issue_labels):
    current_issue_labels.clear()
    flow = store.flows.create_flow("owner/repo", 7, 42)
    bind_open_pr(store, flow, "flow/7", 17, head="b" * 40)
    body = payload()
    body.update(action=action, pull_request={"number": 17, "merged": True,
                "merged_at": "2026-09-18T01:00:00Z", "merge_commit_sha": "a" * 40})
    item = {"id": 101, "body": "Please improve validation", "user": {"login": "alice"},
            "state": "commented", "updated_at": "2026-09-18T01:00:00Z"}
    body.update(comment=item, review=item)
    store.webhooks.receive("route", event, body, hashlib.sha256(json.dumps(body).encode()).hexdigest())

    # Receipt-local construction must keep the supplied plugin and run its hook only
    # after commit; failed completion must not leak an external merge notification.
    observed = []
    statuses = []

    class MergeObserver:
        @hookimpl
        def on_merged(self, flow):
            observed.append((flow.id, store.webhooks.list()[0].state))

        @hookimpl
        def on_flow_state(self, flow):
            statuses.append((flow.state, store.webhooks.list()[0].state))

    plugins = get_plugin_manager()
    plugins.register(MergeObserver())
    worker = consumer(store, plugins=plugins)

    def unavailable(*args):
        raise OperationalError("connection lost at completion")

    with monkeypatch.context() as patch:
        patch.setattr(WebhookStore, "complete", unavailable)
        worker.sweep()
    assert not store.webhooks.event_seen("route")
    assert store.flows.get_flow(flow.id).state == FlowState.QUEUED
    assert store.attempts.get_delivery(flow.id).state == DeliveryState.OPEN
    assert not store.reviews.pending(flow.id)
    assert observed == []
    assert statuses == []
    sql_exec(store, "UPDATE events SET next_at=%s WHERE state='pending'", (store.database.now(),))
    worker.sweep()
    assert store.webhooks.list()[0].state == "done"
    assert store.webhooks.event_seen("route")
    assert observed == ([(flow.id, "done")] if event == "pull_request" else [])
    assert statuses == ([(FlowState.ARCHIVED, "done")] if event in {"issues", "pull_request"} else [])


async def test_cleanup_waits_a_minute_even_after_failure(store, monkeypatch):
    # Idle polling and incoming notifications must not wake the retention task.
    worker = consumer(store)
    calls = []

    def cleanup():
        calls.append("cleanup")
        if len(calls) == 1:
            raise OperationalError("temporarily unavailable")

    async def sleep(seconds):
        calls.append(seconds)
        worker.wakeup.set()
        if len(calls) >= 4:
            raise asyncio.CancelledError

    monkeypatch.setattr(worker.webhook_store, "cleanup", cleanup)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker._cleanup()
    assert calls == ["cleanup", 60, "cleanup", 60]


async def test_consumer_shutdown_waits_for_db_transaction_without_blocking_loop(store, monkeypatch):
    started, release = Event(), Event()
    worker = consumer(store)

    def cleanup():
        started.set()
        assert release.wait(5)

    monkeypatch.setattr(worker.webhook_store, "cleanup", cleanup)
    task = asyncio.create_task(worker.run())
    await asyncio.to_thread(started.wait, 5)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_retry_cannot_be_overtaken_by_cancellation(store, monkeypatch, current_issue_labels):
    trigger = ControlService.create_flow
    receive(store.webhooks, 'trigger')
    def fail(*args, **kwargs):
        raise RuntimeError('transient failure')
    monkeypatch.setattr(ControlService, 'create_flow', fail)
    consumer(store).sweep()
    cancelled = payload()
    cancelled['action'] = 'unlabeled'
    receive(store.webhooks, 'cancel', cancelled)
    current_issue_labels.clear()
    # Cancellation must wait for the older accepted trigger, including its backoff.
    assert consumer(store).sweep() == 0
    monkeypatch.setattr(ControlService, 'create_flow', trigger)
    sql_exec(store, "UPDATE events SET next_at=%s WHERE state='pending'", (store.database.now(),))
    assert consumer(store).sweep() == 2
    assert store.flows.get_active_flow('owner/repo', 7) is None


def test_bot_comment_still_reaches_console_without_changing_workflow(store, review_flow):
    from app.persistence.activity import ActivityStore

    body = {
        "action": "created", "repository": {"full_name": review_flow.repo},
        "issue": {"number": 17, "pull_request": {}},
        "sender": {"login": "build[bot]", "type": "Bot"},
        "comment": {"id": 971, "body": "/flow stop", "created_at": review_flow.created_at.isoformat(),
                    "user": {"login": "build[bot]", "type": "Bot"}},
    }
    store.webhooks.receive("bot", "issue_comment", body, "digest")
    assert consumer(store).sweep() == 1
    assert not store.webhooks.event_seen("bot")
    assert store.flows.get_flow(review_flow.id) == review_flow
    assert store.reviews.pending(review_flow.id) == []
    versions = ActivityStore(store.database).page(review_flow.id).items
    assert any(item.key.endswith(":comment:971") and item.source == "pr.comments" for item in versions)


def test_late_label_event_cannot_start_flow_after_removal(store, current_issue_labels):
    receive(store.webhooks)
    current_issue_labels.clear()
    assert consumer(store).sweep() == 1
    assert store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is None


def test_label_throttle_preserves_deadline_and_repository_order(store, clock, monkeypatch):
    from app.github.console import SourcePage

    async def read(*args):
        if clock.now < deadline:
            raise GitHubError(GitHubErrorKind.RATE_LIMITED, "issue", retry_after="600")
        return SourcePage(issue_labels=("flow",))

    deadline = clock.now + timedelta(seconds=600)
    monkeypatch.setattr(issues, "read_source", read)
    receive(store.webhooks)
    receive(store.webhooks, "two", payload(8))
    assert consumer(store).sweep() == 0
    clock.now = deadline - timedelta(seconds=1)
    assert store.webhooks.claim() is None
    clock.now = deadline
    assert consumer(store).sweep() == 2


async def test_slow_label_does_not_block_other_repository_or_drain_backlog_on_shutdown(store, monkeypatch):
    from app.github.console import SourcePage

    started, other, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen = []

    async def read(repo, number, *args):
        seen.append(number)
        if number == 7:
            started.set()
            await release.wait()
        elif number == 9:
            other.set()
        return SourcePage(issue_labels=())

    monkeypatch.setattr(issues, "read_source", read)
    receive(store.webhooks)
    receive(store.webhooks, "two", payload(8))
    receive(store.webhooks, "other", payload(9) | {"repository": {"full_name": "owner/other"}})
    task = asyncio.create_task(consumer(store).run())
    try:
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.wait_for(other.wait(), 2)
    finally:
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert 8 not in seen


def test_rejected_label_is_audited_without_remote_lookup(store, monkeypatch):
    warnings = []

    async def unexpected(*args):
        pytest.fail("unapproved label must not trigger a remote read")

    monkeypatch.setattr(issues, "read_source", unexpected)
    monkeypatch.setattr("app.controler.github_sync.issues.logger.warning", lambda *args: warnings.append(args))
    receive(store.webhooks, body=payload() | {"sender": {"login": "mallory"}})
    assert consumer(store).sweep() == 1
    assert store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert len(warnings) == 1 and warnings[0][-1] == "mallory"
