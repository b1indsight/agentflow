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

from app.controler.events.webhooks import WebhookConsumer
from app.controler.workflow.service import ControlService
from app.domain.models import DeliveryState, FlowState
from app.github import GitHubApp, GitHubError, GitHubErrorKind
from app.persistence.metrics import read_snapshot
from app.persistence.settings import SettingsStore, TextSetting
from app.persistence.store import Store
from app.persistence.webhooks import DeliveryConflict, WebhookStore
from app.plugins import get_plugin_manager
from app.plugins.hookspecs import hookimpl
from tests.github import RecordingGitHub
from tests.test_github_client import app_client, response
from tests.test_github_client import settings as app_settings


def settings():
    return SimpleNamespace(
        allowlist=["alice"], trigger_label="flow",
        settle_seconds=75, submit_grace_seconds=15,
    )


def payload(number=7):
    return {"action": "labeled", "label": {"name": "flow"},
            "repository": {"full_name": "owner/repo"}, "issue": {"number": number},
            "sender": {"login": "alice"}, "installation": {"id": 42}}


def receive(inbox, delivery="one", body=None):
    body = payload() if body is None else body
    return inbox.receive(delivery, "issues", body, hashlib.sha256(json.dumps(body).encode()).hexdigest())


def consumer(store, request_skill_sync=lambda: None):
    return WebhookConsumer(
        settings(),
        RecordingGitHub(),
        database=store.database,
        plugins=get_plugin_manager(),
        jobs_available=lambda: None,
        request_skill_sync=request_skill_sync,
    )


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


def test_received_delivery_survives_new_consumer_and_duplicate(store):
    inbox = store.webhooks
    receive(inbox)
    receive(inbox)
    assert inbox.list()[0].state == "pending"
    assert consumer(store).sweep() == 1
    flow = store.flows.get_active_flow("owner/repo", 7)
    assert flow is not None
    receive(inbox)
    assert consumer(store).sweep() == 0
    assert store.flows.get_active_flow("owner/repo", 7).id == flow.id
    assert inbox.list()[0].state == "done"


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
    applied = asyncio.Event()
    worker.jobs_available = applied.set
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

    app_client(monkeypatch, lambda **kwargs: SimpleNamespace(
        rest=SimpleNamespace(apps=SimpleNamespace(async_get_authenticated=get_app)),
    ))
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
            await asyncio.wait_for(applied.wait(), 5)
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
    inbox = store.webhooks
    receive(inbox)
    trigger = ControlService.create_flow

    def fail_after_trigger(self, *args, **kwargs):
        trigger(self, *args, **kwargs)
        raise RuntimeError("sensitive error must not persist")

    monkeypatch.setattr(ControlService, "create_flow", fail_after_trigger)
    consumer(store).sweep()
    assert not store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert inbox.list()[0].error_code == "RuntimeError"
    monkeypatch.setattr(ControlService, "create_flow", trigger)
    with store.connection() as conn:
        conn.execute("UPDATE events SET next_at=%s WHERE state='pending'", (store.now(),))
    consumer(store).sweep()
    assert store.webhooks.event_seen("one")
    assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_expired_claim_is_replayed_but_old_ack_cannot_complete_it(store, monkeypatch):
    inbox = store.webhooks
    now = store.now()
    store._db._clock = lambda: now
    for number in range(1, 51):
        receive(inbox, str(number), payload(number))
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
    assert all(item.state == "done" for item in inbox.list())


def test_poison_delivery_does_not_block_following_event_and_can_retry(store, monkeypatch):
    trigger = ControlService.create_flow

    def unavailable(self, repo, number, installation, **kwargs):
        if repo == "owner/repo":
            raise OperationalError("write unavailable")
        return trigger(self, repo, number, installation, **kwargs)

    monkeypatch.setattr(ControlService, "create_flow", unavailable)
    inbox = store.webhooks
    receive(inbox, "bad")
    receive(inbox, "later", payload(9))
    following = payload(8)
    following["repository"]["full_name"] = "owner/other"
    receive(inbox, "good", following)
    for _ in range(10):
        with store.connection() as conn:
            conn.execute("UPDATE events SET next_at=%s WHERE delivery_id='bad'", (store.now(),))
        consumer(store).sweep()
    rows = {row.delivery_id: row for row in inbox.list()}
    assert rows["bad"].state == "blocked" and rows["bad"].attempts == 10
    assert rows["later"].state == "pending"
    assert rows["good"].state == "done"
    assert store.flows.get_active_flow("owner/other", 8) is not None
    assert store.flows.get_active_flow("owner/repo", 9) is None
    monkeypatch.setattr(ControlService, "create_flow", trigger)
    assert inbox.retry("bad")
    assert not inbox.retry("good")
    assert consumer(store).sweep() == 2
    assert store.flows.get_active_flow("owner/repo", 7) is not None
    assert store.flows.get_active_flow("owner/repo", 9) is not None


def test_failed_completion_rolls_back_business_and_notifications(store, monkeypatch):
    inbox = store.webhooks
    receive(inbox)
    notifications = []
    service = ControlService(
        jobs_available=lambda: notifications.append(True),
        database=store.database,
    )

    def unavailable(*args):
        raise OperationalError("connection lost at completion")

    monkeypatch.setattr(WebhookStore, "complete", unavailable)
    WebhookConsumer(
        settings(),
        RecordingGitHub(),
        database=store.database,
        plugins=service.plugins,
        jobs_available=service.notify_jobs,
        request_skill_sync=lambda: None,
    ).sweep()
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert not notifications


def test_webhook_transaction_does_not_rebind_the_root_service(store):
    # The API service shares the database and notification callback with receipt-local
    # services; replay must not expire its connection or defer its later notifications.
    notifications = []
    service = ControlService(
        jobs_available=lambda: notifications.append(True),
        database=store.database,
    )
    worker = WebhookConsumer(
        settings(),
        RecordingGitHub(),
        database=store.database,
        plugins=service.plugins,
        jobs_available=service.notify_jobs,
        request_skill_sync=lambda: None,
    )
    receive(store.webhooks)
    assert worker.sweep() == 1
    assert notifications == [True]
    flow = service.create_flow("owner/repo", 8, 42)
    assert flow is not None and store.flows.get_flow(flow.id) is not None
    assert notifications == [True, True]


def test_cleanup_preserves_pending_and_dedup_identity(store):
    inbox = store.webhooks
    receive(inbox)
    consumer(store).sweep()
    receive(inbox, "pending", payload(8))
    with store.connection() as conn:
        conn.execute("UPDATE events SET received_at=%s, processed_at=%s WHERE delivery_id='one'",
                     (store.now()-timedelta(days=8), store.now()-timedelta(days=8)))
    inbox.cleanup()
    rows = {row.delivery_id: row for row in inbox.list()}
    assert rows["one"].payload is None
    assert rows["pending"].payload is not None
    receive(inbox)
    assert consumer(store).sweep() == 1  # only the pending second Issue


def test_receipt_expiration_keeps_only_business_registrations(store, postgresql_url):
    # An ignored webhook and one registered directly both complete; only the latter
    # must suppress business processing if GitHub redelivers after receipt expiry.
    inbox = store.webhooks
    now = store.now()
    store._db._clock = lambda: now
    assert inbox.record_event("registered", "issues", None, payload())
    assert not inbox.list() and inbox.claim() is None
    assert not any(s.family == "inbox" for s in read_snapshot(postgresql_url).samples)
    receive(inbox, "ignored")
    receive(inbox, "registered")
    now += timedelta(days=91)  # An old receipt with recent completion is not expired.
    for name in ("ignored", "registered"):
        item = inbox.claim()
        assert item.delivery_id == name and inbox.complete(item)
    inbox.cleanup()
    assert len(inbox.list()) == 2
    assert not inbox.event_seen("ignored")
    now += timedelta(days=8)
    inbox.cleanup()
    assert all(row.payload is None for row in inbox.list())
    with pytest.raises(DeliveryConflict):
        receive(inbox, "registered", payload(9))
    with pytest.raises(DeliveryConflict):
        inbox.receive("registered", "other", payload(), inbox.list()[0].body_digest)
    now += timedelta(days=83)
    inbox.cleanup()
    assert not inbox.list()
    with store.connection() as conn:
        assert conn.execute("SELECT delivery_id, payload FROM events").fetchall() == [
            {"delivery_id": "registered", "payload": None},
        ]
    receive(inbox, "first")
    receive(inbox, "registered")
    first = inbox.claim()
    assert first.delivery_id == "first" and inbox.complete(first)
    assert consumer(store).sweep() == 1 and inbox.event_seen("registered")
    assert store.flows.get_active_flow("owner/repo", 7) is None


def test_concurrent_claim_skips_locked_repository_not_just_locked_row(store):
    # A second consumer may pass an uncommitted claim to run an unrelated repo,
    # but may not skip that claim to take a later webhook in the same repo.
    inbox = store.webhooks
    now = store.now()
    store._db._clock = lambda: now
    receive(inbox, "head")
    receive(inbox, "tail")
    receive(inbox, "other", {"repository": {"full_name": "owner/other"}})
    with store.transaction() as first:
        old = first.webhooks.claim()
        assert old.delivery_id == "head"
        other = inbox.claim()
        assert other.delivery_id == "other" and inbox.complete(other)
        assert inbox.claim() is None
    now += timedelta(seconds=61)
    current = inbox.claim()
    assert current.delivery_id == old.delivery_id and current.claim_token != old.claim_token
    assert not inbox.lock(old) and not inbox.complete(old)
    assert inbox.complete(current) and inbox.claim().delivery_id == "tail"


def test_concurrent_duplicate_receipts_are_consumed_once(store):
    inbox = store.webhooks
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: receive(inbox), range(2)))
    assert consumer(store).sweep() == 1
    assert consumer(store).sweep() == 0
    assert store.flows.get_active_flow("owner/repo", 7) is not None


def test_distinct_receipt_waits_for_older_repository_transaction(store: Store) -> None:
    inbox = store.webhooks
    backend: Queue[int] = Queue()

    def second_receipt():
        with store.transaction() as tx, tx.connection() as conn:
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
            with store.connection() as observer:
                while True:
                    blocked = observer.execute(
                        "SELECT 1 FROM pg_locks WHERE pid=%s AND locktype='advisory' AND NOT granted",
                        (pid,),
                    ).fetchone()
                    if blocked:
                        break
                    assert not pending.done(), "later receipt committed before the older transaction"
                    assert monotonic() < deadline, "later receipt never waited on the repository lock"
                    Event().wait(0.01)
            assert inbox.claim() is None
        pending.result(timeout=5)
    claim = inbox.claim()
    assert claim is not None and claim.delivery_id == "first"
    assert inbox.complete(claim)
    claim = inbox.claim()
    assert claim is not None and claim.delivery_id == "second"


@pytest.mark.parametrize("event,action", [
    ("pull_request", "closed"), ("issues", "unlabeled"),
    ("pull_request_review_comment", "created"),
])
def test_all_business_routes_rollback_with_receipt(store, monkeypatch, event, action):
    flow = store.flows.create_flow("owner/repo", 7, 42)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/7")
    delivery.state, delivery.pr_number = DeliveryState.OPEN, 17
    delivery.head_sha = "b" * 40
    store.attempts.update_delivery(delivery)
    body = payload()
    body.update(action=action, pull_request={"number": 17, "merged": True,
                "merged_at": "2026-09-18T01:00:00Z", "merge_commit_sha": "a" * 40})
    item = {"id": 101, "body": "Please improve validation", "user": {"login": "alice"},
            "state": "commented", "updated_at": "2026-09-18T01:00:00Z"}
    body.update(comment=item, review=item)
    inbox = store.webhooks
    inbox.receive("route", event, body, hashlib.sha256(json.dumps(body).encode()).hexdigest())

    # Receipt-local construction must keep the supplied plugin and run its hook only
    # after commit; failed completion must not leak an external merge notification.
    observed = []
    statuses = []

    class MergeObserver:
        @hookimpl
        def on_merged(self, flow):
            observed.append((flow.id, inbox.list()[0].state))

        @hookimpl
        def on_flow_state(self, flow):
            statuses.append((flow.state, inbox.list()[0].state))

    plugins = get_plugin_manager()
    plugins.register(MergeObserver())
    worker = WebhookConsumer(
        settings(),
        RecordingGitHub(),
        database=store.database,
        plugins=plugins,
        jobs_available=lambda: None,
        request_skill_sync=lambda: None,
    )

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
    with store.connection() as conn:
        conn.execute("UPDATE events SET next_at=%s WHERE state='pending'", (store.now(),))
    worker.sweep()
    assert inbox.list()[0].state == "done"
    assert store.webhooks.event_seen("route")
    assert observed == ([(flow.id, "done")] if event == "pull_request" else [])
    assert statuses == ([(FlowState.ARCHIVED, "done")] if event in {"issues", "pull_request"} else [])


@pytest.mark.asyncio
async def test_consumer_shutdown_waits_for_db_transaction_without_blocking_loop(store, monkeypatch):
    started, release = Event(), Event()
    worker = consumer(store)

    def cycle(loop):
        started.set()
        assert release.wait(5)

    monkeypatch.setattr(worker, "_cycle", cycle)
    task = asyncio.create_task(worker.run())
    await asyncio.to_thread(started.wait, 5)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_retry_cannot_be_overtaken_by_cancellation(store, monkeypatch):
    inbox = store.webhooks
    trigger = ControlService.create_flow
    receive(inbox, 'trigger')
    def fail(*args, **kwargs):
        raise RuntimeError('transient failure')
    monkeypatch.setattr(ControlService, 'create_flow', fail)
    consumer(store).sweep()
    cancelled = payload()
    cancelled['action'] = 'unlabeled'
    receive(inbox, 'cancel', cancelled)
    # Cancellation must wait for the older accepted trigger, including its backoff.
    assert consumer(store).sweep() == 0
    monkeypatch.setattr(ControlService, 'create_flow', trigger)
    with store.connection() as conn:
        conn.execute("UPDATE events SET next_at=%s WHERE state='pending'", (store.now(),))
    assert consumer(store).sweep() == 2
    assert store.flows.get_active_flow('owner/repo', 7) is None
