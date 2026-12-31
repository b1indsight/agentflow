"""Realtime and fixed-cycle collection share the same durable repository observations."""

import asyncio
import json
from collections import Counter
from contextlib import asynccontextmanager, suppress

import pytest

from app.controler.github_sync import observation, pull_requests
from app.controler.github_sync.ci import CIService
from app.controler.github_sync.dispatcher import GitHubSync
from app.controler.github_sync.feedback import FeedbackService
from app.github import Batch, RemoteFeedback
from app.github.models.checks import CheckSnapshot
from app.github.queries import DiscussionPage
from app.persistence.activity import ActivityStore
from app.persistence.github_sync import CI
from tests.flow_fixtures import open_flow, sql_exec, sql_one
from tests.github import RecordingGitHub
from tests.sync_fixtures import status
from tests.webhook_fixtures import signed_headers, webhook_client


@asynccontextmanager
async def running_timer(runtime):
    timer = asyncio.create_task(runtime.scheduler.run())
    try:
        yield
    finally:
        timer.cancel()
        with suppress(asyncio.CancelledError):
            await timer


async def test_receipt_returns_before_consumption_and_wakes_only_ci(
    server_runtime, store, completed_open_initial, monkeypatch,
):
    # Freeze a slow discussion request. A cancelled check must not wait for its batch or the timer.
    flow, _, github, _, _ = completed_open_initial
    runtime = server_runtime(github=github, settings={"github_webhook_secret": "webhook-secret"})
    pr = github.pull_request
    reads = Counter()
    initial, slow, refreshed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def read(repo, number, source, **kwargs):
        reads[source] += 1
        if source == "threads":
            slow.set()
            await asyncio.Event().wait()
        if source != "ci":
            return None
        if reads[source] == 1:
            initial.set()
            return None
        refreshed.set()
        return CheckSnapshot(pr.head_sha, ["run-388"])

    async def pull(repo, number):
        reads["pull_request"] += 1
        return pr

    monkeypatch.setattr(observation, "read_source", read)
    monkeypatch.setattr(pull_requests, "read_pull_request", pull)
    task = asyncio.create_task(runtime.reconciler.run())
    try:
        async with asyncio.timeout(3):
            await initial.wait()
            await slow.wait()
            body = json.dumps({"action": "completed", "repository": {"full_name": flow.repo},
                               "check_run": {"head_sha": pr.head_sha, "conclusion": "cancelled"}}).encode()
            headers = signed_headers(body) | {"X-GitHub-Event": "check_run"}
            async with webhook_client(runtime) as client:
                response = await client.post("/webhook", content=body, headers=headers)
            assert response.status_code == 202 and runtime.webhooks.wakeup.is_set()
            assert store.webhooks.list()[0].state == "pending" and not refreshed.is_set()
            assert await asyncio.to_thread(runtime.webhooks.sweep, asyncio.get_running_loop()) == 1
            await refreshed.wait()
            assert reads["ci"] == 2 and reads["pull_request"] == 1
            job, = [job for job in store.jobs.list_jobs(flow.id) if job.continues_pr]
            assert job.payload["ci_failure_ids"] == ["run-388"]
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@pytest.mark.parametrize(("interval", "passes"), [(300, 1), (0.2, 2)])
async def test_persistent_schedule_collects_without_delivery_and_shares_comment(
    server_runtime, store, review_flow, monkeypatch, clock, interval, passes,
):
    # The DB clock stays frozen. Only the registered periodic task can start another pass.
    flow = review_flow
    delivery = store.attempts.get_delivery(flow.id)
    delivery.head_sha = "a" * 40
    store.attempts.update_delivery(delivery)
    runtime = server_runtime(settings={"reconcile_interval_seconds": interval, "reconcile_batch_size": 1},
                             clock=lambda: clock.now)
    counts = Counter()
    seen = asyncio.Event()
    sources = {"pull_request", "issue_comments", "pr_comments", "reviews", "threads", "ci"}
    sql_exec(store, "UPDATE console_sync SET pending=false")

    def record(source):
        counts[source] += 1
        if all(counts[key] >= passes for key in sources):
            seen.set()

    async def read(repo, number, source, **kwargs):
        record(source)
        if source == "pr_comments":
            item = RemoteFeedback(github_id=11, node_id="IC_11", author="alice", body="Please clarify",
                                  created_at=clock.now, updated_at=clock.now)
            return DiscussionPage(source, Batch(items=[item]))
        return None

    async def pull(repo, number):
        record("pull_request")
        return status(flow, state="open", merged=False, merged_at=None, merge_commit_sha=None)

    monkeypatch.setattr(observation, "read_source", read)
    monkeypatch.setattr(pull_requests, "read_pull_request", pull)
    task = asyncio.create_task(runtime.reconciler.run())
    try:
        async with running_timer(runtime):
            await asyncio.wait_for(seen.wait(), 3)
    finally:
        runtime.reconciler.stop()
        await asyncio.wait_for(task, 1)
    assert store.webhooks.list() == []
    assert [item.github_id for item in store.reviews.pending(flow.id)] == [11]
    archived = ActivityStore(store.database).versions(flow.id, "github:owner/repo:comment:IC_11").items
    assert len(archived) == 1 and archived[0].attempt_id == flow.current_attempt_id
    assert sql_one(store, "SELECT pending FROM console_sync WHERE flow_id=%s AND source='issue.description'",
                   (flow.id,))["pending"]


def test_hint_during_pagination_forces_one_complete_pass(store, review_flow):
    checks = store.reconcile
    checks.hint(review_flow.id, "reviews")
    first = checks.feedback_get(review_flow.id, "reviews")
    checks.hint(review_flow.id, "reviews")
    checks.feedback_finish(first, "next", 5)
    continuation = checks.feedback_get(review_flow.id, "reviews")
    assert continuation.cursor == "next"
    checks.feedback_finish(continuation, None, 300)
    followup = checks.feedback_get(review_flow.id, "reviews")
    assert followup.cursor is None and followup.next_at <= store.database.now()
    checks.feedback_finish(followup, None, 300)
    assert not checks.feedback_get(review_flow.id, "reviews").pending


def test_periodic_sync_respects_ci_backoff(store, completed_open_initial):
    flow, _, github, _, _ = completed_open_initial
    checks = store.reconcile
    checks.hint_ci(flow.repo, github.pull_request.head_sha)
    check = checks.feedback_get(flow.id, "ci")
    checks.feedback_finish(check, None, 300)
    checks.feedback_failed(check, 600, "rate_limit")
    deadline = checks.feedback_get(flow.id, "ci").next_at
    checks.start_cycle(CI)
    assert checks.feedback_get(flow.id, "ci").next_at == deadline


async def test_ci_hint_uses_idle_slot_before_slow_peer_finishes(store, monkeypatch):
    first = open_flow(store)
    second = open_flow(store, 8, 18)
    for flow in (first, second):
        delivery = store.attempts.get_delivery(flow.id)
        delivery.head_sha = str(flow.issue_number) * 40
        store.attempts.update_delivery(delivery)
    sync = GitHubSync(store.database, capacity=2, batch_size=64)
    sync.register(CI, CIService(RecordingGitHub(), database=store.database).handle)
    # Startup discovery must leave the second target idle until its hint.
    store.reconcile.hint(second.id, "ci")
    store.reconcile.feedback_finish(store.reconcile.feedback_get(second.id, "ci"), None, 0)
    blocked, started, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    repeated = asyncio.Event()
    calls = []

    async def read(repo, number, source, **kwargs):
        calls.append(number)
        if number == 17:
            if calls.count(17) == 2:
                repeated.set()
            blocked.set()
            await release.wait()
        else:
            started.set()

    monkeypatch.setattr(observation, "read_source", read)
    store.reconcile.hint(first.id, "ci")
    task = asyncio.create_task(sync.run())
    try:
        await asyncio.wait_for(blocked.wait(), 2)
        store.reconcile.hint(first.id, "ci")
        store.reconcile.hint(second.id, "ci")
        sync.notify("ci")
        await asyncio.wait_for(started.wait(), 2)
        assert calls == [17, 18]
        release.set()
        await asyncio.wait_for(repeated.wait(), 2)
        assert calls == [17, 18, 17]
    finally:
        release.set()
        sync.stop()
        await asyncio.wait_for(task, 2)


async def test_delayed_page_cannot_replace_same_second_edit(store, review_flow, monkeypatch, clock):
    from app.github.console import discussion_observation

    flow = review_flow
    service = FeedbackService(RecordingGitHub(), database=store.database)
    store.reconcile.hint(flow.id, "pr_comments")
    stale = RemoteFeedback(github_id=11, node_id="IC_11", author="alice", body="old",
                           created_at=clock.now, updated_at=clock.now)
    edit = discussion_observation(flow.repo, "pr_comments", stale.model_copy(update={"body": "new"}))
    archive = ActivityStore(store.database)

    async def read(*args, **kwargs):
        archive.append(flow.id, edit.model_copy(update={"attempt_id": flow.current_attempt_id}))
        return DiscussionPage("pr_comments", Batch(items=[stale]))

    monkeypatch.setattr(observation, "read_source", read)
    await service.handle(store.reconcile.feedback_get(flow.id, "pr_comments"))
    assert store.reconcile.feedback_get(flow.id, "pr_comments").failures == 0
    assert [item.body for item in archive.versions(flow.id, edit.key).items] == ["new"]


async def test_receipt_and_timer_call_same_registered_service(store, review_flow, server_runtime, monkeypatch):
    calls = []
    observed = asyncio.Event()
    original = FeedbackService.handle

    async def handle(self, target):
        await original(self, target)
        if target.source == "pr_comments":
            calls.append((self, target.flow_id, target.attempt_id))
            observed.set()

    async def read(repo, number, source, **kwargs):
        if source == "pr_comments":
            return DiscussionPage(source, Batch(items=[]))
        return None

    async def pull(repo, number):
        return status(review_flow, state="open", merged=False, merged_at=None, merge_commit_sha=None)

    monkeypatch.setattr(FeedbackService, "handle", handle)
    monkeypatch.setattr(observation, "read_source", read)
    monkeypatch.setattr(pull_requests, "read_pull_request", pull)
    runtime = server_runtime(settings={"reconcile_interval_seconds": 0.2})
    sync = runtime.reconciler
    task = asyncio.create_task(sync.run())
    try:
        await asyncio.wait_for(observed.wait(), 2)
        observed.clear()
        # Finish startup discovery before measuring the two independent triggers.
        calls.clear()
        store.webhooks.receive("comment", "issue_comment", {
            "repository": {"full_name": review_flow.repo}, "action": "created",
            "issue": {"number": 17, "pull_request": {}}, "sender": {"login": "alice"},
            "comment": {"id": 55, "user": {"login": "alice"}, "body": "old"},
        }, "digest")
        assert await asyncio.to_thread(runtime.webhooks.sweep, asyncio.get_running_loop()) == 1
        assert not store.reviews.pending(review_flow.id)
        await asyncio.wait_for(observed.wait(), 2)
        observed.clear()
        async with running_timer(runtime):
            await asyncio.wait_for(observed.wait(), 2)
        assert len(calls) == 2 and calls[0] == calls[1]
        assert not store.reconcile.feedback_get(review_flow.id, "pr_comments").pending
    finally:
        sync.stop()
        await asyncio.wait_for(task, 2)
