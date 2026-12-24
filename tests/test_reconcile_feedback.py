"""Durable pages must not lose feedback or overwrite newer webhook versions."""

import asyncio
from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace

import pytest

from app import github as gh
from app.controler.github_sync.dispatcher import GitHubSync
from app.controler.github_sync.feedback import FeedbackService
from app.controler.review.feedback import discussion_update
from app.domain import models
from app.domain.flow_policy import FlowEvent
from app.github.models import threads as thread_api
from app.github.queries import ThreadScanState
from app.github.webhooks import normalize_webhook
from app.persistence.github_sync import DISCUSSIONS, ReconcileStore
from app.persistence.store import Store
from tests import github as github_fakes
from tests.flow_fixtures import apply_flow_event, sql_exec, sql_one
from tests.sync_fixtures import drain_sync
from tests.test_review_batches import batch_for, claim, feedback, ingest, run_triage, settle
from tests.test_review_resolution import human, snapshot


class GitHub(github_fakes.RecordingGitHub):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.pages = {}
        self.before_return = None


def read_page(resource, source, cursor):
    state = github_fakes.record_call(resource.repository, f"list_{source}_page", number=resource.number)
    state.calls.append((resource.number, source, cursor))
    if state.before_return:
        state.before_return()
    value = state.pages.get((source, cursor), gh.Batch(items=[]))
    if isinstance(value, Exception):
        raise value
    return value


@pytest.fixture
def github():
    return GitHub()


@pytest.fixture
def feedback_resources(recording_resources, monkeypatch):
    async def issue_comments(issue, *, cursor=None, limit=50):
        return read_page(issue, "issue_comments", cursor)

    async def pr_comments(pr, *, cursor=None, limit=50):
        return read_page(pr, "pr_comments", cursor)

    async def reviews(pr, *, cursor=None, limit=50):
        return read_page(pr, "reviews", cursor)

    monkeypatch.setattr(gh.Issue, "fetch_comments", issue_comments)
    monkeypatch.setattr(gh.PullRequest, "fetch_comments", pr_comments)
    monkeypatch.setattr(gh.PullRequest, "fetch_reviews", reviews)


def page(clock, github_id=101, **changes):
    return gh.Batch(items=[gh.RemoteFeedback(
        github_id=github_id, author="alice", body="Please add a bound.", updated_at=clock.now,
        **changes,
    )])


def feedback_service(store, github):
    return FeedbackService(
        github,
        settle_seconds=75,
        database=store.database,
    )


async def sync_feedback(store, github):
    await drain_sync(feedback_service(store, github))


async def test_missing_sources_are_ingested_once_without_webhook_or_strong_signal(
    store, github, review_flow, clock, feedback_resources, thread_page_resources,
):
    github.pages["threads", None] = thread_batch(clock)
    for i, source in enumerate(("issue_comments", "pr_comments", "reviews")):
        github.pages[source, None] = page(clock, 101 + i, state="changes_requested")
    await sync_feedback(store, github)
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    await sync_feedback(store, github)
    items = store.reviews.pending(review_flow.id)
    assert len(items) == 4
    assert {item.version for item in items} == {1}
    assert {item.signal for item in items} == {"discussion"}
    assert set(github.calls) == {
        (7, "issue_comments", None), (17, "pr_comments", None),
        (17, "reviews", None), (17, "threads", None),
    }
    assert sql_one(store, "SELECT count(*) n FROM events")["n"] == 0


async def test_direct_feedback_skips_issue_seed_and_stale_issue_check_but_keeps_pr_sources(store, feedback_resources):
    # A stale or manually inserted Issue scan must also be inert, not just absent from new seeds.
    flow = store.flows.create_flow("owner/repo", None, 42, task_content="Direct")
    flow = apply_flow_event(store, flow, FlowEvent.DELIVERY_APPLIED)
    delivery = store.attempts.bind_delivery(flow.current_attempt_id, flow.initial_branch)
    delivery.pr_number, delivery.state = 17, models.DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    clock = SimpleNamespace(now=store.now())
    github = GitHub()
    for i, source in enumerate(("pr_comments", "reviews")):
        github.pages[source, None] = page(clock, 101 + i)
    reconciler = feedback_service(store, github)
    reconciler.reconcile_store.feedback_seed(64)
    # The due PR check shares github_sync_state and must stay with the PR reconciler.
    reconciler.reconcile_store.hint(flow.id)
    checks = reconciler.reconcile_store.feedback_due(64)
    assert {check.source for check in checks} == {"pr_comments", "reviews", "threads"}
    assert [check.flow_id for check in reconciler.reconcile_store.due(64)] == [flow.id]
    sql_exec(store, "INSERT INTO github_sync_state(flow_id,source,next_at) VALUES(%s,'issue_comments',%s)",
                       (flow.id, store.now()))
    stale = reconciler.reconcile_store.feedback_get(flow.id, "issue_comments")
    await reconciler.handle(stale)
    assert github.calls == []
    assert "issue_comments" not in {check.source for check in reconciler.reconcile_store.feedback_due(64)}
    await drain_sync(reconciler)
    assert {(number, source) for number, source, _ in github.calls} == {(17, "pr_comments"), (17, "reviews")}
    assert {item.github_id for item in store.reviews.pending(flow.id)} == {101, 102}
    assert any(call["operation"] == "fetch_threads" for call in github.resource_calls)


async def test_continuation_survives_failure_and_restart(store, github, review_flow, clock, feedback_resources):
    github.pages["issue_comments", None] = page(clock).model_copy(update={"next_cursor": "2"})
    github.pages["issue_comments", "2"] = RuntimeError("private token")
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "issue_comments")
    assert check.cursor == "2" and check.last_success_at is None
    clock.now += timedelta(seconds=6)
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "issue_comments")
    assert check.cursor == "2" and check.failures == 1
    assert "private token" not in check.last_error
    github.pages["issue_comments", "2"] = page(clock, 102)
    clock.now = check.next_at + timedelta(seconds=1)
    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        await sync_feedback(restarted, github)
        check = restarted.reconcile.feedback_get(review_flow.id, "issue_comments")
    assert check.cursor is None and check.last_success_at is not None
    assert len(store.reviews.pending(review_flow.id)) == 2


@pytest.fixture(params=["issue_comments", "threads"])
def feedback_source(request, github, clock):
    if request.param == "threads":
        request.getfixturevalue("thread_page_resources")
        github.pages["threads", None] = thread_batch(clock)
    else:
        request.getfixturevalue("feedback_resources")
        github.pages["issue_comments", None] = page(clock)
    return request.param


async def test_page_and_cursor_commit_atomically(store, github, review_flow, clock, monkeypatch, feedback_source):
    original = ReconcileStore.feedback_finish

    def crash(self, check, *args, **kwargs):
        original(self, check, *args, **kwargs)
        if check.source == feedback_source:
            raise RuntimeError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(ReconcileStore, "feedback_finish", crash)
        await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id) == []
    check = store.reconcile.feedback_get(review_flow.id, feedback_source)
    assert check.last_success_at is None and check.cursor is None
    clock.now = check.next_at + timedelta(seconds=1)
    await sync_feedback(store, github)
    assert len(store.reviews.pending(review_flow.id)) == 1


@pytest.mark.parametrize("deleted", [False, True])
async def test_slow_same_second_page_cannot_overwrite_webhook(store, github, review_flow, clock, deleted, feedback_source):
    def webhook():
        if feedback_source == "threads":
            update = feedback(clock, 1, body="newer webhook", deleted=deleted)
        else:
            update = feedback(clock, kind=models.ReviewItemKind.CONVERSATION, body="newer webhook", deleted=deleted)
        ingest(store, review_flow, update)

    github.before_return = webhook
    await sync_feedback(store, github)
    assert [item.body for item in store.reviews.pending(review_flow.id)] == ([] if deleted else ["newer webhook"])


async def test_review_edits_and_invalidation_preserve_versions(store, github, review_flow, clock, feedback_resources):
    github.pages["reviews", None] = page(clock)
    await sync_feedback(store, github)
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    github.pages["reviews", None] = gh.Batch(items=[gh.RemoteFeedback(
        github_id=101, author="alice", body="Edited after submission", updated_at=clock.now,
    )])
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id)[0].version == 2
    due = "SELECT due_at FROM review_buffers"
    edited_due = sql_one(store, due)["due_at"]
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    github.pages["reviews", None] = page(clock, state="approved")
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id) == []
    # Invalidation is not new discussion, so it must not move the settle deadline.
    assert sql_one(store, due)["due_at"] == edited_due


@pytest.mark.parametrize("field,value", [("is_bot", True), ("body", "/flow stop"),
                                         ("state", "pending"), ("author", "AgentFlow-bot[bot]")])
async def test_old_commands_and_bots_never_wake_or_control(
    store, github, review_flow, clock, field, value, feedback_resources, monkeypatch,
):
    github._bot_login = None
    get_app = github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(id=1, slug="agentflow-bot")))
    github_fakes.app_client(monkeypatch, lambda **kwargs: github_fakes.rest_client(apps={"async_get_authenticated": get_app}))
    item = page(clock).items[0].model_copy(update={field: value})
    github.pages["reviews", None] = gh.Batch(items=[item])
    await sync_feedback(store, github)
    assert store.reconcile.feedback_get(review_flow.id, "reviews").last_success_at is not None
    assert store.reviews.pending(review_flow.id) == []
    assert store.flows.get_flow(review_flow.id).state is models.FlowState.REVIEW


async def test_page_absence_never_infers_deletion(store, review_flow, clock, feedback_resources):
    ingest(store, review_flow, feedback(clock, kind=models.ReviewItemKind.CONVERSATION))
    await sync_feedback(store, GitHub())
    assert len(store.reviews.pending(review_flow.id)) == 1


async def test_changed_delivery_discards_the_page(store, github, review_flow, clock, feedback_resources):
    github.pages["issue_comments", None] = page(clock)

    def close():
        delivery = store.attempts.get_delivery(review_flow.id)
        delivery.state = models.DeliveryState.CLOSED
        store.attempts.update_delivery(delivery)

    github.before_return = close
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id) == []


async def test_repeated_review_does_not_downgrade_an_authorized_signal(store, github, review_flow, clock, feedback_resources):
    update = feedback(clock, kind=models.ReviewItemKind.REVIEW_BODY, signal="request_changes", submitted=True)
    ingest(store, review_flow, update)
    github.pages["reviews", None] = gh.Batch(items=[gh.RemoteFeedback(
        github_id=update.github_id, author=update.author, body=update.body, updated_at=clock.now,
        state="changes_requested",
    )])
    await sync_feedback(store, github)
    item = store.reviews.pending(review_flow.id)[0]
    assert item.version == 1 and item.signal == "request_changes" and item.submitted


async def test_hidden_command_in_review_keeps_independent_signal(
    store, github, review_flow, clock, feedback_resources,
):
    # The review state still applies when its projected body looks like a command.
    review = gh.RemoteFeedback(github_id=101, author="alice", body="/fl\u200bow stop",
                               updated_at=clock.now, state="changes_requested")
    update = discussion_update(models.ReviewItemKind.REVIEW_BODY, review, action="submitted", authorized=True)
    assert ingest(store, review_flow, update)
    github.pages["reviews", None] = gh.Batch(items=[review])
    await sync_feedback(store, github)
    item, = store.reviews.pending(review_flow.id)
    assert item.signal == "request_changes" and item.body == ""


async def test_observed_review_then_authorized_submission_preserves_request_changes(store, github, review_flow, clock, feedback_resources):
    github.pages["reviews", None] = page(clock, state="changes_requested")
    await sync_feedback(store, github)
    observed = store.reviews.pending(review_flow.id)[0]
    update = feedback(clock, kind=models.ReviewItemKind.REVIEW_BODY, body=observed.body,
                      signal="request_changes", submitted=True)
    assert ingest(store, review_flow, update, "authorized-submitted")
    assert store.reviews.pending(review_flow.id)[0].signal == "request_changes"
    clock.now += timedelta(seconds=16)
    assert settle(store)[0].kind.value == "coding"


@pytest.mark.parametrize("webhook_body", ["Change old code", "/flow stop"], ids=["edited", "unchanged"])
async def test_poll_marks_command_inert_and_later_edit_recovers(store, github, review_flow, clock, feedback_resources, webhook_body):
    # Polling must suppress a command even when the webhook already stored the same text.
    ingest(store, review_flow, feedback(clock, kind=models.ReviewItemKind.CONVERSATION, body=webhook_body))
    github.pages["issue_comments", None] = gh.Batch(items=[page(clock).items[0].model_copy(update={"body": "/flow stop"})])
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id) == []
    assert store.flows.get_flow(review_flow.id).state is models.FlowState.REVIEW
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    github.pages["issue_comments", None] = page(clock)
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id)[0].body == "Please add a bound."


@pytest.mark.parametrize("verdict", ["ignore", "wait"])
async def test_blank_backlog_cannot_hide_text_or_repeat_forever(store, review_flow, clock, verdict, recording_resources):
    for identity in range(1, 71):
        ingest(store, review_flow, feedback(clock, identity, body=" \n\t", kind=models.ReviewItemKind.REVIEW_BODY), str(identity))
    ingest(store, review_flow, feedback(clock, 71, kind=models.ReviewItemKind.CONVERSATION), "text")
    jobs = claim(store, clock)
    assert len(jobs) == 1
    # Reserve room for actual text even when the oldest 60 records have empty bodies.
    for _ in range(2):
        batch = batch_for(store, jobs[0])
        assert len(batch.feedback) <= 60 and any(item.github_id == 71 for item in batch.feedback)
        await run_triage(store, review_flow, jobs[0], models.TriageVerdict(verdict=models.Verdict(verdict), reason="Checked"))
        jobs = claim(store, clock)
        if not jobs:
            break
    assert jobs == []


def test_blank_authorized_signal_stays_with_bounded_text_batch(store, review_flow, clock):
    for identity in range(1, 61):
        ingest(store, review_flow, feedback(clock, identity, body="", kind=models.ReviewItemKind.REVIEW_BODY,
                                    signal="request_changes" if identity == 1 else "discussion"), str(identity))
    ingest(store, review_flow, feedback(clock, 61, kind=models.ReviewItemKind.CONVERSATION), "text")
    jobs = claim(store, clock)
    assert len(jobs) == 1 and jobs[0].kind is models.JobKind.CODING
    assert {item.github_id for item in batch_for(store, jobs[0]).feedback} >= {1, 61}


@pytest.mark.parametrize("verdict", ["ignore", "wait"])
async def test_recovered_backlog_drains_without_oversized_or_repeated_wait_batches(store, github, review_flow, clock, verdict, feedback_resources):
    comments = [page(clock, number).items[0] for number in range(1, 62)]
    github.pages["issue_comments", None] = gh.Batch(items=comments[:50], next_cursor="2")
    github.pages["issue_comments", "2"] = gh.Batch(items=comments[50:])
    await sync_feedback(store, github)
    clock.now += timedelta(seconds=6)
    await sync_feedback(store, github)
    first = claim(store, clock)[0]
    assert len(batch_for(store, first).feedback) == 60
    await run_triage(store, review_flow, first, models.TriageVerdict(verdict=models.Verdict(verdict), reason="Await clarification"), github=github)
    # No new webhook is needed to deliver feedback omitted from the bounded first batch.
    second = claim(store, clock)[0]
    assert len(batch_for(store, second).feedback) <= 60
    assert any(item.github_id == 61 for item in batch_for(store, second).feedback)
    await run_triage(store, review_flow, second, models.TriageVerdict(verdict=models.Verdict(verdict), reason="Await clarification"), github=github)
    assert claim(store, clock) == []
    if verdict == "ignore":
        assert store.reviews.pending(review_flow.id) == []


async def test_rate_limit_preserves_cursor_and_deadline(store, github, review_flow, clock, feedback_resources):
    github.pages["reviews", None] = gh.GitHubError(
        gh.GitHubErrorKind.RATE_LIMITED, "feedback_page", retry_after="600",
    )
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "reviews")
    assert check.next_at >= clock.now + timedelta(seconds=600)
    assert check.cursor is None and check.last_success_at is None
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    await sync_feedback(store, github)
    assert sum(source == "reviews" for _, source, _ in github.calls) == 1


async def test_source_pool_is_bounded_and_cancellation_joins_reads(store, review_flow, feedback_resources, monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()

    class Slow(GitHub):
        active: int = 0
        maximum: int = 0

    github = Slow()

    async def slow_page(resource, *, cursor=None, limit=50):
        github_fakes.record_call(resource.repository, "list_feedback_page", number=resource.number)
        github.active += 1
        github.maximum = max(github.maximum, github.active)
        if github.active == 2:
            entered.set()
        try:
            await release.wait()
            return gh.Batch(items=[])
        finally:
            github.active -= 1

    monkeypatch.setattr(gh.Issue, "fetch_comments", slow_page)
    monkeypatch.setattr(gh.PullRequest, "fetch_comments", slow_page)
    monkeypatch.setattr(gh.PullRequest, "fetch_reviews", slow_page)
    sync = GitHubSync(store.database, capacity=2, batch_size=64)
    sync.register(DISCUSSIONS, feedback_service(store, github).handle)
    task = asyncio.create_task(sync.run())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert github.maximum == 2 and github.active == 0


@pytest.mark.parametrize("source", ["poll", "webhook"])
async def test_resumed_attempt_rejects_old_issue_comments_even_if_first_seen_or_edited(
    store, service, review_flow, clock, feedback_resources, source,
):
    # Cursor reset must not attach unseen historical Issue comments to the new Attempt.
    from types import SimpleNamespace

    from tests.webhook_fixtures import DeliveryFixture

    service.cancel(review_flow)
    clock.now += timedelta(seconds=10, microseconds=500_000)
    started = clock.now
    resumed = service.resume(review_flow, expected_attempt_id=review_flow.current_attempt_id)
    # Late delivery preparation must not move the attempt's feedback boundary.
    clock.now += timedelta(seconds=10)
    store.assignments.retire_queued_work(review_flow.id)
    resumed = apply_flow_event(store, resumed, FlowEvent.DELIVERY_APPLIED)
    delivery = store.attempts.get_current_attempt(resumed).delivery
    assert delivery is not None
    delivery.state, delivery.pr_number = models.DeliveryState.OPEN, 18
    store.attempts.update_delivery(delivery)
    created = [
        started - timedelta(days=1),  # Old, never ingested; updated after resume below.
        started.replace(microsecond=0),  # GitHub cannot disambiguate this second.
        None,  # Missing creation evidence must not fall back to updated_at.
        started.replace(microsecond=0) + timedelta(seconds=1),
    ]
    if source == "poll":
        github = GitHub()
        github.pages["issue_comments", None] = gh.Batch(items=[
            gh.RemoteFeedback(github_id=101 + i, author="alice", body="newly observed",
                           updated_at=clock.now, created_at=timestamp)
            for i, timestamp in enumerate(created)
        ])
        await sync_feedback(store, github)
        assert store.reconcile.feedback_get(review_flow.id, "issue_comments").last_success_at is not None
    else:
        router = DeliveryFixture(service, SimpleNamespace(
            allowlist={"alice"}, settle_seconds=75, submit_grace_seconds=15,
        ), bot_login="agentflow[bot]", database=store.database)
        for i, timestamp in enumerate(created):
            router.dispatch(normalize_webhook("issue_comment", f"round-comment-{i}", {
                "repository": {"full_name": review_flow.repo}, "issue": {"number": review_flow.issue_number},
                "sender": {"login": "alice"}, "action": "edited",
                "comment": {"id": 101 + i, "user": {"login": "alice"}, "body": "newly observed",
                            "created_at": timestamp.isoformat() if timestamp else None,
                            "updated_at": clock.now.isoformat()},
            }))
            assert store.webhooks.event_seen(f"round-comment-{i}")
    assert [item.github_id for item in store.reviews.pending(review_flow.id)] == [104]
    clock.now += timedelta(seconds=76)
    batch = store.reviews.claim_due()[0]
    assert [item.github_id for item in batch.feedback] == [104]


NATIVE_FETCH_THREADS = thread_api.fetch_threads
NATIVE_FETCH_COMMENTS = gh.ReviewThread.fetch_comments


@pytest.fixture
def thread_page_resources(recording_resources, monkeypatch):
    async def read(pr, *, cursor=None, limit=100, include_diff_hunk=False):
        batch = read_page(pr, "threads", cursor)
        return batch.model_copy(update={"items": tuple(
            gh.ReviewThread(pr, **thread.model_dump(exclude_unset=True)) for thread in batch.items
        )})

    async def comments(thread, *, cursor=None, limit=20, include_diff_hunk=False):
        return read_page(thread.pull_request, "thread_comments", cursor)

    monkeypatch.setattr(thread_api, "fetch_threads", read)
    monkeypatch.setattr(gh.ReviewThread, "fetch_comments", comments)


def thread_batch(clock, *comments, cursor=None, comments_cursor=None, **changes):
    thread = snapshot(*(comments or [human(updated_at=clock.now)])).model_copy(update=changes)
    thread = thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](
        items=thread.comments.items, next_cursor=comments_cursor,
    )})
    return gh.Batch[gh.ReviewThread](items=(thread,), next_cursor=cursor)


async def test_resolved_thread_still_collects_missed_human_input(store, github, review_flow, clock, thread_page_resources):
    github.pages["threads", None] = thread_batch(clock, human(updated_at=clock.now), human(2, is_bot=True), resolved=True)
    await sync_feedback(store, github)
    assert len(store.reviews.pending(review_flow.id)) == 1
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    github.pages["threads", None] = thread_batch(clock, human(updated_at=clock.now), human(3, updated_at=clock.now),
                              resolved=False, outdated=True)
    await sync_feedback(store, github)
    assert len(store.reviews.pending(review_flow.id)) == 2
    assert store.reviews.pending(review_flow.id)[0].version == 1
    assert store.reconcile.feedback_get(review_flow.id, "threads").last_success_at is not None


@pytest.mark.parametrize("change", ["merged", "head"])
async def test_retired_or_changed_delivery_rejects_inflight_page(store, github, review_flow, clock, change, thread_page_resources):
    github.pages["threads", None] = thread_batch(clock)

    def changed():
        delivery = store.attempts.get_delivery(review_flow.id)
        if change == "merged":
            delivery.state = models.DeliveryState.MERGED
        else:
            delivery.head_sha = "c" * 40
        store.attempts.update_delivery(delivery)

    github.before_return = changed
    await sync_feedback(store, github)
    assert store.reviews.pending(review_flow.id) == []


@pytest.mark.parametrize("remote_failure", [False, True])
async def test_late_page_neither_advances_nor_delays_new_attempt(store, service, github, review_flow, clock, remote_failure, thread_page_resources):
    # The new attempt can already have its own row under the same (flow, source) key when A returns.
    if remote_failure:
        github.pages["threads", None] = gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "fetch_threads")
    else:
        github.pages["threads", None] = thread_batch(clock, cursor="obsolete-continuation")

    def start_new_attempt():
        service.cancel(review_flow)
        resumed = service.resume(review_flow, expected_attempt_id=review_flow.required_attempt_id)
        delivery = store.attempts.get_current_attempt(resumed).delivery
        assert delivery is not None
        delivery.pr_number, delivery.state = 29, models.DeliveryState.OPEN
        store.attempts.update_delivery(delivery)
        store.reconcile.feedback_seed(64)

    github.before_return = start_new_attempt
    store.reconcile.feedback_seed(64)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    reconciler = feedback_service(store, github)
    await reconciler.handle(check)
    fresh = store.reconcile.feedback_get(review_flow.id, "threads")
    assert fresh.attempt_id != check.attempt_id
    assert fresh.cursor is None and fresh.last_success_at is None and fresh.failures == 0
    assert fresh.next_at == clock.now and not store.reviews.pending(review_flow.id)


async def test_later_pages_cannot_erase_an_incomplete_scan(store, github, review_flow, clock, thread_page_resources):
    github.pages["threads", None] = thread_batch(clock, comments_cursor="missing", cursor="later", complete=False)
    github.pages["thread_comments", "missing"] = gh.GitHubError(gh.GitHubErrorKind.NOT_FOUND, "review_thread_comments")
    github.pages["threads", "later"] = thread_batch(clock)
    await sync_feedback(store, github)
    clock.now += timedelta(seconds=6)
    await sync_feedback(store, github)
    assert store.reconcile.feedback_get(review_flow.id, "threads").scan_incomplete
    clock.now += timedelta(seconds=6)
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    assert check.cursor is None and check.last_success_at is None
    assert "incomplete" in check.last_error
    github.pages["threads", None] = thread_batch(clock)
    clock.now += timedelta(seconds=301)
    store.reconcile.start_cycle(DISCUSSIONS)
    await sync_feedback(store, github)
    assert store.reconcile.feedback_get(review_flow.id, "threads").last_success_at is not None


async def test_nested_scan_retries_and_resumes_after_restart(
    store, github, review_flow, clock, recording_resources, monkeypatch,
):
    # A failed suffix request must leave the saved position intact across a process restart.
    first = github_fakes.thread_node(following="comments-20")
    first["comments"]["nodes"] = [github_fakes.thread_node(number=i)["comments"]["nodes"][0] for i in range(1, 21)]
    first["comments"]["nodes"][0]["diffHunk"] = "@@ bound"
    responses = iter([
        github_fakes.thread_page(first, following="threads-next"),
        RuntimeError("interrupted"),
        {"node": github_fakes.thread_node(number=21)},
        github_fakes.thread_page(github_fakes.thread_node("T2", number=22)),
    ])
    calls = []

    async def graphql(query, variables):
        assert "diffHunk" in query
        calls.append(variables)
        result = next(responses)
        if isinstance(result, Exception):
            raise result
        return result

    github_fakes.install_client(monkeypatch, lambda *args, **kwargs: SimpleNamespace(async_graphql=graphql))
    monkeypatch.setattr(thread_api, "fetch_threads", NATIVE_FETCH_THREADS)
    monkeypatch.setattr(gh.ReviewThread, "fetch_comments", NATIVE_FETCH_COMMENTS)
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    state = ThreadScanState.model_validate_json(check.cursor)
    assert state.cursor == "threads-next" and state.thread.comments.items == ()
    assert len(store.reviews.pending(review_flow.id)) == 20
    assert store.reviews.pending(review_flow.id)[0].diff_hunk == "@@ bound"
    saved = check.cursor
    clock.now += timedelta(seconds=6)
    await sync_feedback(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    assert check.cursor == saved and check.failures == 1 and check.last_success_at is None
    clock.now = check.next_at + timedelta(seconds=1)
    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        await sync_feedback(restarted, github)
        clock.now += timedelta(seconds=6)
        await sync_feedback(restarted, github)
    assert len(store.reviews.pending(review_flow.id)) == 22
    assert [call["cursor"] for call in calls] == [None, "comments-20", "comments-20", "threads-next"]
    assert store.reconcile.feedback_get(review_flow.id, "threads").cursor is None


async def test_confirmed_inline_preserves_submission_deadline_and_excerpt(
    store, github, review_flow, clock, thread_page_resources,
):
    # The submission can be ingested before the remote thread becomes visible.
    ingest(store, review_flow, feedback(clock, kind=models.ReviewItemKind.REVIEW_BODY,
                                       signal="request_changes", submitted=True))
    deadline = clock.now + timedelta(seconds=15)
    clock.now += timedelta(seconds=4)
    github.pages["threads", None] = thread_batch(clock, human(updated_at=clock.now, diff_hunk="@@ bound"))
    await sync_feedback(store, github)
    assert sql_one(store, "SELECT due_at FROM review_buffers")["due_at"] == deadline
    inline = next(item for item in store.reviews.pending(review_flow.id) if item.github_id == 1)
    assert inline.diff_hunk == "@@ bound"
