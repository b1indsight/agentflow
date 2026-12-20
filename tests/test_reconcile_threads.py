"""Thread polling recovers input and manual facts without issuing resolution writes."""

from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace

import pytest

from app.controler.reconciliation.feedback import FeedbackReconciler, ThreadScanState
from app.domain.models import DeliveryState
from app.github import Batch, GitHubError, GitHubErrorKind, ReviewComment, ReviewThread
from app.github import threads as thread_api
from app.persistence.reconciliation import ReconcileStore
from app.persistence.store import Store
from tests.github import RecordingGitHub, install_client, record_call, thread_node, thread_page
from tests.test_review_batches import feedback, ingest
from tests.test_review_resolution import human, snapshot

NATIVE_FETCH_THREADS = thread_api.fetch_threads
NATIVE_FETCH_COMMENTS = ReviewThread.fetch_comments


class GitHub(RecordingGitHub):
    def __init__(self, clock):
        super().__init__()
        self.clock, self.calls = clock, []
        self.pages = {}
        self.before_return = None


@pytest.fixture
def thread_page_resources(recording_resources, monkeypatch):
    def result(pr, cursor):
        state = record_call(pr.repository, "fetch_threads_or_comments", number=pr.number)
        state.calls.append(cursor)
        if state.before_return:
            state.before_return()
        value = state.pages.get(cursor, page(state.clock))
        if isinstance(value, Exception):
            raise value
        return value

    async def read(pr, *, cursor=None, limit=100):
        batch = result(pr, cursor)
        return batch.model_copy(update={"items": tuple(
            ReviewThread(pr, **thread.model_dump(exclude_unset=True)) for thread in batch.items
        )})

    async def comments(thread, *, cursor=None, limit=20):
        return result(thread.pull_request, cursor).items[0].comments

    monkeypatch.setattr(thread_api, "fetch_threads", read)
    monkeypatch.setattr(ReviewThread, "fetch_comments", comments)


def page(clock, *comments, cursor=None, comments_cursor=None, **changes):
    thread = snapshot(*(comments or [human(updated_at=clock.now)])).model_copy(update=changes)
    thread = thread.model_copy(update={"comments": Batch[ReviewComment](
        items=thread.comments.items, next_cursor=comments_cursor,
    )})
    return Batch[ReviewThread](items=(thread,), next_cursor=cursor)


async def sweep(store, github):
    await FeedbackReconciler(
        github,
        settle_seconds=75,
        database=store.database,
    )._sweep()


async def test_resolved_thread_still_collects_missed_human_input(store, review_flow, clock, thread_page_resources):
    github = GitHub(clock)
    github.pages[None] = page(clock, human(updated_at=clock.now), human(2, is_bot=True), resolved=True)
    await sweep(store, github)
    assert len(store.reviews.pending(review_flow.id)) == 1
    clock.now += timedelta(seconds=301)
    github.pages[None] = page(clock, human(updated_at=clock.now), human(3, updated_at=clock.now),
                              resolved=False, outdated=True)
    await sweep(store, github)
    assert len(store.reviews.pending(review_flow.id)) == 2
    assert store.reviews.pending(review_flow.id)[0].version == 1
    assert store.reconcile.feedback_get(review_flow.id, "threads").last_success_at is not None


@pytest.mark.parametrize("deleted", [False, True])
async def test_new_webhook_version_wins_over_slow_thread_page(store, review_flow, clock, deleted, thread_page_resources):
    github = GitHub(clock)

    def webhook():
        ingest(store, review_flow, feedback(clock, 1, body="new content", deleted=deleted))

    github.before_return = webhook
    await sweep(store, github)
    items = store.reviews.pending(review_flow.id)
    assert items == [] if deleted else items[0].body == "new content"


async def test_thread_input_and_progress_roll_back_together(store, review_flow, clock, monkeypatch, thread_page_resources):
    original = ReconcileStore.feedback_finish

    def crash(self, check, *args, **kwargs):
        original(self, check, *args, **kwargs)
        if check.source == "threads":
            raise RuntimeError("before commit")

    monkeypatch.setattr(ReconcileStore, "feedback_finish", crash)
    await sweep(store, GitHub(clock))
    assert store.reviews.pending(review_flow.id) == []
    assert store.reconcile.feedback_get(review_flow.id, "threads").last_success_at is None


@pytest.mark.parametrize("change", ["merged", "head"])
async def test_retired_or_changed_delivery_rejects_inflight_page(store, review_flow, clock, change, thread_page_resources):
    github = GitHub(clock)

    def changed():
        delivery = store.attempts.get_delivery(review_flow.id)
        if change == "merged":
            delivery.state = DeliveryState.MERGED
        else:
            delivery.head_sha = "c" * 40
        store.attempts.update_delivery(delivery)

    github.before_return = changed
    await sweep(store, github)
    assert store.reviews.pending(review_flow.id) == []


@pytest.mark.parametrize("remote_failure", [False, True])
async def test_late_page_neither_advances_nor_delays_new_attempt(store, service, review_flow, clock, remote_failure, thread_page_resources):
    # The new attempt can already have its own row under the same (flow, source) key when A returns.
    github = GitHub(clock)
    if remote_failure:
        github.pages[None] = GitHubError(GitHubErrorKind.TRANSIENT, "fetch_threads")
    else:
        github.pages[None] = page(clock, cursor="obsolete-continuation")

    def start_new_attempt():
        service.cancel(review_flow)
        resumed = service.resume(review_flow, expected_attempt_id=review_flow.required_attempt_id)
        delivery = store.attempts.get_current_attempt(resumed).delivery
        assert delivery is not None
        delivery.pr_number, delivery.state = 29, DeliveryState.OPEN
        store.attempts.update_delivery(delivery)
        store.reconcile.feedback_seed(64)

    github.before_return = start_new_attempt
    store.reconcile.feedback_seed(64)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    reconciler = FeedbackReconciler(github, settle_seconds=75, database=store.database)
    await reconciler._check(check)
    fresh = store.reconcile.feedback_get(review_flow.id, "threads")
    assert fresh.attempt_id != check.attempt_id
    assert fresh.cursor is None and fresh.last_success_at is None and fresh.failures == 0
    assert fresh.next_at == clock.now and not store.reviews.pending(review_flow.id)


async def test_later_pages_cannot_erase_an_incomplete_scan(store, review_flow, clock, thread_page_resources):
    github = GitHub(clock)
    github.pages[None] = page(clock, comments_cursor="missing", cursor="later", complete=False)
    github.pages["missing"] = GitHubError(GitHubErrorKind.NOT_FOUND, "review_thread_comments")
    github.pages["later"] = page(clock)
    await sweep(store, github)
    clock.now += timedelta(seconds=6)
    await sweep(store, github)
    assert store.reconcile.feedback_get(review_flow.id, "threads").scan_incomplete
    clock.now += timedelta(seconds=6)
    await sweep(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    assert check.cursor is None and check.last_success_at is None
    assert "incomplete" in check.last_error
    github.pages[None] = page(clock)
    clock.now += timedelta(seconds=301)
    await sweep(store, github)
    assert store.reconcile.feedback_get(review_flow.id, "threads").last_success_at is not None


async def test_nested_scan_retries_and_resumes_after_restart(
    store, review_flow, clock, recording_resources, monkeypatch,
):
    # A failed suffix request must leave the saved position intact across a process restart.
    first = thread_node(following="comments-20")
    first["comments"]["nodes"] = [thread_node(number=i)["comments"]["nodes"][0] for i in range(1, 21)]
    responses = iter([thread_page(first, following="threads-next"), RuntimeError("interrupted"),
                      {"node": thread_node(number=21)}, thread_page(thread_node("T2", number=22))])
    calls = []

    async def graphql(query, variables):
        calls.append(variables)
        result = next(responses)
        if isinstance(result, Exception):
            raise result
        return result

    install_client(monkeypatch, lambda *args, **kwargs: SimpleNamespace(async_graphql=graphql))
    monkeypatch.setattr(thread_api, "fetch_threads", NATIVE_FETCH_THREADS)
    monkeypatch.setattr(ReviewThread, "fetch_comments", NATIVE_FETCH_COMMENTS)
    github = GitHub(clock)
    await sweep(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    state = ThreadScanState.model_validate_json(check.cursor)
    assert state.cursor == "threads-next" and state.thread.comments.items == ()
    assert len(store.reviews.pending(review_flow.id)) == 20
    saved = check.cursor
    clock.now += timedelta(seconds=6)
    await sweep(store, github)
    check = store.reconcile.feedback_get(review_flow.id, "threads")
    assert check.cursor == saved and check.failures == 1 and check.last_success_at is None
    clock.now = check.next_at + timedelta(seconds=1)
    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        await sweep(restarted, github)
        clock.now += timedelta(seconds=6)
        await sweep(restarted, github)
    assert len(store.reviews.pending(review_flow.id)) == 22
    assert [call["cursor"] for call in calls] == [None, "comments-20", "comments-20", "threads-next"]
    assert store.reconcile.feedback_get(review_flow.id, "threads").cursor is None
