"""Real PostgreSQL effect receipts survive lost GitHub responses and preserve racing feedback."""

from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app import github as gh
from app.contracts.protocol.execution import CodingTask
from app.contracts.result_models import EffectState, LabelEffect, ResolveEffect, ResultPending
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import models
from app.domain.review_models import FeedbackUpdate
from app.github.models import threads as thread_api
from app.github.webhooks import normalize_webhook
from app.persistence.jobs import JobStore
from tests.flow_fixtures import sql_exec
from tests.github import NATIVE_THREAD_REFETCH, record_call
from tests.test_archive_status import archive_adapter
from tests.test_coordinator import coordinator
from tests.test_review_batches import batch_for, settle
from tests.test_review_resolution import human, snapshot
from tests.test_revision_delivery import revision_output, verified_result
from tests.test_revision_recovery import RevisionGitHub, accept
from tests.test_revision_recovery import revision_resources as revision_resources  # noqa: PLC0414
from tests.workspace_fixtures import report_settled


class ThreadGitHub(RevisionGitHub):
    def __init__(self):
        super().__init__()
        self.thread = snapshot()
        self.replies = []
        self.resolves = []
        self.lose_reply = False
        self.lose_resolve = False


@pytest.fixture
def thread_resources(revision_resources, monkeypatch):
    async def list_threads(pr):
        state = record_call(pr.repository, "list_review_threads", number=pr.number)
        return gh.ReviewThreads(repo=pr.repository.full_name, pr_number=pr.number,
            fetched_at=datetime.now(UTC),
            threads=(gh.ReviewThread(pr, **state.thread.model_dump(exclude_unset=True)),))

    async def refetch(thread):
        pr = thread.pull_request
        state = record_call(pr.repository, "fetch_review_thread", number=pr.number,
                            thread_id=thread.thread_id)
        return gh.ReviewThread(pr, root_comment_id=thread.root_comment_id,
            **(state.thread.model_dump(exclude_unset=True) | {
                "fetched_at": datetime.now(UTC), "limitations": (),
            }))

    async def find_reply(thread, marker):
        pr = thread.pull_request
        state = record_call(pr.repository, "find_review_reply", number=pr.number,
                            thread_id=thread.thread_id)
        return next((900 + i for i, body in enumerate(state.replies)
                     if marker in body.splitlines()), None)

    async def reply(thread, body):
        pr = thread.pull_request
        state = record_call(pr.repository, "reply_review_thread", number=pr.number,
                            thread_id=thread.thread_id, root_comment_id=thread.root_comment_id)
        assert thread.root_comment_id == 1
        state.replies.append(body)
        if state.lose_reply:
            state.lose_reply = False
            raise gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "reply")
        return 900

    async def resolve(thread):
        pr = thread.pull_request
        state = record_call(pr.repository, "resolve_review_thread", number=pr.number,
                            thread_id=thread.thread_id)
        assert state.replies
        state.resolves.append(thread.thread_id)
        state.thread = state.thread.model_copy(update={"resolved": True})
        if state.lose_resolve:
            state.lose_resolve = False
            raise gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "resolve")
        return thread.model_copy(update={"resolved": True})

    monkeypatch.setattr(thread_api, "list_review_threads", list_threads)
    monkeypatch.setattr(gh.ReviewThread, "refetch", refetch)
    monkeypatch.setattr(gh.ReviewThread, "find_reply", find_reply)
    monkeypatch.setattr(gh.ReviewThread, "reply", reply)
    monkeypatch.setattr(gh.ReviewThread, "resolve", resolve)


@pytest.fixture
async def thread_revision(store, request, thread_resources, delivered_revision_flow):
    mode = getattr(request, "param", "one")
    flow = delivered_revision_flow
    github = ThreadGitHub()
    if mode in {"multiple", "mixed"}:
        github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(*github.thread.comments.items, human(2, reply_to_id=1)))})
    for comment in github.thread.comments.items:
        update = FeedbackUpdate(kind=models.ReviewItemKind.INLINE, github_id=comment.github_id,
            author=comment.author, body=comment.body, updated_at=comment.updated_at,
            signal="request_changes", submitted=True)
        store.reviews.ingest(flow.id,
            normalize_webhook("pull_request_review_comment", f"inline-{comment.github_id}", {}),
            update,
                             settle_seconds=0, submit_grace_seconds=0)
    if mode == "namespace":
        store.reviews.ingest(flow.id, normalize_webhook("pull_request_review", "review-body", {}), update.model_copy(
            update={"kind": models.ReviewItemKind.REVIEW_BODY}), settle_seconds=0, submit_grace_seconds=0)
    if mode == "incomplete":
        github.thread = github.thread.model_copy(update={"complete": False})
    settle(store)
    job = JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch")
    subject = coordinator(store, github)
    task = await subject.prepare(job)
    assert isinstance(task, CodingTask)
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    subject.mark_started(job, "worker-a")
    github.sha = "baseline" if mode == "noop" else "revision"
    addressed, deferred = [], []
    for item in store.reviews.for_job(job).feedback:
        identity = {"item_id": item.item_id, "version": item.version, "comment_id": item.github_id}
        if mode == "mixed" and item.github_id == 2:
            deferred.append(models.DeferredComment(**identity, reason="Needs a decision"))
        else:
            addressed.append(models.AddressedComment(**identity, note="Added the bound"))
    result = verified_result(task, commit_sha=github.sha, remote_sha=github.sha,
        output=revision_output(addressed=addressed, deferred=deferred))
    assert accept(store, job, result)
    return flow, job, github, subject


@pytest.mark.parametrize("lost", ["reply", "resolve"])
async def test_lost_response_replays_one_reply_and_one_resolve(store, thread_revision, lost):
    flow, job, github, subject = thread_revision
    setattr(github, f"lose_{lost}", True)
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    sql_exec(store, "UPDATE result_effects SET next_attempt_at=now() WHERE job_id=%s", (job.id,))
    # Recreate the coordinator: recovery must use persisted intent, without another worker run.
    assert await coordinator(store, github).results.apply(job.id) is models.JobState.DONE
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert len(github.replies) == 1 and github.resolves == ["T1"]
    assert store.reviews.pending(flow.id) == []
    assert store.attempts.get_delivery(flow.id).head_sha == "revision"


@pytest.mark.parametrize("status", [401, 429])
async def test_auth_failure_after_resolve_waits_for_confirmation(
    store, thread_revision, tmp_path, monkeypatch, status,
):
    _, job, github, subject = thread_revision
    read = gh.ReviewThread.refetch

    def rejected_token(request):
        assert request.url.path == "/app/installations/42/access_tokens"
        return httpx.Response(status, json={"message": "token unavailable"},
                              headers={"Retry-After": "120"} if status == 429 else {})

    adapter, _ = archive_adapter(tmp_path, monkeypatch, rejected_token)

    async def auth_after_resolve(thread):
        if github.resolves:
            repo = gh.Repository(adapter.installation(thread.pull_request.repository.installation.installation_id),
                thread.pull_request.repository.full_name)
            return await NATIVE_THREAD_REFETCH(gh.ReviewThread(gh.PullRequest(repo, thread.pull_request.number),
                thread.thread_id, root_comment_id=thread.root_comment_id))
        return await read(thread)

    monkeypatch.setattr(gh.ReviewThread, "refetch", auth_after_resolve)
    before = store.now()
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    effect = next(r for r in store.results.list_effects(job.id)
                  if isinstance(r.payload, ResolveEffect))
    assert effect.state is EffectState.UNCERTAIN
    assert effect.dispatched_at is not None
    if status == 429:
        assert effect.next_attempt_at >= before + timedelta(seconds=120)
    assert github.review_requests == []
    monkeypatch.setattr(gh.ReviewThread, "refetch", read)
    sql_exec(store, "UPDATE result_effects SET next_attempt_at=now() WHERE job_id=%s", (job.id,))
    assert await coordinator(store, github).results.apply(job.id) is models.JobState.DONE
    assert github.resolves == ["T1"]
    assert github.review_requests


@pytest.mark.parametrize("change", ["new", "edited", "manual-resolve", "during-resolve", "head"])
async def test_racing_input_survives_ack_and_prevents_rereview(store, thread_revision, change, monkeypatch):
    flow, job, github, subject = thread_revision
    if change == "edited":
        github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(human(body="Also handle negative values"), *github.thread.comments.items[1:]))})
    elif change == "head":
        original = gh.ReviewThread.reply

        async def advance(thread, body):
            result = await original(thread, body)
            github.sha = "someone-elses-head"
            return result
        monkeypatch.setattr(gh.ReviewThread, "reply", advance)
    elif change == "during-resolve":
        original_resolve = gh.ReviewThread.resolve

        async def race(thread):
            updated = await original_resolve(thread)
            github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(*github.thread.comments.items, human(2)))})
            return updated
        monkeypatch.setattr(gh.ReviewThread, "resolve", race)
    else:
        github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(*github.thread.comments.items, human(2)))})
        if change == "manual-resolve":
            github.thread = github.thread.model_copy(update={"resolved": True})
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert github.review_requests == []
    assert github.resolves == (["T1"] if change == "during-resolve" else [])
    if change != "head":
        pending = store.reviews.pending(flow.id)
        assert len(pending) == 1
        assert pending[0].github_id == (1 if change == "edited" else 2)
    assert store.flows.get_flow(flow.id).state is models.FlowState.REVIEW


@pytest.mark.parametrize("operation", ["reply_review_thread", "resolve_review_thread"])
async def test_permission_denial_keeps_diagnostic_without_rerunning_code(
    store, thread_revision, monkeypatch, operation,
):
    flow, job, github, subject = thread_revision

    async def denied(*args):
        raise gh.GitHubError(gh.GitHubErrorKind.PERMISSION, operation, status_code=403,
                          request_rejected=True)

    monkeypatch.setattr(gh.ReviewThread, "reply" if operation == "reply_review_thread" else "resolve", denied)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.attempts.get_delivery(flow.id).head_sha == "revision"
    batch = batch_for(store, store.jobs.get_job(job.id))
    assert batch.state.value == "waiting"
    assert any(r.receipt and "permission" in (r.receipt.pending_reason or "") for r in store.results.list_effects(job.id))
    assert github.review_requests == []
    assert len(store.reviews.pending(flow.id)) == (1 if operation == "reply_review_thread" else 0)


async def test_cancel_after_reply_lookup_prevents_any_write(store, service, thread_revision, monkeypatch):
    flow, job, github, subject = thread_revision

    async def cancel(thread, marker):
        service.cancel(flow)

    monkeypatch.setattr(gh.ReviewThread, "find_reply", cancel)
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    await subject.results.apply(job.id)
    assert github.replies == [] and github.resolves == [] and github.comments == []


async def test_commit_failure_keeps_remote_receipts_and_exact_consumption(store, thread_revision, monkeypatch):
    flow, job, github, subject = thread_revision
    original = JobStore.complete_locked_result

    def fail_commit(self, *args, **kwargs):
        assert original(self, *args, **kwargs)
        raise RuntimeError("commit failed")

    with monkeypatch.context() as patch:
        patch.setattr(JobStore, "complete_locked_result", fail_commit)
        with pytest.raises(RuntimeError, match="commit failed"):
            await subject.results.apply(job.id)
    assert store.jobs.get_job(job.id).result_applied_at is None
    assert len(store.reviews.pending(flow.id)) == 1
    assert await coordinator(store, github).results.apply(job.id) is models.JobState.DONE
    assert len(github.replies) == 1 and github.resolves == ["T1"]
    assert store.reviews.pending(flow.id) == []


async def test_discovered_feedback_and_late_webhook_share_one_version(store, thread_revision):
    flow, job, github, subject = thread_revision
    new = human(2)
    github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(*github.thread.comments.items, new))})
    await subject.results.apply(job.id)
    update = FeedbackUpdate(kind=models.ReviewItemKind.INLINE, github_id=2, author=new.author,
        body=new.body, updated_at=new.updated_at, path="app.py")
    assert not store.reviews.ingest(flow.id, normalize_webhook("pull_request_review_comment", "late-webhook", {}), update,
                                    settle_seconds=0, submit_grace_seconds=0)
    queued = settle(store)
    assert len(queued) == 1
    assert [(f.github_id, f.version) for f in batch_for(store, queued[0]).feedback] == [(2, 1)]


async def test_webhook_edit_blocks_resolve_even_if_remote_read_lags(store, thread_revision):
    flow, job, github, subject = thread_revision
    update = FeedbackUpdate(kind=models.ReviewItemKind.INLINE, github_id=1, author="alice",
        body="A new requirement", updated_at=human().updated_at)
    store.reviews.ingest(flow.id,
        normalize_webhook("pull_request_review_comment", "edit", {"changes": {"body": {"from": human().body}}}),
        update,
        settle_seconds=0, submit_grace_seconds=0)
    await subject.results.apply(job.id)
    assert github.resolves == [] and github.review_requests == []
    assert store.reviews.pending(flow.id)[0].body == "A new requirement"


async def test_same_second_round_trip_keeps_the_latest_webhook_version(store, thread_revision):
    flow, job, github, subject = thread_revision
    original = human().body
    # A reviewer edits A→B→A in one second; the remote query is still showing B.
    for delivery, previous, body in [("edit-b", original, "Intermediate"),
                                     ("edit-a", "Intermediate", original)]:
        store.reviews.ingest(flow.id,
            normalize_webhook("pull_request_review_comment", delivery, {"changes": {"body": {"from": previous}}}),
            FeedbackUpdate(
                kind=models.ReviewItemKind.INLINE, github_id=1, author="alice",
                body=body, updated_at=human().updated_at,
            ), settle_seconds=0, submit_grace_seconds=0)
    github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(human(body="Intermediate"), *github.thread.comments.items[1:]))})
    await subject.results.apply(job.id)
    assert [(f.version, f.body) for f in store.reviews.pending(flow.id)] == [(3, original)]
    assert github.resolves == [] and github.review_requests == []


async def test_missing_status_label_does_not_suppress_revision_or_reviewers(
    store,
    thread_revision,
    monkeypatch,
):
    # A display failure is not unresolved review feedback and must not suppress re-review.
    flow, job, github, subject = thread_revision

    async def missing(issue, label):
        raise gh.GitHubError(
            gh.GitHubErrorKind.NOT_FOUND, "add_label", status_code=404, request_rejected=True
        )

    monkeypatch.setattr(gh.Issue, "add_label", missing)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.flows.get_flow(flow.id).state is models.FlowState.REVIEW
    assert store.attempts.get_delivery(flow.id).head_sha == "revision"
    assert store.reviews.pending(flow.id) == []
    record = next(
        r for r in store.results.list_effects(job.id) if isinstance(r.payload, LabelEffect)
    )
    assert record.state is EffectState.SKIPPED and record.receipt is None
    assert github.review_requests == [["carol"]]
    assert await coordinator(store, github).results.apply(job.id) is models.JobState.DONE
    assert github.review_requests == [["carol"]]


@pytest.mark.parametrize("query,write", [("fetch_labels", "labels"), ("fetch_reviewers", "review_requests")])
async def test_new_feedback_during_notification_query_fences_dispatch(
    store, thread_revision, monkeypatch, query, write,
):
    flow, job, github, subject = thread_revision
    owner = gh.Issue if query == "fetch_labels" else gh.PullRequest
    original = getattr(owner, query)

    async def with_feedback(*args, **kwargs):
        # The old batch has already resolved its thread; a new question arrives during the last read.
        store.reviews.ingest(flow.id, normalize_webhook("issue_comment", "new-question", {}), FeedbackUpdate(
            kind=models.ReviewItemKind.CONVERSATION, github_id=2, author="alice",
            body="Please also check the edge case", updated_at=human().updated_at,
        ), settle_seconds=0, submit_grace_seconds=0)
        return await original(*args, **kwargs)

    monkeypatch.setattr(owner, query, with_feedback)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert getattr(github, write) == [] and github.review_requests == []
    batch = batch_for(store, store.jobs.get_job(job.id))
    assert batch.state.value == "waiting"
    assert [f.github_id for f in store.reviews.pending(flow.id)] == [2]
    assert await coordinator(store, github).results.apply(job.id) is models.JobState.DONE
    assert getattr(github, write) == []


async def test_dispatch_rechecks_input_arriving_during_head_read(store, thread_revision, monkeypatch):
    flow, job, github, subject = thread_revision
    original = gh.PullRequest.refetch

    async def edited(pr):
        if github.replies:
            store.reviews.ingest(flow.id,
                normalize_webhook("pull_request_review_comment", "just-before-resolve", {"changes": {"body": {"from": human().body}}}),
                FeedbackUpdate(
                    kind=models.ReviewItemKind.INLINE, github_id=1, author="alice",
                    body="Last moment edit", updated_at=human().updated_at,
                ), settle_seconds=0, submit_grace_seconds=0)
        return await original(pr)

    monkeypatch.setattr(gh.PullRequest, "refetch", edited)
    await subject.results.apply(job.id)
    assert github.resolves == [] and github.review_requests == []
    assert store.reviews.pending(flow.id)[0].body == "Last moment edit"


@pytest.mark.parametrize("thread_revision", ["multiple", "mixed", "namespace", "incomplete", "noop"],
                         indirect=True)
async def test_grouped_notes_and_scoped_completion(store, thread_revision, request):
    flow, job, github, subject = thread_revision
    mode = request.node.callspec.params["thread_revision"]
    await subject.results.apply(job.id)
    assert len(github.replies) == (0 if mode == "incomplete" else 1)
    assert github.resolves == ([] if mode in {"mixed", "incomplete"} else ["T1"])
    assert bool(github.review_requests) is (mode in {"multiple", "namespace"})
    if mode == "namespace":
        assert any("#pullrequestreview-1" in body for body in github.comments)
    if mode == "mixed":
        assert "Needs a decision" in github.replies[0]
    assert len(store.reviews.pending(flow.id)) == (1 if mode in {"mixed", "incomplete"} else 0)


@pytest.mark.parametrize("thread_revision", ["mixed"], indirect=True)
async def test_next_revision_combines_valid_historical_coverage_on_the_same_pr(
    store, thread_revision, monkeypatch,
):
    flow, first, github, subject = thread_revision
    await subject.results.apply(first.id)
    report_settled(store, first.id, epoch="epoch")
    assert github.resolves == []
    new = human(3, reply_to_id=1, body="Decision made; finish the remaining change")
    github.thread = github.thread.model_copy(update={"comments": gh.Batch[gh.ReviewComment](items=(*github.thread.comments.items, new))})
    store.reviews.ingest(flow.id, normalize_webhook("pull_request_review_comment", "decision", {}), FeedbackUpdate(
        kind=models.ReviewItemKind.INLINE, github_id=3, author=new.author, body=new.body,
        updated_at=new.updated_at, signal="request_changes", submitted=True,
    ), settle_seconds=0, submit_grace_seconds=0)
    settle(store)
    job = JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch")
    task = await subject.prepare(job)
    assert isinstance(task, CodingTask)
    assert task.previous_head_sha == "revision" and task.resume_session_id == "old-session"
    assert [f.github_id for f in store.reviews.for_job(job).feedback] == [2, 3]
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    subject.mark_started(job, "worker-a")
    github.sha = "revision2"

    async def lineage(repo, base, head):
        return (base, head) == ("revision", "revision2")

    monkeypatch.setattr(gh.Repository, "compare_commits", lineage)
    result = verified_result(task, commit_sha="revision2", remote_sha="revision2",
        output=revision_output(addressed=[models.AddressedComment(item_id=f.item_id, version=f.version,
            comment_id=f.github_id, note="Implemented the decision") for f in store.reviews.for_job(job).feedback]))
    assert accept(store, job, result)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert len(github.replies) == 2 and github.resolves == ["T1"]
    assert github.opened == [] and store.attempts.get_delivery(flow.id).pr_number == 17
    assert store.reviews.pending(flow.id) == []
    assert store.attempts.get_current_attempt(store.flows.get_flow(flow.id)).revision_cycles == 2
