"""PostgreSQL crash and replay boundaries for verified revisions."""

import asyncio
from contextlib import closing
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from psycopg import OperationalError
from psycopg.types.json import Jsonb

from app import github as gh
from app.contracts.input_images import image_ref
from app.contracts.protocol.execution import CodingTask, Succeeded, terminal_digest
from app.contracts.receipts import decode_result_inbox
from app.contracts.result_models import EffectState, ResultPending
from app.contracts.turn import TurnContext
from app.controler.events.notifications import NotificationConsumer
from app.controler.review.context import build_review_context
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.lifecycle import prove_reopen
from app.controler.workflow.revisions import verify_revision_result
from app.domain import models
from app.domain.review_models import BatchState, FeedbackUpdate
from app.github import merges
from app.github import repositories as repo_api
from app.github.webhooks import normalize_webhook
from app.persistence.activity import AgentInputStore
from app.persistence.console import ConsoleStore
from app.persistence.jobs import JobStore
from app.persistence.notifications import NotificationStore
from app.persistence.results import ResultStore
from app.persistence.store import Store
from tests.flow_fixtures import PNG_IMAGE, bind_open_pr, sql_exec, sql_one
from tests.github import (
    NATIVE_FETCH_REF,
    NATIVE_PULL_REQUEST_REFETCH,
    RecordingGitHub,
    github_settings,
    install_client,
    mock_sdk,
    record_call,
)
from tests.review_memory import judge_decision
from tests.test_coordinator import apply_result, coordinator, start_coding
from tests.test_merge import route_merge
from tests.test_review_batches import claim, feedback, ingest, settle
from tests.test_revision_delivery import revision_output, verified_result
from tests.workspace_fixtures import register_worker, report_settled


class RevisionGitHub(RecordingGitHub):
    def __init__(self):
        super().__init__()
        self.sha = "baseline"
        self.base_branch = "main"
        self.reads = 0
        self.next_read_error = None

    def fail_next_read(self, kind: gh.GitHubErrorKind, *, status_code: int | None = None,
                       retry_after: str | None = None) -> None:
        self.next_read_error = gh.GitHubError(kind, "get_pull_request", status_code=status_code, retry_after=retry_after)

@pytest.fixture
def revision_resources(recording_resources, monkeypatch):
    async def refetch(pr):
        state = record_call(pr.repository, "fetch_pull_request", number=pr.number)
        state.reads += 1
        if state.next_read_error is not None:
            error, state.next_read_error = state.next_read_error, None
            raise error
        return gh.PullRequest(pr.repository, pr.number, merged=False, state="open",
                           head_branch="flow/1", head_sha=state.sha,
                           head_repository=pr.repository.full_name, base_branch=state.base_branch,
                           base_sha="base", title="Task", body="Requirements")

    async def fetch_ref(installation, full_name, branch, *, retry_transient=False):
        state = record_call(gh.Repository(installation, full_name), "fetch_ref", branch=branch)
        return gh.RemoteRef(branch=branch, sha=state.sha)

    async def compare_commits(repo, base, head):
        record_call(repo, "compare_commits", base=base, head=head)
        return (base, head) == ("baseline", "revision")

    monkeypatch.setattr(gh.PullRequest, "refetch", refetch)
    monkeypatch.setattr(repo_api, "fetch_ref", fetch_ref)
    monkeypatch.setattr(gh.Repository, "compare_commits", compare_commits)


@pytest.fixture
async def pending_revision(store, revision_resources, request, delivered_revision_flow):
    flow = delivered_revision_flow
    update = FeedbackUpdate(kind=models.ReviewItemKind.REVIEW_BODY, github_id=101, author="alice",
                            body="Fix the bound", updated_at=datetime.now(UTC),
                            signal="request_changes", submitted=True)
    store.reviews.ingest(flow.id, normalize_webhook("pull_request_review", "review", {}), update,
                         settle_seconds=0, submit_grace_seconds=0)
    queued = settle(store)[0]
    assert queued.kind is models.JobKind.CODING
    job = JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch")
    github = RevisionGitHub()
    updates = getattr(request, "param", {})
    github.sha = updates.get("head", github.sha)
    github.base_branch = updates.get("base", github.base_branch)
    if "purpose" in updates:
        job.payload = {**job.payload, "purpose": updates["purpose"]}
        sql_exec(store, "UPDATE jobs SET payload=%s WHERE id=%s", (Jsonb(job.payload), job.id))
    subject = coordinator(store, github)
    task = await subject.prepare(job)
    assert isinstance(task, CodingTask)
    return flow, job, task, github, subject


def start_revision(store, pending_revision):
    _, job, task, _, subject = pending_revision
    start_coding(store, subject, job, task.attempt_id, "token")
    return pending_revision


def accept(store, job, result):
    terminal = Succeeded(job_id=job.id, assignment_token="token", result=result)
    return store.assignments.record_assignment_result(job.id, "worker-a", "token", "epoch", terminal)


@pytest.mark.parametrize("pending_revision", [{"head": "external", "base": "release"}], indirect=True)
@pytest.mark.parametrize("new_commit", [False, True])
async def test_external_updates_use_fetched_baseline_without_claiming_external_work(
    store, pending_revision, monkeypatch, new_commit,
):
    # The collaborator rewrites history before preparation, then pushes again before fetch.
    flow, job, task, github, subject = pending_revision
    assert task.previous_head_sha == "baseline"
    assert task.base_branch == "release"
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    start_coding(store, subject, job, task.attempt_id, "token")

    async def compare(repo, base, head):
        return (base, head) == ("fetched", "revision")

    monkeypatch.setattr(gh.Repository, "compare_commits", compare)
    github.sha = "revision" if new_commit else "fetched"
    target = store.flows.create_flow(flow.repo, 842, flow.installation_id)
    store.attempts.bind_delivery(target.required_attempt_id, "release")
    pr = merges.IncomingPR(
        node_id="PR", number=task.pr_number, base_ref="release", base_sha="base", head_ref=task.branch,
        head_sha=github.sha, state="OPEN", draft=False, checks="PENDING", mergeability="UNKNOWN",
        merged_at=None, merge_sha=None,
    )
    monkeypatch.setattr(merges, "incoming", AsyncMock(return_value=merges.Destination(
        repo_id="R", default="main", method="merge", target_sha="base", pr=pr,
    )))
    item, = store.reviews.for_job(job).feedback
    result = verified_result(task, baseline_sha="fetched", commit_sha=github.sha,
        remote_sha=github.sha, output=revision_output(addressed=[models.AddressedComment(
            item_id=item.item_id, version=item.version, comment_id=item.github_id,
            note="Fixed" if new_commit else "Already fixed externally",
        )]))
    assert accept(store, job, result) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert await subject.results.apply(job.id) is models.JobState.DONE
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.head_sha == github.sha and delivery.base_branch == "release"
    assert not store.reviews.pending(flow.id)
    assert bool(github.review_requests) is new_commit
    assert store.database.all("SELECT recipient,payload->>'head' AS head FROM notify") == (
        [{"recipient": f"flow:{target.id}", "head": "revision"}] if new_commit else []
    )
    assert any(("已核验新提交" if new_commit else "无新提交") in body for body in github.comments)


@pytest.mark.parametrize("pending_revision", [
    {"head": "external", "base": "release", "purpose": "answer"},
], indirect=True)
async def test_answer_uses_fresh_pr_without_adopting_external_delivery(store, pending_revision):
    flow, job, task, github, subject = pending_revision
    before = store.attempts.get_delivery(flow.id)
    assert task.purpose == "answer" and task.previous_head_sha == "baseline"
    start_coding(store, subject, job, task.attempt_id, "token")
    item, = store.reviews.for_job(job).feedback
    result = verified_result(task, commit_sha="local-working-copy", remote_sha=None, branch=None,
        output=revision_output(addressed=[models.AddressedComment(
            item_id=item.item_id, version=item.version, comment_id=item.github_id,
            note="The implementation already has the requested bound.",
        )]))
    github.sha = "pushed-after-dispatch"
    assert accept(store, job, result) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.attempts.get_delivery(flow.id) == before
    assert store.jobs.get_job(job.id).payload["review_head_sha"] == "external"
    assert sql_one(store, 
        "SELECT addressed_sha FROM review_versions WHERE item_id=%s AND version=%s",
        (item.item_id, item.version),
    )["addressed_sha"] == "external"
    assert not store.reviews.pending(flow.id) and not github.review_requests
    assert any(body.startswith("问题答复：") for body in github.comments)


@pytest.mark.parametrize("pending_revision", [{"purpose": "answer"}], indirect=True)
async def test_prepare_frozen_answer_refreshes_head_without_reading_issue(store, pending_revision, monkeypatch):
    _, job, task, github, subject = pending_revision
    # A recovered assignment already has its prompt; GitHub can still receive another push.
    github.sha = "new-head"
    read_issue = AsyncMock(side_effect=AssertionError("unexpected Issue read"))
    monkeypatch.setattr(subject.reads, "task_content", read_issue)
    assert await subject.prepare(store.jobs.get_job(job.id)) == task
    read_issue.assert_not_awaited()
    assert store.jobs.get_job(job.id).payload["review_head_sha"] == "new-head"


@pytest.mark.parametrize("dispatched", [False, True])
async def test_changed_pr_rebuilds_judge_context_before_unstarted_revision(store, pending_revision, dispatched):
    # A PR push after triage must not silently attach a saved instruction to different evidence.
    flow, job, task, github, subject = pending_revision
    batch = store.reviews.for_job(job)
    repo = gh.Repository(github.installation(flow.installation_id), flow.repo)
    context = await build_review_context(repo, flow, batch, task.pr_number)
    # Legacy snapshots can contain hidden comments. Invalidation must compare the stored JSON.
    context = context.model_copy(update={
        "pull_request": context.pull_request.model_copy(update={"body": "PR<!-- legacy -->"}),
    })
    verdict = models.TriageVerdict(verdict=models.Verdict.REVISE, confidence=1, instruction="Fix it")
    with store.transaction() as tx:
        tx.database.lock_workflow(flow.id)
        tx.reviews.freeze_context(batch, context)
        tx.reviews.record_decision(batch, judge_decision(verdict, context))
    github.sha = "external"
    if dispatched:
        # A missing Started message does not prove that a dispatched task has not executed.
        sql_exec(store, "UPDATE jobs SET dispatch_authorized_at=created_at WHERE id=%s", (job.id,))
        assert await subject.initialize_execution(job, "worker-a", "token", "epoch") is models.JobState.QUEUED
        # Persistence must also roll back the batch reset if retirement cannot prove no dispatch.
        with pytest.raises(ValueError, match="cannot retire an executing preparation"):
            store.reviews.invalidate_context(batch, context, job=job)
        assert store.reviews.for_job(job).context.digest == context.digest
        assert store.jobs.get_job(job.id).state is models.JobState.RUNNING
        return
    assert await subject.initialize_execution(job, "worker-a", "token", "epoch") is models.JobState.DONE
    fresh = store.reviews.get_batch(batch.id)
    assert fresh.context is fresh.decision is fresh.ask_job_id is fresh.job_id is None
    assert fresh.feedback == batch.feedback and store.reviews.pending(flow.id)
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    # Restart before the driver's completion callback: the detached job must never be reclaimed.
    sql_exec(store, "UPDATE jobs SET lease_expires_at=created_at WHERE id=%s", (job.id,))
    store.workers.recover_abandoned_assignments()
    store.assignments.sweep_expired_assignments()
    assert store.jobs.get_job(job.id).state is models.JobState.DONE
    register_worker(store, "worker-a", repo=flow.repo, epoch="restarted")
    judge = SimpleNamespace(triage=AsyncMock(side_effect=lambda new: judge_decision(verdict, new)))
    await subject.triage(store.reviews.pending_triage()[0], judge)
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "replacement", "restarted")
    assert replacement is not None and replacement.id != job.id
    prepared = await subject.prepare(replacement)
    assert isinstance(prepared, CodingTask) and prepared.previous_head_sha == "baseline"
    updated = store.reviews.get_batch(batch.id).context
    assert updated.digest != context.digest and updated.model_dump_json() in prepared.task_content
    assert store.reviews.get_batch(batch.id).decision.context_digest == updated.digest


@pytest.mark.parametrize("baseline", [None, "unrelated"])
async def test_current_revision_requires_actual_baseline_evidence(store, pending_revision, baseline):
    flow, job, task, github, subject = start_revision(store, pending_revision)
    github.sha = "revision"
    result = verified_result(task, baseline_sha=baseline, commit_sha=github.sha, remote_sha=github.sha)
    assert accept(store, job, result) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.FAILED
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    assert store.reviews.pending(flow.id)
    assert not github.comments and not github.review_requests


def test_started_and_revision_budget_commit_atomically(store, pending_revision):
    _, job, task, _, _ = pending_revision
    # A control crash between accepting Started and marking feedback relayed still consumes one run.
    with pytest.raises(RuntimeError), store.transaction() as tx:
        assert tx.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
        raise RuntimeError("crash before commit")
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    assert store.jobs.get_job(job.id).started_at is None
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    assert not store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 1


async def interrupt_result_commit(monkeypatch, subject, job, error):
    original = JobStore.complete_locked_result

    def crash(self, *args, **kwargs):
        assert original(self, *args, **kwargs)
        raise RuntimeError(error)

    with monkeypatch.context() as patch:
        patch.setattr(JobStore, "complete_locked_result", crash)
        with pytest.raises(RuntimeError, match=error):
            await subject.results.apply(job.id)


async def test_result_commit_failure_replays_facts_without_new_execution(store, pending_revision, monkeypatch):
    flow, job, task, github, subject = start_revision(store, pending_revision)
    item = store.reviews.for_job(job).feedback[0]
    output = revision_output(addressed=[models.AddressedComment(item_id=item.item_id, version=item.version,
                                                         comment_id=item.github_id, note="Fixed")])
    result = verified_result(task, commit_sha="revision", remote_sha="revision", output=output)
    github.sha = "revision"
    # Feedback arriving while the worker runs must not be consumed by this frozen result.
    store.reviews.ingest(flow.id, normalize_webhook("pull_request_review_comment", "new-review", {}),
                         FeedbackUpdate(kind=models.ReviewItemKind.INLINE, github_id=102, author="alice",
                                        body="Also fix another bound", updated_at=datetime.now(UTC)),
                         settle_seconds=0, submit_grace_seconds=0)
    assert accept(store, job, result) == "pending"
    accepted = store.jobs.get_job(job.id)

    await interrupt_result_commit(monkeypatch, subject, job, "crash after final SQL")

    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    assert len(store.reviews.pending(flow.id)) == 2
    assert store.jobs.get_job(job.id).result_applied_at is None
    reads, comments = github.reads, list(github.comments)
    assert accept(store, job, result) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert accept(store, job, result) == "applied"
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert github.reads == reads and github.comments == comments
    assert store.attempts.get_delivery(flow.id).head_sha == "revision"
    attempt = store.attempts.get_attempt(task.attempt_id)
    assert attempt.revision_cycles == 1
    assert [item.github_id for item in store.reviews.pending(flow.id)] == [102]
    persisted = store.jobs.get_job(job.id)
    assert persisted.result_payload == accepted.result_payload
    assert persisted.result_digest == accepted.result_digest
    assert persisted.result_received_at == accepted.result_received_at
    assert persisted.result_applied_at >= persisted.result_received_at
    terminal = decode_result_inbox(
        persisted.result_payload,
        job_id=job.id,
        assignment_token=persisted.assignment_token,
        result_digest=persisted.result_digest,
    ).terminal
    assert isinstance(terminal, Succeeded)
    assert terminal.result.model_dump(mode="json") == result.model_dump(mode="json")
    assert terminal_digest(terminal) == persisted.result_digest


async def test_cancel_during_remote_verification_prevents_effects_and_commit(
    store, service, pending_revision, monkeypatch,
):
    flow, job, task, github, subject = start_revision(store, pending_revision)
    assert accept(store, job, verified_result(task)) == "pending"
    original = repo_api.fetch_ref

    async def cancel(installation, full_name, branch, *, retry_transient=False):
        service.cancel(flow)
        return await original(installation, full_name, branch, retry_transient=retry_transient)

    monkeypatch.setattr(repo_api, "fetch_ref", cancel)
    await subject.results.apply(job.id)
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert github.comments == [] and github.review_requests == []
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"


@pytest.mark.parametrize("limit", [500, 20])
async def test_revision_limit_applies_to_strong_signals(store, pending_revision, limit):
    _, job, task, _, subject = pending_revision
    attempt = store.attempts.get_attempt(task.attempt_id)
    # A request for changes can use the last available round, but cannot bypass the cap.
    subject.settings.max_revision_cycles = limit
    attempt.revision_cycles = limit - 1
    store.attempts.update_attempt(attempt)
    assert isinstance(await subject.prepare(job), CodingTask)
    attempt.revision_cycles = limit
    store.attempts.update_attempt(attempt)
    assert await subject.initialize_execution(job, "worker-a", "token", "epoch") is models.JobState.FAILED
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == limit
    assert f"AGENTFLOW_MAX_REVISION_CYCLES={limit}" in store.jobs.get_job(job.id).last_error
    assert store.reviews.pending(job.flow_id)


async def test_failed_revision_retry_retains_repo_and_consumes_a_new_cycle(store, service, pending_revision):
    flow, job, task, github, subject = pending_revision
    batch = store.reviews.for_job(job)
    repo = gh.Repository(github.installation(flow.installation_id), flow.repo)
    store.reviews.freeze_context(batch, await build_review_context(repo, flow, batch, task.pr_number))
    start_coding(store, subject, job, task.attempt_id, "token")
    failed = verified_result(task, exit_code=65, failure_stage="push", failure_detail="not pushed")
    assert accept(store, job, failed) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.FAILED
    report_settled(store, job.id, epoch="epoch")
    binding = store.flows.get_flow_execution(flow.id)
    assert binding.released_at is None
    github.sha = "collaborator"
    service.retry(store.flows.get_flow(flow.id))
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "new-token", "epoch")
    assert replacement.id != job.id
    retried = store.reviews.for_job(replacement)
    assert retried.id == batch.id and retried.state is BatchState.READY
    prepared = await subject.prepare(replacement)
    assert "alice: Fix the bound" in prepared.task_content
    assert prepared.previous_head_sha == task.previous_head_sha
    assert store.assignments.start_assignment(replacement.id, task.attempt_id, "worker-a", "new-token", "epoch")
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 2
    assert store.flows.get_flow_execution(flow.id).worker_id == binding.worker_id


async def test_failed_revision_cannot_retry_coding_after_merge(store, service, pending_revision):
    flow, job, task, _, subject = start_revision(store, pending_revision)
    failed = verified_result(task, exit_code=65, failure_stage="push", failure_detail="not pushed")
    assert accept(store, job, failed) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.FAILED
    report_settled(store, job.id, epoch="epoch")
    await route_merge(store, flow)
    jobs = store.jobs.list_jobs(flow.id)
    binding = store.flows.get_flow_execution(flow.id)
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.state is models.DeliveryState.MERGED

    archived = store.flows.get_flow(flow.id)
    assert (archived.state, archived.archive_reason) == (models.FlowState.ARCHIVED, models.ArchiveReason.SUCCEEDED)
    notice = jobs[-1]
    assert notice.kind is models.JobKind.ARCHIVE and notice.state is models.JobState.RUNNING
    assert notice.assigned_worker_id is None and notice.assignment_token is None
    assert notice.result_payload["terminal"]["type"] == "merge_archive"
    stop, = store.stops.pending_for_worker("worker-a")
    assert stop.job_id == job.id and binding.released_at is None
    with pytest.raises(ValueError, match="archived Flow"):
        service.retry(flow)
    assert store.flows.get_flow(flow.id) == archived
    assert store.flows.get_active_flow(flow.repo, flow.issue_number) is None
    assert store.jobs.list_jobs(flow.id) == jobs
    assert store.flows.get_flow_execution(flow.id) == binding
    assert store.stops.pending_for_worker("worker-a") == [stop]
    assert JobSchedulingService(store.database).assign_job("worker-a", "after-merge", "epoch") is None
    assert store.attempts.get_delivery(flow.id) == delivery


@pytest.mark.parametrize("transition", ["retry", "cancel", "merge"])
async def test_rejected_revision_notification_keeps_verified_result_recoverable(
    store, service, pending_revision, monkeypatch, transition,
):
    flow, job, task, github, subject = start_revision(store, pending_revision)
    item = store.reviews.for_job(job).feedback[0]
    output = revision_output(addressed=[models.AddressedComment(item_id=item.item_id, version=item.version,
                                                         comment_id=item.github_id, note="Fixed")])
    result = verified_result(
        task, commit_sha="revision", remote_sha="revision", output=output,
    )
    github.sha = "revision"
    assert accept(store, job, result) == "pending"

    async def rejected(pr, reviewers):
        raise gh.GitHubError(gh.GitHubErrorKind.VALIDATION, "request_reviewers", status_code=422,
                          request_rejected=True)

    with monkeypatch.context() as patch:
        patch.setattr(gh.PullRequest, "request_reviewers", rejected)
        with pytest.raises(ResultPending, match="422"):
            await subject.results.apply(job.id)
    assert store.jobs.get_job(job.id).result_applied_at is None
    assert "422" in store.jobs.get_job(job.id).last_error
    assert store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED
    # The worker delivered successfully. Only the GitHub write needs recovery.
    assert store.reviews.for_job(job).state is BatchState.PROCESSING
    assert store.results.get_plan(job.id).pr_turn.model_dump() == result.model_dump()
    assert store.results.list_effects(job.id)[-1].state is EffectState.FAILED
    comments, reads = list(github.comments), github.reads
    # Recovery must wait for an explicit retry, including after control restarts.
    restarted = coordinator(store, github)
    with pytest.raises(ResultPending):
        await restarted.results.apply(job.id)
    assert github.review_requests == []
    if transition == "merge":
        await route_merge(store, flow)
        assert await restarted.results.apply(job.id) is models.JobState.DONE
        report_settled(store, job.id, epoch="epoch")
        assert github.comments == comments and github.review_requests == []
        assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.MERGED
        assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
        archived = store.flows.get_flow(flow.id)
        assert (archived.state, archived.archive_reason) == (
            models.FlowState.ARCHIVED, models.ArchiveReason.SUCCEEDED,
        )
        jobs = store.jobs.list_jobs(flow.id)
        with pytest.raises(ValueError, match="archived Flow"):
            service.retry(flow)
        assert store.flows.get_flow(flow.id) == archived
        assert store.jobs.list_jobs(flow.id) == jobs
        assert store.flows.get_flow_execution(flow.id).released_at is None
        assert [s.job_id for s in store.stops.pending_for_worker("worker-a")] == [job.id]
        assert github.comments == comments and github.review_requests == []
        return
    if transition == "cancel":
        service.cancel(flow)
        with pytest.raises(ValueError, match="archived Flow"):
            service.retry(flow)
        await restarted.results.apply(job.id)
        assert github.review_requests == []
        assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
        return
    service.retry(flow)
    assert await restarted.results.apply(job.id) is models.JobState.DONE
    assert accept(store, job, result) == "applied"
    assert github.comments == comments
    # A resumed reviewer request checks the current head before publishing.
    assert github.reads == reads + 1
    assert github.review_requests == [["carol"]]
    assert store.attempts.get_delivery(flow.id).head_sha == "revision"
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 1
    assert store.reviews.pending(flow.id) == []
    assert JobSchedulingService(store.database).assign_job("worker-a", "next-token", "epoch") is None


@pytest.mark.parametrize("merge_at", ["verification", "commit"])
async def test_merge_during_revision_application_preserves_delivery_and_session(
    store, pending_revision, monkeypatch, merge_at,
):
    # Remote verification and effect I/O can each overlap a human merging the current PR.
    flow, job, task, github, subject = pending_revision
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    result = verified_result(task, commit_sha="revision", remote_sha="revision")
    github.sha = "revision"
    assert accept(store, job, result) == "pending"
    accepted = store.jobs.get_job(job.id)
    owner = gh.PullRequest if merge_at == "verification" else subject.results.effects
    method = "refetch" if merge_at == "verification" else "run"
    original = getattr(owner, method)

    async def merge_after_read(*args, **kwargs):
        value = await original(*args, **kwargs)
        await route_merge(store, flow)
        return value

    monkeypatch.setattr(owner, method, merge_after_read)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.MERGED
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    archived = store.flows.get_flow(flow.id)
    assert (archived.state, archived.archive_reason) == (models.FlowState.ARCHIVED, models.ArchiveReason.SUCCEEDED)
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert len(store.reviews.pending(flow.id)) == 1
    persisted = store.jobs.get_job(job.id)
    assert persisted.result_payload == accepted.result_payload
    assert persisted.result_digest == accepted.result_digest
    assert persisted.result_received_at == accepted.result_received_at
    assert persisted.result_applied_at is not None


async def test_revision_preparation_failure_is_persisted_and_explicitly_retryable(
    store, service, pending_revision,
):
    flow, job, task, github, subject = pending_revision
    github.fail_next_read(gh.GitHubErrorKind.NOT_FOUND, status_code=404)

    assert await subject.initialize_execution(job, "worker-a", "token", "epoch") is models.JobState.FAILED
    failed = store.jobs.get_job(job.id)
    assert failed.state is models.JobState.FAILED and failed.result_applied_at is not None
    assert store.reviews.for_job(job).state is BatchState.CANCELLED
    assert "get_pull_request" in failed.last_error
    assert ConsoleStore(store.database).jobs(flow.id).items[0].error_code == "preparation_error"
    assert store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    service.retry(flow)
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "retry-token", "epoch")
    assert isinstance(await subject.prepare(replacement), CodingTask)
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0


async def test_uncertain_revision_notification_cannot_be_explicitly_resent(
    store, service, pending_revision, monkeypatch,
):
    flow, job, task, _github, subject = start_revision(store, pending_revision)
    assert accept(store, job, verified_result(task)) == "pending"

    async def unknown(*args, **kwargs):
        raise gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "comment")

    monkeypatch.setattr(gh.Issue, "comment", unknown)
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    assert store.results.list_effects(job.id)[0].state is EffectState.UNCERTAIN
    with pytest.raises(ValueError, match="pending result"):
        service.retry(flow)
    assert store.jobs.get_job(job.id).result_applied_at is None


@pytest.mark.parametrize("version", [1, 14, 15])
@pytest.mark.parametrize("retired", [False, True])
@pytest.mark.parametrize("external_update", [False, True])
async def test_durable_revision_recovery_and_reopen_keep_original_inbox(
    store, pending_revision, version, retired, external_update,
):
    # Both ordinary recovery and a closed PR's late result must read old stored wire receipts,
    # while retaining the exact payload/digest that existing plans and effects reference.
    flow, job, task, github, subject = start_revision(store, pending_revision)
    github.sha = "revision" if retired else "baseline"
    result = verified_result(task, commit_sha=github.sha, remote_sha=github.sha)
    terminal = Succeeded(job_id=job.id, assignment_token="token", result=result)
    assert (
        store.assignments.record_assignment_result(job.id, "worker-a", "token", "epoch", terminal)
        == "pending"
    )
    if version != 1:
        payload = {
            "protocol_version": version,
            "connection_epoch": "epoch",
            **terminal.model_dump(mode="json"),
        }
        sql_exec(store, 
            "UPDATE jobs SET result_payload=%s WHERE id=%s", (Jsonb(payload), job.id)
        )
    if retired:
        delivery = store.attempts.get_delivery(flow.id)
        delivery.state = models.DeliveryState.CLOSED
        store.attempts.update_delivery(delivery)
    accepted = store.jobs.get_job(job.id)
    await subject.results.recover_pending_results()
    persisted = store.jobs.get_job(job.id)
    assert persisted.state is models.JobState.DONE and persisted.result_applied_at is not None
    if external_update:
        github.sha, github.base_branch = "external-rewrite", "release"
    installation = github.installation(flow.installation_id)
    remote = await gh.PullRequest(gh.Repository(installation, flow.repo), task.pr_number).refetch()
    proof, error = await prove_reopen(
        installation,
        flow,
        store.attempts.get_delivery(flow.id),
        remote,
        persisted,
        attempts=store.attempts,
        tool_calls=store.tool_calls,
    )
    assert error is None and proof is not None and proof.head_sha == result.commit_sha
    assert persisted.result_payload == accepted.result_payload
    assert persisted.result_digest == accepted.result_digest == terminal_digest(terminal)
    assert store.results.get_plan(job.id).digest == accepted.result_digest


@pytest.mark.parametrize("reader", ["revision", "prepare", "retired", "reopen"])
@pytest.mark.parametrize("corruption", ["missing_digest", "job", "token", "version"])
async def test_durable_result_readers_reject_corrupt_evidence_without_rewriting(
    store,
    pending_revision,
    reader,
    corruption,
):
    # Never use a result under a different row's authority or repair a missing digest on read.
    flow, job, task, github, subject = pending_revision
    assert accept(store, job, verified_result(task)) == "pending"
    persisted = store.jobs.get_job(job.id)
    payload = persisted.result_payload
    digest = persisted.result_digest
    if corruption == "missing_digest":
        digest = None
    elif corruption == "version":
        payload["version"] = 2
    else:
        payload["terminal"]["job_id" if corruption == "job" else "assignment_token"] = (
            job.id + 1 if corruption == "job" else "wrong"
        )
    sql_exec(store, 
        "UPDATE jobs SET result_payload=%s,result_digest=%s WHERE id=%s",
        (Jsonb(payload), digest, job.id),
    )
    persisted = store.jobs.get_job(job.id)
    with pytest.raises(ValueError):
        if reader == "revision":
            await verify_revision_result(
                persisted, github=github, database=subject.results.database,
            )
        elif reader == "prepare":
            with store.transaction() as tx:
                locked = tx.database.lock_workflow(flow.id)
                subject.results._prepare(tx.database, locked, persisted)
        elif reader == "retired":
            subject.results._retired_plan(persisted, task.attempt_id)
        else:
            installation = github.installation(flow.installation_id)
            remote = await gh.PullRequest(gh.Repository(installation, flow.repo), task.pr_number).refetch()
            await prove_reopen(
                installation,
                flow,
                store.attempts.get_delivery(flow.id),
                remote,
                persisted.model_copy(update={"result_applied_at": store.database.now()}),
                attempts=store.attempts,
                tool_calls=store.tool_calls,
            )
    after = store.jobs.get_job(job.id)
    assert after.result_payload == payload and after.result_digest == digest
    assert after.result_applied_at is None and store.results.get_plan(job.id) is None


async def prepare_followup(store, subject, token):
    job = JobSchedulingService(store.database).assign_job("worker-a", token, "epoch")
    return job, await subject.prepare(job)


async def test_failed_review_releases_batch_before_owner_turn(
    store, clock, service, delivered_revision_flow, revision_resources,
):
    # A failed review can leave an active batch that blocks the next input after an owner turn.
    flow = delivered_revision_flow
    subject = coordinator(store, RevisionGitHub())
    ingest(store, flow, feedback(clock, 101, signal="request_changes"))
    ingest(store, flow, feedback(clock, 102), "delivery-2")
    review, = claim(store, clock)
    job, task = await prepare_followup(store, subject, "review")
    assert job.id == review.id
    start_coding(store, subject, job, task.attempt_id, "review")
    original = store.reviews.for_job(job)
    owner = TurnContext(source="user:alice", request_id=str(uuid4()))
    service.append_agent_task(flow.id, "Independent request", owner.request_id, turn=owner)
    ingest(store, flow, feedback(clock, 103), "delivery-3")
    failed = verified_result(task, exit_code=1, output=None, failure_stage="execution")
    assert await apply_result(subject, job, failed) is models.JobState.FAILED
    assert store.reviews.get_batch(original.id).state is BatchState.CANCELLED
    report_settled(store, job.id, epoch="epoch")

    async def finish_web_turn(token, instruction):
        job = JobSchedulingService(store.database).assign_job("worker-a", token, "epoch")
        assert job is not None
        assert job.payload["instruction"] == instruction
        assert store.reviews.batch_for_job(job) is None
        task = await subject.prepare(job)
        start_coding(store, subject, job, task.attempt_id, token)
        assert await apply_result(subject, job, verified_result(task)) is models.JobState.DONE
        report_settled(store, job.id, epoch="epoch")

    service.dispatch_pending_inputs()
    await finish_web_turn("second", "Independent request")
    service.append_agent_task(flow.id, "Next request", str(uuid4()))
    await finish_web_turn("third", "Next request")

    reclaimed, = claim(store, clock)
    assert reclaimed.feedback[:2] == original.feedback
    assert reclaimed.feedback[2].github_id == 103


@pytest.mark.parametrize("prepared_initial", ["Original requirements\n\n" + image_ref(PNG_IMAGE)], indirect=True)
async def test_console_continuation_only_sends_current_input(store, service, completed_open_initial, monkeypatch):
    flow, subject, *_ = completed_open_initial
    AgentInputStore(store.database).save_images(flow.id, [PNG_IMAGE])
    monkeypatch.setattr(subject.reads, "task_content", AsyncMock(side_effect=AssertionError("unexpected task read")))
    service.append_agent_task(flow.id, "Only this follow-up", str(uuid4()))
    _, task = await prepare_followup(store, subject, "next")
    assert task.attempt_id == flow.required_attempt_id
    assert task.task_content.endswith("# Current request\nOnly this follow-up")
    assert "# Original task" not in task.task_content and "Original requirements" not in task.task_content
    assert image_ref(PNG_IMAGE) not in task.task_content and not task.images


async def test_retry_delivers_owner_input_that_failed_before_agent_invocation(
    store, service, completed_open_initial,
):
    # The failed job was Started by a worker, but the original conversation never saw the question.
    flow, subject, *_ = completed_open_initial
    service.append_agent_task(flow.id, "Keep the existing tests", str(uuid4()))
    job, task = await prepare_followup(store, subject, "first")
    start_coding(store, subject, job, task.attempt_id, "first")
    failed = verified_result(task, exit_code=65, last_message="", output=None,
                             failure_stage="binding", failure_detail="coding workspace changed")
    assert await apply_result(subject, job, failed) is models.JobState.FAILED
    report_settled(store, job.id, epoch="epoch")
    assert service.retry(flow)
    _, followup = await prepare_followup(store, subject, "retry")
    assert followup.attempt_id == task.attempt_id
    assert "Keep the existing tests" in followup.task_content
    assert "coding workspace changed" in followup.task_content


async def test_retry_keeps_undispatched_instruction_current(store, service, completed_open_initial):
    # Signing can fail after the task is frozen but before the worker receives it.
    flow, subject, *_ = completed_open_initial
    service.append_agent_task(flow.id, "Increment exactly once", str(uuid4()))
    original = JobSchedulingService(store.database).assign_job("worker-a", "first", "epoch")
    await subject.prepare(original)
    await subject.fail(original, "assignment capability failed")
    assert service.retry(flow)
    replacement, task = await prepare_followup(store, subject, "second")
    assert replacement.id != original.id
    assert task.task_content.endswith("# Current request\nIncrement exactly once")
    assert "# Previous task" not in task.task_content


async def test_console_retries_reconcile_previous_work_without_repeating_requests(
    store, service, completed_open_initial,
):
    flow, subject, *_ = completed_open_initial
    original = "Increment the version once."
    turn = TurnContext(source="flow:123", source_attempt_id=17, request_id=str(uuid4()), notify=["user:alice"])
    service.append_agent_task(flow.id, original, turn.request_id, turn=turn)
    for index in range(3):
        job, task = await prepare_followup(store, subject, str(index))
        assert task.turn == turn
        assert task.task_content.count(original) == 1
        assert "/private/backend.stderr" not in task.task_content
        if index:
            assert task.task_content.count("Retry status:") == 1
            assert "do not repeat completed changes" in task.task_content
            background, _, current = task.task_content.rpartition("]]>\n</agentflow_context>")
            assert original in background and original not in current
        if index == 2:
            break
        start_coding(store, subject, job, task.attempt_id, str(index))
        failed = verified_result(task, exit_code=1, output=None, failure_stage="execution",
                                 failure_detail="/private/backend.stderr")
        assert await apply_result(subject, job, failed) is models.JobState.FAILED
        report_settled(store, job.id, epoch="epoch")
        assert service.retry(store.flows.get_flow(flow.id))


async def test_open_pr_wait_and_reply_keep_the_attempt_session_and_delivery(store, service, completed_open_initial):
    flow, subject, github, *_ = completed_open_initial
    service.append_agent_task(flow.id, "Change the retry limit", str(uuid4()))
    job, task = await prepare_followup(store, subject, "question")
    start_coding(store, subject, job, task.attempt_id, "question")
    output = revision_output(finish={"message": "Which limit?", "reason": "needs_input"})
    result = verified_result(task, output=output, input_request="Which limit?", commit_sha=None, remote_sha=None, baseline_sha=None)
    assert await apply_result(subject, job, result) is models.JobState.DONE
    report_settled(store, job.id, epoch="epoch")
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt.awaiting_input and attempt.delivery.pr_number == task.pr_number and attempt.delivery.head_sha == task.previous_head_sha
    console = ConsoleStore(store.database)
    assert console.detail(flow.id).finish_reason == "needs_input"
    service.append_agent_task(flow.id, "Use five", str(uuid4()))
    assert console.detail(flow.id).finish_reason is None
    next_job, next_task = await prepare_followup(store, subject, "reply")
    assert next_job.id != job.id and next_task.attempt_id == task.attempt_id
    assert next_task.pr_number == task.pr_number and next_task.attempt_id == task.attempt_id
    assert "Use five" in next_task.task_content
    start_coding(store, subject, next_job, next_task.attempt_id, "reply")
    github.pull_request = github.pull_request.model_copy(update={"head_sha": "updated"})
    github.refs = {next_task.branch: "updated"}
    assert await apply_result(subject, next_job, verified_result(
        next_task, commit_sha="updated", remote_sha="updated",
    )) is models.JobState.DONE
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.pr_number == task.pr_number and delivery.head_sha == "updated"


async def test_result_verification_honors_retry_after_across_restart(store, pending_revision, tmp_path, monkeypatch):
    flow, job, task, github, subject = pending_revision
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    calls = []

    def limited(request):
        calls.append(request)
        return httpx.Response(429, json={"message": "rate limited"}, headers={"Retry-After": "600"})

    app = gh.GitHubApp(github_settings(tmp_path))
    install_client(monkeypatch, lambda _, **options: mock_sdk(limited, **options))
    subject.results.effects.github = app
    before = store.database.now()
    with monkeypatch.context() as native:
        native.setattr(gh.PullRequest, "refetch", NATIVE_PULL_REQUEST_REFETCH)
        native.setattr(repo_api, "fetch_ref", NATIVE_FETCH_REF)
        with pytest.raises(ResultPending):
            await asyncio.wait_for(subject.results.apply(job.id), 1)
    pending = store.jobs.get_job(job.id)
    assert pending.verify_next_at >= before + timedelta(seconds=600)
    assert pending.verify_failures == 1 and pending.prepare_failures == 0
    assert ConsoleStore(store.database).jobs(flow.id).items[0].error_code == "verification_error"
    assert len(calls) == 1
    with closing(Store(store.database.database_url, clock=lambda: before + timedelta(seconds=599))) as restarted:
        with pytest.raises(ResultPending):
            await coordinator(restarted, app).results.apply(job.id)
        assert len(calls) == 1
        # At the deadline the original accepted result can finish without running a worker again.
        monkeypatch.setattr(restarted._db, "_clock", lambda: pending.verify_next_at)
        github.sha = "revision"
        assert await coordinator(restarted, github).results.apply(job.id) is models.JobState.DONE
        assert restarted.jobs.get_job(job.id).verify_next_at is None
        assert ConsoleStore(restarted.database).jobs(flow.id).items[0].error_code is None


async def test_verification_recovery_publishes_before_github_write_backoff(store, pending_revision, monkeypatch):
    # A delayed write leaves the result pending, so no job-finished event can clear the verification warning.
    flow, job, task, github, subject = pending_revision
    github.sha = "revision"
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    console = ConsoleStore(store.database)
    pending = console.detail(flow.id)
    with monkeypatch.context() as patch:
        error = gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "verify")
        patch.setattr(gh.PullRequest, "refetch", AsyncMock(side_effect=error))
        with pytest.raises(ResultPending, match="verify"):
            await subject.results.apply(job.id)
    backoff = console.detail(flow.id)
    assert backoff.state_version > pending.state_version and "结果校验暂时失败" in backoff.reason
    # A new deadline while already backing off doesn't change the projection.
    store.results.defer_verification(store.jobs.get_job(job.id), error)
    assert console.detail(flow.id).state_version == backoff.state_version
    deadline = store.jobs.get_job(job.id).verify_next_at
    assert deadline is not None
    monkeypatch.setattr(store.database, "_clock", lambda: deadline)

    async def limited_comment(issue, body):
        resumed = console.detail(flow.id)
        assert resumed.state_version > backoff.state_version and "尚未完成校验与应用" in resumed.reason
        raise gh.GitHubError(gh.GitHubErrorKind.RATE_LIMITED, "comment", request_rejected=True)

    monkeypatch.setattr(gh.Issue, "comment", limited_comment)
    with pytest.raises(ResultPending, match="comment"):
        await subject.results.apply(job.id)
    resumed_version = console.detail(flow.id).state_version
    # Replaying the frozen plan while the write is deferred must not publish another transition.
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    assert console.detail(flow.id).state_version == resumed_version


async def test_permanent_verification_failure_is_applied_without_backoff(store, pending_revision, monkeypatch):
    flow, job, task, _, subject = pending_revision
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    error = gh.GitHubError(gh.GitHubErrorKind.PERMISSION, "verify", status_code=403)
    monkeypatch.setattr(gh.PullRequest, "refetch", AsyncMock(side_effect=error))
    assert await subject.results.apply(job.id) is models.JobState.FAILED
    assert store.results.get_plan(job.id).error == str(error)
    assert store.jobs.get_job(job.id).verify_next_at is None
    assert ConsoleStore(store.database).jobs(flow.id).items[0].error_code == "verification_error"


async def _commit_finish(store, service, completed_open_initial, mode="mixed", *, issue=842):
    flow, subject, *_ = completed_open_initial
    target = store.flows.create_flow(flow.repo, issue, flow.installation_id)
    source = f"flow:{target.id}"
    turn = TurnContext(source=source, source_attempt_id=target.required_attempt_id + int(mode == "late"),
                       request_id=str(uuid4()), notify=[source, "user:alice"])
    service.append_agent_task(flow.id, "Check row count", turn.request_id, turn=turn)
    job, task = await prepare_followup(store, subject, "check")
    assert task.turn == turn
    start_coding(store, subject, job, task.attempt_id, "check")
    notify = {"inherit": None, "empty": []}.get(mode, [source, "user:alice", source, "flow:999999"])
    if mode == "long":
        # A high-entropy subject cannot fit in a PostgreSQL B-tree key.
        notify.append("user:" + "".join(uuid4().hex for _ in range(256)))
    output = revision_output(summary="7 rows", finish={"message": "Check report", "notify": notify})
    result = verified_result(task, output=output, input_request="Check report",
                             commit_sha=None, remote_sha=None, baseline_sha=None)
    assert await apply_result(subject, job, result) is models.JobState.DONE
    report_settled(store, job.id, epoch="epoch")
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert not store.jobs.list_jobs(target.id)
    return flow, target, turn, job


@pytest.mark.parametrize("repository,method", [(ResultStore, "get_plan"), (JobStore, "get_job")])
async def test_notification_delivery_does_not_read_sender(store, service, completed_open_initial, monkeypatch, repository, method):
    _, first, _, job = await _commit_finish(store, service, completed_open_initial)
    _, second, _, _ = await _commit_finish(store, service, completed_open_initial, issue=843)
    read = getattr(repository, method)
    failures = 0

    def unavailable(self, job_id):
        nonlocal failures
        if job_id == job.id:
            failures += 1
            raise OperationalError()
        return read(self, job_id)

    with monkeypatch.context() as patch:
        patch.setattr(repository, method, unavailable)
        NotificationConsumer(store.database, lambda: "user:alice").sweep()
    assert failures == 0
    assert len(store.jobs.list_jobs(first.id)) == len(store.jobs.list_jobs(second.id)) == 1


@pytest.mark.parametrize("offset", [-30, 30])
async def test_notification_retry_clock_uses_database_time(store, service, completed_open_initial, monkeypatch, offset):
    _, _, turn, _ = await _commit_finish(store, service, completed_open_initial)
    before = store.database.scalar("SELECT now()")
    monkeypatch.setattr(type(store.database), "now", lambda self: before + timedelta(seconds=offset))
    monkeypatch.setattr(type(store.database), "lock_workers", Mock(side_effect=OperationalError))
    NotificationConsumer(store.database, lambda: "user:alice").sweep()
    assert store.database.scalar(
        "SELECT due_at - interval '2 seconds' BETWEEN %s AND now() FROM notify WHERE recipient=%s",
        (before, turn.source),
    )


async def test_notification_lost_ack_does_not_requeue(store, service, completed_open_initial, monkeypatch):
    _, target, turn, _ = await _commit_finish(store, service, completed_open_initial)
    source = turn.source
    consumer = NotificationConsumer(store.database, lambda: "user:alice")
    claim = NotificationStore.claim
    receipts = []

    def capture(*args, **kwargs):
        item = claim(*args, **kwargs)
        if item:
            receipts.append(item)
        return item

    with monkeypatch.context() as patch:
        patch.setattr(NotificationStore, "claim", capture)
        consumer.sweep()
    for receipt in receipts:
        consumer._fail(receipt, "OperationalError", False)
    assert sql_one(store, "SELECT state,tries FROM notify WHERE recipient=%s", (source,)) == {
        "state": "queued", "tries": 1,
    }
    NotificationConsumer(store.database, lambda: "user:alice").sweep()
    reply, = store.jobs.list_jobs(target.id)
    assert reply.payload["awaiting_turn"]


async def test_notification_lock_failure_exhausts_retries(store, service, completed_open_initial, monkeypatch):
    _, target, turn, _ = await _commit_finish(store, service, completed_open_initial)
    source = turn.source
    with monkeypatch.context() as patch:
        patch.setattr(type(store.database), "lock_workers", Mock(side_effect=OperationalError))
        for attempt in range(1, 6):
            sql_exec(store, "UPDATE notify SET due_at=now()")
            NotificationConsumer(store.database, lambda: "user:alice").sweep()
            NotificationConsumer(store.database, lambda: "user:alice").sweep()
            assert sql_one(store, "SELECT state,tries FROM notify WHERE recipient=%s", (source,)) == {
                "state": "failed" if attempt == 5 else "pending", "tries": attempt,
            }
    assert not store.jobs.list_jobs(target.id)


async def test_notification_turnover_before_activation(store, service, completed_open_initial):
    from app.persistence.activity import ActivityStore

    flow, target, turn, _ = await _commit_finish(store, service, completed_open_initial)
    NotificationConsumer(store.database, lambda: "user:alice").sweep()
    reply, = store.jobs.list_jobs(target.id)
    assert reply.payload["awaiting_turn"]
    service.cancel(target)
    replacement = service.resume(target, expected_attempt_id=target.required_attempt_id)
    for _ in range(2):
        NotificationConsumer(store.database, lambda: "user:alice").sweep()
    assert not any(j.kind == models.JobKind.CODING and j.attempt_id == replacement.required_attempt_id
                   for j in store.jobs.list_jobs(target.id))
    assert [i.title for i in ActivityStore(store.database).page(flow.id).items].count(f"{turn.source} · 未送达") == 1


@pytest.mark.parametrize("mode", ["inherit", "mixed", "empty", "late", "busy", "retry", "restart", "long"])
async def test_finish_delivers_only_committed_results_once(store, service, completed_open_initial, mode, monkeypatch):
    from app.controler.workflow.service import ControlService
    from app.domain.flow_policy import FlowEvent
    from app.persistence.activity import ActivityStore
    from tests.flow_fixtures import apply_flow_event, enqueue_job

    flow, target, turn, job = await _commit_finish(store, service, completed_open_initial, mode)
    source = turn.source
    if mode == "restart":
        NotificationConsumer(store.database, lambda: None).sweep()
        assert sql_one(store, "SELECT state,tries FROM notify WHERE recipient='user:alice'") == {
            "state": "pending", "tries": 0,
        }
    register_worker(store, "worker-c", repo=flow.repo, epoch="epoch")
    initial = enqueue_job(store, target.id, models.JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-c", "start", "epoch").id == initial.id
    if mode == "retry":
        with monkeypatch.context() as patch:
            patch.setattr(ControlService, "enqueue_locked_input", Mock(side_effect=OperationalError))
            NotificationConsumer(store.database, lambda: "user:alice").sweep()
        assert len(store.jobs.list_jobs(target.id)) == 1
        sql_exec(store, "UPDATE notify SET due_at=now()")
    if mode == "busy":
        NotificationConsumer(store.database, lambda: "user:alice").sweep()
        assert store.jobs.list_jobs(target.id)[-1].payload["awaiting_turn"]
    assert store.assignments.finish_assignment(initial.id, "worker-c", "start", models.JobState.DONE, "epoch")
    report_settled(store, initial.id, epoch="epoch")
    bind_open_pr(store, target, "flow/842", 842)
    apply_flow_event(store, target, FlowEvent.DELIVERY_APPLIED)
    for _ in range(2):
        NotificationConsumer(store.database, lambda: "user:alice").sweep()
        sql_exec(store, "UPDATE jobs SET payload=payload-'activate_after' WHERE payload ? 'activate_after'")
        ControlService(database=store.database).dispatch_pending_inputs()
    items = ActivityStore(store.database).page(flow.id).items
    assert any(item.metadata.get("recipient") == "user:alice" for item in items) == (mode != "empty")
    if mode == "late":
        assert any(item.title == f"{source} · 未送达" for item in items)
    queued = [j for j in store.jobs.list_jobs(target.id) if j.kind == models.JobKind.CODING]
    if mode in {"late", "empty"}:
        assert not queued
        return
    reply, = queued
    assert JobSchedulingService(store.database).assign_job("worker-c", "read", "epoch").id == reply.id
    assert "7 rows" in reply.payload["instruction"] and turn.request_id in reply.payload["instruction"]
    sender = TurnContext.model_validate(reply.payload["turn"])
    assert sender.source == f"flow:{flow.id}" and sender.source_attempt_id == job.attempt_id
    assert not sender.notify and sender.request_id != turn.request_id


async def test_queued_delegate_cannot_restart_a_failed_turn(store, service, completed_open_initial):
    flow, subject, *_ = completed_open_initial
    service.append_agent_task(flow.id, "Start", str(uuid4()))
    job, task = await prepare_followup(store, subject, "check")
    start_coding(store, subject, job, task.attempt_id, "check")
    turn = TurnContext(source="flow:123", source_attempt_id=17, request_id=str(uuid4()))
    service.append_agent_task(flow.id, "Agent follow-up", turn.request_id, turn=turn)
    failed = verified_result(task, exit_code=1, output=None, failure_stage="execution")
    assert await apply_result(subject, job, failed) is models.JobState.FAILED
    report_settled(store, job.id, epoch="epoch")
    service.dispatch_pending_inputs()
    assert store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED
    owner = TurnContext(source="user:alice", request_id=str(uuid4()))
    service.append_agent_task(flow.id, "Recover", owner.request_id, turn=owner)
    resumed = JobSchedulingService(store.database).assign_job("worker-a", "recover", "epoch")
    assert resumed.payload["instruction"] == "Recover"


@pytest.mark.parametrize("digest", [True, False])
@pytest.mark.isolated_schema
async def test_notification_key_upgrade_preserves_pending_delivery(store, service, completed_open_initial, digest):
    _, _, turn, job = await _commit_finish(store, service, completed_open_initial)
    NotificationConsumer(store.database, lambda: None).sweep()
    fields = "recipient,target_attempt,request_id,state,tries,reason,due_at"
    before = store.database.all(f"SELECT {fields},recipient_digest,payload FROM notify ORDER BY recipient")
    sql_exec(store, f"CREATE TABLE result_notifications AS SELECT event_id::bigint job_id,{fields}"
             + (",recipient_digest" if digest else "") + " FROM notify")
    sql_exec(store, "DROP TABLE notify")
    store.init_db()
    store.init_db()
    assert store.database.all(f"SELECT {fields},recipient_digest,payload FROM notify ORDER BY recipient") == before
    assert store.database.scalar("SELECT count(*) FROM notify WHERE event_id=%s AND payload->>'reference'=%s",
                                 (str(job.id), turn.request_id)) == len(before)


def _notice(store, target, sender, event, *, message="Please check"):
    NotificationStore(store.database).record(
        event_type="coding_result", event_id=str(event),
        recipients={f"flow:{target.id}": target.required_attempt_id},
        payload={"flow_id": sender.id, "attempt_id": sender.required_attempt_id,
                 "reference": f"request-{event}", "message": message, "summary": f"Result {event}"},
    )


async def test_concurrent_notifications_one_turn_and_pinned_replies(store, service, completed_open_initial):
    target, subject, *_ = completed_open_initial
    senders = [store.flows.create_flow(target.repo, number, target.installation_id) for number in (842, 843)]
    for index, sender in enumerate(senders):
        _notice(store, target, sender, index + 1)
        _notice(store, target, sender, index + 1, message="replay")
    consumers = [NotificationConsumer(store.database, lambda: None) for _ in senders]
    assert sum(await asyncio.gather(*(asyncio.to_thread(c.sweep) for c in consumers))) == 2
    service.dispatch_pending_inputs()
    queued, = [job for job in store.jobs.list_jobs(target.id) if (job.payload or {}).get("awaiting_turn")]
    assert "replay" not in queued.payload["instruction"]
    members = queued.payload["notification_members"]
    assert len(members) == 2
    assert store.database.scalar("SELECT count(*) FROM notify WHERE state='queued'") == 2
    # Age the first receipt. New arrivals cannot extend its deadline.
    sql_exec(store, """UPDATE jobs SET payload=jsonb_set(payload,'{activate_after}','1') WHERE id=%s""", (queued.id,))
    _notice(store, target, senders[0], 3)
    consumers[0].sweep()
    service.dispatch_pending_inputs()
    job = JobSchedulingService(store.database).assign_job("worker-a", "batch", "epoch")
    assert job.id == queued.id
    task = await subject.prepare(job)
    assert task.turn is None
    batch = task.notification_batch
    assert [m.reference for m in batch.members] == [m["reference"] for m in members] + ["request-3"]
    assert {m.turn.source for m in batch.members} == {f"flow:{s.id}" for s in senders}
    assert len({m.turn.request_id for m in batch.members}) == 3
    assert store.database.scalar("SELECT count(*) FROM notify WHERE state='active'") == 3
    start_coding(store, subject, job, task.attempt_id, "batch")
    _notice(store, target, senders[1], 4)
    consumers[0].sweep()
    assert store.jobs.get_job(job.id).payload["notification_batch"] == batch.model_dump(mode="json")
    first = senders[0]
    source = f"flow:{first.id}"
    service.cancel(first)
    service.resume(first, expected_attempt_id=first.required_attempt_id)
    output = revision_output(summary="Handled", finish={"message": "Done", "notify": [source]})
    result = verified_result(task, output=output, input_request="Done", commit_sha=None, remote_sha=None, baseline_sha=None)
    assert await apply_result(subject, job, result) is models.JobState.DONE
    consumers[1].sweep()
    assert sql_one(store, "SELECT target_attempt,state FROM notify WHERE recipient=%s", (source,)) == {
        "target_attempt": first.required_attempt_id, "state": "failed",
    }


def test_notification_queue_boundaries(store, service, completed_open_initial):
    sender, *_ = completed_open_initial
    target = store.flows.create_flow(sender.repo, 842, sender.installation_id)
    consumer = NotificationConsumer(store.database, lambda: None)
    for index in range(33):
        _notice(store, target, sender, index + 1)
    assert consumer.sweep() == 33
    service.append_agent_task(target.id, "Separate", str(uuid4()))
    _notice(store, target, sender, 34)
    consumer.sweep()
    for index, text in enumerate(["a" * 9000, "b" * 9000, "c" * 17000]):
        _notice(store, target, sender, index + 35, message=text)
        consumer.sweep()
    jobs = store.jobs.list_jobs(target.id)
    assert [len(j.payload.get("notification_members", [])) for j in jobs] == [32, 1, 0, 2, 1, 1]
    assert jobs[2].payload["instruction"] == "Separate"
    assert "c" * 17000 in jobs[-1].payload["instruction"]


def test_notification_reclaim_and_unknown_event_isolation(store, completed_open_initial):
    sender, *_ = completed_open_initial
    target = store.flows.create_flow(sender.repo, 842, sender.installation_id)
    receipts = NotificationStore(store.database)
    receipts.record(event_type="other", event_id="1", recipients={f"flow:{target.id}": target.required_attempt_id},
                    payload={"other": True})
    _notice(store, target, sender, 1)
    old = receipts.claim("coding_result", owner_known=False)
    assert old and not receipts.claim("coding_result", owner_known=False)
    sql_exec(store, "UPDATE notify SET claim_expires_at=now() WHERE state='processing'")
    new = receipts.claim("coding_result", owner_known=False)
    assert new.request_id == old.request_id and new.claim_token != old.claim_token
    with store.database.transaction() as tx:
        assert not receipts.using(tx).lock(old)
        assert not receipts.using(tx).settle(old, "failed")
        assert NotificationConsumer._apply(None, tx, new, [])
    _notice(store, target, sender, 2)
    sql_exec(store, "UPDATE notify SET payload='{}' WHERE event_id='2'")
    _notice(store, target, sender, 3)
    assert NotificationConsumer(store.database, lambda: None).sweep() == 1
    assert sql_one(store, "SELECT state,reason FROM notify WHERE event_id='2'") == {
        "state": "failed", "reason": "ValidationError",
    }
    assert store.database.scalar("SELECT state FROM notify WHERE event_type='other'") == "pending"


@pytest.mark.isolated_schema
def test_missing_legacy_result_rolls_back_upgrade(store):
    from psycopg.errors import RaiseException

    sql_exec(store, """CREATE TABLE result_notifications AS SELECT 999999 job_id,'user:a' recipient,
             1 target_attempt,gen_random_uuid() request_id,'pending' state,0 tries,'' reason,now() due_at""")
    sql_exec(store, "DROP TABLE notify")
    with pytest.raises(RaiseException, match="missing coding result"):
        store.init_db()
    assert store.database.scalar("SELECT count(*) FROM result_notifications") == 1
    assert store.database.scalar("SELECT to_regclass('notify')") is None


def test_notifications_from_replaced_sender_are_separate(store, service, completed_open_initial):
    target, *_ = completed_open_initial
    sender = store.flows.create_flow(target.repo, 842, target.installation_id)
    _notice(store, target, sender, 1)
    old = sender.required_attempt_id
    service.cancel(sender)
    replacement = service.resume(sender, expected_attempt_id=old)
    _notice(store, target, replacement, 2)
    assert NotificationConsumer(store.database, lambda: None).sweep() == 2
    jobs = [job for job in store.jobs.list_jobs(target.id) if (job.payload or {}).get("awaiting_turn")]
    assert [job.payload["notification_members"][0]["turn"]["source_attempt_id"] for job in jobs] == [
        old, replacement.required_attempt_id,
    ]
