"""Closing a PR ends its attempt without discarding outstanding execution evidence."""

from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace

import pytest

from app import github as gh
from app.contracts.protocol.execution import CodingResult, ExecutionStopped, Succeeded
from app.contracts.result_models import ResultPending
from app.controler.github_sync.pull_requests import PullRequestService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.lifecycle import pause_delivery
from app.controler.workflow.service import ControlService
from app.domain import models
from app.domain.context_models import MAX_DISCUSSIONS
from app.domain.delivery_models import PreparedDelivery
from app.domain.flow_policy import FlowEvent
from app.domain.review_models import BatchState, FeedbackRef
from app.github import repositories as repo_api
from app.github.webhooks import normalize_webhook
from app.persistence.activity import ActivityStore
from app.persistence.assignments import AssignmentStore
from app.persistence.store import Store
from tests.flow_fixtures import apply_flow_event, enqueue_job, sql_one
from tests.github import RecordingGitHub, record_call
from tests.test_coordinator import coordinator
from tests.test_review_batches import batch_for, feedback, ingest, settle
from tests.test_revision_delivery import verified_result
from tests.test_revision_recovery import accept
from tests.test_revision_recovery import (
    pending_revision as pending_revision,  # noqa: PLC0414 - fixture re-export
)
from tests.test_revision_recovery import (
    revision_resources as revision_resources,  # noqa: PLC0414 - fixture re-export
)
from tests.test_workflow_transactions import accepted_coding
from tests.webhook_fixtures import DeliveryFixture
from tests.worker_fixtures import server_callbacks
from tests.workspace_fixtures import register_worker, report_settled


@pytest.fixture
def lifecycle_flow(store, review_flow, clock):
    delivery = store.attempts.get_delivery(review_flow.id)
    delivery.head_sha, delivery.base_branch = "b" * 40, "main"
    store.attempts.update_delivery(delivery)
    return review_flow, clock


class GitHub(RecordingGitHub):
    def __init__(self, flow, state="closed", **updates):
        super().__init__()
        self.remote = gh.PullRequest(title="PR", body="",
            repo=flow.repo, number=17, state=state, merged=False, head_branch=f"flow/{flow.id}",
            head_sha="b" * 40, base_branch="main", base_sha="a" * 40, head_repository=flow.repo,
        ).model_copy(update=updates)
        self.before_return = None
        self.calls = 0

@pytest.fixture
def lifecycle_resources(recording_resources, monkeypatch):
    async def refetch(pr):
        state = record_call(pr.repository, "fetch_pull_request", number=pr.number)
        state.calls += 1
        if state.before_return:
            state.before_return()
        return gh.PullRequest(pr.repository, **state.remote.model_dump(exclude_unset=True))

    async def fetch_ref(installation, full_name, branch, *, retry_transient=False):
        state = record_call(gh.Repository(installation, full_name), "fetch_ref", branch=branch)
        return gh.RemoteRef(branch=branch, sha=state.remote.head_sha)

    monkeypatch.setattr(gh.PullRequest, "refetch", refetch)
    monkeypatch.setattr(repo_api, "fetch_ref", fetch_ref)


async def check(store, flow, github):
    store.reconcile.hint(flow.id)
    await PullRequestService(
        github,
        ControlService(
            database=store.database,
        ),
        database=store.database,
    ).handle(store.reconcile.get(flow.id))


@pytest.mark.parametrize("started", [False, True])
async def test_closed_binding_waits_for_started_executor_stop_before_reuse(
    store, lifecycle_flow, started, lifecycle_resources
):
    flow, clock = lifecycle_flow
    register_worker(store, "worker", repo=flow.repo, epoch="old-epoch")
    enqueue_job(store, flow.id, models.JobKind.INITIAL)
    job = JobSchedulingService(store.database).assign_job("worker", "token", "old-epoch")
    if started:
        assert store.assignments.start_assignment(job.id, flow.current_attempt_id, "worker", "token", "old-epoch")
    else:
        assert store.assignments.requeue_assignment(job.id, "worker", "token", "old-epoch")
    await check(store, flow, GitHub(flow, "closed"))
    store.workers.worker_disconnected("worker", "offline while PR paused", "old-epoch")
    clock.now += timedelta(seconds=601)
    store.assignments.sweep_expired_assignments()
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow(flow.id).archive_reason is models.ArchiveReason.ABANDONED
    register_worker(store, "worker", repo=flow.repo, epoch="new-epoch")
    if started:
        assert store.flows.get_flow_execution(flow.id).released_at is None
        stop, = store.stops.pending_for_worker("worker")
        assert store.stops.confirm(
            "worker",
            ExecutionStopped(
                **stop.fence().model_dump(),
                execution_nonce="owned",
            ),
            "new-epoch",
        )
        report_settled(store, stop.job_id, epoch="new-epoch", stopped=True)
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    await check(store, flow, GitHub(flow, "open"))
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED


async def test_closed_missing_journal_preserves_late_result_and_reopen(store, pending_revision, monkeypatch, server_runtime):
    flow, job, task, github, subject = pending_revision
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        pause_delivery(tx.attempts.get_delivery(flow.id), attempts=tx.attempts, assignments=tx.assignments)
    store.workers.worker_disconnected("worker-a", "disconnected during closed PR", "epoch")
    register_worker(store, "worker-a", repo=flow.repo, epoch="restart")
    runtime = server_runtime(github=github, clock=store.now)
    handler = server_callbacks(runtime, "worker-a", "restart")
    # Missing journal is not proof of execution failure: its original result may still arrive.
    recovery = handler.recovery
    recovery.build_ledger()
    await recovery.reconcile([], final=True)
    assert job.id in {entry.job_id for entry in recovery.pending()}
    assert store.jobs.get_job(job.id).result_received_at is None
    assert store.jobs.get_job(job.id).state is models.JobState.RUNNING
    assert store.flows.get_flow_execution(flow.id).released_at is None

    assert store.assignments.resume_assignment(job.id, "worker-a", "token", "restart")
    message = Succeeded(job_id=job.id, assignment_token="token", result=verified_result(task))
    assert (
        store.assignments.record_assignment_result(job.id, "worker-a", "token", "restart", message)
        == "pending"
    )
    assert await subject.results.apply(job.id) is models.JobState.DONE
    remote = GitHub(flow, "open", head_branch=task.branch, head_sha=task.previous_head_sha)
    async def reopened(pr):
        record_call(pr.repository, "fetch_pull_request", number=pr.number)
        return gh.PullRequest(pr.repository, **remote.remote.model_dump(exclude_unset=True))

    monkeypatch.setattr(gh.PullRequest, "refetch", reopened)
    await check(store, flow, github)
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.OPEN
    assert store.flows.get_flow_execution(flow.id).released_at is None


@pytest.mark.parametrize("recovery", ["explicit", "lease", "restart"])
async def test_reopen_retires_unstarted_jobs_requeued_after_pause(store, lifecycle_flow, recovery, lifecycle_resources):
    flow, clock = lifecycle_flow
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    initial = enqueue_job(store, flow.id, models.JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker", "initial", "epoch") is not None
    assert store.assignments.finish_assignment(initial.id, "worker", "initial", models.JobState.DONE, "epoch")
    report_settled(store, initial.id, epoch="epoch")
    ingest(store, flow, feedback(clock, signal="request_changes"))
    clock.now += timedelta(seconds=76)
    old = settle(store)[0]
    # This regression concerns a remote coding preparation surviving a PR pause.
    assert JobSchedulingService(store.database).assign_job("worker", "token", "epoch").id == old.id
    await check(store, flow, GitHub(flow, "closed"))
    if recovery == "explicit":
        store.assignments.requeue_assignment(old.id, "worker", "token", "epoch")
    elif recovery == "lease":
        clock.now += timedelta(seconds=61)
        store.assignments.sweep_expired_assignments()
    else:
        store.workers.recover_abandoned_assignments()
        clock.now += timedelta(seconds=61)
        store.assignments.sweep_expired_assignments()
    assert store.jobs.get_job(old.id).state is models.JobState.FAILED
    await check(store, flow, GitHub(flow, "open"))
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.jobs.get_job(old.id).state is models.JobState.FAILED
    assert settle(store) == []
    register_worker(store, "worker", repo=flow.repo, epoch="new")
    assert store.reviews.pending_triage() == []


async def test_lifecycle_hint_during_query_schedules_a_fresh_observation(store, service, lifecycle_flow, lifecycle_resources):
    flow, _ = lifecycle_flow
    github = GitHub(flow, "closed")
    github.before_return = lambda: store.reconcile.hint(flow.id)
    await check(store, flow, github)
    assert store.reconcile.get(flow.id).next_at <= store.now()
    github.before_return = None
    github.remote = github.remote.model_copy(update={"state": "open"})
    await PullRequestService(
        github,
        service,
        database=store.database,
    ).handle(store.reconcile.get(flow.id))
    assert (
        github.calls == 2 and store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    )
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED


async def test_close_retires_queued_work_and_keeps_running_executor_slot(store, service, lifecycle_flow, lifecycle_resources):
    flow, _ = lifecycle_flow
    enqueue_job(store, flow.id, models.JobKind.INITIAL)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    running = JobSchedulingService(store.database).assign_job("worker", "token", "epoch")
    assert store.assignments.start_assignment(
        running.id, flow.current_attempt_id, "worker", "token", "epoch"
    )
    queued = enqueue_job(store, flow.id, models.JobKind.CODING)
    github = GitHub(flow)
    await check(store, flow, github)
    version = store.attempts.get_delivery(flow.id).version
    await check(store, flow, github)
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.attempts.get_delivery(flow.id).version == version
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.jobs.get_job(running.id).state is models.JobState.RUNNING
    assert store.jobs.get_job(queued.id).state is models.JobState.FAILED
    assert await coordinator(store, github).prepare(queued) is models.JobState.DONE
    assert all(job.kind is not models.JobKind.ARCHIVE for job in store.jobs.list_jobs(flow.id))
    with pytest.raises(ValueError, match="explicit resume"):
        service.retry(flow)


async def test_closed_pr_http_observation_replaces_awaiting_review_in_console(store, lifecycle_flow, tmp_path, monkeypatch):
    import httpx
    from githubkit import GitHub as SDK

    from app.github import GitHubApp
    from app.persistence.console import ConsoleStore
    from tests.github import github_settings as settings
    from tests.github import install_client

    # Exercise real REST decoding and PostgreSQL projection together, not a resource refetch fake.
    flow, _ = lifecycle_flow
    console = ConsoleStore(store.database)
    assert console.detail(flow.id).action == "awaiting_review"
    payload = {
        "number": 17, "state": "closed", "title": "PR", "body": None,
        "head": {"ref": f"flow/{flow.id}", "sha": "b" * 40, "repo": {"full_name": flow.repo}},
        "base": {"ref": "main", "sha": "a" * 40, "repo": {"full_name": flow.repo}},
        "merged": False, "merged_at": None, "merge_commit_sha": "c" * 40,
    }
    sdk = SDK("test-token", auto_retry=None, async_transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=payload),
    ))
    install_client(monkeypatch, lambda _, **kwargs: sdk)
    await check(store, flow, GitHubApp(settings(tmp_path)))
    assert store.reconcile.get(flow.id).failures == 0
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    detail = console.detail(flow.id)
    assert (
        detail.lifecycle is models.FlowState.ARCHIVED and detail.archive_reason is models.ArchiveReason.ABANDONED
    )
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert not store.jobs.list_jobs(flow.id)


async def test_reopening_closed_pr_leaves_cancelled_feedback_inactive(
    store, lifecycle_flow, lifecycle_resources
):
    flow, clock = lifecycle_flow
    ingest(store, flow, feedback(clock, signal="request_changes", submitted=True))
    clock.now += timedelta(seconds=76)
    old = settle(store)[0]
    await check(store, flow, GitHub(flow))
    assert batch_for(store, old).state is BatchState.CANCELLED
    # Closed PRs still retain genuine edits, but never dispatch work.
    clock.now += timedelta(seconds=1)
    ingest(store, flow, feedback(clock, body="Edited while closed"), "closed-edit")
    assert settle(store) == []
    await check(store, flow, GitHub(flow, "open"))
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert settle(store) == []
    assert batch_for(store, old).state is BatchState.CANCELLED


async def test_reopen_waits_for_old_executor_and_pending_result(store, lifecycle_flow, lifecycle_resources):
    flow, _ = lifecycle_flow
    enqueue_job(store, flow.id, models.JobKind.INITIAL)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    job = JobSchedulingService(store.database).assign_job("worker", "token", "epoch")
    assert store.assignments.start_assignment(
        job.id, flow.current_attempt_id, "worker", "token", "epoch"
    )
    await check(store, flow, GitHub(flow))
    await check(store, flow, GitHub(flow, "open"))
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is None


@pytest.mark.parametrize("changed", [{"head_sha": "c" * 40}, {"base_branch": "other"}])
async def test_external_updates_keep_original_delivery_open(store, lifecycle_flow, changed, lifecycle_resources):
    # A collaborator can advance/rewrite the source branch without retiring the Flow's work.
    flow, _ = lifecycle_flow
    previous = store.attempts.get_delivery(flow.id)
    await check(store, flow, GitHub(flow, "open", **changed))
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery == previous
    assert delivery.state is models.DeliveryState.OPEN and delivery.head_sha == "b" * 40
    assert store.flows.get_flow(flow.id).state is models.FlowState.REVIEW
    await check(store, flow, GitHub(flow, "open", **changed))
    assert store.attempts.get_delivery(flow.id) == previous
    assert store.reconcile.get(flow.id).failures == 0


async def test_external_update_cannot_replace_source_branch(store, lifecycle_flow, lifecycle_resources):
    flow, _ = lifecycle_flow
    await check(store, flow, GitHub(flow, "open", head_branch="another-branch"))
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.state is models.DeliveryState.CLOSED
    assert delivery.branch == f"flow/{flow.id}" and delivery.head_sha == "b" * 40
    assert store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED


@pytest.mark.parametrize("state", [models.FlowState.BLOCKED, models.FlowState.ARCHIVED])
async def test_reopen_never_reactivates_blocked_or_archived_flow(
    store, lifecycle_flow, state, lifecycle_resources
):
    flow, _ = lifecycle_flow
    if state is models.FlowState.ARCHIVED:
        await check(store, flow, GitHub(flow))
        assert ActivityStore(store.database).archived(flow.id, flow.current_attempt_id) is not None
    else:
        flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
        delivery = store.attempts.get_delivery(flow.id)
        pause_delivery(delivery, attempts=store.attempts, assignments=store.assignments)
    await check(store, flow, GitHub(flow, "open"))
    assert store.flows.get_flow(flow.id).state is state
    assert store.attempts.get_delivery(flow.id).state is (
        models.DeliveryState.OPEN if state is models.FlowState.BLOCKED else models.DeliveryState.CLOSED
    )
    assert settle(store) == []


@pytest.mark.parametrize("action", ["closed", "reopened", "synchronize"])
async def test_pr_lifecycle_webhooks_request_remote_confirmation(
    store, service, lifecycle_flow, action
):
    flow, _ = lifecycle_flow
    router = DeliveryFixture(
        service,
        SimpleNamespace(),
        bot_login="agentflow[bot]",
        database=store.database,
    )
    payload = {
        "action": action,
        "repository": {"full_name": flow.repo},
        "installation": {"id": flow.installation_id},
        "pull_request": {"number": 17, "merged": False},
    }
    router.dispatch(normalize_webhook("pull_request", "hint", payload))
    router.dispatch(normalize_webhook("pull_request", "hint", payload))
    assert store.webhooks.event_seen("hint")
    assert store.reconcile.get(flow.id).pending
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.OPEN
    assert store.flows.get_flow(flow.id).state is models.FlowState.REVIEW


def test_late_pr_merge_records_only_its_original_attempt(store, service, lifecycle_flow):
    # A's PR was merged before abandonment, but GitHub delivered that event after B opened PR 29.
    flow, clock = lifecycle_flow
    service.cancel(flow)
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    current = store.attempts.get_current_attempt(resumed).delivery
    assert current is not None and current.pr_number is None
    current.pr_number, current.state = 29, models.DeliveryState.OPEN
    store.attempts.update_delivery(current)
    payload = {
        "action": "closed", "repository": {"full_name": flow.repo},
        "installation": {"id": flow.installation_id},
        "pull_request": {"number": 17, "merged": True, "merged_at": (clock.now - timedelta(seconds=3)).isoformat(),
                         "merge_commit_sha": "a" * 40},
    }
    router = DeliveryFixture(service, SimpleNamespace(), bot_login="agentflow[bot]", database=store.database)
    jobs = store.jobs.list_jobs(flow.id)
    for receipt in ("merge", "redelivered"):
        router.dispatch(normalize_webhook("pull_request", receipt, payload))
    original = store.attempts.get_current_attempt(flow).delivery
    assert original.state is models.DeliveryState.MERGED and original.pr_number == 17
    facts = [item.kind for item in ActivityStore(store.database).history(flow.id, flow.required_attempt_id)]
    assert facts.count("merge") == facts.count("archive_correction") == 1
    assert store.flows.get_flow(flow.id) == resumed
    assert store.attempts.get_delivery(flow.id) == current
    assert store.jobs.list_jobs(flow.id) == jobs


async def test_close_during_capability_preparation_never_dispatches(store, pending_revision, monkeypatch, server_runtime):
    flow, job, _, github, _subject = pending_revision
    original = gh.Installation.create_push_capability

    async def close_before_return(installation, full_name):
        secret = await original(installation, full_name)
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            pause_delivery(
                tx.attempts.get_delivery(flow.id), attempts=tx.attempts, assignments=tx.assignments
            )
        return secret

    monkeypatch.setattr(gh.Installation, "create_push_capability", close_before_return)
    runtime = server_runtime(github=github, clock=store.now)
    handler = server_callbacks(runtime, "worker-a", "epoch")
    prepared = await handler.coordinator.initialize_execution(job, "worker-a", "token", "epoch")
    assert prepared is models.JobState.DONE
    assert store.jobs.get_job(job.id).started_at is None
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_inflight_revision_is_acknowledged_without_reopening_closed_delivery(
    store, pending_revision, monkeypatch
):
    flow, job, task, github, subject = pending_revision
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    subject.mark_started(job, "worker-a")
    github.sha = "revision"
    remote = GitHub(flow, head_sha="revision")
    async def observe_remote(pr):
        record_call(pr.repository, "fetch_pull_request", number=pr.number)
        return gh.PullRequest(pr.repository, **remote.remote.model_dump(exclude_unset=True))

    with monkeypatch.context() as patch:
        patch.setattr(gh.PullRequest, "refetch", observe_remote)
        await check(store, flow, remote)
    result = verified_result(task, commit_sha="revision", remote_sha="revision")
    assert accept(store, job, result) == "pending"
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    assert github.comments == [] and github.review_requests == []
    assert len(store.reviews.pending(flow.id)) == 1
    remote.remote = remote.remote.model_copy(update={"state": "open"})
    monkeypatch.setattr(gh.PullRequest, "refetch", observe_remote)
    await check(store, flow, github)
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.attempts.get_delivery(flow.id).head_sha == "baseline"
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert settle(store) == []


async def test_close_after_comment_dispatch_recovers_only_the_existing_marker(store, monkeypatch, recording_resources):
    job, result = accepted_coding(store)
    flow = store.flows.get_flow(job.flow_id)
    github = GitHub(flow, state="open", head_sha=result.commit_sha, base_branch="trunk")
    github.pull_request = github.remote
    pending = store.reviews.pending(job.flow_id)
    assert pending
    original = gh.Issue.comment

    async def close_and_lose_response(issue, body):
        await original(issue, body)
        with store.transaction() as tx:
            tx.lock_workflow(job.flow_id)
            pause_delivery(
                tx.attempts.get_delivery(job.flow_id), attempts=tx.attempts, assignments=tx.assignments
            )
        raise gh.GitHubError(gh.GitHubErrorKind.TRANSIENT, "comment")

    monkeypatch.setattr(gh.Issue, "comment", close_and_lose_response)
    subject = coordinator(store, github)
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    future = store.now() + timedelta(seconds=300)
    monkeypatch.setattr(store._db, "_clock", lambda: future)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert len(github.comments) == 1
    assert "修订交付" in github.comments[0]
    assert store.reviews.pending(job.flow_id) == pending
    assert [j.id for j in store.jobs.list_jobs(job.flow_id) if j.kind is models.JobKind.CODING] == [job.id]


async def test_initial_close_before_final_commit_keeps_identity_without_authorizing_reopen(
    store, service, recording_resources
):
    flow = service.create_flow("owner/repo", 8, 42)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    from tests.test_coordinator import claim_coding

    github = RecordingGitHub()
    github.refs = {}
    job = await claim_coding(store, coordinator(store, github), worker="worker")
    attempt = store.attempts.get_current_attempt(flow)
    delivery = store.attempts.get_delivery(flow.id)
    delivery.state, delivery.head_sha, delivery.base_branch = models.DeliveryState.OPENING, "abc123", "trunk"
    delivery.title, delivery.body = "Title", "Body\n\nCloses #8"
    store.attempts.update_delivery(delivery)
    prepared = PreparedDelivery(status="prepared", head_sha="abc123", delivery_version=delivery.version)
    store.tool_calls.reserve(call_id="initial", flow_id=flow.id, attempt_id=attempt.id,
                           job_id=job.id, name="flow.open_pr", arguments={"title": "Title", "body": "Body"})
    store.tool_calls.complete("initial", prepared)
    assert store.assignments.start_assignment(job.id, attempt.id, "worker", "token", "epoch")
    result = CodingResult(session_id="session-1", last_message="done", exit_code=0,
        output=models.CodingOutput(summary="done", addressed=[], deferred=[]), branch=delivery.branch, commit_sha="abc123", remote_sha="abc123",
        delivery_receipt=prepared)
    terminal = Succeeded(job_id=job.id, assignment_token="token", result=result)
    assert (
        store.assignments.record_assignment_result(job.id, "worker", "token", "epoch", terminal)
        == "pending"
    )
    github = RecordingGitHub()
    github.pull_request = gh.PullRequest(number=17, state="closed", head_branch=delivery.branch,
                                              head_sha="abc123", base_branch="trunk")
    subject = coordinator(store, github)
    assert await subject.results.apply(job.id) is models.JobState.DONE
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.attempts.get_delivery(flow.id).pr_number == 17
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert github.opened == github.labels == github.review_requests == []
    github.pull_request = github.pull_request.model_copy(update={"state": "open"})
    await check(store, flow, github)
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.CLOSED
    assert store.flows.get_flow(flow.id).archive_reason is models.ArchiveReason.ABANDONED
    assert store.attempts.get_current_attempt(flow).codex_session_id is None


async def test_close_retires_unstarted_assignment_once(store, lifecycle_flow, lifecycle_resources, monkeypatch):
    flow, _ = lifecycle_flow
    enqueue_job(store, flow.id, models.JobKind.INITIAL)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    assigned = JobSchedulingService(store.database).assign_job("worker", "token", "epoch")
    retired = []
    original = AssignmentStore.retire_queued_work

    def retire(self, flow_id, **kwargs):
        retired.append(flow_id)
        original(self, flow_id, **kwargs)

    monkeypatch.setattr(AssignmentStore, "retire_queued_work", retire)
    await check(store, flow, GitHub(flow))
    assert retired == [flow.id]
    assert store.jobs.get_job(assigned.id).state is models.JobState.FAILED
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED


def test_close_and_queued_retirement_roll_back_together(store, lifecycle_flow, monkeypatch):
    flow, _ = lifecycle_flow
    queued = enqueue_job(store, flow.id, models.JobKind.INITIAL)

    def fail(*args, **kwargs):
        raise RuntimeError("before commit")

    monkeypatch.setattr(AssignmentStore, "retire_queued_work", fail)
    with pytest.raises(RuntimeError), store.transaction() as tx:
        tx.lock_workflow(flow.id)
        pause_delivery(tx.attempts.get_delivery(flow.id), attempts=tx.attempts, assignments=tx.assignments)
    assert store.attempts.get_delivery(flow.id).state is models.DeliveryState.OPEN
    assert store.jobs.get_job(queued.id).state is models.JobState.QUEUED


def test_query_hints_cannot_bypass_a_rate_limit_deadline(store, lifecycle_flow):
    flow, _ = lifecycle_flow
    store.reconcile.hint(flow.id)
    store.reconcile.failed(flow.id, 600, "rate_limited")
    deadline = store.reconcile.get(flow.id).next_at
    store.reconcile.hint(flow.id)
    assert store.reconcile.get(flow.id).next_at == deadline


@pytest.mark.parametrize("outcome", [BatchState.COMPLETED, BatchState.WAITING])
async def test_reopen_retained_signals_stay_retired_across_batches_and_restart(
    store, lifecycle_flow, outcome, lifecycle_resources,
):
    flow, clock = lifecycle_flow
    # A backlog larger than one bounded batch must stay inert after close/reopen,
    # regardless of whether the first discussion completed or awaited clarification.
    for index in range(MAX_DISCUSSIONS + 1):
        ingest(store, flow, feedback(clock, github_id=1000 + index), f"old-{index}")
    clock.now += timedelta(seconds=76)
    first = settle(store)[0]
    assert first.job_id is None
    batch = batch_for(store, first)
    assert len(batch.feedback) == MAX_DISCUSSIONS
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        tx.reviews.relayed(batch_for(tx, first))
        consumed = ([FeedbackRef(item_id=f.item_id, version=f.version) for f in batch.feedback]
                    if outcome is BatchState.COMPLETED else [])
        tx.reviews.complete(batch.id, outcome, consumed)
    await check(store, flow, GitHub(flow))
    await check(store, flow, GitHub(flow, "open"))
    archived = ActivityStore(store.database).archived(flow.id, flow.current_attempt_id)
    assert archived is not None and archived.metadata["archive_reason"] == "abandoned"
    assert settle(store) == []

    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        assert settle(restarted) == []
        assert restarted.jobs.list_jobs(flow.id) == []
        assert ActivityStore(restarted.database).archived(flow.id, flow.current_attempt_id) == archived


@pytest.mark.parametrize("new_kind", ["new_review", "edited_version"])
async def test_reopen_rejects_duplicate_and_new_authorization_for_archived_attempt(
    store,
    lifecycle_flow,
    new_kind,
    lifecycle_resources,
):
    flow, clock = lifecycle_flow
    old = feedback(clock, signal="request_changes", submitted=True)
    ingest(store, flow, old)
    await check(store, flow, GitHub(flow))
    await check(store, flow, GitHub(flow, "open"))
    # A duplicate webhook or a poll of unchanged content must not revive old authority.
    assert not ingest(store, flow, old, "duplicate")
    row = sql_one(store, "SELECT content,consumed_at,relayed_at FROM review_versions")
    assert row["content"]["body"] == old.body
    assert row["consumed_at"] is None and row["relayed_at"] is None
    assert settle(store) == []

    clock.now += timedelta(seconds=1)
    new = feedback(clock, github_id=102 if new_kind == "new_review" else 101,
                   body="A new requested change", signal="request_changes", submitted=True)
    assert not ingest(store, flow, new, "new-signal")
    clock.now += timedelta(seconds=76)
    assert settle(store) == []
    # Repeated lifecycle observations still grant no new attempt or coding authority.
    await check(store, flow, GitHub(flow))
    await check(store, flow, GitHub(flow, "open"))
    assert settle(store) == []
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow(flow.id).current_attempt_id == flow.current_attempt_id
    assert store.jobs.list_jobs(flow.id) == []


async def test_empty_reopen_batch_does_not_restore_retired_review_authorization(
    store, lifecycle_flow, lifecycle_resources,
):
    flow, clock = lifecycle_flow
    ingest(store, flow, feedback(clock, body="", signal="request_changes", submitted=True))
    await check(store, flow, GitHub(flow))
    await check(store, flow, GitHub(flow, "open"))
    assert settle(store) == []
    clock.now += timedelta(seconds=1)
    assert not ingest(store, flow, feedback(clock, github_id=102), "new-discussion")
    clock.now += timedelta(seconds=76)
    assert settle(store) == []
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED
