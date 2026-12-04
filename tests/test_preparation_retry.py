"""Only proven un-dispatched read preparation may retry on the original binding."""

import asyncio
from datetime import timedelta

import pytest

from app.contracts.protocol import AssignmentArguments, Failed, RevisionTask
from app.contracts.receipts import decode_result_inbox
from app.controler.workflow.lifecycle import pause_delivery
from app.controler.workflow.preparation import PreparationStale
from app.domain.models import JobKind, JobState
from app.github import GitHubError, GitHubErrorKind, Installation
from app.github import repositories as repo_api
from app.persistence.assignments import AssignmentStore
from tests.flow_fixtures import enqueue_job
from tests.test_revision_recovery import (
    pending_revision as pending_revision,  # noqa: PLC0414 - fixture re-export
)
from tests.test_revision_recovery import revision_resources as revision_resources  # noqa: PLC0414
from tests.worker_fixtures import server_callbacks
from tests.workspace_fixtures import register_worker


@pytest.fixture
def preparation(store, pending_revision, server_runtime):
    _, _, _, github, _ = pending_revision
    runtime = server_runtime(github=github, clock=store.now)
    return server_callbacks(runtime, "worker-a", "epoch")


@pytest.mark.parametrize("change,signing_fails", [
    ("merged", False), ("closed", True),
    ("epoch", False), ("epoch", True),
])
async def test_coordinator_rechecks_after_capability_io(store, pending_revision, monkeypatch, change, signing_fails):
    # Webhooks or a new connection can retire an assignment while signing is in flight.
    flow, job, _task, _github, subject = pending_revision
    original = Installation.create_push_capability

    async def changed(installation, full_name):
        capability = await original(installation, full_name)
        if change == "closed":
            with store.transaction() as tx:
                tx.lock_workflow(flow.id)
                pause_delivery(
                    tx.deliveries.get_delivery(flow.id), deliveries=tx.deliveries, assignments=tx.assignments
                )
        elif change == "merged":
            with store.connection() as connection:
                connection.execute("UPDATE flows SET delivery_state='merged' WHERE id=%s", (flow.id,))
        else:
            register_worker(store, "worker-a", repo=flow.repo, epoch="new-epoch")
        if signing_fails:
            raise GitHubError(GitHubErrorKind.TRANSIENT, "create_push_capability")
        return capability

    monkeypatch.setattr(Installation, "create_push_capability", changed)
    if change == "epoch":
        with pytest.raises(PreparationStale):
            await subject.prepare_for_assignment(job, "worker-a", "token", "epoch")
        assert store.jobs.get_job(job.id).result_received_at is None
    else:
        prepared = await subject.prepare_for_assignment(job, "worker-a", "token", "epoch")
        assert prepared is JobState.FAILED
    assert store.jobs.get_job(job.id).prepare_failures == 0


async def test_cancelling_preparation_joins_capability_io(store, pending_revision, monkeypatch, preparation):
    # Disconnect cleanup must wait for the signer to stop before releasing the connection.
    _, job, _, _github, _subject = pending_revision
    entered, cleaning, release, ended = (asyncio.Event() for _ in range(4))

    async def blocked(installation, full_name):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            ended.set()

    monkeypatch.setattr(Installation, "create_push_capability", blocked)
    preparing = asyncio.create_task(preparation._prepare_assignment(job, "token"))
    await entered.wait()
    preparing.cancel()
    try:
        await cleaning.wait()
        assert not preparing.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await preparing
    assert ended.is_set()
    assert store.jobs.get_job(job.id).result_received_at is None


async def test_transient_read_requeues_and_recovers_without_a_revision_cycle(store, pending_revision, monkeypatch, preparation):
    flow, job, task, _github, _subject = pending_revision
    original = repo_api.fetch_ref

    async def unavailable(installation, full_name, branch, *, retry_transient=False):
        raise GitHubError(GitHubErrorKind.TRANSIENT, "get_ref", status_code=503)

    monkeypatch.setattr(repo_api, "fetch_ref", unavailable)
    prepared = await preparation._prepare_assignment(job, "token")
    assert prepared is JobState.QUEUED
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_failures == 1 and pending.prepare_next_at > store.now()
    assert pending.state is JobState.QUEUED and pending.result_received_at is None
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.assignments.assign_job("worker-a", "too-early", "epoch") is None
    future = pending.prepare_next_at + timedelta(seconds=1)
    monkeypatch.setattr(store._db, "_clock", lambda: future)
    monkeypatch.setattr(repo_api, "fetch_ref", original)
    retry = store.assignments.assign_job("worker-a", "retry", "epoch")
    prepared = await preparation._prepare_assignment(retry, "retry")
    assert (
        isinstance(prepared, AssignmentArguments)
        and isinstance(prepared.task, RevisionTask)
        and prepared.secret is not None
    )
    assert prepared.secret.push.repository == prepared.task.repo
    assert "connection_epoch" not in prepared.model_dump()
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).prepare_first_failed_at is None


async def test_retry_after_and_count_survive_restart(store, pending_revision, monkeypatch, preparation, server_runtime):
    _, job, _, github, _subject = pending_revision

    async def limited(installation, full_name, branch, *, retry_transient=False):
        raise GitHubError(GitHubErrorKind.RATE_LIMITED, "get_ref", retry_after="120")

    monkeypatch.setattr(repo_api, "fetch_ref", limited)
    await preparation._prepare_assignment(job, "token")
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_next_at >= pending.prepare_first_failed_at + timedelta(seconds=120)
    restarted = server_runtime(
        github=github, clock=lambda: pending.prepare_next_at + timedelta(seconds=1),
    )
    retry = restarted.assignments.assign_job("worker-a", "retry", "epoch")
    await server_callbacks(restarted, "worker-a", "epoch")._prepare_assignment(retry, "retry")
    again = store.jobs.get_job(job.id)
    assert again.prepare_failures == 2
    assert again.prepare_first_failed_at == pending.prepare_first_failed_at




@pytest.mark.parametrize("maximum,header", [(1, None), (5, "901")])
async def test_failure_or_time_budget_stops_without_early_retry(store, pending_revision, monkeypatch, maximum, header, preparation):
    _, job, _, _github, _subject = pending_revision
    preparation.coordinator.settings.prepare_max_failures = maximum

    async def unavailable(installation, full_name, branch, *, retry_transient=False):
        raise GitHubError(GitHubErrorKind.RATE_LIMITED, "get_ref", retry_after=header)

    monkeypatch.setattr(repo_api, "fetch_ref", unavailable)
    prepared = await preparation._prepare_assignment(job, "token")
    assert prepared is JobState.FAILED
    failed = store.jobs.get_job(job.id)
    assert failed.result_applied_at is not None and failed.prepare_next_at is None
    assert "budget" in failed.last_error or "window" in failed.last_error
    assert "get_ref" in failed.prepare_last_error and "rate_limited" in failed.prepare_last_error
    assert failed.prepare_last_error in failed.last_error
    inbox = decode_result_inbox(
        failed.result_payload,
        job_id=job.id,
        assignment_token=failed.assignment_token,
        result_digest=failed.result_digest,
    )
    assert inbox.source == "control" and isinstance(inbox.terminal, Failed)
    assert failed.result_payload == inbox.model_dump(mode="json")


@pytest.mark.parametrize("change", ["epoch", "token"])
def test_defer_requires_the_exact_unstarted_assignment(store, pending_revision, change):
    flow, job, _task, _, _ = pending_revision
    if change == "epoch":
        register_worker(store, "worker-a", repo=flow.repo, epoch="new-epoch")
    else:
        assert store.assignments.requeue_assignment(job.id, "worker-a", "token", "epoch")
        assert store.assignments.assign_job("worker-a", "new-token", "epoch") is not None
    result = store.assignments.defer_preparation(job.id, "worker-a", "token", "epoch",
        GitHubError(GitHubErrorKind.TRANSIENT, "get_ref"), max_failures=5, window_seconds=900)
    assert result is None
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_close_wins_over_a_read_failure(store, pending_revision, monkeypatch, preparation):
    flow, job, _, _github, _subject = pending_revision

    async def close(installation, full_name, branch, *, retry_transient=False):
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            pause_delivery(
                tx.deliveries.get_delivery(flow.id), deliveries=tx.deliveries, assignments=tx.assignments
            )
        raise GitHubError(GitHubErrorKind.TRANSIENT, "get_ref")

    monkeypatch.setattr(repo_api, "fetch_ref", close)
    prepared = await preparation._prepare_assignment(job, "token")
    assert prepared is JobState.DONE
    assert store.jobs.get_job(job.id).prepare_next_at is None
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_capability_signing_failure_never_enters_the_read_retry_budget(store, pending_revision, monkeypatch, preparation):
    _, job, _, _github, _subject = pending_revision

    async def fail(installation, full_name):
        raise GitHubError(GitHubErrorKind.TRANSIENT, "create_push_capability")

    monkeypatch.setattr(Installation, "create_push_capability", fail)
    prepared = await preparation._prepare_assignment(job, "token")
    assert prepared is JobState.FAILED
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).state is JobState.FAILED


async def test_expired_window_stops_before_another_github_request(store, pending_revision, monkeypatch, preparation):
    _, job, _, _github, _subject = pending_revision
    calls = []

    async def unavailable(installation, full_name, branch, *, retry_transient=False):
        calls.append(branch)
        raise GitHubError(GitHubErrorKind.TRANSIENT, "get_ref")

    monkeypatch.setattr(repo_api, "fetch_ref", unavailable)
    await preparation._prepare_assignment(job, "token")
    first = store.jobs.get_job(job.id).prepare_first_failed_at
    monkeypatch.setattr(store._db, "_clock", lambda: first + timedelta(seconds=901))
    retry = store.assignments.assign_job("worker-a", "expired", "epoch")
    prepared = await preparation._prepare_assignment(retry, "expired")
    assert prepared is JobState.FAILED and len(calls) == 1
    assert store.jobs.get_job(job.id).prepare_failures == 1
    assert "get_ref" in store.jobs.get_job(job.id).prepare_last_error




def test_another_worker_can_progress_while_original_binding_waits(store, pending_revision):
    flow, job, _, _, _ = pending_revision
    assert store.assignments.defer_preparation(job.id, "worker-a", "token", "epoch",
        GitHubError(GitHubErrorKind.TRANSIENT, "get_ref"), max_failures=5, window_seconds=900) is JobState.QUEUED
    other = store.flows.create_flow("owner/other", 8, 42)
    enqueue_job(store, other.id, JobKind.INITIAL)
    register_worker(store, "worker-b", repo=other.repo, epoch="other-epoch")
    assigned = store.assignments.assign_job("worker-b", "other-token", "other-epoch")
    assert assigned.flow_id == other.id
    assert store.flows.get_flow_execution(flow.id).worker_id == "worker-a"


def test_retry_budget_and_requeue_are_one_transaction(store, pending_revision, monkeypatch):
    _, job, _, _, _ = pending_revision
    original = AssignmentStore.requeue_assignment

    def crash(self, *args):
        original(self, *args)
        raise RuntimeError("before commit")

    monkeypatch.setattr(AssignmentStore, "requeue_assignment", crash)
    with pytest.raises(RuntimeError):
        store.assignments.defer_preparation(job.id, "worker-a", "token", "epoch",
            GitHubError(GitHubErrorKind.TRANSIENT, "get_ref"), max_failures=5, window_seconds=900)
    assert store.jobs.get_job(job.id).state is JobState.RUNNING
    assert store.jobs.get_job(job.id).prepare_failures == 0


async def test_a_slow_retry_read_cannot_run_beyond_the_window(store, pending_revision, monkeypatch, preparation):
    _, job, _, _github, _subject = pending_revision
    store.assignments.defer_preparation(job.id, "worker-a", "token", "epoch",
        GitHubError(GitHubErrorKind.TRANSIENT, "get_ref"), max_failures=5, window_seconds=900)
    first = store.jobs.get_job(job.id).prepare_first_failed_at
    monkeypatch.setattr(store._db, "_clock", lambda: first + timedelta(seconds=10))
    preparation.coordinator.settings.prepare_retry_window_seconds = 10.01
    retry = store.assignments.assign_job("worker-a", "slow", "epoch")

    async def slow(installation, full_name, branch, *, retry_transient=False):
        await asyncio.Event().wait()

    monkeypatch.setattr(repo_api, "fetch_ref", slow)
    prepared = await preparation._prepare_assignment(retry, "slow")
    assert prepared is JobState.FAILED
    assert "window" in store.jobs.get_job(job.id).last_error
