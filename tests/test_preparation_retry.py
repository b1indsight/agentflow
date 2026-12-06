"""Only proven un-dispatched read preparation may retry on the original binding."""

import asyncio
from datetime import timedelta
from unittest.mock import Mock

import pytest

from app.contracts.protocol import Assignment, Failed, RevisionTask, call_header
from app.contracts.receipts import decode_result_inbox
from app.controler.workers.assignment_source import AssignmentSource
from app.controler.workflow.lifecycle import pause_delivery
from app.controler.workflow.preparation import PreparationStale
from app.domain.models import JobKind, JobState
from app.github import GitHubError, GitHubErrorKind, Installation, PullRequest
from app.persistence.assignments import AssignmentStore
from tests.flow_fixtures import enqueue_job
from tests.test_revision_recovery import (
    pending_revision as pending_revision,  # noqa: PLC0414 - fixture re-export
)
from tests.test_revision_recovery import revision_resources as revision_resources  # noqa: PLC0414
from tests.test_worker_session import _assignment
from tests.worker_fixtures import server_callbacks
from tests.workspace_fixtures import register_worker


async def test_ready_successor_keeps_lease_while_waiting_for_fifo_head():
    # A slow preparation in another Flow can occupy the head for longer than a lease.
    coordinator = Mock()
    source = AssignmentSource(coordinator, "worker", "epoch", 15, Mock(), Mock())
    loop = asyncio.get_running_loop()
    for job_id in (1, 2):
        args = _assignment(job_id=job_id, flow_id=job_id)
        job = Mock(id=job_id, flow_id=job_id, workspace=args.workspace, generation=args.generation)
        source.pending[str(job_id)] = job, str(job_id), loop.create_future()

    def complete(job_id):
        job, _, future = source.pending[str(job_id)]
        future.set_result(Assignment(**call_header(), method="worker.execute",
                                     arguments=_assignment(job_id=job.id, flow_id=job.flow_id)))

    source.stops = Mock()
    complete(2)
    retired = loop.create_future()
    retired.set_result(JobState.DONE)
    source.pending["retired"] = Mock(id=3), "retired", retired
    coordinator.assignments.finish_assignment.return_value = False
    assert not list(source.ready(lambda _: False))
    coordinator.assignments.heartbeat_assignment.assert_called_once_with(2, "worker", "2", "epoch")
    source.stops.authorize_dispatch.assert_not_called()
    coordinator.assignments.finish_assignment.assert_called_once_with(3, "worker", "retired", JobState.DONE, "epoch")
    assert source.renew_waiting_at is not None
    complete(1)
    assert [job.id for job, _ in source.ready(lambda _: False)] == [1, 2]


@pytest.fixture
def preparation(store, pending_revision, server_runtime):
    _, _, _, github, _ = pending_revision
    runtime = server_runtime(github=github, clock=store.now)
    return server_callbacks(runtime, "worker-a", "epoch").assignment_source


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
                    tx.attempts.get_delivery(flow.id), attempts=tx.attempts, assignments=tx.assignments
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
    preparing = asyncio.create_task(preparation.prepare(job, "token"))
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
    flow, job, task, github, _subject = pending_revision
    github.fail_next_read(GitHubErrorKind.TRANSIENT, status_code=503)
    prepared = await preparation.prepare(job, "token")
    assert prepared is JobState.QUEUED
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_failures == 1 and pending.prepare_next_at > store.now()
    assert pending.state is JobState.QUEUED and pending.result_received_at is None
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.assignments.assign_job("worker-a", "too-early", "epoch") is None
    future = pending.prepare_next_at + timedelta(seconds=1)
    monkeypatch.setattr(store._db, "_clock", lambda: future)
    retry = store.assignments.assign_job("worker-a", "retry", "epoch")
    prepared = await preparation.prepare(retry, "retry")
    assert (
        isinstance(prepared, Assignment)
        and isinstance(prepared.arguments.task, RevisionTask)
        and prepared.arguments.secret is not None
    )
    assert prepared.arguments.secret.push.repository == prepared.arguments.task.repo
    assert "connection_epoch" not in prepared.arguments.model_dump()
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).prepare_first_failed_at is None


async def test_retry_after_and_count_survive_restart(store, pending_revision, preparation, server_runtime):
    _, job, _, github, _subject = pending_revision
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after="120")
    await preparation.prepare(job, "token")
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_next_at >= pending.prepare_first_failed_at + timedelta(seconds=120)
    restarted = server_runtime(
        github=github, clock=lambda: pending.prepare_next_at + timedelta(seconds=1),
    )
    retry = restarted.assignments.assign_job("worker-a", "retry", "epoch")
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after="120")
    await server_callbacks(restarted, "worker-a", "epoch").assignment_source.prepare(retry, "retry")
    again = store.jobs.get_job(job.id)
    assert again.prepare_failures == 2
    assert again.prepare_first_failed_at == pending.prepare_first_failed_at




@pytest.mark.parametrize("maximum,header", [(1, None), (5, "901")])
async def test_failure_or_time_budget_stops_without_early_retry(store, pending_revision, maximum, header, preparation):
    _, job, _, github, _subject = pending_revision
    preparation.coordinator.settings.prepare_max_failures = maximum
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after=header)
    prepared = await preparation.prepare(job, "token")
    assert prepared is JobState.FAILED
    failed = store.jobs.get_job(job.id)
    assert failed.result_applied_at is not None and failed.prepare_next_at is None
    assert "budget" in failed.last_error or "window" in failed.last_error
    assert "get_pull_request" in failed.prepare_last_error and "rate_limited" in failed.prepare_last_error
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

    async def close(pr):
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            pause_delivery(
                tx.attempts.get_delivery(flow.id), attempts=tx.attempts, assignments=tx.assignments
            )
        raise GitHubError(GitHubErrorKind.TRANSIENT, "get_pull_request")

    monkeypatch.setattr(PullRequest, "refetch", close)
    prepared = await preparation.prepare(job, "token")
    assert prepared is JobState.DONE
    assert store.jobs.get_job(job.id).prepare_next_at is None
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_capability_signing_failure_never_enters_the_read_retry_budget(store, pending_revision, monkeypatch, preparation):
    _, job, _, _github, _subject = pending_revision

    async def fail(installation, full_name):
        raise GitHubError(GitHubErrorKind.TRANSIENT, "create_push_capability")

    monkeypatch.setattr(Installation, "create_push_capability", fail)
    prepared = await preparation.prepare(job, "token")
    assert prepared is JobState.FAILED
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).state is JobState.FAILED


async def test_expired_window_stops_before_another_github_request(store, pending_revision, monkeypatch, preparation):
    _, job, _, github, _subject = pending_revision
    reads = github.reads
    github.fail_next_read(GitHubErrorKind.TRANSIENT)
    await preparation.prepare(job, "token")
    first = store.jobs.get_job(job.id).prepare_first_failed_at
    monkeypatch.setattr(store._db, "_clock", lambda: first + timedelta(seconds=901))
    retry = store.assignments.assign_job("worker-a", "expired", "epoch")
    prepared = await preparation.prepare(retry, "expired")
    assert prepared is JobState.FAILED and github.reads == reads + 1
    assert store.jobs.get_job(job.id).prepare_failures == 1
    assert "get_pull_request" in store.jobs.get_job(job.id).prepare_last_error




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

    async def slow(pr):
        await asyncio.Event().wait()

    monkeypatch.setattr(PullRequest, "refetch", slow)
    prepared = await preparation.prepare(retry, "slow")
    assert prepared is JobState.FAILED
    assert "window" in store.jobs.get_job(job.id).last_error
