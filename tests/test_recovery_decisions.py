"""Recovery decisions must be applied to fresh facts in one worker-fenced transaction."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event

import psycopg
import pytest

from app.contracts.protocol.execution import ArchiveTask, ExecutionStopped, Failed
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, Job, JobKind, JobState
from app.domain.recovery_policy import decide_preparation_retry
from app.github import GitHubError, GitHubErrorKind
from app.persistence.flows import FlowStore
from tests.flow_fixtures import enqueue_job
from tests.workspace_fixtures import bind_initial, register_worker, report_settled

NOW = datetime(2026, 9, 29, tzinfo=UTC)


def expiring(store, *, started=False, kind=JobKind.CODING):
    store._db._clock = lambda: NOW
    flow = store.flows.create_flow("owner/recovery", 1, 1)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    register_worker(store, "w", repo=flow.repo, epoch="epoch")
    if kind is not JobKind.INITIAL:
        bind_initial(store, flow.id, "w", epoch="epoch")
    job = enqueue_job(store, flow.id, kind)
    assert store.assignments.assign_job("w", "token", "epoch").id == job.id
    if started:
        assert store.assignments.start_assignment(job.id, attempt.id, "w", "token", "epoch")
    with store.connection() as connection:
        connection.execute(
            "UPDATE jobs SET lease_expires_at=%s,recovery_deadline=%s WHERE id=%s",
            (NOW, NOW, job.id),
        )
    return flow, job


@pytest.mark.parametrize("receipt", ["result", "stop"])
def test_sweep_waiting_on_worker_reads_committed_receipt(store, service, monkeypatch, receipt):
    # Serve may receive a terminal/stop receipt while the sweeper waits on the
    # worker lock. Decisions must see the receipt, not the earlier timeout facts.
    flow, job = expiring(store, started=True)
    if receipt == "stop":
        service.cancel(flow)
    waiting = Event()
    execute = psycopg.Connection.execute

    def observed(connection, query, *args, **kwargs):
        if query == "SELECT worker_id,workspace FROM workers ORDER BY worker_id,workspace FOR UPDATE":
            waiting.set()
        return execute(connection, query, *args, **kwargs)

    monkeypatch.setattr(psycopg.Connection, "execute", observed)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            sweep = pool.submit(store.assignments.sweep_expired_assignments)
            assert waiting.wait(5)
            assert not sweep.done()
            if receipt == "result":
                terminal = Failed(job_id=job.id, assignment_token="token", error="executor failed")
                assert (
                    tx.assignments.record_assignment_result(job.id, "w", "token", "epoch", terminal)
                    == "pending"
                )
            else:
                stop = tx.stops.pending("w")
                assert tx.stops.confirm(
                    "w",
                    ExecutionStopped(
                        request_id=stop.request_id,
                        flow_id=flow.id,
                        job_id=job.id,
                        assignment_token="token",
                        execution_nonce="executor",
                    ),
                    "epoch",
                )
                report_settled(tx, job.id, epoch="epoch", stopped=True)
        assert sweep.result(timeout=5) == (0, 0)
    assert store.flows.get_flow(flow.id).state is (
        FlowState.RUNNING if receipt == "result" else FlowState.ARCHIVED
    )
    if receipt == "result":
        assert store.jobs.get_job(job.id).result_received_at == NOW
        assert store.flows.get_flow_execution(flow.id).released_at is None
    else:
        assert store.jobs.get_job(job.id).last_error == "execution stopped"
        assert store.flows.get_flow_execution(flow.id).released_at == NOW


def test_sweep_failure_rolls_back_prior_job_updates(store, monkeypatch):
    # A crash after requeue but before clearing its exact claim must not commit
    # only the first half of a sweep or prematurely clear the worker slot.
    flow, job = expiring(store)

    execute = psycopg.Connection.execute

    def interrupted(connection, query, *args, **kwargs):
        if query.startswith("UPDATE workers SET current_job_id=NULL"):
            raise RuntimeError("claim cleanup interrupted")
        return execute(connection, query, *args, **kwargs)

    monkeypatch.setattr(psycopg.Connection, "execute", interrupted)
    with pytest.raises(RuntimeError, match="claim cleanup interrupted"):
        store.assignments.sweep_expired_assignments()
    assert store.jobs.get_job(job.id).state is JobState.RUNNING
    assert store.jobs.get_job(job.id).assignment_token == "token"
    assert store.flows.get_flow(flow.id).state is FlowState.RUNNING
    assert any(w.current_job_id == job.id for w in store.workers.list_workspaces("w"))
    assert store.flows.get_flow_execution(flow.id).released_at is None


def preparation_retry(error, *, failures=0, first_failed=None, last_error=None):
    job = Job(id=1, flow_id=1, attempt_id=7, kind=JobKind.CODING, state=JobState.RUNNING, prepare_failures=failures,
              prepare_first_failed_at=NOW - timedelta(seconds=first_failed) if first_failed is not None else None,
              prepare_last_error=last_error)
    return decide_preparation_retry(job, error, now=NOW, max_failures=3, window_seconds=600)


def test_transient_preparation_read_backs_off_within_count_and_window():
    transient = GitHubError(GitHubErrorKind.TRANSIENT, "GET /issues")

    first = preparation_retry(transient)
    assert (first.failures, first.first_failed_at, first.next_at) == (1, NOW, NOW + timedelta(seconds=2))
    assert first.cause == first.reason == str(transient)
    # The window is anchored at the first failure, not at each retry.
    second = preparation_retry(transient, failures=1, first_failed=595)
    assert (second.failures, second.first_failed_at) == (2, NOW - timedelta(seconds=595))
    assert second.next_at == NOW + timedelta(seconds=4)


@pytest.mark.parametrize(("error", "previous", "prefixed"), [
    # The third counted failure spends the budget.
    (GitHubError(GitHubErrorKind.TRANSIENT, "GET /issues"), {"failures": 2, "first_failed": 10}, True),
    # A retry due exactly when the window closes is not scheduled.
    (GitHubError(GitHubErrorKind.TRANSIENT, "GET /issues"), {"failures": 1, "first_failed": 596}, True),
    (GitHubError(GitHubErrorKind.RATE_LIMITED, "GET /issues", retry_after="900"), {}, True),
    # A permanent error reports itself, not an exhausted budget.
    (GitHubError(GitHubErrorKind.NOT_FOUND, "GET /issues"), {}, False),
])
def test_preparation_stops_at_its_budget_window_or_a_permanent_error(error, previous, prefixed):
    stopped = preparation_retry(error, **previous)

    assert stopped.next_at is None and stopped.cause == str(error)
    assert stopped.reason == (f"preparation retry budget/window exhausted: {error}" if prefixed else str(error))


def test_expired_preparation_window_stops_without_counting_another_failure():
    stopped = preparation_retry(None, failures=2, first_failed=600, last_error="GitHub GET /issues failed")

    assert (stopped.failures, stopped.next_at, stopped.cause) == (2, None, "GitHub GET /issues failed")
    assert stopped.reason == "preparation retry budget/window exhausted: GitHub GET /issues failed"
    assert preparation_retry(None).cause == "preparation window expired"


def _running_archive(store):
    store._db._clock = lambda: NOW
    flow = store.flows.create_flow("owner/archive-redo", 7, 1)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    register_worker(store, "w", repo=flow.repo, epoch="epoch-1")
    initial = enqueue_job(store, flow.id, JobKind.INITIAL)
    assert store.assignments.assign_job("w", "init-token", "epoch-1").id == initial.id
    assert store.assignments.finish_assignment(initial.id, "w", "init-token", JobState.DONE, "epoch-1")
    report_settled(store, initial.id, epoch="epoch-1")
    with store.flows.locked(flow.id) as ctx:
        ctx.database.exec(
            "UPDATE attempts SET delivery_state=%s,delivery_branch='feat/x',delivery_base_branch='main',"
            " delivery_pr_number=9,delivery_head_sha=%s,delivery_version=2,delivery_merged_at=%s,"
            " delivery_merge_commit_sha=%s,delivery_created_at=%s,delivery_updated_at=%s WHERE id=%s",
            (DeliveryState.MERGED, "a" * 40, NOW, "b" * 40, NOW, NOW, attempt.id),
        )
        assert ctx.flow is not None
        ctx.flow.archive_reason = ArchiveReason.SUCCEEDED
        FlowStore(ctx.database).transition(ctx.flow, FlowEvent.FINALIZATION_REQUESTED, now=NOW)
    archive = enqueue_job(store, flow.id, JobKind.ARCHIVE)
    claimed = store.assignments.assign_job("w", "archive-token", "epoch-1")
    assert claimed is not None and claimed.id == archive.id
    store.jobs.freeze_archive(claimed, ArchiveTask(
        flow_id=flow.id, attempt_id=attempt.id, repo=flow.repo, worker_id="w", delivery_version=2,
    ))
    assert store.stops.authorize_dispatch(archive.id, "w", "archive-token", "epoch-1")
    assert store.assignments.start_assignment(archive.id, attempt.id, "w", "archive-token", "epoch-1")
    return flow, archive


def _running_idempotent(store, kind: JobKind):
    if kind is JobKind.ARCHIVE:
        return _running_archive(store)
    store._db._clock = lambda: NOW
    flow = store.flows.create_flow("owner/idempotent-redo", 8, 1)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    register_worker(store, "w", repo=flow.repo, epoch="epoch-1")
    if kind is not JobKind.INITIAL:
        bind_initial(store, flow.id, "w", epoch="epoch-1")
    job = enqueue_job(store, flow.id, kind)
    claimed = store.assignments.assign_job("w", "idempotent-token", "epoch-1")
    assert claimed is not None and claimed.id == job.id
    assert store.stops.authorize_dispatch(job.id, "w", "idempotent-token", "epoch-1")
    assert store.assignments.start_assignment(job.id, attempt.id, "w", "idempotent-token", "epoch-1")
    return flow, job


@pytest.mark.parametrize("kind", [JobKind.INITIAL, JobKind.ASK, JobKind.ARCHIVE])
@pytest.mark.parametrize("trigger", ["disconnect", "startup", "reconnect", "lease_expiry"])
def test_idempotent_jobs_requeue_directly_without_recovery(store, kind, trigger):
    flow, job = _running_idempotent(store, kind)
    token = "archive-token" if kind is JobKind.ARCHIVE else "idempotent-token"
    assert not store.assignments.resume_assignment(job.id, "w", token, "epoch-1")
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        tx.stops.request(flow.id)
    assert store.stops.pending("w") is None

    if trigger == "disconnect":
        store.workers.worker_disconnected("w", "lost", "epoch-1")
    elif trigger == "startup":
        store.workers.recover_abandoned_assignments()
    elif trigger == "reconnect":
        register_worker(store, "w", repo=flow.repo, epoch="epoch-2")
    else:
        with store.connection() as conn:
            conn.execute("UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (NOW, job.id))
        assert store.assignments.sweep_expired_assignments() == (1, 0)

    requeued = store.jobs.get_job(job.id)
    assert requeued is not None and requeued.state is JobState.QUEUED
    assert (
        requeued.assigned_worker_id, requeued.assignment_token, requeued.started_at,
        requeued.dispatch_authorized_at, requeued.recovery_deadline,
    ) == (None, None, None, None, None)
    assert store.flows.get_flow(flow.id).state is (
        FlowState.FINALIZING if kind is JobKind.ARCHIVE else FlowState.QUEUED
    )
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert all(slot.current_job_id is None for slot in store.workers.list_workspaces("w"))


@pytest.mark.parametrize("kind", [JobKind.INITIAL, JobKind.ASK])
@pytest.mark.parametrize("trigger", ["disconnect", "lease_expiry"])
def test_cancelled_idempotent_jobs_retire_and_release_binding_on_loss(store, service, kind, trigger):
    flow, job = _running_idempotent(store, kind)
    service.cancel(flow)
    assert store.stops.pending("w") is None
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is None

    if trigger == "disconnect":
        store.workers.worker_disconnected("w", "lost", "epoch-1")
    else:
        with store.connection() as conn:
            conn.execute("UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (NOW, job.id))
        assert store.assignments.sweep_expired_assignments() == (0, 1)

    retired = store.jobs.get_job(job.id)
    assert retired is not None and retired.state is JobState.FAILED
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert all(slot.current_job_id is None for slot in store.workers.list_workspaces("w"))


@pytest.mark.parametrize("kind", [JobKind.INITIAL, JobKind.ASK, JobKind.ARCHIVE])
def test_received_idempotent_result_is_not_requeued_on_disconnect_or_sweep(store, kind):
    _flow, job = _running_idempotent(store, kind)
    token = "archive-token" if kind is JobKind.ARCHIVE else "idempotent-token"
    assert store.assignments.record_assignment_result(
        job.id, "w", token, "epoch-1",
        Failed(job_id=job.id, assignment_token=token, error="boom"),
    ) == "pending"
    store.workers.worker_disconnected("w", "lost", "epoch-1")
    store.workers.recover_abandoned_assignments()
    with store.connection() as conn:
        conn.execute("UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (NOW, job.id))
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    current = store.jobs.get_job(job.id)
    assert current is not None and current.state is JobState.RUNNING and current.result_received_at is not None
