"""PostgreSQL regressions for workflow commit boundaries; use the existing isolated fixture."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta
from threading import Barrier, Event

import pytest

from app.contracts.protocol.execution import CodingTask, Succeeded
from app.controler.workflow.creation import FlowService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import ControlService
from app.domain import models
from app.domain.flow_policy import FlowEvent
from app.domain.review_models import BatchState, FeedbackUpdate
from app.github import GitHubError, GitHubErrorKind
from app.github.webhooks import normalize_webhook
from app.persistence.database import Database
from app.persistence.flows import FlowQuotaExceeded, FlowQuotaIsolationError
from app.persistence.github_sync import CI, DISCUSSIONS
from app.persistence.jobs import JobStore
from app.persistence.store import Store
from tests.flow_fixtures import PNG_IMAGE, apply_flow_event, bind_open_pr, enqueue_job, sql_all
from tests.github import RecordingGitHub
from tests.review_memory import review_context
from tests.test_coordinator import coordinator
from tests.test_revision_delivery import verified_result
from tests.workspace_fixtures import register_worker, report_settled


def test_functional_store_cannot_escape_its_transaction(store):
    # A service retaining a transaction's child repository must not borrow a fresh connection later.
    with store.database.transaction() as tx:
        flows = store.flows.using(tx)
        flow = flows.create_flow("owner/repo", 707, 42)
    with pytest.raises(RuntimeError, match="outside its context"):
        flows.get_flow(flow.id)


def test_owned_repository_keeps_its_connection_scope_on_rollback(store):
    # Binding a transaction must not enroll a previously retained ordinary repository in it.
    flows = store.flows
    with pytest.raises(RuntimeError, match="abort transaction"), store.database.transaction() as tx:
        # Use the standalone connection before the outer transaction holds the admission lock.
        committed = flows.create_flow("owner/repo", 709, 42)
        rolled_back = flows.using(tx).create_flow("owner/repo", 708, 42)
        raise RuntimeError("abort transaction")
    assert flows.get_flow(rolled_back.id) is None
    assert flows.get_flow(committed.id) is not None


def test_locked_flow_reads_state_and_attempt_committed_while_waiting(store, service, monkeypatch):
    # A recovery operation can wait behind a result/attempt update. Its eligibility
    # checks must use the committed facts, never a snapshot read before that wait.
    flow = store.flows.create_flow("owner/repo", 710, 42)
    service.cancel(flow)
    waiting = Event()
    lock_workflow = Database.lock_workflow

    def observed(database, flow_id):
        waiting.set()
        return lock_workflow(database, flow_id)

    def read_current():
        with store.flows.locked(flow.id) as context:
            return context.flow, context.matches(attempt_id=flow.required_attempt_id)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with store.flows.locked(flow.id) as context:
            monkeypatch.setattr(Database, "lock_workflow", observed)
            reader = pool.submit(read_current)
            assert waiting.wait(5) and not reader.done()
            fresh, tx = context.flow, context.database
            fresh = ControlService(database=tx).resume(fresh, expected_attempt_id=flow.required_attempt_id)
        current, matches = reader.result(timeout=5)
    assert current.state is models.FlowState.QUEUED
    assert current.current_attempt_id == fresh.current_attempt_id
    assert not matches


@pytest.mark.parametrize("issue,content", [(700, None), (None, "原子任务\n\n不能留下孤立输入")])
def test_first_job_failure_rolls_back_flow_and_attempt(store, service, monkeypatch, issue, content):
    # A reservation without its initial job would suppress retries or orphan a direct task.
    def fail(self, flow, kind, *args, **kwargs):
        assert kind is models.JobKind.INITIAL
        assert self._db._bound_connection is not None and flow.current_attempt_id is not None
        raise RuntimeError("enqueue interrupted")

    monkeypatch.setattr(JobStore, "enqueue_job", fail)
    with pytest.raises(RuntimeError, match="enqueue interrupted"):
        service.create_flow("owner/repo", issue, 42, task_content=content, images=[PNG_IMAGE] if content else None)
    assert store.flows.list_flows().items == []
    assert not store.database.exists("SELECT FROM flow_input_images")
    assert sql_all(store, "SELECT id FROM attempts") == []
    if issue:
        assert store.flows.get_active_flow("owner/repo", issue) is None


def test_archive_and_resume_rollback_preserve_capacity(store, service):
    store.flows.set_quota(1)
    flow = store.flows.create_flow("owner/repo", 7, 42)
    with pytest.raises(RuntimeError, match="abort archive"), store.transaction() as tx:
        ControlService(database=tx.database).cancel(flow)
        assert tx.flows.quota() == (0, 1)
        raise RuntimeError("abort archive")
    assert store.flows.quota() == (1, 1)
    service.cancel(flow)
    archived = store.flows.get_flow(flow.id)
    with pytest.raises(RuntimeError, match="abort resume"), store.transaction() as tx:
        ControlService(database=tx.database).resume(archived, expected_attempt_id=flow.required_attempt_id)
        assert tx.flows.quota() == (1, 1)
        raise RuntimeError("abort resume")
    assert store.flows.get_flow(flow.id) == archived
    assert store.flows.quota() == (0, 1)
    assert not store.jobs.list_jobs(flow.id)
    assert store.database.scalar("SELECT count(*) FROM attempts") == 1


def test_direct_tasks_keep_independent_inputs_through_retry_and_resume(store: Store, service):
    # A shared NULL Issue must neither deduplicate unrelated tasks nor lose their input on recovery.
    content = " \n直接任务 α\n\n保留原始正文\r\n第二行 β\t\n "
    first = service.create_flow("owner/repo", None, 42, task_content=content)
    second = service.create_flow(
        "owner/repo", None, 42, task_content="另一任务\n\n不同内容",
    )
    assert first is not None and second is not None and first.id != second.id
    assert first.issue_number is None and first.task_content == content
    first = apply_flow_event(store, first, FlowEvent.RESULT_FAILED)
    assert service.retry(first)
    fresh = store.flows.get_flow(first.id)
    assert fresh is not None
    service.cancel(fresh)
    archived = store.flows.get_flow(first.id)
    assert archived is not None and archived.state is models.FlowState.ARCHIVED
    resumed = service.resume(archived, expected_attempt_id=archived.required_attempt_id)
    assert resumed.current_attempt_id != archived.current_attempt_id and resumed.task_content == content
    first, second = store.flows.get_flow(first.id), store.flows.get_flow(second.id)
    assert first is not None and first.task_content == content
    assert second is not None and second.task_content is not None
    assert second.task_content == "另一任务\n\n不同内容"
    with store.database.connection() as connection:
        owners = connection.execute("SELECT count(*) AS n FROM flows WHERE is_issue_owner").fetchone()
        assert owners is not None and owners["n"] == 0
    assert [job.kind for job in store.jobs.list_jobs(first.id)[-1:]] == [models.JobKind.INITIAL]


def test_coding_waits_while_workspace_initialization_is_requeued(store, service):
    # A retrying checkout has a worker binding and no running job, but still cannot host coding.
    flow = service.create_flow("owner/repo", 8, 42)
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch")
    initial = JobSchedulingService(store.database).assign_job("worker-1", "init", "epoch")
    assert initial.kind is models.JobKind.INITIAL
    state = store.assignments.defer_preparation(
        initial.id, "worker-1", "init", "epoch", GitHubError(GitHubErrorKind.TRANSIENT, "read", status_code=503),
        max_failures=3, window_seconds=900,
    )
    assert state is models.JobState.QUEUED
    assert JobSchedulingService(store.database).assign_job("worker-1", "early", "epoch") is None
    assert [j.kind for j in store.jobs.list_jobs(flow.id)] == [models.JobKind.INITIAL]


@pytest.mark.parametrize("source", ["content", "issue", "pull_request"])
def test_admin_cli_creates_only_valid_task_inputs(store, monkeypatch, source):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from typer.testing import CliRunner

    from app import cli
    from app.github import Installation

    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    monkeypatch.setattr(cli.github, "GitHubApp", lambda settings: RecordingGitHub())

    # Exercise the shared Issue reader, including PR responses from the Issues endpoint.
    sdk = Mock()
    sdk.rest.repos.async_get = AsyncMock(return_value=SimpleNamespace(parsed_data=SimpleNamespace(
        full_name="owner/repo", default_branch="main", archived=False,
    )))
    sdk.rest.issues.async_get = AsyncMock(return_value=SimpleNamespace(parsed_data=SimpleNamespace(
        number=7, title="Source", body="", state="open", pull_request={"url": "pr"} if source == "pull_request" else None,
    )))
    monkeypatch.setattr(Installation, "_client", lambda *args, **kwargs: sdk)
    runner = CliRunner()
    content = "正文 α\n完整保留 β\n"
    options = ["--content-file", "-"] if source == "content" else ["--issue-number", "7"]
    result = runner.invoke(cli.app, ["flow", "create", "owner/repo", "--installation-id", "42", *options], input=content)
    assert result.exit_code == (1 if source == "pull_request" else 0), result.output
    if source == "pull_request":
        assert "kind=validation" in result.output and store.flows.list_flows().items == []
        return
    summary, = store.flows.list_flows().items
    flow = store.flows.get_flow(summary.id)
    assert flow is not None
    assert flow.issue_number == (None if source == "content" else 7)
    assert flow.task_content == (content if source == "content" else None)
    assert runner.invoke(cli.app, ["flows"]).exit_code == 0
    shown = runner.invoke(cli.app, ["flow", "show", str(flow.id)])
    assert shown.exit_code == 0 and "#None" not in shown.output
    if source == "content":
        assert "完整保留 β" in shown.output
        quota = ["flow", "quota"]
        assert "unarchived=1 limit=20" in runner.invoke(cli.app, quota).output
        assert runner.invoke(cli.app, [*quota, "--limit", "0"]).exit_code == 2
        assert "unarchived=1 limit=1" in runner.invoke(cli.app, [*quota, "--limit", "1"]).output
        refused = runner.invoke(cli.app, ["flow", "create", "owner/repo", "--installation-id", "42",
                                         "--content", "another task"])
        assert refused.exit_code == 1 and "flow_quota_exceeded" in refused.output
        assert store.flows.quota() == (1, 1)


@pytest.mark.parametrize("resume", [False, True])
def test_stale_snapshot_cannot_claim_last_slot(store, service, resume):
    archived = store.flows.create_flow("owner/repo", 7, 42)
    service.cancel(archived)
    store.flows.set_quota(1)

    # A second connection takes the last slot after the first has fixed its snapshot.
    with store.transaction() as stale:
        stale.database.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert stale.flows.quota() == (0, 1)
        assert service.create_flow("other/repo", 1, 43)
        assert stale.flows.quota() == (0, 1)
        caller = ControlService(database=stale.database)
        with pytest.raises(FlowQuotaIsolationError):
            if resume:
                caller.resume(archived, expected_attempt_id=archived.required_attempt_id)
            else:
                caller.create_flow("owner/repo", 8, 42)

    assert store.flows.quota() == (1, 1)
    assert store.flows.get_flow(archived.id).state is models.FlowState.ARCHIVED
    assert store.database.scalar("SELECT count(*) FROM attempts") == 2
    assert store.database.scalar("SELECT count(*) FROM jobs") == 1


@pytest.mark.parametrize("rollback", [True, False])
@pytest.mark.parametrize("operation", ["create", "lower_limit"])
def test_outer_commit_controls_last_slot(store, service, rollback, operation):
    from time import monotonic

    expected = []
    if operation == "lower_limit":
        store.flows.set_quota(2)
        expected.append(service.create_flow("owner/repo", 1, 42).id)
    else:
        store.flows.set_quota(1)
    ready = Event()

    def compete():
        with store.transaction() as second:
            ready.set()
            return FlowService(second.database).create_flow("other/repo", 8, 43)

    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            with store.transaction() as first:
                pid = first.database.scalar("SELECT pg_backend_pid()")
                if operation == "lower_limit":
                    first.flows.set_quota(1)
                else:
                    created = FlowService(first.database).create_flow("owner/repo", 7, 42)
                    if not rollback:
                        expected.append(created.id)
                pending = pool.submit(compete)
                assert ready.wait(5)
                deadline = monotonic() + 5
                while not store.database.exists(
                    "SELECT FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid))", (pid,),
                ):
                    assert not pending.done() and monotonic() < deadline
                    Event().wait(0.01)
                if rollback:
                    raise RuntimeError("abort outer transaction")
        except RuntimeError as exc:
            assert rollback and str(exc) == "abort outer transaction"
        if rollback:
            expected.append(pending.result(timeout=5).id)
        else:
            with pytest.raises(FlowQuotaExceeded):
                pending.result(timeout=5)

    assert store.flows.quota() == (len(expected), len(expected))
    assert list(store.flows.iter_flow_ids()) == expected
    owners = [{"flow_id": key} for key in expected]
    assert sql_all(store, "SELECT flow_id FROM attempts ORDER BY flow_id") == owners
    assert sql_all(store, "SELECT flow_id FROM jobs ORDER BY flow_id") == owners


@pytest.mark.isolated_schema
def test_upgrade_with_excess_flows_keeps_existing_work(store, service):
    store.flows.set_quota(23)
    existing = [store.flows.create_flow("owner/repo", n, 42) for n in range(1, 24)]
    store.database.exec("ALTER TABLE runtime_settings DROP COLUMN max_unarchived_flows")
    store.init_db()
    for offset, flow in enumerate(existing[:4]):
        assert store.flows.quota() == (23 - offset, 20)
        assert service.create_flow(flow.repo, flow.issue_number, 42) is None
        with pytest.raises(FlowQuotaExceeded):
            store.flows.check_flow_capacity()
        with pytest.raises(FlowQuotaExceeded):
            store.flows.create_flow("other/repo", 1, 99)
        service.cancel(flow)
    assert store.flows.quota() == (19, 20)
    store.flows.check_flow_capacity()
    assert service.create_flow("other/repo", 1, 99)
    assert store.flows.quota() == (20, 20)


def test_assignment_skips_a_flow_locked_for_cancellation(store: Store, service):
    # The first assignment has no binding yet, so lifecycle serialization must include the Flow row.
    register_worker(store, "worker-a", repo="owner/repo", epoch="epoch-a")
    flow = service.create_flow("owner/repo", 705, 42)
    assert flow is not None
    with store.transaction() as tx:
        assert tx.database.lock_workflow(flow.id) is not None
        assert JobSchedulingService(store.database).assign_job("worker-a", "token-a", "epoch-a") is None
        ControlService(
            database=tx.database,
        ).cancel(flow)
    assert store.flows.get_flow_execution(flow.id) is None


@pytest.mark.parametrize("command", ["retry", "resume"])
def test_retry_rolls_back_with_real_database(store: Store, service, monkeypatch, command) -> None:
    flow = store.flows.create_flow("owner/repo", 702, 42)
    flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
    if command == "resume":
        enqueue_job(store, flow.id, models.JobKind.INITIAL)
        bind_open_pr(store, flow, flow.initial_branch, 17)
        store.reconcile.discover(DISCUSSIONS + CI, 10)
        store.reconcile.hint(flow.id)
        service.cancel(flow)

    def snapshot():
        return {
            table: sql_all(store, 
                f"SELECT * FROM {table} ORDER BY to_jsonb({table})::text"
            )
            for table in (
                "flows",
                "console_activity",
                "github_sync_state",
                "console_sync",
                "console_flows",
                "jobs",
            )
        }

    before = snapshot()

    def fail_enqueue(self: JobStore, flow: models.Flow, kind: models.JobKind, payload: dict | None = None) -> models.Job:
        assert kind is models.JobKind.INITIAL
        raise RuntimeError("enqueue interrupted")

    # A failed enqueue must roll back both retry and every repository reset by resume.
    monkeypatch.setattr(JobStore, "enqueue_job", fail_enqueue)
    with pytest.raises(RuntimeError, match="enqueue interrupted"):
        if command == "resume":
            service.resume(flow, expected_attempt_id=flow.required_attempt_id)
        else:
            service.retry(flow)
    assert snapshot() == before


def test_trigger_and_operator_resume_share_issue_reservation(store: Store, service, postgresql_url: str):
    # Explicit resume uses its own Store and can race a new webhook-triggered Flow.
    flow = service.create_flow("owner/repo", 706, 42)
    assert flow is not None
    service.cancel(flow)
    barrier = Barrier(2)

    with closing(Store(postgresql_url)) as operator, ThreadPoolExecutor(max_workers=2) as pool:
        def trigger():
            barrier.wait(timeout=5)
            return service.create_flow(flow.repo, flow.issue_number, 42)

        def resume():
            barrier.wait(timeout=5)
            try:
                ControlService(
                    database=operator.database,
                ).resume(flow, expected_attempt_id=flow.required_attempt_id)
            except ValueError as error:
                assert "already active" in str(error)
                return False
            return True

        triggered = pool.submit(trigger)
        resumed = pool.submit(resume)
        created, resume_won = triggered.result(timeout=5), resumed.result(timeout=5)

    active = store.flows.get_active_flow(flow.repo, flow.issue_number)
    assert active is not None and active.id == (created.id if created else flow.id)
    assert resume_won is (created is None)
    assert [job.kind for job in store.jobs.list_jobs(active.id) if job.state is models.JobState.QUEUED] == [
        models.JobKind.INITIAL,
    ]


def bound_review_flow(store: Store):
    """Bind a review-ready fixture without inventing evidence of remote execution."""
    register_worker(store, "worker-a", repo="owner/repo", epoch="epoch-a")
    flow = store.flows.create_flow("owner/repo", 703, 42)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    store.attempts.update_attempt(attempt)
    bind_open_pr(store, flow, f"flow/{flow.id}", 17, base="trunk", head="abc123")
    initial = enqueue_job(store, flow.id, models.JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "initial-token", "epoch-a") is not None
    # The fixture supplies the delivery directly; no INITIAL process was dispatched.
    # Starting this job would require a real terminal receipt before any later archive.
    assert store.assignments.finish_assignment(
        initial.id, "worker-a", "initial-token", models.JobState.DONE, "epoch-a"
    )
    report_settled(store, initial.id, epoch="epoch-a")
    flow = apply_flow_event(store, flow, FlowEvent.DELIVERY_APPLIED)
    return flow


def accepted_coding(store: Store, *, receive: bool = True, started: bool = True):
    """A remote coding assignment for worker journal/stop recovery tests."""
    flow = bound_review_flow(store)
    store.reviews.ingest(flow.id, normalize_webhook("pull_request_review", "coding-review", {}), FeedbackUpdate(
        kind=models.ReviewItemKind.REVIEW_BODY, github_id=101, author="alice", body="Fix the bound",
        updated_at=store.database.now(), signal="request_changes", submitted=True,
    ), settle_seconds=0, submit_grace_seconds=0)
    batch, = store.reviews.claim_due()
    assert batch.job_id is not None
    job = JobSchedulingService(store.database).assign_job("worker-a", "triage-token", "epoch-a")
    assert job is not None and job.assignment_token is not None and job.payload is not None
    binding = store.flows.get_flow_execution(flow.id)
    assert flow.current_attempt_id is not None and binding is not None
    task = CodingTask(attempt_id=flow.required_attempt_id, flow_id=flow.id, issue_number=flow.issue_number,
                      repo=flow.repo, branch=f"flow/{flow.id}", pr_number=17, base_branch="trunk",
                      previous_head_sha="abc123", task_content=job.payload["instruction"])
    with store.transaction() as tx:
        assert tx.database.lock_workflow(flow.id) is not None
        tx.jobs.freeze_coding(job, task)
        if started:
            assert tx.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "triage-token", "epoch-a")
            assert tx.reviews.started(job)
    result = verified_result(task)
    if receive:
        assert started
        message = Succeeded(job_id=job.id, assignment_token=job.assignment_token, result=result)
        assert (
            store.assignments.record_assignment_result(
                job.id, "worker-a", job.assignment_token, "epoch-a", message
            )
            == "pending"
        )
    return store.jobs.get_job(job.id), result


def test_expired_review_releases_batch_but_still_requires_stop(store, monkeypatch):
    # A disconnected worker can time out without ever submitting a result to close its batch.
    job, _ = accepted_coding(store, receive=False)
    store.workers.worker_disconnected("worker-a", "offline", "epoch-a")
    later = store.database.now() + timedelta(minutes=10)
    monkeypatch.setattr(store._db, "_clock", lambda: later)
    assert store.assignments.sweep_expired_assignments() == (0, 1)
    assert store.reviews.for_job(job).state is BatchState.CANCELLED
    assert store.stops.has_pending(job.flow_id)


def test_expired_cancelled_executor_does_not_overwrite_cancelled_flow(store: Store, service, monkeypatch):
    job, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(job.flow_id)
    assert flow is not None
    service.cancel(flow)
    running = store.jobs.get_job(job.id)
    assert running is not None and running.state is models.JobState.RUNNING
    store.workers.worker_disconnected("worker-a", "offline", "epoch-a")
    later = store.database.now() + timedelta(minutes=10)
    monkeypatch.setattr(store._db, "_clock", lambda: later)
    assert store.assignments.sweep_expired_assignments() == (0, 1)
    execution = store.flows.get_flow_execution(flow.id)
    assert execution is not None and execution.released_at is None
    cancelled = store.flows.get_flow(job.flow_id)
    assert cancelled is not None and cancelled.state is models.FlowState.ARCHIVED
    assert cancelled.archive_reason is models.ArchiveReason.ABANDONED


async def test_accepted_result_survives_expired_worker_recovery(
    store: Store, monkeypatch, recording_resources,
) -> None:
    # Once control accepted the terminal result, an offline executor cannot invalidate its delivery.
    job, _ = accepted_coding(store)
    store.workers.worker_disconnected("worker-a", "connection lost", "epoch-a")
    later = store.database.now() + timedelta(minutes=10)
    monkeypatch.setattr(store._db, "_clock", lambda: later)
    assert store.assignments.sweep_expired_assignments() == (0, 0)
    flow = store.flows.get_flow(job.flow_id)
    assert flow is not None and flow.state is models.FlowState.RUNNING
    github = RecordingGitHub()
    pull_request = review_context().pull_request
    assert pull_request is not None
    github.pull_request = pull_request.model_copy(update={
        "head_branch": f"flow/{flow.id}", "head_sha": "abc123", "base_branch": "trunk",
    })
    await coordinator(store, github).results.apply(job.id)
    finished = store.jobs.get_job(job.id)
    assert finished is not None and finished.state is models.JobState.DONE
    execution = store.flows.get_flow_execution(job.flow_id)
    assert execution is not None and execution.released_at is None


async def test_dispatch_notifications_follow_committed_queue_and_stop_transitions(store, service):
    import asyncio

    from app.persistence.database import ControllerListener

    wakes: asyncio.Queue[None] = asyncio.Queue()
    listener = ControllerListener(store.database.database_url)
    task = asyncio.create_task(listener.run(lambda _: None, lambda: None, lambda: wakes.put_nowait(None)))
    try:
        async with asyncio.timeout(5):
            await wakes.get()  # Listener is subscribed and schedules its initial sweep.
            with pytest.raises(RuntimeError), store.database.transaction() as tx:
                FlowService(tx).create_flow("owner/repo", 16, 42)
                raise RuntimeError("rollback")
            with store.database.transaction() as tx:
                flow = FlowService(tx).create_flow("owner/repo", 17, 42)
                assert flow is not None
                FlowService(tx).create_flow("owner/repo", 18, 42)
            await wakes.get()
            assert service.create_flow("owner/repo", 17, 42) is None
            job, = store.jobs.list_jobs(flow.id)
            with store.database.connection() as conn:
                conn.execute("UPDATE jobs SET state='failed' WHERE id=%s", (job.id,))
                conn.execute("UPDATE jobs SET state='queued' WHERE id=%s", (job.id,))
            await wakes.get()
            register_worker(store, "w", repo=flow.repo, epoch="epoch")
            assigned = JobSchedulingService(store.database).assign_job("w", "token", "epoch")
            assert assigned.id == job.id
            assert store.assignments.authorize_dispatch(job.id, "w", "token", "epoch")
            service.cancel(flow)
            await wakes.get()
            assert [s.job_id for s in store.stops.pending_for_worker("w")] == [job.id]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(wakes.get(), 0.1)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
