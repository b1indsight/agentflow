"""Only proven un-dispatched read preparation may retry on the original binding."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.protocol.execution import (
    AskTask,
    AssignmentArguments,
    CodingTask,
    ExecuteRequest,
    Failed,
    execution_call_id,
)
from app.contracts.protocol.workspace import SyncSkills
from app.contracts.receipts import decode_result_inbox
from app.controler.workers.dispatch_queue import Resource
from app.controler.workers.skills import WorkerSkillSync
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.preparation import ExecutionInputs, PreparationStale
from app.domain.ask import AskInvocation, AskMessage, StandaloneAskInput
from app.domain.models import JobKind, JobState
from app.github import GitHubError, GitHubErrorKind, Installation, PullRequest
from app.persistence.assignments import AssignmentStore
from app.persistence.workers import SettingsStore, TextSetting
from tests.flow_fixtures import enqueue_job, pause_current_delivery, sql_exec
from tests.test_revision_recovery import (
    pending_revision as pending_revision,  # noqa: PLC0414 - fixture re-export
)
from tests.test_revision_recovery import revision_resources as revision_resources  # noqa: PLC0414
from tests.wire import assignment_args
from tests.worker_fixtures import server_callbacks
from tests.workspace_fixtures import register_worker


async def test_initialization_does_not_block_other_flows(server_runtime):
    coordinator = server_runtime().coordinator
    jobs = [Mock(id=i, flow_id=flow) for i, flow in ((1, 10), (2, 20))]
    coordinator.scheduler.assign_job = Mock(side_effect=[*jobs, None])
    release = asyncio.Event()

    async def initialize(job, worker, token, epoch):
        if job.id == 1:
            await release.wait()
        return ExecutionInputs(assignment_args(job_id=job.id, flow_id=job.flow_id).task, None, None, None)

    coordinator.initialize_execution = initialize
    enqueue = Mock()
    await coordinator.claim_jobs("worker", "epoch", 15, lambda: (), enqueue, Mock())
    pending = coordinator.claims["worker", "epoch"].pending
    first, second = (task for _, task in pending.values())
    await second
    assert [call.args[0].id for call in enqueue.call_args_list] == [2]
    release.set()
    await first
    assert [call.args[0].id for call in enqueue.call_args_list] == [2, 1]
    await coordinator.close_claims("worker", "epoch")


async def test_reservations_renew_during_initialization_and_queue_wait_without_another_poll(server_runtime):
    coordinator = server_runtime().coordinator
    job = Mock(id=42, flow_id=7, assignment_token="claim")
    coordinator.scheduler.assign_job = Mock(side_effect=[job, None])
    renewed, release, enqueued = asyncio.Event(), asyncio.Event(), asyncio.Event()
    waiting = []

    def heartbeat(*_):
        renewed.set()
        return True

    async def initialize(*_):
        await release.wait()
        return ExecutionInputs(assignment_args().task, None, None, None)

    def enqueue(initialized, inputs):
        waiting.append(initialized)
        enqueued.set()

    coordinator.assignments.heartbeat_assignment = heartbeat
    coordinator.initialize_execution = initialize
    await coordinator.claim_jobs("worker", "epoch", 0.01, lambda: tuple(waiting), enqueue, Mock())
    try:
        await asyncio.wait_for(renewed.wait(), 2)
        release.set()
        await asyncio.wait_for(enqueued.wait(), 2)
        assert not coordinator.claims["worker", "epoch"].pending
        renewed.clear()
        await asyncio.wait_for(renewed.wait(), 2)
    finally:
        await coordinator.close_claims("worker", "epoch")


async def test_poll_drains_skills_then_sends_one_runnable_flow_head(server_runtime):
    # A sent head must keep its place through final acceptance while other Flows advance.
    from app.communication.dispatch import Dispatcher

    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker", "epoch")
    callbacks.bind(Dispatcher())
    skills = WorkerSkillSync(callbacks, runtime.github)
    skills.bind(callbacks.routes)
    callbacks.routes.freeze()
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.on_published()
    await callbacks.on_opened()
    callbacks._send = AsyncMock(return_value=True)
    jobs = {}
    callbacks.assignments.authorize_dispatch = Mock(side_effect=lambda job_id, *_: jobs[job_id])
    callbacks.provisioning.poll = AsyncMock()
    callbacks.jobs.get_job = Mock(side_effect=lambda job_id: jobs[job_id])
    callbacks.jobs.poll_claim = Mock(return_value="keep")
    callbacks.stops.pending_for_worker = Mock(return_value=[])

    requests = []
    for job_id, flow_id in ((1, 10), (2, 10), (3, 20)):
        args = assignment_args(job_id=job_id, flow_id=flow_id)
        job = Mock(id=job_id, kind=JobKind.CODING, uses_workspace=True, budget=None, trace_id=f"{flow_id:032x}",
                   flow_id=flow_id, required_flow_id=flow_id, assignment_token=args.assignment_token,
                   state=JobState.RUNNING, assigned_worker_id="worker", workspace=args.workspace,
                   generation=args.generation, attempt_id=args.task.attempt_id)
        jobs[job_id] = job
        callbacks.enqueue_job(job, ExecutionInputs(args.task, args.secret, args.model, args.effort))
        requests.append(ExecuteRequest.from_job(job, args.task, secret=args.secret, model=args.model, effort=args.effort))

    def enqueue_ask(job_id, flow_id):
        task = StandaloneAskInput(
            messages=[AskMessage(role="user", content="Summarize")],
        )
        jobs[job_id] = Mock(id=job_id, kind=JobKind.ASK, flow_id=flow_id, assignment_token=f"token-{job_id}",
                            trace_id=f"{flow_id or job_id:032x}", attempt_id=flow_id,
                            state=JobState.RUNNING, assigned_worker_id="worker", workspace="default", generation=1,
                            uses_workspace=False, payload={"ask": AskTask(input=task).model_dump(mode="json")},
                            budget=Mock(invocation=AskInvocation(
                                request_id=execution_call_id(job_id, f"token-{job_id}"), timeout_seconds=task.timeout_seconds,
                            ), assignment_epoch="epoch", coding_agent=None))
        callbacks.enqueue_job(jobs[job_id], ExecutionInputs(AskTask(input=task), None, None, None))
        return callbacks.dispatch.reserved(Resource.DEFAULT)

    running = enqueue_ask(4, None)
    running.dispatched()
    # Source changes bypass a running inference and precede the next workspace assignment.
    settings = SettingsStore(runtime.database)
    settings.set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    sent = []

    def send(message, *, is_current):
        assert is_current()
        sent.extend(message.payload)
        return True

    callbacks.session.send.side_effect = send
    await skills.sync()
    settings.set_value(TextSetting.SKILL_REPOSITORY, None, expected="owner/skills")
    skills.request()
    await skills.sync()
    assert all(isinstance(call, SyncSkills) for call in sent)
    assert [call.source.repository if call.source else None for call in sent] == ["owner/skills", None]
    assert callbacks.dispatch.entries(None) == (running,)

    await callbacks.poll()
    assert [c.args[0] for c in callbacks._send.await_args_list] == [requests[0]]
    assert [flow for flow, _ in callbacks.dispatch.heads()] == [20, None, 10]
    # A newly ready inference gets one turn before the next runnable workspace.
    assert callbacks.dispatch.remove(None, running)
    ready = enqueue_ask(5, 30)
    await callbacks.poll()
    inference_request = callbacks._send.await_args.args[0]
    assert isinstance(inference_request.arguments, AssignmentArguments) and inference_request.arguments.job_id == 5
    assert ready.sent and ready.awaiting_start
    callbacks.assignments.authorize_dispatch.assert_called_with(5, "worker", "token-5", "epoch")
    assert callbacks.dispatch.remove(30, ready)
    # Even a new inference at the front must yield to the waiting workspace.
    next_call = enqueue_ask(6, None)
    callbacks.dispatch.rotate(20)
    callbacks.dispatch.rotate(10)
    await callbacks.poll()
    assert [c.args[0] for c in callbacks._send.await_args_list] == [
        requests[0], inference_request, requests[2],
    ]
    entry = callbacks.dispatch.get(1, "assignment-1")
    assert entry is not None
    assert callbacks.dispatch.remove(entry.flow_id, entry)
    assert not next_call.sent
    assert callbacks.dispatch.remove(None, next_call)
    await callbacks.poll()
    assert callbacks._send.await_args.args == (requests[1],)


@pytest.fixture
def preparation(store, pending_revision, server_runtime):
    _, _, _, github, _ = pending_revision
    runtime = server_runtime(github=github, clock=store.database.now)
    return runtime.coordinator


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
            pause_current_delivery(store, flow.id)
        elif change == "merged":
            sql_exec(store, "UPDATE flows SET delivery_state='merged' WHERE id=%s", (flow.id,))
        else:
            register_worker(store, "worker-a", repo=flow.repo, epoch="new-epoch")
        if signing_fails:
            raise GitHubError(GitHubErrorKind.TRANSIENT, "create_push_capability")
        return capability

    monkeypatch.setattr(Installation, "create_push_capability", changed)
    if change == "epoch":
        with pytest.raises(PreparationStale):
            await subject.initialize_execution(job, "worker-a", "token", "epoch")
        assert store.jobs.get_job(job.id).result_received_at is None
    else:
        prepared = await subject.initialize_execution(job, "worker-a", "token", "epoch")
        assert prepared is JobState.FAILED
    assert store.jobs.get_job(job.id).prepare_failures == 0


async def test_retired_initializer_cannot_fail_replacement(store, pending_revision):
    _, old_claim, _, _, coordinator = pending_revision
    assert store.assignments.requeue_assignment(old_claim.id, "worker-a", "token", "epoch")
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "replacement", "epoch")
    assert replacement.id == old_claim.id

    await coordinator.fail(old_claim, "obsolete revision snapshot")
    stored = store.jobs.get_job(replacement.id)
    assert stored.state is JobState.RUNNING
    assert stored.assignment_token == "replacement"
    assert stored.result_received_at is None


@pytest.mark.parametrize("retire_claim", [False, True])
async def test_cancelling_preparation_joins_capability_io(store, pending_revision, monkeypatch, retire_claim):
    # Disconnect cleanup must wait for the signer to stop before releasing the connection.
    _, job, _, _github, coordinator = pending_revision
    entered, cleaning, release, ended = (asyncio.Event() for _ in range(4))

    async def blocked(installation, full_name):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            ended.set()

    signer = Installation.create_push_capability
    monkeypatch.setattr(Installation, "create_push_capability", blocked)
    assert store.assignments.requeue_assignment(job.id, "worker-a", "token", "epoch")
    await coordinator.claim_jobs("worker-a", "epoch", 0.01, lambda: (), Mock(), Mock())
    closing = None
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if retire_claim:
            claimed = store.jobs.get_job(job.id)
            assert store.assignments.requeue_assignment(job.id, "worker-a", claimed.assignment_token, "epoch")
            enqueued = asyncio.Event()
            monkeypatch.setattr(Installation, "create_push_capability", signer)
            await coordinator.claim_jobs("worker-a", "epoch", 0.01, lambda: (), lambda *_: enqueued.set(), Mock())
            await asyncio.wait_for(enqueued.wait(), 2)
            await asyncio.wait_for(cleaning.wait(), 2)
            release.set()
            await asyncio.wait_for(ended.wait(), 2)
            await coordinator.claim_jobs("worker-a", "epoch", 0.01, lambda: (), Mock(), Mock())
        else:
            closing = asyncio.create_task(coordinator.close_claims("worker-a", "epoch"))
            await asyncio.wait_for(cleaning.wait(), 2)
            assert not closing.done()
    finally:
        release.set()
        if closing is None:
            await coordinator.close_claims("worker-a", "epoch")
        else:
            await closing
    assert ended.is_set()
    assert store.jobs.get_job(job.id).result_received_at is None


async def test_transient_read_requeues_and_recovers_without_a_revision_cycle(store, pending_revision, monkeypatch, preparation):
    flow, job, task, github, _subject = pending_revision
    github.fail_next_read(GitHubErrorKind.TRANSIENT, status_code=503)
    prepared = await preparation.initialize_execution(job, "worker-a", "token", "epoch")
    assert prepared is JobState.QUEUED
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_failures == 1 and pending.prepare_next_at > store.database.now()
    assert pending.state is JobState.QUEUED and pending.result_received_at is None
    assert store.attempts.get_attempt(task.attempt_id).revision_cycles == 0
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert JobSchedulingService(store.database).assign_job("worker-a", "too-early", "epoch") is None
    future = pending.prepare_next_at + timedelta(seconds=1)
    monkeypatch.setattr(store._db, "_clock", lambda: future)
    retry = JobSchedulingService(store.database).assign_job("worker-a", "retry", "epoch")
    prepared = await preparation.initialize_execution(retry, "worker-a", "retry", "epoch")
    assert (
        isinstance(prepared, ExecutionInputs)
        and isinstance(prepared.task, CodingTask)
        and prepared.secret is not None
    )
    assert prepared.secret.repository == prepared.task.repo
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).prepare_first_failed_at is None


async def test_retry_after_and_count_survive_restart(store, pending_revision, preparation, server_runtime):
    _, job, _, github, _subject = pending_revision
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after="120")
    await preparation.initialize_execution(job, "worker-a", "token", "epoch")
    pending = store.jobs.get_job(job.id)
    assert pending.prepare_next_at >= pending.prepare_first_failed_at + timedelta(seconds=120)
    restarted = server_runtime(
        github=github, clock=lambda: pending.prepare_next_at + timedelta(seconds=1),
    )
    retry = restarted.coordinator.scheduler.assign_job("worker-a", "retry", "epoch")
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after="120")
    await restarted.coordinator.initialize_execution(retry, "worker-a", "retry", "epoch")
    again = store.jobs.get_job(job.id)
    assert again.prepare_failures == 2
    assert again.prepare_first_failed_at == pending.prepare_first_failed_at




@pytest.mark.parametrize("maximum,header", [(1, None), (5, "901")])
async def test_failure_or_time_budget_stops_without_early_retry(store, pending_revision, maximum, header, preparation):
    _, job, _, github, _subject = pending_revision
    preparation.settings.prepare_max_failures = maximum
    github.fail_next_read(GitHubErrorKind.RATE_LIMITED, retry_after=header)
    prepared = await preparation.initialize_execution(job, "worker-a", "token", "epoch")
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
        assert JobSchedulingService(store.database).assign_job("worker-a", "new-token", "epoch") is not None
    result = store.assignments.defer_preparation(job.id, "worker-a", "token", "epoch",
        GitHubError(GitHubErrorKind.TRANSIENT, "get_ref"), max_failures=5, window_seconds=900)
    assert result is None
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_close_wins_over_a_read_failure(store, pending_revision, monkeypatch, preparation):
    flow, job, _, _github, _subject = pending_revision

    async def close(pr):
        pause_current_delivery(store, flow.id)
        raise GitHubError(GitHubErrorKind.TRANSIENT, "get_pull_request")

    monkeypatch.setattr(PullRequest, "refetch", close)
    prepared = await preparation.initialize_execution(job, "worker-a", "token", "epoch")
    assert prepared is JobState.DONE
    assert store.jobs.get_job(job.id).prepare_next_at is None
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_capability_signing_failure_never_enters_the_read_retry_budget(store, pending_revision, monkeypatch, preparation):
    _, job, _, _github, _subject = pending_revision

    async def fail(installation, full_name):
        raise GitHubError(GitHubErrorKind.TRANSIENT, "create_push_capability")

    monkeypatch.setattr(Installation, "create_push_capability", fail)
    prepared = await preparation.initialize_execution(job, "worker-a", "token", "epoch")
    assert prepared is JobState.FAILED
    assert store.jobs.get_job(job.id).prepare_failures == 0
    assert store.jobs.get_job(job.id).state is JobState.FAILED


async def test_expired_window_stops_before_another_github_request(store, pending_revision, monkeypatch, preparation):
    _, job, _, github, _subject = pending_revision
    reads = github.reads
    github.fail_next_read(GitHubErrorKind.TRANSIENT)
    await preparation.initialize_execution(job, "worker-a", "token", "epoch")
    first = store.jobs.get_job(job.id).prepare_first_failed_at
    monkeypatch.setattr(store._db, "_clock", lambda: first + timedelta(seconds=901))
    retry = JobSchedulingService(store.database).assign_job("worker-a", "expired", "epoch")
    prepared = await preparation.initialize_execution(retry, "worker-a", "expired", "epoch")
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
    assigned = JobSchedulingService(store.database).assign_job("worker-b", "other-token", "other-epoch")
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
    preparation.settings.prepare_retry_window_seconds = 10.01
    retry = JobSchedulingService(store.database).assign_job("worker-a", "slow", "epoch")

    async def slow(pr):
        await asyncio.Event().wait()

    monkeypatch.setattr(PullRequest, "refetch", slow)
    prepared = await preparation.initialize_execution(retry, "worker-a", "slow", "epoch")
    assert prepared is JobState.FAILED
    assert "window" in store.jobs.get_job(job.id).last_error
