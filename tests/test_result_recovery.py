"""Failure injection at the remote-write and final-commit boundaries without network."""

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.contracts import result_models
from app.contracts.protocol.common import call_header
from app.contracts.protocol.execution import (
    CodingResult,
    CodingTask,
    ResultAcceptance,
    Succeeded,
    terminal_digest,
)
from app.contracts.protocol.tools import FlowToolRequest
from app.contracts.receipts import ResultInbox
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import ControlService
from app.domain import models
from app.domain.flow_policy import FlowEvent
from app.github import GitHubError, GitHubErrorKind, Issue, PullRequest
from app.github.models import pull_requests as pr_api
from app.persistence.jobs import JobStore
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.state.execution import ExecutionState
from tests.test_codex_app_server import server as server  # noqa: PLC0414
from tests.test_coordinator import apply_result, coordinator
from tests.test_merge import route_merge
from tests.test_revision_delivery import revision_control as revision_control  # noqa: PLC0414
from tests.test_revision_delivery import revision_feedback as revision_feedback  # noqa: PLC0414
from tests.test_revision_delivery import verified_result
from tests.wire import assignment_args
from tests.workspace_fixtures import register_worker, report_settled


@pytest.fixture
def result_clock(store, monkeypatch):
    clock = SimpleNamespace(now=store.database.now())
    monkeypatch.setattr(store.database, "_clock", lambda: clock.now)
    return clock


@pytest.fixture
def scenario(revision_control, result_clock):
    store, github, job, _subject, task = revision_control
    return store, github, job, verified_result(task)


@pytest.fixture
def initial_scenario(store, prepared_initial, result_clock):
    _flow, _subject, github, request, result = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    return store, github, job, result


@pytest.mark.parametrize("exit_code", [0, 1])
async def test_merged_initial_retry_keeps_execution_facts_without_reopening(
    store, service,
    completed_open_initial,
    exit_code,
):
    # Worker loss can block a completed INITIAL in the same round while its PR stays open.
    flow, subject, github, initial_request, initial_result = completed_open_initial
    from tests.flow_fixtures import apply_flow_event

    flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
    assert store.flows.release_flow_execution(flow.id)
    service.retry(flow)
    # Fresh worker-b starts from seed A, then checks out existing H where H descends A and H != A.
    register_worker(store, "worker-b", repo=flow.repo, epoch="epoch-b")
    from tests.test_coordinator import claim_coding

    job = await claim_coding(store, subject, worker="worker-b", token="retry-token", epoch="epoch-b")
    task = subject.load_coding_task(job)
    assert isinstance(task, CodingTask) and task.attempt_id == flow.current_attempt_id
    assert task.branch == initial_request.arguments.branch
    assert store.assignments.start_assignment(
        job.id, task.attempt_id, "worker-b", "retry-token", "epoch-b"
    )
    retry = FlowToolRequest(
        **call_header(),
        method=initial_request.method,
        arguments=initial_request.arguments.model_copy(
            update={
                "job_id": job.id,
                "assignment_token": "retry-token",
                "call_id": "retry-open",
            }
        ),
    )
    tool = await subject.tools.execute(retry, worker_id="worker-b", connection_epoch="epoch-b")
    assert tool.error_kind is not None
    assert store.tool_calls.get("retry-open") is None
    await route_merge(store, flow)
    merged = store.attempts.get_delivery(flow.id)
    assert merged is not None and merged.state is models.DeliveryState.MERGED
    archived = store.flows.get_flow(flow.id)
    assert (archived.state, archived.archive_reason) == (models.FlowState.ARCHIVED, models.ArchiveReason.SUCCEEDED)
    stop, = store.stops.pending_for_worker("worker-b")
    binding = store.flows.get_flow_execution(flow.id)
    if exit_code == 0:
        result = initial_result.model_copy(
            update={
                "session_id": task.resume_session_id,
                "baseline_sha": task.previous_head_sha,
                "delivery_receipt": None,
            }
        )
    else:
        result = CodingResult(
            session_id="retry-session", last_message="failed", exit_code=exit_code
        )
    terminal = Succeeded(job_id=job.id, assignment_token="retry-token", result=result)
    digest = terminal_digest(terminal)
    assert (
        store.assignments.record_assignment_result(
            job.id, "worker-b", "retry-token", "epoch-b", terminal
        )
        == "pending"
    )
    expected = models.JobState.DONE if exit_code == 0 else models.JobState.FAILED
    assert await subject.results.apply(job.id) is expected
    assert store.attempts.get_delivery(flow.id) == merged
    assert store.flows.get_flow(flow.id) == archived
    assert store.stops.pending_for_worker("worker-b") == [stop] and stop.job_id == job.id
    assert store.flows.get_flow_execution(flow.id) == binding
    report_settled(store, job.id, epoch="epoch-b")
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert JobSchedulingService(store.database).assign_job("worker-b", "late-coding", "epoch-b") is None
    assert store.attempts.get_attempt(task.attempt_id).codex_session_id == "initial-session"
    accepted = store.jobs.get_job(job.id)
    assert accepted.result_digest == digest and accepted.result_applied_at is not None
    assert accepted.result_payload == ResultInbox(source="worker", terminal=terminal).model_dump(
        mode="json"
    )
    assert github.opened == [task.branch]


async def test_cancel_before_terminal_keeps_executor_slot_until_result_ack(scenario):
    # Cancel is not a remote kill: leave the running assignment receivable until its result arrives.
    store, github, job, result = scenario
    ControlService(database=store.database).cancel(store.flows.get_flow(job.flow_id))
    assert store.jobs.get_job(job.id).state is models.JobState.RUNNING
    assert store.stops.has_pending(job.flow_id)
    assert await apply_result(coordinator(store, github), job, result) is models.JobState.DONE
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.ARCHIVED
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert store.flows.get_flow_execution(job.flow_id).released_at is None
    assert store.stops.has_pending(job.flow_id)
    assert not github.comments
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]


async def test_review_label_preserves_user_labels_on_delivery_and_replay(initial_scenario):
    # Human labels may predate delivery; replaying a frozen status intent must not erase them.
    store, github, job, result = initial_scenario
    github.labels = [["bug", "user-owned"]]
    subject = coordinator(store, github)
    await apply_result(subject, job, result)
    await apply_result(subject, job, result)
    assert github.labels[-1] == ["bug", "user-owned", "flow:in-review"]
    assert len(github.labels) == 2
    assert [call for call in github.resource_calls if call["operation"] == "add_label"] == [
        {
            "operation": "add_label",
            "installation_id": 42,
            "repo": "owner/repo",
            "number": 17,
        }
    ]


async def test_initial_delivery_commits_only_after_all_required_effects(
    initial_scenario, result_clock, monkeypatch
) -> None:
    store, github, job, result = initial_scenario
    original = PullRequest.request_reviewers
    limited = [True]

    async def request_reviewers(pr, reviewers):
        if limited:
            limited.pop()
            raise GitHubError(
                GitHubErrorKind.RATE_LIMITED,
                "request_reviewers",
                status_code=429,
                request_rejected=True,
            )
        await original(pr, reviewers)

    monkeypatch.setattr(PullRequest, "request_reviewers", request_reviewers)
    with pytest.raises(result_models.ResultPending):
        await apply_result(coordinator(store, github), job, result)
    assert store.attempts.get_delivery(job.flow_id).state is models.DeliveryState.OPENING
    assert store.jobs.get_job(job.id).result_applied_at is None
    accepted = store.jobs.get_job(job.id)
    result_clock.now += timedelta(seconds=10)
    await apply_result(coordinator(store, github), job, result)
    await apply_result(coordinator(store, github), job, result)
    assert store.attempts.get_delivery(job.flow_id).state is models.DeliveryState.OPEN
    assert len(github.opened) == 1
    persisted = store.jobs.get_job(job.id)
    assert persisted.result_payload == accepted.result_payload
    assert persisted.result_digest == accepted.result_digest
    assert persisted.result_received_at == accepted.result_received_at
    assert store.jobs.get_job(job.id).result_applied_at is not None


@pytest.mark.parametrize(
    "operation,kind,status",
    [
        ("fetch_labels", GitHubErrorKind.PERMISSION, 403),
        ("add_label", GitHubErrorKind.NOT_FOUND, 404),
        ("add_label", GitHubErrorKind.RATE_LIMITED, 429),
        ("add_label", GitHubErrorKind.TRANSIENT, 503),
    ],
)
async def test_status_label_failure_does_not_block_initial_delivery(
    initial_scenario,
    monkeypatch,
    operation,
    kind,
    status,
):
    # The PR already exists when its display label fails; do not lose its association.
    store, github, job, result = initial_scenario
    calls = []

    async def unavailable(*args):
        calls.append(operation)
        raise GitHubError(kind, operation, status_code=status, request_rejected=status < 500)

    monkeypatch.setattr(Issue, operation, unavailable)
    assert await apply_result(coordinator(store, github), job, result) is models.JobState.DONE
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.REVIEW
    delivery = store.attempts.get_delivery(job.flow_id)
    assert delivery.state is models.DeliveryState.OPEN and delivery.pr_number == 17
    assert store.jobs.get_job(job.id).result_applied_at is not None
    record = next(
        r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.LabelEffect)
    )
    assert record.state is result_models.EffectState.SKIPPED
    assert record.receipt is None
    assert record.last_error and str(status) in record.last_error
    assert (record.dispatched_at is not None) is (status == 503)
    assert github.review_requests == [["carol"]]
    assert await apply_result(coordinator(store, github), job, result) is models.JobState.DONE
    assert len(github.opened) == 1 and calls == [operation]
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING]


async def test_closed_pr_after_lost_creation_response_finishes_without_new_writes(
    initial_scenario, result_clock, monkeypatch
):
    store, github, job, result = initial_scenario
    create = pr_api.open_pull_request

    async def create_then_lose_response(repo, head, base, title, body):
        await create(repo, head, base, title, body)
        raise GitHubError(GitHubErrorKind.TRANSIENT, "open_pull_request")

    monkeypatch.setattr(pr_api, "open_pull_request", create_then_lose_response)
    subject = coordinator(store, github)
    with pytest.raises(result_models.ResultPending):
        await apply_result(subject, job, result)
    assert store.jobs.get_job(job.id).result_applied_at is None
    assert github.pull_request is not None
    github.pull_request = github.pull_request.model_copy(update={"state": "closed"})
    result_clock.now += timedelta(seconds=10)
    assert await apply_result(subject, job, result) is models.JobState.DONE
    assert store.attempts.get_delivery(job.flow_id).state is models.DeliveryState.CLOSED
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.ARCHIVED
    assert store.stops.has_pending(job.flow_id)
    assert store.flows.get_flow_execution(job.flow_id).released_at is None
    assert len(github.opened) == 1
    assert github.labels == github.review_requests == []


async def test_remote_comment_is_recovered_after_response_loss(scenario, result_clock, monkeypatch) -> None:
    # GitHub accepted the POST, but the control process never received its response.
    store, github, job, result = scenario
    original = Issue.comment

    async def lose_response(issue, body):
        await original(issue, body)
        raise GitHubError(GitHubErrorKind.TRANSIENT, "comment")

    monkeypatch.setattr(Issue, "comment", lose_response)
    with pytest.raises(result_models.ResultPending):
        await apply_result(coordinator(store, github), job, result)
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]
    comment = next(r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.CommentEffect))
    assert comment.state is result_models.EffectState.UNCERTAIN
    result_clock.now += timedelta(seconds=10)
    state = await apply_result(coordinator(store, github), job, result)
    assert state is models.JobState.DONE
    assert len(github.comments) == 1
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert [
        (call["operation"], call["installation_id"], call["repo"], call["number"])
        for call in github.resource_calls
        if call["operation"] in {"comment", "find_comment"}
    ] == [
        ("find_comment", 42, "owner/repo", 17),
        ("comment", 42, "owner/repo", 17),
        ("find_comment", 42, "owner/repo", 17),
    ]


async def test_merge_during_comment_lookup_prevents_dispatch(scenario, result_clock, monkeypatch):
    # The merge commits while an old result is awaiting a GitHub read, just before POST.
    store, github, job, result = scenario
    original = Issue.find_comment

    async def merge_during_lookup(issue, marker):
        await route_merge(store, store.flows.get_flow(job.flow_id))
        return await original(issue, marker)

    monkeypatch.setattr(Issue, "find_comment", merge_during_lookup)
    subject = coordinator(store, github)
    try:
        await apply_result(subject, job, result)
    except result_models.ResultPending:
        result_clock.now += timedelta(seconds=30)
        await apply_result(subject, job, result)
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow(job.flow_id).archive_reason is models.ArchiveReason.SUCCEEDED
    assert store.flows.get_flow_execution(job.flow_id).released_at is None
    assert github.comments == []
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [
        models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING, models.JobKind.ARCHIVE,
    ]


@pytest.mark.parametrize("remote_receipt", [True, False])
@pytest.mark.parametrize("transition", ["merge", "cancel"])
async def test_retired_result_reconciles_dispatched_comment_without_resending(
    scenario,
    result_clock,
    monkeypatch,
    remote_receipt,
    transition,
):
    # Merge must not discard an uncertain POST or let its recovered result enqueue REVISION.
    store, github, job, result = scenario
    original = Issue.comment
    calls = []

    async def lose_response(issue, body):
        calls.append((issue.number, body))
        if remote_receipt:
            await original(issue, body)
        raise GitHubError(GitHubErrorKind.TRANSIENT, "comment")

    monkeypatch.setattr(Issue, "comment", lose_response)
    subject = coordinator(store, github)
    with pytest.raises(result_models.ResultPending):
        await apply_result(subject, job, result)
    assert store.jobs.get_job(job.id).result_applied_at is None
    flow = store.flows.get_flow(job.flow_id)
    if transition == "merge":
        await route_merge(store, flow)
    else:
        ControlService(database=store.database).cancel(flow)
        assert store.stops.has_pending(job.flow_id)
    # Result recovery may finish, but the stop or merged cleanup remains outstanding.
    result_clock.now += timedelta(seconds=30)
    if remote_receipt:
        assert await apply_result(subject, job, result) is models.JobState.DONE
        comment = next(r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.CommentEffect))
        assert comment.state is result_models.EffectState.SUCCEEDED
        assert store.jobs.get_job(job.id).result_applied_at is not None
    else:
        with pytest.raises(result_models.ResultPending):
            await apply_result(subject, job, result)
        assert store.jobs.get_job(job.id).result_applied_at is None
    assert len(calls) == 1
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == (
        [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING, models.JobKind.ARCHIVE] if transition == "merge"
        else [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]
    )
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.ARCHIVED
    assert store.flows.get_flow_execution(job.flow_id).released_at is None


async def test_unknown_comment_is_not_resubmitted_and_keeps_result_pending(scenario, result_clock, monkeypatch) -> None:
    store, github, job, result = scenario
    sent = []

    async def ambiguous_post(issue, body):
        sent.append((issue.number, body))
        raise GitHubError(GitHubErrorKind.TRANSIENT, "comment")

    monkeypatch.setattr(Issue, "comment", ambiguous_post)
    for _ in range(3):
        with pytest.raises(result_models.ResultPending):
            await apply_result(coordinator(store, github), job, result)
        result_clock.now += timedelta(seconds=30)
    assert len(sent) == 1
    assert store.jobs.get_job(job.id).result_applied_at is None
    assert store.jobs.has_pending_result(job.flow_id)


async def test_final_commit_failure_rolls_back_completion_but_keeps_effect_receipt(
    scenario, monkeypatch,
) -> None:
    # Even a failure after setting the result marker must roll back the whole database unit.
    store, github, job, result = scenario

    original = JobStore.complete_locked_result
    before = store.reviews.for_job(job)

    def interrupted_finalization(repository, current, *args, **kwargs):
        assert original(repository, current, *args, **kwargs)
        assert repository.get_job(current.id).result_applied_at is not None
        raise RuntimeError("commit interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(JobStore, "complete_locked_result", interrupted_finalization)
        with pytest.raises(RuntimeError, match="commit interrupted"):
            await apply_result(coordinator(store, github), job, result)
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]
    assert store.jobs.get_job(job.id).result_applied_at is None
    assert store.reviews.for_job(job) == before
    comment = next(r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.CommentEffect))
    assert comment.state is result_models.EffectState.SUCCEEDED and comment.receipt is not None
    await apply_result(coordinator(store, github), job, result)
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert len(github.comments) == 1
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]


async def test_cancel_during_remote_lookup_does_not_authorize_a_comment(
    scenario, monkeypatch
) -> None:
    store, github, job, result = scenario

    async def cancel_during_lookup(issue, marker):
        ControlService(database=store.database).cancel(store.flows.get_flow(job.flow_id))

    monkeypatch.setattr(Issue, "find_comment", cancel_during_lookup)
    with pytest.raises(result_models.ResultPending):
        await apply_result(coordinator(store, github), job, result)
    assert store.stops.has_pending(job.flow_id)
    await apply_result(coordinator(store, github), job, result)
    assert store.flows.get_flow(job.flow_id).state is models.FlowState.ARCHIVED
    assert github.comments == []
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert store.stops.has_pending(job.flow_id)
    assert store.flows.get_flow_execution(job.flow_id).released_at is None
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]


async def test_concurrent_application_has_one_remote_sender(scenario, monkeypatch) -> None:
    store, github, job, result = scenario
    started, release = asyncio.Event(), asyncio.Event()
    original = Issue.comment

    async def delayed_comment(issue, body):
        comment_id = await original(issue, body)
        started.set()
        await release.wait()
        return comment_id

    monkeypatch.setattr(Issue, "comment", delayed_comment)
    subject = coordinator(store, github)
    first = asyncio.create_task(apply_result(subject, job, result))
    second = None
    try:
        await asyncio.wait_for(started.wait(), timeout=1)
        second = asyncio.create_task(subject.results.apply(job.id))
        await asyncio.sleep(0)
        assert not second.done()
    finally:
        release.set()
        await first
        if second is not None:
            await second
    assert len(github.comments) == 1
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]


async def test_process_interruption_recovers_effect_without_duplicate_comment(scenario, monkeypatch) -> None:
    store, github, job, result = scenario
    accepted = asyncio.Event()
    original = Issue.comment

    async def interrupted_comment(issue, body):
        await original(issue, body)
        accepted.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(Issue, "comment", interrupted_comment)
    running = asyncio.create_task(apply_result(coordinator(store, github), job, result))
    await asyncio.wait_for(accepted.wait(), timeout=1)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    comment = next(r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.CommentEffect))
    assert comment.state is result_models.EffectState.RUNNING
    store.results.recover_claims()
    await apply_result(coordinator(store, github), job, result)
    assert len(github.comments) == 1
    assert [j.kind for j in store.jobs.list_jobs(job.flow_id)] == [models.JobKind.INITIAL, models.JobKind.ASK, models.JobKind.CODING, models.JobKind.CODING]


async def test_rate_limit_waits_then_retries_a_definitely_rejected_request(
    scenario, result_clock, monkeypatch
) -> None:
    store, github, job, result = scenario
    original = Issue.comment
    attempts = []

    async def limited_comment(issue, body):
        attempts.append((issue.number, body))
        if len(attempts) == 1:
            raise GitHubError(
                GitHubErrorKind.RATE_LIMITED,
                "comment",
                status_code=429,
                retry_after="60",
                request_rejected=True,
            )
        return await original(issue, body)

    monkeypatch.setattr(Issue, "comment", limited_comment)
    with pytest.raises(result_models.ResultPending):
        await apply_result(coordinator(store, github), job, result)
    record = next(r for r in store.results.list_effects(job.id) if isinstance(r.payload, result_models.CommentEffect))
    assert record.state is result_models.EffectState.RETRY and record.dispatched_at is None
    result_clock.now += timedelta(seconds=10)
    with pytest.raises(result_models.ResultPending):
        await apply_result(coordinator(store, github), job, result)
    assert len(attempts) == 1
    result_clock.now += timedelta(seconds=60)
    await apply_result(coordinator(store, github), job, result)
    assert len(attempts) == 2 and len(github.comments) == 1


async def test_codex_restart_before_ack_replays_without_opening_twice(
    store, prepared_initial, server, tmp_path, monkeypatch,
):
    # The controller committed the delivery, but the worker lost the acknowledgement.
    flow, subject, github, request, prepared = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    assignment = assignment_args(
        flow_id=flow.id, job_id=job.id, assignment_token=job.assignment_token,
        task=subject.load_coding_task(job),
    )
    state = ExecutionState(tmp_path, flow.id)
    state.record_received(assignment)
    state.record_started()
    monkeypatch.setenv("CASE", "success")
    turn = await server.start("task", tmp_path)
    assert turn.exit_code == 0 and turn.session_id
    result = prepared.model_copy(update={"session_id": turn.session_id, "last_message": turn.last_message})
    state.complete(result)
    await apply_result(subject, job, result)
    assert len(github.opened) == 1

    executor = Mock(spec=WorkerExecutor)

    def restart():
        return WorkerExecution(worker_id="worker-a", executor=executor, state=ExecutionState(tmp_path, flow.id))

    worker = restart()
    replay = worker.result_for_registration()
    assert isinstance(replay, Succeeded) and replay.result == result
    await apply_result(coordinator(store, github), job, replay.result)
    worker.on_result_accepted(ResultAcceptance(job_id=job.id, assignment_token=job.assignment_token, state="done"))
    assert restart().result_for_registration() is None
    executor.execute.assert_not_called()
    assert len((tmp_path / "turns").read_text().splitlines()) == 1
    assert len(github.opened) == 1
