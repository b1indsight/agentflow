"""PostgreSQL merge archival, original stop fences, and atomic resource release."""

from datetime import timedelta

import pytest

from app.contracts.protocol.execution import (
    ArchiveResult,
    ArchiveTask,
    ExecutionStopped,
    Failed,
    RecoveryDescriptor,
)
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.persistence.activity import ActivityStore
from app.persistence.flows import FlowStore
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, coordinator
from tests.test_merge import merge_payload, route_merge
from tests.test_workflow_transactions import accepted_coding, bound_review_flow
from tests.worker_fixtures import server_callbacks
from tests.workspace_fixtures import register_worker


@pytest.fixture
async def running_cleanup(store, recording_resources):
    """A workspace Archive job, distinct from a control-only merge notification."""
    flow = bound_review_flow(store)
    delivery = store.attempts.get_delivery(flow.id)
    delivery.state = DeliveryState.MERGED
    delivery.merged_at, delivery.merge_commit_sha = store.now(), "a" * 40
    store.attempts.update_delivery(delivery)
    with store.flows.locked(flow.id) as context:
        context.flow.archive_reason = ArchiveReason.SUCCEEDED
        store.flows.using(context.database).transition(context.flow, FlowEvent.FINALIZATION_REQUESTED)
    enqueue_job(store, flow.id, JobKind.ARCHIVE)
    subject = coordinator(store, RecordingGitHub())
    old = store.assignments.assign_job("worker-a", "old", "epoch-a")
    task = await subject.prepare(old)
    assert isinstance(task, ArchiveTask)
    assert store.assignments.start_assignment(old.id, task.attempt_id, "worker-a", "old", "epoch-a")
    return subject, flow, old, task


async def test_failed_workspace_archive_dispatches_one_new_job(store, running_cleanup):
    # An interrupted worktree removal can lose its success receipt. The replacement
    # must target the same allocation even if the failure ACK was lost as well.
    subject, flow, old, task = running_cleanup
    failed = Failed(job_id=old.id, assignment_token="old", error="cleanup interrupted")
    assert store.assignments.record_assignment_result(old.id, "worker-a", "old", "epoch-a", failed) == "pending"
    assert await subject.results.apply(old.id) is JobState.FAILED
    assert store.flows.try_archive(flow.id) is None
    retry = store.assignments.assign_job("worker-a", "new", "epoch-a")
    assert retry is not None and retry.id > old.id
    assert (retry.workspace, retry.generation) == (old.workspace, old.generation)
    assert await subject.prepare(retry) == task
    assert store.assignments.record_assignment_result(old.id, "worker-a", "old", "epoch-a", failed) == "applied"
    assert await subject.results.apply(old.id) is JobState.FAILED
    assert [j.id for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.ARCHIVE] == [old.id, retry.id]
    assert store.assignments.start_assignment(retry.id, task.attempt_id, "worker-a", "new", "epoch-a")
    result = ArchiveResult(**task.model_dump(), cleanup="already_absent")
    assert await apply_result(subject, retry, result) is JobState.DONE
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is not None


async def test_archive_retry_cannot_clean_a_new_delivery(store, running_cleanup):
    subject, flow, old, _ = running_cleanup
    failed = Failed(job_id=old.id, assignment_token="old", error="interrupted")
    store.assignments.record_assignment_result(old.id, "worker-a", "old", "epoch-a", failed)
    await subject.results.apply(old.id)
    retry = store.assignments.assign_job("worker-a", "new", "epoch-a")
    delivery = store.attempts.get_delivery(flow.id)
    delivery.version += 1
    store.attempts.update_delivery(delivery)
    assert await subject.prepare(retry) is JobState.FAILED
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.jobs.list_jobs(flow.id)[-1].id == retry.id


async def test_archive_restart_hint_cannot_authorize_resume(server_runtime, running_cleanup):
    _, _, old, _ = running_cleanup
    handler = server_callbacks(server_runtime(), "worker-a", "epoch-a")
    assert await handler._recover(RecoveryDescriptor(
        job_id=old.id, assignment_token="old", state="started", archive_resume=True,
    )) is None


async def test_archive_release_rolls_back_and_replays_atomically(store, service, monkeypatch):
    # A failed stop transaction must not publish a reusable controller generation.
    job, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(job.flow_id)
    await route_merge(store, flow)
    archived = store.flows.get_flow(flow.id)
    activity = ActivityStore(store.database).archived(flow.id, flow.required_attempt_id)
    stop = store.stops.pending("worker-a")
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="original-executor")
    original = FlowStore.release_flow_execution

    def interrupted(self, flow_id):
        assert original(self, flow_id)
        raise RuntimeError("commit interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(FlowStore, "release_flow_execution", interrupted)
        with pytest.raises(RuntimeError, match="commit interrupted"):
            store.stops.confirm("worker-a", receipt, "epoch-a")
    assert store.stops.pending("worker-a") == stop
    assert store.flows.get_flow_execution(flow.id).released_at is None
    current = next(w for w in store.workers.list_workspaces("worker-a") if w.workspace == job.workspace)
    assert (current.current_job_id, current.generation) == (job.id, job.generation)
    other = service.create_flow("owner/repo", 999, 42)
    assert store.assignments.assign_job("worker-a", "next", "epoch-a") is None

    assert store.stops.confirm("worker-a", receipt, "epoch-a")
    assert store.stops.confirm("worker-a", receipt, "epoch-a")
    assert store.flows.get_flow(flow.id) == archived
    assert ActivityStore(store.database).archived(flow.id, flow.required_attempt_id) == activity
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert flow.id not in [item.id for item in store.flows.list_flows(active_only=True)]
    assert store.assignments.assign_job("worker-a", "next", "epoch-a").flow_id == other.id


async def test_archive_fences_do_not_release_binding(store):
    job, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(job.flow_id)
    await route_merge(store, flow)
    stop = store.stops.pending("worker-a")
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="original-executor")
    for worker, evidence, epoch in [
        ("worker-b", receipt, "epoch-a"),
        ("worker-a", receipt.model_copy(update={"assignment_token": "old"}), "epoch-a"),
        ("worker-a", receipt, "old"),
    ]:
        assert not store.stops.confirm(worker, evidence, epoch)
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.stops.confirm("worker-a", receipt, "epoch-a")
    assert store.flows.get_flow_execution(flow.id).released_at is not None


async def test_merge_after_abandonment_cannot_adopt_a_released_binding(
    store, service, completed_open_initial
):
    # A historical merge observation cannot resurrect the archived round's workspace.
    flow, _subject, _github, _request, _result = completed_open_initial
    service.cancel(flow)
    stop = store.stops.pending("worker-a")
    assert store.stops.confirm(
        "worker-a", ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned"), "epoch",
    )
    with pytest.raises(ValueError, match="archived"):
        service.retry(flow)
    activity = ActivityStore(store.database)
    archived = activity.archived(flow.id, flow.required_attempt_id)
    assert archived is not None and archived.metadata["archive_reason"] == "abandoned"
    payload = merge_payload(flow)
    payload["pull_request"]["merged_at"] = (
        archived.occurred_at - timedelta(seconds=5)
    ).isoformat()
    await route_merge(store, flow, payload=payload)
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow(flow.id).archive_reason is ArchiveReason.SUCCEEDED
    assert activity.archived(flow.id, flow.required_attempt_id) == archived
    history = activity.history(flow.id, flow.required_attempt_id)
    merges = [item for item in history if item.kind == "merge"]
    assert len(merges) == 1
    assert merges[0].metadata["merge_commit_sha"] == "a" * 40
    assert len([item for item in history if item.kind == "archive_correction"]) == 1
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert [job for job in store.jobs.list_jobs(flow.id) if job.kind is JobKind.ARCHIVE] == []
    register_worker(store, "worker-b", repo=flow.repo, epoch="epoch-b")
    assert store.assignments.assign_job("worker-b", "adopt", "epoch-b") is None
    assert store.assignments.assign_job("worker-a", "archive", "epoch") is None


async def test_expired_merged_executor_is_pinned_until_original_worker_returns(store, service):
    old, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(old.flow_id)
    await route_merge(store, flow)
    store.workers.worker_disconnected("worker-a", connection_epoch="epoch-a")
    now = store.now()
    store._db._clock = lambda: now + timedelta(hours=1)
    store.assignments.sweep_expired_assignments()
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow(flow.id).archive_reason is ArchiveReason.SUCCEEDED
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.jobs.get_job(old.id).state is JobState.RUNNING
    assert "executor" in store.jobs.get_job(old.id).last_error
    with pytest.raises(ValueError, match="archived"):
        service.retry(flow)
    register_worker(store, "worker-b", repo=flow.repo, epoch="epoch-b")
    assert store.assignments.assign_job("worker-b", "other", "epoch-b") is None
    register_worker(store, "worker-a", repo=flow.repo, epoch="new-epoch")
    assert not store.assignments.resume_assignment(old.id, "worker-a", "triage-token", "new-epoch")


@pytest.mark.parametrize("journal", ["missing", "started-without-executor"])
async def test_merged_coding_process_without_exit_proof_cannot_unlock_archive(store, journal, server_runtime):
    old, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(old.flow_id)
    await route_merge(store, flow)
    runtime = server_runtime()
    handler = server_callbacks(runtime, "worker-a", "restart")
    register_worker(store, "worker-a", repo=flow.repo, epoch="restart")
    if journal == "missing":
        await handler._reject_missing_journal(old.id)
    else:
        assert await handler._recover(RecoveryDescriptor(
            job_id=old.id, assignment_token=old.assignment_token,
            state="started", executor_active=False,
        )) is None
    assert store.jobs.get_job(old.id).state is JobState.RUNNING
    assert store.jobs.get_job(old.id).result_received_at is None
    assert store.flows.get_flow_execution(flow.id).released_at is None
