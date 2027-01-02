from datetime import timedelta

import pytest

from app.contracts.protocol.common import StopProgress
from app.contracts.protocol.execution import ExecutionStopped, Failed
from app.contracts.result_models import EffectState, PullRequestEffect, ResultPlan
from app.controler.workflow.creation import FlowService
from app.controler.workflow.effects import ResultEffects
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.github import PullRequest
from app.persistence.cancellation import cancellation_status
from app.persistence.console import ConsoleStore
from app.plugins import get_plugin_manager
from app.plugins.hookspecs import hookimpl
from tests.flow_fixtures import bind_open_pr, commit_result, enqueue_job, sql_exec
from tests.github import RecordingGitHub
from tests.test_coordinator import coordinator
from tests.test_merge import route_merge
from tests.workspace_fixtures import confirm_stop, register_worker


def queued_initial(store):
    flow = store.flows.create_flow("owner/repo", 1, 1)
    register_worker(store, "w", repo=flow.repo, epoch="epoch")
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    return flow, job


def running(store):
    flow, job = queued_initial(store)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    assert JobSchedulingService(store.database).assign_job("w", "token", "epoch")
    assert store.assignments.start_assignment(job.id, attempt.id, "w", "token", "epoch")
    return flow, store.jobs.get_job(job.id)


def test_cancel_retains_slot_and_fence_past_recovery_timeout(store, service):
    flow, job = running(store)
    service.cancel(flow)
    assert store.flows.get_flow_execution(flow.id).released_at is None
    stop, = store.stops.pending_for_worker("w")
    assert stop.job_id == job.id and stop.assignment_token == "token"
    store._db._clock = lambda: job.created_at + timedelta(days=1)
    store.workers.recover_abandoned_assignments()
    store._db._clock = lambda: job.created_at + timedelta(days=2)
    store.assignments.sweep_expired_assignments()
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.jobs.get_job(job.id).assignment_token == "token"


def test_cli_cancel_database_denial_does_not_leak_connection_details(store, monkeypatch):
    from psycopg.errors import InsufficientPrivilege
    from typer.testing import CliRunner

    from app import cli
    from app.persistence.flows import FlowStore

    flow, _ = running(store)
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    def denied(*args):
        raise InsufficientPrivilege("connection details secret123 /private/local")

    monkeypatch.setattr(FlowStore, "mark_cancellation", denied)
    result = CliRunner().invoke(cli.app, ["flow", "cancel", str(flow.id)])
    assert result.exit_code == 1 and "Check database access" in result.output
    assert "secret123" not in result.output and "/private/local" not in result.output
    assert store.flows.get_flow(flow.id).archive_reason is None and not store.stops.has_pending(flow.id)


def test_cli_retry_is_bound_to_attempt_and_hides_diagnostic_secrets(store, monkeypatch):
    # A retry sent after a reopen must not abandon the selected replacement.
    from typer.testing import CliRunner

    from app import cli

    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    flow, job = running(store)
    runner = CliRunner()
    args = ["flow", "cancel", str(flow.id)]
    stale = runner.invoke(cli.app, [*args, "--attempt", str(flow.required_attempt_id + 1)])
    assert stale.exit_code == 1 and "stale" in stale.output
    assert not store.stops.has_pending(flow.id)
    accepted = runner.invoke(cli.app, args)
    assert accepted.exit_code == 0 and "request=accepted stop_pending=True workspace=held" in accepted.output
    duplicate = runner.invoke(cli.app, [*args, "--attempt", str(flow.required_attempt_id)])
    assert "request=already_requested" in duplicate.output
    sql_exec(store, "UPDATE jobs SET last_error='/private/local/path secret123' WHERE id=%s", (job.id,))
    stop, = store.stops.pending_for_worker("w")
    shown = runner.invoke(cli.app, ["flow", "show", str(flow.id)])
    assert shown.exit_code == 0 and "stop=pending workspace=held" in shown.output
    for value in ("/private/local", "secret123", stop.workspace, stop.request_id, job.assignment_token):
        assert value not in shown.output


def test_progress_requires_current_fence_and_cannot_release(store, service):
    # A delayed diagnostic from a replaced connection must not overwrite a newer observation.
    flow, job = running(store)
    assert service.cancel(flow).disposition == "accepted"
    assert service.cancel(flow).disposition == "already_requested"
    stop, = store.stops.pending_for_worker("w")
    evidence = StopProgress(request_id=stop.request_id, reason="ownership_unknown", retry_after_seconds=2)
    store.stops.observe("w", "epoch", job.id, "token", evidence)
    failure = evidence.model_copy(update={"reason": "cleanup_failed"})
    store.stops.observe("w", "old", job.id, "token", failure)
    store.stops.observe("w", "epoch", job.id, "wrong", failure)
    store.stops.observe("w", "epoch", job.id, "token", failure.model_copy(update={"request_id": "wrong"}))
    progress = ConsoleStore(store.database).detail(flow.id).cancellation
    assert progress.blockers == ["ownership_unknown"] and progress.retry_after_seconds == 2
    assert progress.workspace == "held" and progress.stop == "pending"
    assert stop.request_id not in progress.model_dump_json()
    store.stops.observe("w", "epoch", job.id, "token", failure)
    assert cancellation_status(store.database, flow.id, flow.required_attempt_id).progress.blockers == ["cleanup_failed"]
    store.workers.worker_disconnected("w", connection_epoch="epoch")
    disconnected = ConsoleStore(store.database).detail(flow.id).cancellation
    assert disconnected.blockers == ["worker_offline"] and disconnected.last_cleanup_failed
    assert disconnected.observed_at and disconnected.retry_after_seconds is None
    register_worker(store, "w", repo=flow.repo, epoch="next")
    assert not ConsoleStore(store.database).detail(flow.id).cancellation.blockers
    assert store.stops.has_pending(flow.id)
    assert store.flows.get_flow_execution(flow.id).released_at is None


def test_confirmation_requires_current_epoch_and_exact_request(store, service):
    flow, job = running(store)
    service.cancel(flow)
    stops = store.stops
    stop, = stops.pending_for_worker("w")
    receipt = ExecutionStopped(
        job_id=job.id,
        flow_id=flow.id,
        request_id=stop.request_id,
        assignment_token="token",
        execution_nonce="owned",
    )
    assert not stops.confirm("w", receipt, "old")
    assert stops.confirm("w", receipt, "epoch")
    assert stops.confirm("w", receipt, "epoch")
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    progress = ConsoleStore(store.database).detail(flow.id).cancellation
    assert progress.stop == "confirmed" and progress.workspace == "released"


def test_cancel_during_followup_preparation_stops_last_dispatched_job(store, service):
    # A review-waiting Flow still owns its checkout; an unsent followup has no worker journal.
    flow, job = running(store)
    assert store.assignments.finish_assignment(job.id, "w", "token", JobState.DONE, "epoch")
    sql_exec(store, "UPDATE jobs SET result_received_at=now() WHERE id=%s", (job.id,))
    followup = enqueue_job(store, flow.id, JobKind.CODING)
    assert JobSchedulingService(store.database).assign_job("w", "preparing", "epoch").id == followup.id
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    assert stop is not None and stop.job_id == job.id
    assert store.flows.get_flow_execution(flow.id).released_at is None


def test_drain_survives_reconnect_and_allows_bound_followup(store, service):
    flow, job = running(store)
    store.workers.drain("w", True)
    register_worker(store, "w", repo=flow.repo, epoch="next")
    assert store.workers.list_workers()[0].draining
    # The existing flow still owns the worker; only new Flow allocation is disabled.
    assert store.assignments.finish_assignment(job.id, "w", "token", JobState.DONE, "next")
    next_job = enqueue_job(store, flow.id, JobKind.CODING)
    assert JobSchedulingService(store.database).assign_job("w", "revision", "next").id == next_job.id
    assert store.assignments.finish_assignment(next_job.id, "w", "revision", JobState.DONE, "next")
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    assert confirm_stop(store, "w", stop, "next")
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    another = store.flows.create_flow("owner/another", 2, 1)
    register_worker(store, "w", repo=another.repo, epoch="next")
    enqueue_job(store, another.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "new", "next") is None
    store.workers.drain("w", False)
    assert JobSchedulingService(store.database).assign_job("w", "new", "next") is not None


def test_never_dispatched_cancel_needs_no_stop(store, service):
    flow = store.flows.create_flow("owner/repo", 1, 1)
    enqueue_job(store, flow.id, JobKind.INITIAL)
    service.cancel(flow)
    assert store.stops.pending_for_worker("w") == []
    progress = ConsoleStore(store.database).detail(flow.id).cancellation
    assert progress.stop == "not_required" and progress.workspace == "unassigned"


@pytest.mark.parametrize("reconnect", [False, True])
async def test_merge_during_cancel_retains_binding_until_original_stop_settles(store, service, reconnect):
    flow, job = running(store)
    bind_open_pr(store, flow, "flow/1", 17, head="b" * 40)
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    binding = store.flows.get_flow_execution(flow.id)
    await route_merge(store, flow)
    archived = store.flows.get_flow(flow.id)
    assert (archived.state, archived.archive_reason) == (FlowState.ARCHIVED, ArchiveReason.SUCCEEDED)
    assert store.stops.pending_for_worker("w") == [stop]
    assert store.flows.get_flow_execution(flow.id) == binding
    assert service.cancel(flow).disposition == "merged"
    progress = ConsoleStore(store.database).detail(flow.id).cancellation
    assert progress.outcome == "merged" and progress.workspace == "held"
    # The merge corrects an already archived attempt, without scheduling work.
    assert store.jobs.list_jobs(flow.id)[-1].id == job.id
    successor = store.flows.create_flow(flow.repo, 2, 1)
    queued = enqueue_job(store, successor.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "before-stop", "epoch") is None
    assert confirm_stop(store, "w", stop, "epoch")
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    epoch = "reconnected" if reconnect else "epoch"
    if reconnect:
        register_worker(store, "w", repo=flow.repo, epoch=epoch)
    replacement = JobSchedulingService(store.database).assign_job("w", "replacement", epoch)
    assert replacement is not None and replacement.id == queued.id
    job = store.jobs.get_job(job.id)
    assert replacement.workspace == job.workspace and replacement.generation == job.generation + 1
    assert store.flows.get_flow(flow.id) == archived


@pytest.mark.parametrize("kind", ["comment", "label", None])
def test_unresolved_dispatched_effect_blocks_stop_except_skipped_status_labels(store, service, kind):
    flow, job = running(store)
    # Only skipped display updates can settle without a remote receipt, not other writes.
    with store.database.connection() as conn:
        conn.execute(
            "INSERT INTO result_applications(job_id,digest,plan,created_at) VALUES(%s,'digest','{}',now())",
            (job.id,),
        )
        conn.execute(
            "INSERT INTO result_effects(job_id,effect_key,position,payload,state,dispatched_at,next_attempt_at)"
            " VALUES(%s,'effect',0,jsonb_build_object('kind',%s::text),'skipped',now(),now())",
            (job.id, kind),
        )
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
    if kind != "label":
        assert not store.stops.confirm("w", receipt, "epoch")
        assert store.flows.get_flow_execution(flow.id).released_at is None
        assert [s.state for s in store.stops.pending_for_worker("w")] == ["stopped"]
        progress = ConsoleStore(store.database).detail(flow.id).cancellation
        assert progress.stop == "stopped" and "remote_effect" in progress.blockers
        assert all(w.current_job_id is None for w in store.workers.list_workspaces("w"))
        sql_exec(store, "UPDATE result_effects SET receipt='{}' WHERE job_id=%s", (job.id,))
    assert store.stops.confirm("w", receipt, "epoch")
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is not None


def test_stopped_writer_does_not_block_its_pending_terminal_application(store, service):
    # Stop may arrive while a worker terminal is durable but still awaiting effects.
    # Its exact claim can clear without stranding the result application behind it.
    flow, job = running(store)
    terminal = Failed(job_id=job.id, assignment_token="token", error="worker stopped")
    assert store.assignments.record_assignment_result(job.id, "w", "token", "epoch", terminal) == "pending"
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
    assert not store.stops.confirm("w", receipt, "epoch")
    assert [s.state for s in store.stops.pending_for_worker("w")] == ["stopped"]
    assert all(w.current_job_id is None for w in store.workers.list_workspaces("w"))
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert commit_result(store, job.id, JobState.FAILED)
    assert store.stops.confirm("w", receipt, "epoch")
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED


async def test_finished_flow_releases_issue_while_workspace_waits_for_stop(store, service):
    flow, _job = running(store)
    bind_open_pr(store, flow, "flow/1", 17)
    service.cancel(flow)
    assert store.flows.get_active_flow(flow.repo, flow.issue_number) is None
    assert store.flows.get_flow_execution(flow.id).released_at is None
    await route_merge(store, flow)
    stop, = store.stops.pending_for_worker("w")
    assert confirm_stop(store, "w", stop, "epoch")
    store._db._clock = lambda: flow.created_at + timedelta(days=1)
    store.workers.recover_abandoned_assignments()
    store._db._clock = lambda: flow.created_at + timedelta(days=2)
    store.assignments.sweep_expired_assignments()
    assert store.flows.get_flow_execution(flow.id).released_at is not None


def test_lost_started_ack_cannot_requeue_then_cancel_as_unsent(store, service):
    flow, job = queued_initial(store)
    assert JobSchedulingService(store.database).assign_job("w", "token", "epoch")
    assert store.assignments.authorize_dispatch(job.id, "w", "token", "epoch")
    assert not store.assignments.requeue_assignment(job.id, "w", "token", "epoch")
    store.workers.worker_disconnected("w", "lost ACK", "epoch")
    store._db._clock = lambda: job.created_at + timedelta(days=1)
    assert store.assignments.sweep_expired_assignments() == (0, 1)
    assert store.flows.get_flow_execution(flow.id).released_at is None
    service.cancel(flow)
    assert len(store.stops.pending_for_worker("w")) == 1
    assert store.flows.get_flow_execution(flow.id).released_at is None


def test_cancel_during_preparation_releases_slot_without_nonexistent_journal(store, service):
    flow, job = queued_initial(store)
    assert JobSchedulingService(store.database).assign_job("w", "preparing", "epoch")
    service.cancel(flow)
    assert store.stops.pending_for_worker("w") == []
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert store.jobs.get_job(job.id).state is JobState.FAILED
    assert store.workers.list_workers()[0].current_job_id is None
    assert not store.assignments.authorize_dispatch(job.id, "w", "preparing", "epoch")
    replacement = store.flows.create_flow("owner/repo", 2, 1)
    next_job = enqueue_job(store, replacement.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "replacement", "epoch").id == next_job.id
    assert not store.assignments.clear_preparation(job.id, "w", "preparing", "epoch")
    assert any(w.current_job_id == next_job.id for w in store.workers.list_workspaces("w"))


def test_cancel_new_unassigned_attempt_does_not_reuse_older_release(store, service):
    # The binding table has a single row per Flow and retains the previous release after resume.
    flow, _ = running(store)
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    assert confirm_stop(store, "w", stop, "epoch")
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    assert service.cancel(resumed, expected_attempt_id=flow.required_attempt_id).disposition == "stale"
    assert service.cancel(resumed).disposition == "accepted"
    status = cancellation_status(store.database, flow.id, resumed.required_attempt_id)
    assert status.progress.workspace == "unassigned" and status.request is None


def test_confirmed_stop_can_be_reacknowledged_after_flow_rebind(store, service):
    flow, _ = running(store)
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("w")
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="old-owned")
    assert store.stops.confirm("w", receipt, "epoch")
    service.resume(store.flows.get_flow(flow.id), expected_attempt_id=flow.required_attempt_id)
    register_worker(store, "new-worker", repo=flow.repo, epoch="new-epoch")
    replacement = JobSchedulingService(store.database).assign_job("new-worker", "new-token", "new-epoch")
    assert replacement is not None
    before = store.flows.get_flow_execution(flow.id)
    register_worker(store, "w", epoch="reconnect")
    assert store.stops.confirm("w", receipt, "reconnect")
    assert store.flows.get_flow_execution(flow.id) == before
    assert store.jobs.get_job(replacement.id).assignment_token == "new-token"


@pytest.mark.parametrize("remote_state", ["open", "closed", "merged"])
@pytest.mark.parametrize("tree", [False, True])
async def test_cancelled_creation_persists_pr_identity_and_merge_before_stop(
    store, service, tree,
    remote_state,
    recording_resources,
):
    flow, job = running(store)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/1")
    delivery.state, delivery.base_branch, delivery.head_sha = (
        DeliveryState.OPENING,
        "main",
        "a" * 40,
    )
    store.attempts.update_delivery(delivery)
    effect = PullRequestEffect(
        key="pr",
        installation_id=1,
        repo=flow.repo,
        branch=delivery.branch,
        base_branch="main",
        head_sha="a" * 40,
        title="fixture",
        body="fixture",
    )
    plan = ResultPlan(
        job_id=job.id,
        flow_id=flow.id,
        attempt_id=flow.current_attempt_id,
        digest="fixture",
        state=JobState.DONE,
        delivery=delivery,
        effects=[effect],
    )
    store.results.prepare(plan)
    record = store.results.claim(job.id, "sender")
    store.results.mark_dispatched(record)
    store.results.finish(record, EffectState.UNCERTAIN, error="lost response", delay=0)
    dependent = FlowService(store.database).create_flow(
        flow.repo, None, flow.installation_id, task_content="wait for PR", depends_on=[flow.id],
    )
    if tree:
        root = store.flows.create_flow(flow.repo, 2, flow.installation_id)
        store.flows.set_child_flow_ids(root.id, [flow.id])
        preview = service.preview_archive_tree(root.id, root.required_attempt_id)
        batch = service.finish(root, reason=ArchiveReason.ABANDONED, summary="",
                               expected_attempt_id=root.required_attempt_id, descendant_scope=preview.fingerprint())
        assert {item.id: item.state for item in batch} == {
            flow.id: FlowState.FINALIZING, root.id: FlowState.ARCHIVED, dependent.id: FlowState.ARCHIVED,
        }
    else:
        service.cancel(flow)
    assert store.flows.get_flow(flow.id).state is FlowState.FINALIZING
    assert store.flows.get_flow(dependent.id).state is FlowState.ARCHIVED
    remote = PullRequest(
        title="PR",
        body="",
        number=17,
        repo=flow.repo,
        state="closed" if remote_state == "merged" else remote_state,
        head_repository=flow.repo,
        head_branch=delivery.branch,
        base_branch="main",
        head_sha="a" * 40,
        base_sha="b" * 40,
        merged=remote_state == "merged",
        merged_at=store.database.now() if remote_state == "merged" else None,
        merge_commit_sha="c" * 40 if remote_state == "merged" else None,
    )
    github = RecordingGitHub()
    github.pull_request = remote
    observed: list[FlowState] = []

    class ArchivedPlugin:
        @hookimpl
        def on_archived(self, flow):
            observed.append(store.flows.get_flow(flow.id).state)

    plugins = get_plugin_manager()
    plugins.register(ArchivedPlugin())
    assert (
        await ResultEffects(
            github,
            database=store.database,
            plugins=plugins,
        ).run(plan)
        is None
    )
    assert observed == ([FlowState.ARCHIVED] if remote_state == "merged" else [])
    assert store.flows.get_flow(dependent.id).archive_reason is ArchiveReason.ABANDONED
    recovered = store.attempts.get_delivery(flow.id)
    assert recovered.pr_number == 17 and recovered.state is DeliveryState(remote_state)
    assert recovered.merge_commit_sha == remote.merge_commit_sha
    assert store.flows.get_flow_by_pr(flow.repo, 17).id == flow.id
    current = store.flows.get_flow(flow.id)
    assert current.state is (
        FlowState.ARCHIVED if remote_state == "merged" else FlowState.FINALIZING
    )
    stop, = store.stops.pending_for_worker("w")
    assert confirm_stop(store, "w", stop, "epoch")
    if remote_state == "merged":
        assert current.archive_reason is ArchiveReason.SUCCEEDED
        notice = store.jobs.list_jobs(flow.id)[-1]
        assert notice.kind is JobKind.ARCHIVE and notice.assigned_worker_id is None
        assert notice.assignment_token is None
        assert notice.result_payload["terminal"]["type"] == "merge_archive"
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert JobSchedulingService(store.database).assign_job("w", "archive", "epoch") is None


async def test_preparation_result_releases_cancelled_binding_after_application(
    store, service, recording_resources
):
    flow, job = queued_initial(store)
    assigned = JobSchedulingService(store.database).assign_job("w", "preparing", "epoch")
    assert assigned is not None
    message = Failed(job_id=job.id, assignment_token="preparing", error="prepare failed")
    store.jobs.record_control_result(assigned, message, "prepare failed")
    service.cancel(flow)
    assert store.stops.pending_for_worker("w") == []
    assert store.flows.get_flow_execution(flow.id).released_at is None
    await coordinator(store, RecordingGitHub()).results.apply(job.id)
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert store.flows.get_flow_execution(flow.id).released_at is not None


def test_archive_tree_rollback_and_running_child(store, service, monkeypatch):
    from app.persistence.flows import FlowStore

    child, job = running(store)
    root = store.flows.create_flow(child.repo, 2, child.installation_id)
    store.flows.set_child_flow_ids(root.id, [child.id])
    preview = service.preview_archive_tree(root.id, root.required_attempt_id)
    notified = []
    monkeypatch.setattr(service, "notify_flow_state", lambda flow: notified.append(flow.id))

    archive = FlowStore.archive_attempt
    completed = []

    def fail_archive(self, flow, delivery):
        if completed:
            raise RuntimeError("archive interrupted")
        archive(self, flow, delivery)
        completed.append(flow.id)

    with monkeypatch.context() as patch:
        patch.setattr(FlowStore, "archive_attempt", fail_archive)
        with pytest.raises(RuntimeError, match="archive interrupted"):
            service.finish(root, reason=ArchiveReason.ABANDONED, summary="",
                           expected_attempt_id=root.required_attempt_id, descendant_scope=preview.fingerprint())
    assert completed == [child.id]
    assert not notified and not store.stops.has_pending(child.id)
    assert all(store.flows.get_flow(f.id).archive_reason is None for f in (child, root))
    assert store.flows.verify(child.id) == {}
    batch = service.finish(root, reason=ArchiveReason.ABANDONED, summary="",
                           expected_attempt_id=root.required_attempt_id, descendant_scope=preview.fingerprint())
    assert sorted(notified) == sorted([root.id, child.id])
    assert [s.job_id for s in store.stops.pending_for_worker("w")] == [job.id]
    assert store.flows.get_flow_execution(child.id).released_at is None
    assert {item.id: item.state for item in batch} == {
        child.id: FlowState.ARCHIVED, root.id: FlowState.ARCHIVED,
    }
