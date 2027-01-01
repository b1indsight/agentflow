"""Business-state contracts through the existing service and PostgreSQL transactions."""

from datetime import timedelta

import pytest

from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import FlowState, ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github.webhooks import normalize_webhook
from app.persistence.github_sync import CI, DISCUSSIONS
from tests.flow_fixtures import bind_open_pr, sql_one
from tests.github import RecordingGitHub
from tests.test_coordinator import claim_coding, coordinator
from tests.worker_storage import prepare_workspace


@pytest.mark.parametrize("event,reason,targets", [
    ("created", None, ("!", "!", "!", "!", "!", "!")),
    ("job_enqueued", None, (None, None, "queued", None, None, None)),
    ("job_claimed", None, ("running", None, "running", None, None, None)),
    ("assignment_requeued", None, (None, "queued", None, None, None, None)),
    ("execution_uncertain", None, ("blocked", "blocked", "blocked", "blocked", "blocked", None)),
    ("result_failed", None, ("blocked", "blocked", "blocked", "blocked", "blocked", "!")),
    ("delivery_baseline_rejected", None, ("blocked", "blocked", "blocked", "blocked", "!", "!")),
    ("delivery_applied", None, ("review", "review", "review", "review", "!", "!")),
    ("finalization_requested", "abandoned", ("finalizing",) * 5 + ("!",)),
    ("cleanup_applied", "succeeded", ("!", "!", "!", "finalizing", "finalizing", "!")),
    ("retry_requested", None, ("!", "!", "!", "queued", "!", "!")),
    ("retry_requested", "abandoned", ("!", "!", "!", "finalizing", "!", "!")),
    ("attempt_archived", "succeeded", ("!", "!", "!", "!", "archived", "!")),
    ("attempt_started", "abandoned", ("!", "!", "!", "!", "!", "queued")),
    ("job_enqueued", "abandoned", (None,) * 6),
    ("job_claimed", "succeeded", (None,) * 6),
    ("assignment_requeued", "abandoned", (None,) * 6),
    ("delivery_applied", "succeeded", ("!",) * 6),
    ("delivery_baseline_rejected", "abandoned", ("!",) * 6),
    ("finalization_requested", None, ("!",) * 6),
    ("cleanup_applied", None, ("!",) * 6),
    ("attempt_archived", None, ("!",) * 6),
])
def test_flow_events_define_transitions_noops_and_rejections(event, reason, targets):
    # In particular, blocked results can recover while blocked work cannot dispatch;
    # the independent expected matrix must not be generated from the policy's table.
    from app.domain.flow_policy import FlowEvent, decide_flow_state
    from app.domain.models import ArchiveReason

    for state, target in zip(FlowState, targets, strict=True):
        if target == "!":
            with pytest.raises(ValueError):
                decide_flow_state(state, FlowEvent(event),
                                  archive_reason=ArchiveReason(reason) if reason else None)
        else:
            assert decide_flow_state(
                state, FlowEvent(event), archive_reason=ArchiveReason(reason) if reason else None,
            ) == target


def test_only_creation_accepts_an_absent_source_state():
    from app.domain.flow_policy import FlowEvent, decide_flow_state
    from app.domain.models import ArchiveReason

    assert decide_flow_state(None, FlowEvent.CREATED, archive_reason=None) is FlowState.QUEUED
    with pytest.raises(ValueError):
        decide_flow_state(None, FlowEvent.CREATED, archive_reason=ArchiveReason.ABANDONED)
    for event in FlowEvent:
        if event is not FlowEvent.CREATED:
            with pytest.raises(ValueError):
                decide_flow_state(None, event, archive_reason=None)


def test_flow_transition_preserves_noop_and_same_state_write_semantics(store, issue_flow, activity):
    from app.domain.flow_policy import FlowEvent

    with store.flows.locked(issue_flow.id) as context:
        fresh = context.flow
        assert fresh is not None
        assert context.matches(attempt_id=issue_flow.required_attempt_id)
        assert not context.matches(attempt_id=None)
        assert not context.matches(attempt_id=issue_flow.required_attempt_id + 1)
        flows = store.flows.using(context.database)
        later = issue_flow.updated_at + timedelta(seconds=10)
        flows.transition(fresh, FlowEvent.JOB_CLAIMED, now=later)
        flows.transition(fresh, FlowEvent.JOB_CLAIMED, now=later + timedelta(seconds=1))
        assert flows.get_flow(issue_flow.id).updated_at == later
        flows.transition(fresh, FlowEvent.RESULT_FAILED, now=later + timedelta(seconds=2))
        flows.transition(fresh, FlowEvent.RESULT_FAILED, now=later + timedelta(seconds=3))
    blocked = store.flows.get_flow(issue_flow.id)
    assert blocked.state is FlowState.BLOCKED
    assert blocked.updated_at == later + timedelta(seconds=3)
    facts = activity.versioned_flow_facts(issue_flow.id)
    assert [entry.fact.kind for entry in facts] == ["created", "job_claimed", "result_failed", "result_failed"]
    # A previously read queued snapshot must not write across a newer blocked state.
    with pytest.raises(ValueError, match="no longer current"), store.flows.locked(issue_flow.id) as context:
        store.flows.using(context.database).transition(issue_flow, FlowEvent.JOB_CLAIMED)
    assert store.flows.get_flow(issue_flow.id) == blocked


def test_illegal_flow_transition_rolls_back_its_transaction(store, issue_flow, activity):
    from app.domain.flow_policy import FlowEvent

    with pytest.raises(RuntimeError, match="transaction"):
        store.flows.transition(issue_flow, FlowEvent.RESULT_FAILED)
    with pytest.raises(ValueError), store.flows.locked(issue_flow.id) as context:
        fresh = context.flow
        assert fresh is not None
        flows = store.flows.using(context.database)
        flows.transition(fresh, FlowEvent.JOB_CLAIMED)
        flows.transition(fresh, FlowEvent.ATTEMPT_STARTED)
    assert store.flows.get_flow(issue_flow.id) == issue_flow
    assert [f.kind for f in activity.flow_facts(issue_flow.id)] == ["created"]


def test_resume_does_not_replay_prior_feedback_or_cursors(store, service):
    flow = service.create_flow("owner/repo", 7, 42)
    # Attempt identities are globally allocated, not contiguous execution numbers.
    store.flows.create_flow("owner/other", 7, 42)
    delivery = bind_open_pr(store, flow, "feat/remove-login", 17)
    store.reviews.ingest(
        flow.id,
        normalize_webhook("pull_request_review", "old-feedback", {}),
        FeedbackUpdate(
            kind=ReviewItemKind.REVIEW_BODY,
            github_id=12,
            author="reviewer",
            body="Old delivery only",
            signal="request_changes",
            submitted=True,
            updated_at=store.database.now(),
        ),
        settle_seconds=0,
        submit_grace_seconds=0,
    )
    store.reconcile.discover(DISCUSSIONS + CI, 10)
    store.reconcile.hint(flow.id)
    assert store.reviews.pending(flow.id)
    assert store.reconcile.feedback_get(flow.id, "reviews") is not None
    service.cancel(flow)
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    assert store.attempts.get_delivery(flow.id).branch == f"feat/remove-login-attempt-{resumed.current_attempt_id}"
    assert store.attempts.get_current_attempt(flow).delivery == delivery
    assert store.reviews.pending(flow.id) == []
    assert store.reviews.claim_due() == []
    assert store.reconcile.feedback_get(flow.id, "reviews") is None
    assert store.reconcile.get(flow.id) is None
    assert sql_one(store, "SELECT count(*) AS n FROM review_versions")["n"] == 1


async def test_resume_before_first_delivery_still_requires_worker_naming(store, service, recording_resources):
    # A task abandoned before preparation has no branch for resume to reset.
    from app.contracts.protocol.execution import CodingTask
    from tests.workspace_fixtures import register_worker

    flow = service.create_flow("owner/repo", 8, 42)
    service.cancel(flow)
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    assert resumed.current_attempt_id != flow.current_attempt_id and store.attempts.get_delivery(flow.id) is None
    assert resumed.trace_id == flow.trace_id
    jobs = store.jobs.list_jobs(flow.id)
    assert {job.attempt_id for job in jobs} == {flow.required_attempt_id, resumed.required_attempt_id}
    assert {job.trace_id for job in jobs} == {flow.trace_id}
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    subject = coordinator(store, RecordingGitHub(refs={}))
    coding = await claim_coding(store, subject)
    task = subject.load_coding_task(coding)
    assert isinstance(task, CodingTask) and task.branch == f"feat/implement-task-attempt-{resumed.current_attempt_id}"


async def test_failed_initial_attempt_stops_workspace_before_resume(
    store, service,
    tmp_path,
    recording_resources,
    monkeypatch,
):
    # A failed INITIAL retains dirty files. Stop proves writer exit, while the next
    # controller generation prepares the checkout and preserves both round refs.
    from app.contracts.protocol.common import PROTOCOL_VERSION
    from app.contracts.protocol.execution import CodingResult, CodingTask, ExecuteRequest
    from app.domain.models import JobState
    from app.worker.execution.executor import WorkerExecutor
    from app.worker.execution.lifecycle import WorkerExecution
    from app.worker.state.execution import ExecutionState
    from app.worker.workspace.workspaces import RepositoryWorkspaces
    from tests.test_vcs import _git
    from tests.test_worker_executor import RecordingAgent
    from tests.test_worker_workspaces import managed_seed

    root, remote = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    _git("branch", "trunk", cwd=seed)
    _git("push", "origin", "trunk", cwd=seed)
    flow = service.create_flow("owner/repo", 8, 42, base_branch="trunk")
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    pool.initialize()
    default = pool.inventory()[0]
    store.workers.worker_connected("worker-a", PROTOCOL_VERSION, "epoch",
                                   workspace=default.workspace, repo_workspace_limit=1, execution_limit=10, coding_agent="codex")
    await pool.provision(flow.repo)
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch", item)
    subject = coordinator(store, RecordingGitHub(refs={}))
    job = await claim_coding(store, subject, token="first")
    task = subject.load_coding_task(job)
    assert isinstance(task, CodingTask)
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "first", "epoch")
    state = ExecutionState(root, flow.id)
    executor = WorkerExecutor(RecordingAgent(), workspaces=pool)
    assert job.flow_id == flow.id and job.assignment_token == "first"
    state.record_received(ExecuteRequest.from_job(job, task).arguments)
    state.record_started()
    binding = state.workspace_target(state.assignment)
    workspace = (await prepare_workspace(pool, binding, base_branch=task.base_branch, remote="origin", push_token=None)).path
    state.bind_workspace(binding)
    _git("checkout", "-b", task.branch, cwd=workspace)
    _git("push", "origin", task.branch, cwd=workspace)
    (workspace / "README.md").write_text("unfinished old-round changes")
    (workspace / "unfinished.txt").write_text("untracked old-round changes")
    terminal = state.complete(
        CodingResult(last_message="failed", exit_code=1)
    ).terminal
    assert (
        store.assignments.record_assignment_result(job.id, "worker-a", "first", "epoch", terminal)
        == "pending"
    )
    assert await subject.results.apply(job.id) is JobState.FAILED
    state.acknowledge(job.id, JobState.FAILED)
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch", item)
    assert store.flows.get_flow_execution(flow.id).released_at is None
    store.workers.worker_disconnected("worker-a", connection_epoch="epoch")
    later = store.database.now() + timedelta(days=1)
    monkeypatch.setattr(store._db, "_clock", lambda: later)
    store.assignments.sweep_expired_assignments()
    assert store.flows.get_flow_execution(flow.id).released_at is None
    store.workers.worker_connected("worker-a", PROTOCOL_VERSION, "epoch",
                                   workspace=default.workspace, repo_workspace_limit=1, execution_limit=10, coding_agent="codex")
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch", item)
    service.cancel(store.flows.get_flow(flow.id))
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    with pytest.raises(ValueError, match="not released"):
        service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    stop, = store.stops.pending_for_worker("worker-a")
    owner = WorkerExecution(worker_id="worker-a", executor=executor, state=state)
    receipt = await owner.stop(stop.fence())
    assert store.stops.confirm("worker-a", receipt, "epoch")
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert (workspace / "README.md").read_text() == "unfinished old-round changes"
    assert (workspace / "unfinished.txt").exists()
    assert pool.get(binding).path == workspace
    assert next(w for w in store.workers.list_workspaces("worker-a")
                if w.workspace == job.workspace).generation == binding.generation + 1
    owner.on_stop_accepted(stop.fence())
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch", item)
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    resumed = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    from app.contracts.protocol.execution import WorkspaceInitTask

    next_job = JobSchedulingService(store.database).assign_job("worker-a", "second", "epoch")
    next_task = WorkspaceInitTask.model_validate(next_job.payload["workspace_init"])
    assert isinstance(next_task, WorkspaceInitTask)
    next_branch = store.attempts.get_delivery(flow.id).branch
    assert next_branch == f"{task.branch}-attempt-{resumed.current_attempt_id}"
    assert store.flows.get_flow(flow.id).title_job_id == next(j.id for j in store.jobs.list_jobs(flow.id) if j.kind.value == "ask")
    assert next_job.flow_id == flow.id and next_job.assignment_token == "second"
    state.record_received(ExecuteRequest.from_job(next_job, next_task).arguments)
    assert not state.load().workspace_bound
    state.record_started()
    next_binding = state.workspace_target(state.assignment)
    assert (await prepare_workspace(pool, next_binding, base_branch=next_task.base_branch, remote="origin", push_token=None)).path == workspace
    state.bind_workspace(next_binding)
    assert next_binding.generation > binding.generation
    assert (workspace / "README.md").read_text() == "base\n"
    assert not (workspace / "unfinished.txt").exists()
    _git("checkout", "-b", next_branch, cwd=workspace)
    _git("push", "origin", next_branch, cwd=workspace)
    _git("show-ref", "--verify", f"refs/heads/{task.branch}", cwd=remote)
    _git("show-ref", "--verify", f"refs/heads/{next_branch}", cwd=remote)


@pytest.mark.ledger_unverified
def test_restart_does_not_invent_a_missing_ledger_origin(store):
    # A manual row without creation evidence must remain detectable across restarts.
    with store.database.connection() as connection:
        legacy = connection.execute(
            "INSERT INTO flows(trace_id,repo,issue_number,state,archive_reason,archive_summary,"
            "created_at,updated_at) VALUES (repeat('1',32),'owner/legacy',3,'finalizing','abandoned','closed',"
            "now()-interval '1 day',now()) RETURNING id"
        ).fetchone()["id"]
        attempt = connection.execute(
            "INSERT INTO attempts(flow_id,created_at,updated_at) SELECT id,created_at,updated_at"
            " FROM flows WHERE id=%s RETURNING id", (legacy,),
        ).fetchone()["id"]
        connection.execute("UPDATE flows SET current_attempt_id=%s WHERE id=%s", (attempt, legacy))
    with pytest.raises(ValueError, match="no origin"):
        store.flows.verify(legacy)
    store.init_db()
    with pytest.raises(ValueError, match="no origin"):
        store.flows.verify(legacy)
