from __future__ import annotations

import asyncio
import subprocess

import pytest
from pydantic import SecretStr
from pydantic_core import SchemaValidator, core_schema

from app.contracts.protocol import (
    AskResult,
    AskTask,
    CodingResult,
    CodingTask,
    ExecutionResult,
    Failed,
    Succeeded,
    terminal_digest,
)
from app.controler.config import ServerSettings
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.effects import ResultEffects
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.service import ControlService
from app.controler.workflow.tools import FlowToolService
from app.domain.models import AgentModelSettings, DeliveryState, FlowState, Job, JobKind, JobState
from app.github import GitHubApp
from app.persistence.activity import ActivityStore
from app.persistence.store import Store
from app.plugins import get_plugin_manager
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.workspace_fixtures import register_worker

pytestmark = pytest.mark.usefixtures("recording_resources")


class CoordinatorFixture(JobCoordinator):
    tools: FlowToolService

    def load_coding_task(self, job: Job) -> CodingTask:
        flow = self.flows.get_flow(job.required_flow_id)
        assert flow is not None
        return self.attempt_service.load_coding_task(job, flow)


def accept_result(subject: JobCoordinator, job: Job, result: ExecutionResult) -> str:
    """Accept through the same fenced inbox used by the live worker connection."""
    assert job.assigned_worker_id is not None and job.assignment_token is not None
    worker = next(w for w in subject.workers.list_workers() if w.worker_id == job.assigned_worker_id)
    assert worker.connection_epoch is not None
    terminal = Succeeded(job_id=job.id, assignment_token=job.assignment_token, result=result)
    accepted = subject.assignments.record_assignment_result(
        job.id, job.assigned_worker_id, job.assignment_token, worker.connection_epoch, terminal,
    )
    assert accepted in {"pending", "applied"}
    return accepted


async def apply_result(subject: JobCoordinator, job: Job, result: ExecutionResult) -> JobState:
    accept_result(subject, job, result)
    return await subject.results.apply(job.id)


def coordinator(store: Store, github: GitHubApp) -> CoordinatorFixture:
    settings = ServerSettings(
        database_url=store.database.database_url,
        worker_tokens={"worker-1": SecretStr("worker-secret")},
        allowlist=["alice"],
        reviewers=["carol"],
        in_review_label="flow:in-review",
        done_label="flow:done",
        confidence_threshold=0.6,
        max_revision_cycles=500,
        prepare_max_failures=5,
        prepare_retry_window_seconds=900,
    )
    plugins = get_plugin_manager()
    effects = ResultEffects(github, database=store.database, plugins=plugins)
    results = ResultApplication(github, settings, plugins, effects=effects, database=store.database)
    subject = CoordinatorFixture(github, settings, plugins, database=store.database, results=results)
    subject.tools = FlowToolService(github, database=store.database)
    return subject


async def finish_initial(store, subject, *, worker="worker-a", epoch="epoch"):
    """Finish worker initialization before claiming the derived coding assignment."""
    from app.contracts.protocol import WorkspaceInitResult, WorkspaceInitTask
    from tests.workspace_fixtures import report_settled

    initial = store.assignments.assign_job(worker, "init-token", epoch)
    task = WorkspaceInitTask.model_validate(initial.payload["workspace_init"])
    assert isinstance(task, WorkspaceInitTask)
    assert store.assignments.start_assignment(initial.id, task.attempt_id, worker, "init-token", epoch)
    assert await apply_result(subject, initial, WorkspaceInitResult()) is JobState.DONE
    assert await subject.results.apply(initial.id) is JobState.DONE
    report_settled(store, initial.id, epoch=epoch)
    return initial


async def claim_coding(store, subject, *, worker="worker-a", token="token", epoch="epoch"):
    initial = await finish_initial(store, subject, worker=worker, epoch=epoch)
    return await finish_naming_and_claim(store, subject, initial, worker, token, epoch)


async def finish_naming_and_claim(store, subject, initial, worker, token, epoch, *, investigation=None):
    from tests.workspace_fixtures import report_settled

    flow = subject.flows.get_flow(initial.flow_id)
    has_delivery = subject.attempts.get_delivery(flow.id) is not None
    ask = subject.assignments.assign_job(worker, "ask", epoch)
    assert ask is not None and ask.kind is JobKind.ASK
    task = AskTask.model_validate(ask.payload["ask"])
    if not has_delivery:
        assert ask.id == flow.title_job_id and task.need_naming
    else:
        assert not task.need_naming
    assert store.assignments.start_assignment(ask.id, task.attempt_id, worker, "ask", epoch)
    result = AskResult() if has_delivery else AskResult(title="Task title", branch_slug="feat/implement-task")
    assert task.investigate == (investigation is not None)
    result.investigation = investigation
    assert await apply_result(subject, ask, result) is JobState.DONE
    report_settled(store, ask.id, epoch=epoch)
    coding = store.assignments.assign_job(worker, token, epoch)
    assert coding.kind is JobKind.CODING and coding.source_job_id == initial.id
    return coding


async def test_initial_freezes_flow_base_and_fetches_full_issue_for_naming_and_coding(store, monkeypatch):
    from app.contracts.protocol import WorkspaceInitResult
    from app.controler.workflow.preparation import ExecutionInputs
    from app.github import Issue
    from tests.workspace_fixtures import report_settled

    flow = ControlService(database=store.database).create_flow("owner/repo", 8, 42, base_branch="stable")
    initial, = store.jobs.list_jobs(flow.id)
    assert initial.payload["workspace_init"]["base_branch"] == store.flows.get_flow(flow.id).base_branch == "stable"
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    initial = store.assignments.assign_job("worker-a", "init-token", "epoch")
    assignment = await subject.initialize_execution(initial, "worker-a", "init-token", "epoch")
    assert isinstance(assignment, ExecutionInputs)
    assert assignment.task.model_dump() == initial.payload["workspace_init"]
    assert all(call["operation"] not in {"fetch_repository", "fetch_issue"} for call in github.resource_calls)
    assert store.assignments.start_assignment(initial.id, flow.required_attempt_id, "worker-a", "init-token", "epoch")

    fetches = 0

    async def edited(issue):
        nonlocal fetches
        fetches += 1
        return Issue(issue.repository, issue.number, title="Updated", body="Use CSV", state="open")

    monkeypatch.setattr(Issue, "refetch", edited)
    assert await apply_result(subject, initial, WorkspaceInitResult()) is JobState.DONE
    report_settled(store, initial.id, epoch="epoch")
    assert fetches == 1

    ask = store.jobs.get_job(store.flows.get_flow(flow.id).title_job_id)
    assert ask is not None and ask.kind is JobKind.ASK
    assert ask.payload["ask"]["task_content"] == "Updated\n\nUse CSV"

    coding = await finish_naming_and_claim(store, subject, initial, "worker-a", "coding", "epoch")
    assert fetches == 1
    assert coding.payload["coding"]["task_content"] == "Updated\n\nUse CSV"
    assert coding.payload["coding"]["base_branch"] == "stable"


@pytest.mark.parametrize("agent_type,expected,effort", [
    ("codex", "codex-selected", "ultra"), ("amp", "openai/gpt-6.1-sol", "low"), ("agy", "gemini-4-neon", "high"),
])
async def test_assignment_selects_coding_default_without_inference_capability(store, agent_type, expected, effort):
    from app.controler.workflow.preparation import ExecutionInputs
    from app.persistence.settings import SettingsStore

    flow = ControlService(database=store.database).create_flow("owner/repo", 8, 42, coding_agent=agent_type)
    allowed = None if agent_type == "codex" else ["codex", agent_type]
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch", allowed_coding_agents=allowed)
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    job = await claim_coding(store, subject)
    subject.load_coding_task(job)
    store.workers.worker_ready("worker-a", "epoch", None)
    assert store.workers.list_workers()[0].inference is None
    SettingsStore(store.database).update(
        {
            "codex": AgentModelSettings(
                model="codex-selected", effort="ultra", utility_model="codex-fast", utility_effort="low",
            ),
            "amp": AgentModelSettings(
                model="openai/gpt-6.1-sol", effort="low", utility_model="openai/gpt-6-mini", utility_effort=None,
            ),
            "agy": AgentModelSettings(model="gemini-4-neon", effort="high"),
        }, expected_revision=0,
    )
    assignment = await subject.initialize_execution(job, "worker-a", "token", "epoch")
    assert isinstance(assignment, ExecutionInputs) and assignment.model == expected
    assert assignment.task.model_dump().get("coding_agent") == (agent_type if allowed else None)
    SettingsStore(store.database).update(
        {
            "codex": AgentModelSettings(model="new-codex", effort="high"),
            "amp": AgentModelSettings(model="anthropic/claude-opus-5-5", effort="max"),
        }, expected_revision=1,
    )
    assert assignment.model == expected and assignment.effort == effort
    assert all(item.coding_agent == "codex" for item in store.workers.list_workspaces("worker-a"))


@pytest.mark.parametrize("task_content,branch_slug", [
    ("feat: remove login", "feat/remove-login"),
    ("feat(auth): remove login", "feat/remove-login"),
    ("feat!: remove login", "feat/remove-login"),
    ("feat(auth)!: remove login", "feat/remove-login"),
])
async def test_initial_waits_for_title_and_branch_from_one_ask(store, task_content, branch_slug):
    # An async title used to arrive after coding had already started on an ID branch.
    from app.domain.branches import BRANCH_SLUG_SHAPE
    from tests.workspace_fixtures import report_settled

    flow = ControlService(database=store.database).create_flow(
        "owner/repo", None, 42, task_content=task_content,
    )
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    await finish_initial(store, subject)
    assert all(j.kind is not JobKind.CODING for j in store.jobs.list_jobs(flow.id))
    github.resource_calls.clear()
    assert store.attempts.get_delivery(flow.id) is None
    ask = store.assignments.assign_job("worker-a", "ask", "epoch")
    assert ask is not None and ask.kind is JobKind.ASK and ask.id == store.flows.get_flow(flow.id).title_job_id
    inputs = await subject.initialize_execution(ask, "worker-a", "ask", "epoch")
    assert isinstance(inputs.task, AskTask) and inputs.task.task_content == task_content
    assert inputs.secret is None  # Ask runs read-only without GitHub push credentials.
    # Like Codex structured output, the Rust regex engine rejects lookaround at compile time.
    assert SchemaValidator(core_schema.str_schema(pattern=f"^{BRANCH_SLUG_SHAPE}$")).validate_python(
        branch_slug
    ) == branch_slug
    assert store.assignments.start_assignment(ask.id, inputs.task.attempt_id, "worker-a", "ask", "epoch")
    assert await apply_result(subject, ask, AskResult(title="移除登录功能", branch_slug=branch_slug)) is JobState.DONE
    report_settled(store, ask.id, epoch="epoch")
    coding = store.assignments.assign_job("worker-a", "token", "epoch")
    task = subject.load_coding_task(coding)
    assert isinstance(task, CodingTask) and task.branch == branch_slug
    assert task.base_branch == "main"
    assert all(c["operation"] not in {"fetch_repository", "fetch_issue"} for c in github.resource_calls)
    await asyncio.to_thread(subprocess.run, ["git", "check-ref-format", "--branch", task.branch],
                            check=True, capture_output=True)
    assert store.flows.get_flow(flow.id).title == "移除登录功能"
    assert subject.load_coding_task(coding).branch == task.branch
    assert [job.kind for job in store.jobs.list_jobs(flow.id)] == [JobKind.INITIAL, JobKind.ASK, JobKind.CODING]


@pytest.mark.parametrize("prepared_initial", [None, "\n直接任务 α\r\n完整需求 β\n"], indirect=True)
async def test_initial_job_crosses_worker_boundary_and_opens_pr(store, prepared_initial):
    flow, subject, github, request, result = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    github.resource_calls.clear()
    task = subject.load_coding_task(job)
    assert not any(call["operation"] == "fetch_repository" for call in github.resource_calls)
    assert isinstance(task, CodingTask)
    assert task.flow_id == flow.id
    assert task.task_content == (flow.task_content or "Real issue\n\nReal body")
    title_job = store.jobs.get_job(store.flows.get_flow(flow.id).title_job_id)
    assert title_job.kind is JobKind.ASK and title_job.payload["ask"]["task_content"] == task.task_content
    if flow.issue_number is None:
        assert not any(call["operation"] == "fetch_issue" for call in github.resource_calls)
    assert task.base_branch == "trunk" and task.branch == request.arguments.branch
    # A tool receipt reserves delivery intent; only an accepted terminal may open a PR.
    assert github.opened == []
    assert await apply_result(subject, job, result) is JobState.DONE
    assert await apply_result(subject, job, result) is JobState.DONE
    assert store.flows.get_flow(flow.id).state is FlowState.REVIEW
    assert store.attempts.get_current_attempt(store.flows.get_flow(flow.id)).codex_session_id == result.session_id
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.state is DeliveryState.OPEN and delivery.pr_number == 17
    if flow.issue_number is None:
        assert delivery.body == "Body"
    assert github.opened == [task.branch]
    assert github.review_requests == [["carol"]]
    assert github.labels == [["flow:in-review"]]
    assert [j.kind for j in store.jobs.list_jobs(flow.id)] == [JobKind.INITIAL, JobKind.ASK, JobKind.CODING]
    assert store.flows.get_flow_execution(flow.id).released_at is None


async def test_issue_edits_do_not_change_queued_coding_input(store, prepared_initial, monkeypatch):
    # Edits are observed on preparation, not a new session trigger or persisted direct input.
    from app.github import Issue

    flow, subject, _, request, _ = prepared_initial
    coding = store.jobs.get_job(request.arguments.job_id)
    title_job = store.jobs.get_job(flow.title_job_id)
    for body in ("\n更新正文 β\r\n", ""):
        async def refetch(issue, body=body):
            return Issue(issue.repository, issue.number, title="改名 α", body=body, state="open")

        monkeypatch.setattr(Issue, "refetch", refetch)
        task = subject.load_coding_task(coding)
        assert task.task_content == coding.payload["coding"]["task_content"] == "Real issue\n\nReal body"
        assert store.flows.get_flow(flow.id).task_content is None
        assert store.flows.get_flow(flow.id).title_job_id == title_job.id
        assert store.jobs.get_job(title_job.id).payload == title_job.payload
    assert [job.id for job in store.jobs.list_jobs(flow.id)] == [coding.source_job_id, title_job.id, coding.id]


@pytest.fixture
async def pending_naming(store):
    flow = ControlService(database=store.database).create_flow("owner/repo", 8, 42)
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    await finish_initial(store, subject)
    flow = store.flows.get_flow(flow.id)
    return flow, subject, store.jobs.get_job(flow.title_job_id)


@pytest.mark.parametrize("reply,cancelled,expected", [
    (AskResult(title="修复分页游标 😀", branch_slug="fix/cursor"), False, "修复分页游标 😀"),
    (AskResult(title="Title", branch_slug="custom/" + "x" * 41), False, "Title"),
    (AskResult(title="Title", branch_slug="heads2/remove-login"), False, "Title"),
    (AskResult(title="Title", branch_slug="feat/heads-remove-login"), False, "Title"),
    (AskResult(title="   ", branch_slug="fix/cursor"), False, None),
    (AskResult(title="第一行\n第二行", branch_slug="fix/cursor"), False, None),
    (AskResult(title="Title", branch_slug="feat/"), False, None),
    (AskResult(title="Title", branch_slug="/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="flow/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="heads/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="flow/feat/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat/auth/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat-remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat(auth)/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat!/remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat(auth)!-remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat(auth)!: remove login"), False, None),
    (AskResult(title="Title", branch_slug="feat/remove_login"), False, None),
    (AskResult(title="Title", branch_slug="feat/Remove-login"), False, None),
    (AskResult(title="Title", branch_slug="feat/remove--login"), False, None),
    (AskResult(title="Title", branch_slug="feat/remove-login\n"), False, None),
    (AskResult(title="Title", branch_slug="feat/remove-login-attempt"), False, None),
    (AskResult(title="Title", branch_slug="feat/remove-login-attempt-2"), False, None),
    (AskResult(title="Title", branch_slug=None), False, None),
    (AskResult(title=None, branch_slug="fix/cursor"), False, None),
    (None, False, None),
    (AskResult(title="不应使用的标题", branch_slug="fix/cursor"), "stop", None),
])
async def test_title_is_inferred_once_and_replayed_atomically(store, pending_naming, monkeypatch, reply, cancelled, expected):
    # Recover the branch from the same Ask result after title application, before delivery exists.
    from tests.workspace_fixtures import report_settled

    flow, subject, title_job = pending_naming
    assert title_job is not None and title_job.kind is JobKind.ASK
    assert title_job.payload["ask"]["task_content"] == "Real issue\n\nReal body"
    assert store.flows.get_flow(flow.id).title_job_id == title_job.id
    assert len([j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.ASK]) == 1
    assigned = store.assignments.assign_job("worker-a", "title-token", "epoch")
    assert assigned is not None and assigned.id == title_job.id
    assert store.assignments.start_assignment(assigned.id, flow.required_attempt_id, "worker-a", "title-token", "epoch")
    terminal = (
        Succeeded(job_id=assigned.id, assignment_token="title-token", result=reply)
        if reply is not None
        else Failed(job_id=assigned.id, assignment_token="title-token", error="ask failed")
    )
    assert store.assignments.record_assignment_result(assigned.id, "worker-a", "title-token", "epoch", terminal) == "pending"
    if cancelled == "stop":
        ControlService(database=store.database).cancel(flow)
    recovered = coordinator(store, subject.github)
    if expected is not None:
        # Fail the title write after settlement: both facts must roll back together.
        from psycopg import Connection
        execute = Connection.execute

        def interrupt(connection, query, *args, **kwargs):
            if isinstance(query, str) and query.startswith("UPDATE flows SET title="):
                raise RuntimeError("title write interrupted")
            return execute(connection, query, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(Connection, "execute", interrupt)
            with pytest.raises(RuntimeError, match="title write interrupted"):
                await recovered.results.apply(assigned.id)
        assert store.jobs.get_job(assigned.id).result_applied_at is None
        assert store.attempts.get_delivery(flow.id) is None
        assert store.flows.get_flow(flow.id).title is None
    await recovered.results.apply(assigned.id)
    await coordinator(store, subject.github).results.apply(assigned.id)
    report_settled(store, assigned.id, epoch="epoch")
    assert store.flows.get_flow(flow.id).title == expected
    if expected is not None:
        coding = store.assignments.assign_job("worker-a", "token", "epoch")
        task = coordinator(store, subject.github).load_coding_task(coding)
        assert isinstance(task, CodingTask) and task.branch == reply.branch_slug
        assert store.attempts.get_delivery(flow.id).branch == task.branch
        assert len([j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.ASK]) == 1
    else:
        assert all(j.kind is not JobKind.CODING for j in store.jobs.list_jobs(flow.id))
        assert store.attempts.get_delivery(flow.id) is None
    assert store.jobs.get_job(assigned.id).result_applied_at is not None


async def test_title_enqueue_failure_blocks_coding_without_an_id_fallback(store, monkeypatch):
    # A descriptive branch is required before any coding assignment can be sent.
    from app.controler.workflow.attempts import AttemptService

    def unavailable(*args, **kwargs):
        raise ValueError("ask preparation unavailable")

    monkeypatch.setattr(AttemptService, "enqueue_ask", unavailable)
    flow = ControlService(database=store.database).create_flow("owner/repo", None, 42, task_content="\n原文 α\r\n")
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    subject = coordinator(store, RecordingGitHub())
    from app.contracts.protocol import WorkspaceInitResult, WorkspaceInitTask

    initial = store.assignments.assign_job("worker-a", "init-token", "epoch")
    task = WorkspaceInitTask.model_validate(initial.payload["workspace_init"])
    assert store.assignments.start_assignment(initial.id, task.attempt_id, "worker-a", "init-token", "epoch")
    assert await apply_result(subject, initial, WorkspaceInitResult()) is JobState.FAILED
    assert all(j.kind is not JobKind.CODING for j in store.jobs.list_jobs(flow.id))
    assert store.attempts.get_delivery(flow.id) is None
    assert store.flows.get_flow(flow.id).title_job_id is None


async def test_failed_ask_blocks_flow_and_retry_reuses_workspace_without_reinitializing(store, pending_naming):
    from tests.workspace_fixtures import report_settled

    flow, subject, ask = pending_naming
    assigned = store.assignments.assign_job("worker-a", "ask-fail", "epoch")
    assert assigned is not None and assigned.id == ask.id
    assert store.assignments.start_assignment(assigned.id, flow.required_attempt_id, "worker-a", "ask-fail", "epoch")
    failed = Failed(job_id=assigned.id, assignment_token="ask-fail", error="ask timed out")
    assert store.assignments.record_assignment_result(assigned.id, "worker-a", "ask-fail", "epoch", failed) == "pending"
    assert await subject.results.apply(assigned.id) is JobState.FAILED
    report_settled(store, assigned.id, epoch="epoch")
    assert store.flows.get_flow(flow.id).state is FlowState.BLOCKED
    assert store.attempts.get_delivery(flow.id) is None
    assert all(job.kind is not JobKind.CODING for job in store.jobs.list_jobs(flow.id))

    # Explicit retry retains the initialized workspace and starts one new Ask job without redoing INITIAL.
    assert ControlService(database=store.database).retry(store.flows.get_flow(flow.id))
    initial = store.jobs.latest_initial(flow.required_attempt_id)
    retry = await finish_naming_and_claim(store, subject, initial, "worker-a", "retry", "epoch")
    task = subject.load_coding_task(retry)
    assert isinstance(task, CodingTask) and task.branch == "feat/implement-task"
    named = store.flows.get_flow(flow.id)
    assert named.current_attempt_id == flow.current_attempt_id and named.title_job_id != ask.id
    assert [job.kind for job in store.jobs.list_jobs(flow.id)] == [
        JobKind.INITIAL, JobKind.ASK, JobKind.ASK, JobKind.CODING,
    ]


async def test_initial_failure_after_open_pr_request_has_no_github_pr_side_effect(store, prepared_initial):
    # An agent can call the tool and then fail; its prepared receipt must not open a PR.
    flow, subject, github, request, _ = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    result = CodingResult(session_id="session-1", last_message="failed", exit_code=1)
    assert await apply_result(subject, job, result) is JobState.FAILED
    assert github.opened == []
    assert store.attempts.get_delivery(flow.id).state is DeliveryState.OPENING
    # A persisted result may be all we have when the Worker transcript is unavailable.
    assert await subject.results.apply(job.id) is JobState.FAILED
    [failure] = ActivityStore(store.database).page(flow.id).items
    assert (failure.author, failure.source) == ("Worker", "workflow_result")
    assert failure.metadata["job_id"] == job.id
    assert "退出码 1" in failure.body and "failed" not in failure.body


@pytest.mark.parametrize("stage,detail,reason", [
    ("workspace", "unregistered workspace unexpectedly exists",
     "（exit=65，阶段=workspace）：unregistered workspace unexpectedly exists"),
    ("push", "local commit does not match the remote branch", "（exit=65，阶段=push）：local commit does not match the remote branch"),
    ("execution", "Amp: no new stdout/stderr for 1200s; execution timed out",
     "（exit=65，阶段=execution）：Amp: no new stdout/stderr for 1200s; execution timed out"),
    ("execution", "Agy: no new stdout/stderr for 30s; execution timed out",
     "（exit=65，阶段=execution）：Agy: no new stdout/stderr for 30s; execution timed out"),
    (None, "safe diagnostic [REDACTED]", "（exit=65）：safe diagnostic [REDACTED]"),
    (None, None, "（exit=65）"),
])
@pytest.mark.parametrize("pr_number", [None, 17])
async def test_initial_failure_keeps_diagnostics_local(store, prepared_initial, stage, detail, reason, pr_number):
    flow, subject, github, request, _ = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    if pr_number is not None:
        delivery = store.attempts.get_delivery(flow.id)
        delivery.pr_number, delivery.state = pr_number, DeliveryState.OPEN
        store.attempts.update_delivery(delivery)
    result = CodingResult(
        session_id=None if stage == "workspace" else "session-1",
        last_message="ignored raw message", exit_code=65, failure_stage=stage, failure_detail=detail,
    )
    assert await apply_result(subject, job, result) is JobState.FAILED
    assert github.comments == github.opened == []
    assert store.results.list_effects(job.id) == []
    assert store.flows.get_flow(flow.id).state is FlowState.BLOCKED
    assert store.jobs.get_job(job.id).last_error == f"编码失败{reason}。未开 PR。"
    [failure] = ActivityStore(store.database).page(flow.id).items
    if stage:
        assert stage in failure.body
    if detail and stage:
        assert detail in failure.body
    assert "ignored raw message" not in failure.body and "[REDACTED]" not in failure.body


async def test_recovery_applies_unassigned_control_failure_without_rewriting_inbox(store):
    # Preparation can fail before assignment; only a control failure may use the sentinel token.
    flow = store.flows.create_flow("owner/control", 1, 42)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    terminal = Failed(job_id=job.id, assignment_token="control", error="preparation failed")
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        tx.lock_job(job.id)
        with tx.connection() as connection:
            connection.execute("UPDATE jobs SET state='running' WHERE id=%s", (job.id,))
        tx.jobs.record_control_result(job.id, terminal, terminal.error)
    accepted = store.jobs.get_job(job.id)
    github = RecordingGitHub()
    subject = coordinator(store, github)
    await subject.results.recover_pending_results()
    persisted = store.jobs.get_job(job.id)
    assert persisted.state is JobState.FAILED and persisted.result_applied_at is not None
    assert persisted.result_payload == accepted.result_payload
    assert persisted.result_digest == accepted.result_digest == terminal_digest(terminal)
    assert persisted.last_error == "preparation failed"
    [failure] = ActivityStore(store.database).page(flow.id).items
    assert failure.author == "AgentFlow" and terminal.error not in failure.body
    assert github.comments == []
    assert store.results.list_effects(job.id) == []
    assert store.flows.get_flow(flow.id).state is FlowState.BLOCKED
    assert store.jobs.lifecycle_job(flow.id) is None


async def test_missing_investigation_blocks_coding_and_retry_preserves_request(store):
    # A naming-only response must not silently skip an investigation requested at creation.
    from tests.workspace_fixtures import report_settled

    service = ControlService(database=store.database)
    flow = service.create_flow("owner/repo", None, 42, task_content="Fix pagination", investigate=True)
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    subject = coordinator(store, RecordingGitHub())
    await finish_initial(store, subject)
    ask = store.assignments.assign_job("worker-a", "ask", "epoch")
    assert store.assignments.start_assignment(ask.id, flow.required_attempt_id, "worker-a", "ask", "epoch")
    result = AskResult(title="Fix pagination", branch_slug="fix/pagination")
    assert await apply_result(subject, ask, result) is JobState.FAILED
    report_settled(store, ask.id, epoch="epoch")
    assert store.attempts.get_delivery(flow.id) is None
    assert service.retry(store.flows.get_flow(flow.id))
    retry = store.assignments.assign_job("worker-a", "retry", "epoch")
    assert retry.kind is JobKind.ASK and AskTask.model_validate(retry.payload["ask"]).investigate


@pytest.mark.parametrize("released", [False, True])
async def test_coding_retry_refreshes_investigation_only_on_new_workspace(store, released):
    # A failed coding assignment can lose its checkout before an operator retries it.
    from tests.workspace_fixtures import report_settled

    service = ControlService(database=store.database)
    flow = service.create_flow("owner/repo", None, 42, task_content="Fix pagination", investigate=True)
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    initial = await finish_initial(store, subject)
    coding = await finish_naming_and_claim(
        store, subject, initial, "worker-a", "token", "epoch", investigation="Original findings",
    )
    assert store.assignments.start_assignment(coding.id, flow.required_attempt_id, "worker-a", "token", "epoch")
    failed = Failed(job_id=coding.id, assignment_token="token", error="coding timed out")
    assert store.assignments.record_assignment_result(coding.id, "worker-a", "token", "epoch", failed) == "pending"
    assert await subject.results.apply(coding.id) is JobState.FAILED
    report_settled(store, coding.id, epoch="epoch")
    if released:
        assert store.flows.release_flow_execution(flow.id)
    assert service.retry(store.flows.get_flow(flow.id))
    if released:
        initial = await finish_initial(store, subject)
        retry = await finish_naming_and_claim(
            store, subject, initial, "worker-a", "retry", "epoch", investigation="Fresh findings",
        )
    else:
        retry = store.assignments.assign_job("worker-a", "retry", "epoch")
    assert subject.load_coding_task(retry).investigation == ("Fresh findings" if released else "Original findings")


async def test_ask_job_uses_utility_model_without_push_secret(store):
    from app.controler.workflow.preparation import ExecutionInputs
    from app.persistence.settings import SettingsStore
    from tests.workspace_fixtures import report_settled

    flow = ControlService(database=store.database).create_flow(
        "owner/repo", None, 42, task_content="Migrate orders", coding_agent="codex", investigate=True,
    )
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch", allowed_coding_agents=["agy", "codex"])
    SettingsStore(store.database).update(
        {
            "codex": AgentModelSettings(
                model="gpt-6.1-sol", effort="high", utility_model="gpt-6-luna", utility_effort="low",
            ),
        }, expected_revision=0,
    )
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    await finish_initial(store, subject)

    ask = store.assignments.assign_job("worker-a", "ask-1", "epoch")
    assert ask is not None and ask.kind is JobKind.ASK
    ask_inputs = await subject.initialize_execution(ask, "worker-a", "ask-1", "epoch")
    assert isinstance(ask_inputs, ExecutionInputs) and isinstance(ask_inputs.task, AskTask)
    assert ask_inputs.secret is None and ask_inputs.task.investigate
    assert ask_inputs.task.coding_agent == "codex"
    assert (ask_inputs.model, ask_inputs.effort) == ("gpt-6-luna", "low")
    assert store.assignments.start_assignment(ask.id, ask_inputs.task.attempt_id, "worker-a", "ask-1", "epoch")
    result = AskResult(title="Migrate orders", branch_slug="feat/migrate-orders", investigation="Check orders.py")
    assert await apply_result(subject, ask, result) is JobState.DONE
    report_settled(store, ask.id, epoch="epoch")

    coding = store.assignments.assign_job("worker-a", "coding-1", "epoch")
    coding_inputs = await subject.initialize_execution(coding, "worker-a", "coding-1", "epoch")
    assert isinstance(coding_inputs, ExecutionInputs) and isinstance(coding_inputs.task, CodingTask)
    assert coding_inputs.secret is not None
    assert coding_inputs.task.investigation == result.investigation
    assert coding_inputs.task.task_content == "Migrate orders"
    assert (coding_inputs.model, coding_inputs.effort) == ("gpt-6.1-sol", "high")


async def test_existing_branch_ask_ignores_naming_result_and_preserves_title_and_branch(store):
    from tests.workspace_fixtures import report_settled

    flow = ControlService(database=store.database).create_flow("owner/repo", None, 42, task_content="Fix checkout")
    with store.transaction() as tx:
        tx.flows.set_title_job(flow.id, tx.jobs.list_jobs(flow.id)[0].id)
        tx.flows.set_title(flow.id, tx.jobs.list_jobs(flow.id)[0].id, "Original title")
        tx.attempts.bind_delivery(flow.required_attempt_id, "fix/original-attempt-2")
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    await finish_initial(store, subject)

    ask = store.assignments.assign_job("worker-a", "ask-1", "epoch")
    assert ask is not None and ask.kind is JobKind.ASK
    task = subject.attempt_service.load_ask_task(ask, store.flows.get_flow(flow.id))
    assert not task.need_naming
    assert store.assignments.start_assignment(ask.id, task.attempt_id, "worker-a", "ask-1", "epoch")
    # Existing branch ignores any returned title/branch_slug and preserves original title and delivery branch.
    assert await apply_result(
        subject, ask, AskResult(title="Replacement title", branch_slug="feat/replacement"),
    ) is JobState.DONE
    report_settled(store, ask.id, epoch="epoch")
    assert store.flows.get_flow(flow.id).title == "Original title"
    coding = store.assignments.assign_job("worker-a", "coding-1", "epoch")
    assert coding is not None and coding.kind is JobKind.CODING
    assert store.jobs.frozen_coding(coding).branch == "fix/original-attempt-2"
