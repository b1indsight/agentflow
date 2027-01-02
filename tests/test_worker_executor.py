import asyncio
import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from pydantic import SecretStr

from app.contracts.protocol import execution as execution_rpc
from app.contracts.protocol.common import StopArguments
from app.contracts.turn import NotificationBatch, NotificationMember, TurnContext
from app.contracts.turn_content import coding_failure_status
from app.domain import models
from app.domain.delivery_models import PreparedDelivery
from app.worker.agent_models import CodingExecutionResult, SessionBusy, SessionUnavailable
from app.worker.agents.base import AgentPrompt, CodingAgent, cli_prompt
from app.worker.execution.executor import ExecutionContext, WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.state.execution import ExecutionState
from app.worker.workspace.vcs import VcsOutcome, VcsVerificationError
from app.worker.workspace.workspaces import RepositoryWorkspaces
from tests.flow_fixtures import PNG_IMAGE
from tests.test_vcs import _git, _git_fixture
from tests.test_workspace_skills import BUILTIN_DIRS
from tests.wire import assignment_args
from tests.worker_fixtures import UnexpectedFlowTools, call_mcp
from tests.worker_storage import journal_json, manifest_json, prepare_workspace

pytestmark = pytest.mark.usefixtures("offline_gh")


class RecordingAgent(CodingAgent):
    backend = "codex"

    def __init__(self) -> None:
        self.started: list[tuple[str, Path]] = []
        self.resumed: list[tuple[str, str]] = []

    async def discover_models(self) -> list:
        return []

    async def read_usage(self, session_id: str) -> None:
        return None

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        """The scripted coding agent has no native history records."""
        return HistoryPage(session_id=query.session_id, status="not_found")

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema=None, context=None, model=None, effort=None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        """Script native execution while retaining the shared start/resume checks."""
        prompt = cli_prompt(prompt)
        if session_id is not None:
            self.resumed.append((session_id, prompt))
            return CodingExecutionResult(session_id, "revision done", 0)
        self.started.append((prompt, cwd))
        return await self.finish(context)

    async def finish(self, context) -> CodingExecutionResult:
        if context is not None and context.mcp_url is not None:
            async with httpx.AsyncClient(trust_env=False) as client:
                result = await call_mcp(client, context, "open_pr", title="Implement", body="Done")
                assert result["status"] == "prepared"
                if context.task_steps:
                    assert context.task_steps.update({"steps": []}) is None
        return CodingExecutionResult(
            session_id="session-1",
            last_message=models.CodingOutput(
                summary="initial done",
                addressed=[], deferred=[],
            ).model_dump_json(),
            exit_code=0,
        )


class BackendlessAgent(RecordingAgent):
    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema=None, context=None, model=None, effort=None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        # Valid JSON gets past the shared check but still lacks required VCS evidence.
        return CodingExecutionResult(
            session_id=session_id or "session-1",
            last_message='{"summary":"claimed success"}',
            exit_code=0,
        )


class RecordingToolCaller(UnexpectedFlowTools):
    async def call_tool(self, name, arguments, *, call_id=None, vcs_outcome):
        assert name == "flow.open_pr"
        assert call_id
        assert vcs_outcome.commit_sha == "abc"
        return PreparedDelivery(head_sha="abc", delivery_version=1)


def assignment_secret() -> models.PushCapability:
    return models.PushCapability(
        token=SecretStr("push-token"),
        repository="owner/repo",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        bot_login="agentflow[bot]", bot_user_id=7654321,
    )


async def assigned_workspace(root: Path) -> tuple[ExecutionState, RepositoryWorkspaces]:
    pool = RepositoryWorkspaces(root, "worker-1")
    await pool.provision("owner/repo")
    target = pool.inventory()[1]
    received = assignment_args(workspace=target.workspace, generation=target.generation, attempt_id=1)
    assert received.flow_id is not None
    journal = ExecutionState(root, received.flow_id)
    journal.record_received(received)
    journal.record_started()
    return journal, pool


@pytest.fixture
async def initial_workspace(tmp_path, coding_seed, fast_server_poll):
    coding_seed(tmp_path, tmp_path, "initial")
    journal, pool = await assigned_workspace(tmp_path)
    assignment = journal.assignment
    await prepare_workspace(pool, journal.workspace_target(assignment))
    return journal, pool


async def test_successful_exit_with_invalid_turn_output_fails_verification(
    monkeypatch, tmp_path: Path, initial_workspace,
) -> None:
    journal, pool = initial_workspace
    executor = WorkerExecutor(BackendlessAgent(), workspaces=pool)

    # Even a failed turn should display the diff from the checkout it ran in.
    lookup = Mock(wraps=pool.get)
    monkeypatch.setattr(pool, "get", lookup)
    result = await executor.execute(
        execution_rpc.CodingTask(
            flow_id=3,
            attempt_id=1,
            repo="owner/repo",
            issue_number=8,
            task_content="Issue\n\nBody",
            branch="flow/issue-8",
        ), assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller()
    )

    assert isinstance(result, execution_rpc.CodingResult)
    assert result.exit_code == 65
    lookup.assert_called_once_with(journal.load().workspace)
    assert result.workspace_diff is not None
    assert result.failure_stage == "result"
    assert result.failure_detail == "invalid coding output"
    assert "invalid coding output" in result.last_message


async def test_busy_session_does_not_consume_original_prompt(tmp_path, initial_workspace, monkeypatch):
    # An occupied session has not received this request. A correction would omit the user input.
    journal, pool = initial_workspace
    task = journal.assignment.task
    from app.worker.state.sessions import bind_session
    bind_session(journal.worker_root, task.attempt_id, "session-1")
    agent = RecordingAgent()
    resume = AsyncMock(side_effect=SessionBusy)
    monkeypatch.setattr(agent, "resume", resume)
    executor = WorkerExecutor(agent, workspaces=pool)
    result = await executor.execute(task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    assert result.exit_code and result.failure_detail == "Attempt busy"
    assert "session_id" not in result.model_dump() and not agent.started
    resume.assert_awaited_once()


async def test_coding_uses_packaged_skill_when_project_owns_its_name(initial_workspace, monkeypatch):
    journal, pool = initial_workspace
    workspace = pool.get(journal.workspace_target(journal.assignment))
    artifact, style = BUILTIN_DIRS
    local = workspace.path / ".agents/skills" / artifact.name
    local.unlink()
    local.mkdir()
    (local / "SKILL.md").write_text("project skill")
    agent = RecordingAgent()
    start = AsyncMock(return_value=CodingExecutionResult("session-1", "stopped", 1))
    monkeypatch.setattr(agent, "start", start)
    await WorkerExecutor(agent, workspaces=pool).execute(
        journal.assignment.task, assignment_secret(), context=ExecutionContext(journal),
        tool_caller=RecordingToolCaller(),
    )
    prompt = start.await_args.args[0]
    assert str(artifact / "SKILL.md") in prompt and str(style / "SKILL.md") not in prompt
    assert start.await_args.kwargs["context"].skill_dirs == BUILTIN_DIRS
    assert (local / "SKILL.md").read_text() == "project skill"


@pytest.mark.parametrize("batched", [False, True])
async def test_pre_pr_reply_and_corrections_do_not_repeat_initial_input(tmp_path, initial_workspace, monkeypatch, batched):
    journal, pool = initial_workspace
    task = journal.assignment.task
    from app.worker.state.sessions import bind_session
    bind_session(journal.worker_root, task.attempt_id, "session-1")
    if batched:
        members = [
            NotificationMember(
                turn=TurnContext(source=f"flow:{i}", source_attempt_id=i, request_id=f"delivery-{i}"),
                reference=f"request-{i}", message=f"Message {i}", summary=f"Summary {i}",
            ) for i in (1, 2)
        ]
        task.notification_batch = NotificationBatch(request_id="batch", members=members)
        task.task_content = "\n\n".join(m.instruction() for m in members)
    else:
        task.task_content = "Use five"
        task.turn = TurnContext(source="flow:123", source_attempt_id=17, request_id="test")
    task.images = [PNG_IMAGE]
    agent = RecordingAgent()
    resume = AsyncMock(wraps=agent.resume)
    executor = WorkerExecutor(agent, workspaces=pool)
    monkeypatch.setattr(agent, "resume", resume)
    await executor.execute(task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    assert not agent.started and len(agent.resumed) > 1
    session, prompt = agent.resumed[0]
    assert "finish" in prompt
    if batched:
        assert "Default notify is empty" in prompt
        for member in task.notification_batch.members:
            assert member.turn.model_dump_json() in prompt
            assert prompt.count(member.message) == 1
    else:
        assert task.turn.model_dump_json() in prompt
    assert session == "session-1" and prompt.endswith("# Current request\n" + task.task_content)
    assert task.branch in prompt and "# VCS guidance" not in prompt and "# Task" not in prompt
    assert all(call.kwargs["context"].skill_dirs == BUILTIN_DIRS for call in resume.await_args_list)
    assert resume.await_args_list[0].kwargs["context"].images == (PNG_IMAGE,)
    checklist = resume.await_args_list[0].kwargs["context"].task_steps
    assert checklist is not None
    assert all(call.kwargs["context"].task_steps is checklist for call in resume.await_args_list)
    assert all(not call.kwargs["context"].images for call in resume.await_args_list[1:])


@pytest.mark.parametrize("pause_on_retry", [True, False])
async def test_missing_completion_precedes_vcs_checks(tmp_path, initial_workspace, monkeypatch, pause_on_retry):
    journal, pool = initial_workspace
    verify = AsyncMock(side_effect=AssertionError("no delivery to verify"))
    monkeypatch.setattr("app.worker.execution.executor.verify_vcs_outcome", verify)
    output = models.CodingOutput(
        summary="investigated", addressed=[], deferred=[], input_request="JSON only",
    ).model_dump_json()

    class Agent(RecordingAgent):
        async def start(self, task, cwd, **kwargs):
            assert "finish" in task
            return CodingExecutionResult("session-1", output, 0)

        async def resume(self, session_id, prompt, *, context, **kwargs):
            assert "[delivery]: finish or open_pr required" in prompt
            assert "finish" in prompt
            if pause_on_retry:
                return CodingExecutionResult(session_id, models.CodingOutput(
                    summary="done", addressed=[], deferred=[], finish=models.TurnFinish(message="Paused"),
                ).model_dump_json(), 0)
            return CodingExecutionResult(session_id, output, 0)

    executor = WorkerExecutor(Agent(), workspaces=pool)
    result = await executor.execute(journal.assignment.task, assignment_secret(), context=ExecutionContext(journal), tool_caller=UnexpectedFlowTools())
    verify.assert_not_awaited()
    if pause_on_retry:
        assert result.exit_code == 0 and result.input_request == "Paused"
    else:
        assert result.exit_code == 65 and result.failure_stage == "delivery"
        assert "delivery: finish or open_pr required" in coding_failure_status(result)


async def test_selected_agent_usage_failure_preserves_coding_result(tmp_path, initial_workspace, monkeypatch):
    journal, pool = initial_workspace
    journal.assignment.task.coding_agent = "amp"
    selected = RecordingAgent()
    selected.backend = "amp"
    from app.worker.state.sessions import bind_session
    bind_session(journal.worker_root, journal.assignment.task.attempt_id, "session-1")
    sample = AsyncMock(side_effect=FileNotFoundError())
    monkeypatch.setattr(selected, "read_usage", sample)
    executor = WorkerExecutor(RecordingAgent(), workspaces=pool, allowed_agents={"amp": selected})
    result = execution_rpc.CodingResult(last_message="done", exit_code=0)
    monkeypatch.setattr(executor, "_run_coding_turns", AsyncMock(return_value=result))
    context = ExecutionContext(journal)
    assert await executor.execute(journal.assignment.task, assignment_secret(), context=context, tool_caller=RecordingToolCaller()) is result
    sample.assert_called_once_with("session-1")
    assert not context.agent_usage


async def test_selected_cli_unavailable_does_not_fall_back_to_default(tmp_path, initial_workspace):
    journal, pool = initial_workspace
    task = journal.assignment.task
    task.coding_agent = "amp"
    selected = RecordingAgent()
    selected.backend = "amp"
    selected.finish = AsyncMock(side_effect=FileNotFoundError("amp"))
    default = RecordingAgent()
    executor = WorkerExecutor(default, workspaces=pool,
                              allowed_agents={"amp": selected})
    result = await executor.execute(task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    assert result.exit_code != 0 and result.failure_detail == "amp execution unavailable"
    assert not default.started and not default.resumed


@pytest.mark.parametrize("detail", ["Amp: no new stdout/stderr for 1200s; execution timed out", None])
async def test_initial_preserves_execution_failure_details(tmp_path, initial_workspace, detail):
    # INITIAL previously discarded the adapter's safe diagnostic before terminal persistence.
    agent = RecordingAgent()
    agent.start = AsyncMock(return_value=CodingExecutionResult("session-1", "", 124, detail))
    agent.resume = AsyncMock(return_value=CodingExecutionResult("session-1", "", 124, detail))
    journal, pool = initial_workspace
    task = journal.assignment.task
    result = await WorkerExecutor(agent, workspaces=pool,
    ).execute(task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    assert result.exit_code == 124
    assert result.failure_stage == "execution"
    assert result.failure_detail == (
        detail or "CodingAgent exited unsuccessfully; execution may have occurred"
    )


@pytest.mark.parametrize(("problem", "repair_base"), [
    ("amend", "captured"), ("amend", "amended"), ("amend", "parent"),
    ("schema-after-delivery", "captured"), ("missing-delivery", "captured"),
    ("dirty", "captured"), ("unpushed", "captured"),
    ("finish-after-delivery", "captured"), ("verification-timeout", "captured"), ("verification-command", "captured"),
    ("execution-timeout", "captured"), ("changed-after-delivery", "captured"),
])
async def test_initial_corrects_completion_in_original_session(
    tmp_path, initial_workspace, monkeypatch, problem, repair_base,
):
    # The incident amended the captured B into its sibling B′. Only a descendant of B is valid.
    from app.worker.execution import executor as executor_module
    from app.worker.workspace.vcs import VcsVerificationError

    output = models.CodingOutput(summary="implemented", addressed=[], deferred=[]).model_dump_json()
    journal, pool = initial_workspace

    class Agent(RecordingAgent):
        async def start(self, task, cwd, *, output_schema=None, context=None, model=None,
                        effort=None, max_output_bytes=None):
            self.started.append((task, cwd))
            self.context, self.schema = context, output_schema
            self.base = _git("rev-parse", "HEAD", cwd=cwd)
            _git("checkout", "-b", "flow/issue-8", cwd=cwd)
            (cwd / "README.md").write_text("implemented\n")
            _git("add", "README.md", cwd=cwd)
            # Keep this an ancestry violation even when the attribution hook rejects human authors.
            _git("commit", *(["--amend", "--reset-author"] if problem == "amend" else []),
                 "-m", "implement", cwd=cwd)
            if problem not in {"amend", "unpushed", "execution-timeout"}:
                _git("push", "origin", "flow/issue-8", cwd=cwd)
            if problem in {"finish-after-delivery", "schema-after-delivery", "changed-after-delivery"}:
                await self.finish(context)
                if problem == "finish-after-delivery":
                    return CodingExecutionResult("session-1", json.dumps({
                        **json.loads(output), "finish": {"message": "Hold"},
                    }), 0)
                return CodingExecutionResult("session-1", "invalid output push-token", 0)
            if problem in {"verification-timeout", "verification-command"}:
                return await self.finish(context)
            if problem == "dirty":
                (cwd / "leftover").write_text("unfinished")
            if problem == "execution-timeout":
                return CodingExecutionResult("session-1", "", 124, "agent timed out", "timeout")
            return CodingExecutionResult("session-1", output, 0)

        async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
            self.resumed.append((session_id, prompt))
            assert session_id == "session-1" and cwd == self.started[0][1]
            assert context is self.context and output_schema == self.schema and output_schema.is_file()
            assert self.base in prompt and "flow/issue-8" in prompt and "push-token" not in prompt
            if problem == "amend":
                if repair_base != "amended" and len(self.resumed) == 1:
                    base = self.base if repair_base == "captured" else f"{self.base}^"
                    _git("reset", "--soft", base, cwd=cwd)
                _git("commit", "--allow-empty", "-m", "repair", cwd=cwd)
            if problem == "dirty":
                (cwd / "leftover").unlink()
            if problem == "changed-after-delivery":
                # Report the new pushed head alongside the original receipt for control to validate.
                _git("commit", "--allow-empty", "-m", "changed after receipt", cwd=cwd)
            _git("push", "origin", "flow/issue-8", cwd=cwd)
            if repair_base != "captured":
                async with httpx.AsyncClient(trust_env=False) as client:
                    await call_mcp(
                        client, context, "open_pr", title="Implement", body="Done",
                        error="no pushed VCS outcome could be verified (git: target commit does not descend "
                              "from the captured base; jj: Agent declared jj but jj metadata is unavailable)",
                    )
            if problem in {"finish-after-delivery", "schema-after-delivery", "changed-after-delivery",
                           "verification-timeout", "verification-command"} or repair_base != "captured":
                return CodingExecutionResult(session_id, output, 0)
            return await self.finish(context)

    deliveries = []

    class Caller:
        async def call_tool(self, name, arguments, *, call_id=None, vcs_outcome):
            deliveries.append(vcs_outcome)
            return PreparedDelivery(head_sha=vcs_outcome.commit_sha, delivery_version=1)

    verify = executor_module.verify_vcs_outcome
    checks = 0

    async def initially_unavailable(context, backend):
        nonlocal checks
        checks += 1
        if checks == 1:
            detail = ("git command timed out after 30s" if problem == "verification-timeout"
                      else "git command failed with exit 128")
            raise VcsVerificationError("push", detail)
        return await verify(context, backend)

    if problem in {"verification-timeout", "verification-command"}:
        monkeypatch.setattr(executor_module, "verify_vcs_outcome", initially_unavailable)
    agent = Agent()
    result = await WorkerExecutor(agent, workspaces=pool).execute(
        journal.assignment.task, assignment_secret(), context=ExecutionContext(journal), tool_caller=Caller(),
    )
    assert len(agent.started) == 1
    assert [(call.mode, call.session_id) for call in journal.load().invocations] == [
        ("start", "session-1"), ("resume", "session-1"),
    ]
    # The agent can discover the checkout's instructions without a second copy in its prompt.
    prompt, workspace = agent.started[0]
    assert (workspace / "AGENTS.md").read_text() not in prompt
    assert not agent.schema.exists()
    if problem == "changed-after-delivery":
        assert result.exit_code != 0 and result.failure_stage == "delivery"
        assert len(deliveries) == 1
    elif repair_base == "captured":
        assert result.exit_code == 0 and result.delivery_receipt is not None
        assert len(agent.resumed) == 1 and len(deliveries) == 1
        assert result.delivery_receipt.head_sha == deliveries[0].remote_sha
        assert result.commit_sha == result.remote_sha
        assert (result.commit_sha != result.delivery_receipt.head_sha) == (problem == "changed-after-delivery")
        repo = agent.started[0][1]
        assert (repo / "README.md").read_text() == "implemented\n"
        _git("merge-base", "--is-ancestor", agent.base, result.commit_sha, cwd=repo)
    else:
        assert result.exit_code == 65
        assert result.failure_stage == "delivery"
        assert len(agent.resumed) == 1
        assert not deliveries
        assert "1/1" in result.last_message


@pytest.mark.parametrize("boundary", ["no-session", "session-changed", "session-rejected", "session-busy",
                                      "assignment-lost", "lost-during-verification",
                                      "capability-expired", "cancelled"])
async def test_initial_correction_does_not_cross_execution_authority(
    tmp_path, initial_workspace, monkeypatch, boundary,
):
    journal, pool = initial_workspace
    secret = assignment_secret()
    clock = Mock(return_value=datetime.now(UTC))
    monkeypatch.setattr("app.worker.execution.executor.utcnow", clock)
    if boundary == "lost-during-verification":
        outcome = VcsOutcome(models.VcsKind.GIT, "flow/issue-8", "abc", "abc")
        monkeypatch.setattr("app.worker.execution.mcp.verify_pushed_outcome", AsyncMock(return_value=outcome))

        async def lost_assignment(context, backend):
            journal.assignment = None
            raise VcsVerificationError("push", "verification failed after assignment loss")

        monkeypatch.setattr("app.worker.execution.executor.verify_vcs_outcome", lost_assignment)

    class Agent(BackendlessAgent):
        async def start(self, task, cwd, **kwargs):
            self.started.append((task, cwd))
            result = await super().start(task, cwd, **kwargs)
            if boundary == "no-session":
                result.session_id = None
            elif boundary == "lost-during-verification":
                return await self.finish(kwargs["context"])
            elif boundary == "assignment-lost":
                journal.assignment = None
            elif boundary == "capability-expired":
                # The adapter call may consume the remaining lifetime of the frozen capability.
                clock.return_value = secret.expires_at + timedelta(seconds=1)
            return result

        async def resume(self, session_id, prompt, **kwargs):
            self.resumed.append((session_id, prompt))
            if boundary == "session-busy":
                raise SessionBusy
            if boundary == "session-rejected":
                raise SessionUnavailable("private adapter diagnostic")
            if boundary == "cancelled":
                raise asyncio.CancelledError
            return CodingExecutionResult("another-session", "invalid output", 0)

    agent = Agent()
    execution = WorkerExecutor(agent, workspaces=pool).execute(
        journal.assignment.task, secret, context=ExecutionContext(journal), tool_caller=RecordingToolCaller(),
    )
    if boundary == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await execution
    else:
        result = await execution
        assert result.exit_code != 0
        assert "push-token" not in result.model_dump_json()
    assert len(agent.started) == 1
    assert len(agent.resumed) == (boundary in {"session-changed", "session-rejected", "session-busy", "cancelled"})


@pytest.mark.parametrize("problem", ["missing-gh", "expired", "mismatch", "clone-failure", "capacity"])
async def test_initial_preparation_failure_does_not_start_agent_or_expose_token(
    tmp_path, monkeypatch, problem,
):
    secret = assignment_secret()
    if problem == "expired":
        secret = secret.model_copy(update={"expires_at": datetime.now(UTC) - timedelta(seconds=1)})
    elif problem == "mismatch":
        secret = secret.model_copy(update={"repository": "another/repo"})
    elif problem == "missing-gh":
        monkeypatch.setenv("PATH", str(tmp_path))
    else:
        async def failed_prepare(*args, **kwargs):
            raise VcsVerificationError("bootstrap", problem)

        monkeypatch.setattr("app.worker.execution.executor.RepositoryWorkspaces.get", failed_prepare)
    agent = RecordingAgent()
    journal, pool = await assigned_workspace(tmp_path)
    journal.assignment.task = execution_rpc.WorkspaceInitTask(flow_id=journal.flow_id, attempt_id=1, repo="owner/repo",
                                                base_branch="main")
    with pytest.raises(VcsVerificationError) as failure:
        await WorkerExecutor(agent, workspaces=pool).execute(
            journal.assignment.task, secret, context=ExecutionContext(journal), tool_caller=RecordingToolCaller(),
        )
    assert not agent.started
    if problem == "missing-gh":
        assert "required executable is unavailable: gh" in str(failure.value)
    assert "push-token" not in str(failure.value)


async def test_initial_resumes_unfinished_work_with_new_credentials_after_25_hours(
    tmp_path, monkeypatch,
):
    from app.worker.workspace import vcs_cmd
    from app.worker.workspace.credentials import git_credential_environment
    seed, remote = _git_fixture(tmp_path)
    hook = remote / "hooks/pre-receive"
    hook.write_text('#!/bin/sh\ntest "$AGENTFLOW_PUSH_TOKEN" = renewed-token || { echo expired >&2; exit 1; }\n')
    hook.chmod(0o700)
    base_sha = _git("rev-parse", "HEAD", cwd=seed)
    root = tmp_path / "new-worker"
    authenticated = []
    deliveries: list[VcsOutcome] = []
    run = vcs_cmd.run_vcs
    secret = assignment_secret()
    clock = Mock(return_value=datetime.now(UTC))
    monkeypatch.setattr("app.worker.execution.executor.utcnow", clock)
    late = secret.expires_at + timedelta(hours=24)
    renewed = secret.model_copy(update={"token": SecretStr("renewed-token"),
                                        "expires_at": late + timedelta(hours=1)})

    async def check_helper(environment, expected):
        filled = await asyncio.to_thread(
            subprocess.run, ["git", "credential", "fill"], env=environment, cwd=tmp_path,
            input="protocol=https\nhost=github.com\npath=owner/repo.git\n\n", capture_output=True, text=True,
        )
        assert filled.returncode == 0, filled.stderr
        assert f"password={expected}\n" in filled.stdout

    async def offline(*args, **kwargs):
        if "clone" in args or "ls-remote" in args:
            await check_helper(kwargs["environment"], "push-token" if "clone" in args else "renewed-token")
            authenticated.append("clone" if "clone" in args else "verify")
            args = tuple(str(remote) if value == "https://github.com/owner/repo.git" else value
                         for value in args)
        return await run(*args, **kwargs)

    class Agent(RecordingAgent):
        async def start(self, task, cwd, *, output_schema=None, context=None, model=None,
                        effort=None, max_output_bytes=None):
            self.started.append((task, cwd))
            schema = json.loads(output_schema.read_text())
            assert set(schema["$defs"]["TurnFinish"]["required"]) == {"message", "notify", "wait_for", "reason"}
            assert set(schema["required"]) == {"summary", "addressed", "deferred", "input_request", "finish"}
            assert schema["additionalProperties"] is False
            assert context.github.token == secret.token
            clock.return_value = late
            _git("checkout", "-b", "flow/issue-8", cwd=cwd)
            (cwd / "README.md").write_text("implemented\n")
            _git("add", ".", cwd=cwd)
            _git("commit", "-m", "implement", cwd=cwd)
            self.original = _git("rev-parse", "HEAD", cwd=cwd)
            first = await asyncio.to_thread(subprocess.run, ["git", "push", "origin", "flow/issue-8"], cwd=cwd,
                env=vcs_cmd.vcs_environment() | git_credential_environment(context.github), capture_output=True, text=True)
            assert first.returncode and "expired" in first.stderr
            (cwd / "README.md").write_text("unfinished changes\n")
            return CodingExecutionResult("session-1", first.stderr, first.returncode)

        async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
            assert session_id == "session-1" and cwd == self.started[0][1]
            assert context.github.token == renewed.token
            assert (cwd / "README.md").read_text() == "unfinished changes\n"
            _git("commit", "-am", "finish after renewal", "--amend", cwd=cwd)
            self.resumed.append((session_id, prompt))
            await asyncio.to_thread(subprocess.run, ["git", "push", "origin", "flow/issue-8"], cwd=cwd,
                env=vcs_cmd.vcs_environment() | git_credential_environment(context.github), capture_output=True, check=True)
            return await self.finish(context)

    class Caller:
        async def call_tool(self, name, arguments, *, call_id=None, vcs_outcome):
            assert name == "flow.open_pr" and call_id
            deliveries.append(vcs_outcome)
            return PreparedDelivery(head_sha=vcs_outcome.commit_sha, delivery_version=1)

    monkeypatch.setattr(vcs_cmd, "run_vcs", offline)
    journal, pool = await assigned_workspace(root)
    init = execution_rpc.WorkspaceInitTask(flow_id=journal.flow_id, attempt_id=1, repo="owner/repo",
                             base_branch="main")
    coding = journal.assignment.task
    journal.assignment.task = init
    await WorkerExecutor(RecordingAgent(), workspaces=pool).execute(
        init, secret, context=ExecutionContext(journal), tool_caller=RecordingToolCaller(),
    )
    journal.assignment.task = coding
    task_content = " \nDirect requirements.\n\n# Task\nPreserve all input.\t\n "
    journal.assignment.task = journal.assignment.task.model_copy(update={
        "issue_number": None,
        "task_content": task_content,
    })
    agent = Agent()
    result = await WorkerExecutor(agent, workspaces=pool, renew=AsyncMock(return_value=renewed)).execute(
        journal.assignment.task, secret, context=ExecutionContext(journal), tool_caller=Caller(),
    )
    assert isinstance(result, execution_rpc.CodingResult)
    assert len(agent.started) == len(agent.resumed) == 1
    assert agent.started[0][1] == (pool.get(journal.load().workspace)).path
    guidance, separator, task = agent.started[0][0].partition("\n\n# Task\n")
    assert guidance.startswith("# VCS guidance\n")
    assert "flow/issue-8" in guidance and ".github/workflows/" in guidance
    assert "Return JSON" in guidance and "At milestones" in guidance
    assert separator and task == task_content
    assert "Workflows write" in agent.resumed[0][1]
    assert result.exit_code == 0 and result.delivery_receipt is not None
    assert journal.coding_vcs(1) is models.VcsKind.GIT and result.branch == "flow/issue-8"
    assert len(deliveries) == 1
    assert deliveries[0].backend is models.VcsKind.GIT and deliveries[0].branch == result.branch
    assert (result.commit_sha == result.remote_sha == result.delivery_receipt.head_sha
            == deliveries[0].commit_sha == deliveries[0].remote_sha)
    assert result.commit_sha not in {agent.original, base_sha}
    assert result.delivery_receipt.status == "prepared"
    assert "clone" in authenticated and "verify" in authenticated
    # A late tool message can echo either turn's credential.
    terminal = journal.complete(result.model_copy(update={"last_message": "push-token then renewed-token"})).terminal
    assert "[REDACTED] then [REDACTED]" in terminal.model_dump_json()
    assert "renewed-token" not in journal_json(journal)
    repo = agent.started[0][1]
    identities = _git("log", "-1", "--format=%an <%ae>%n%cn <%ce>", cwd=repo)
    assert identities.splitlines() == [
        "agentflow[bot] <7654321+agentflow[bot]@users.noreply.github.com>",
    ] * 2


async def test_stop_preserves_edits_until_next_initial_prepares_new_generation(
    tmp_path, initial_workspace,
):
    # A completed agent may leave edits; stop records quiescence without cleaning the repository.
    journal, pool = initial_workspace

    class Agent(RecordingAgent):
        async def start(self, task, cwd, **kwargs):
            (cwd / "README.md").write_text("stopped tracked edit")
            (cwd / "untracked").write_text("stopped untracked edit")
            return CodingExecutionResult("session", "stopped", 1)

    executor = WorkerExecutor(Agent(), workspaces=pool)
    received = journal.assignment
    result = await executor.execute(received.task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    journal.complete(result)
    binding = journal.load().workspace
    repo = pool.get(binding).path
    before = manifest_json(pool)
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=journal)
    fence = StopArguments(request_id="stop", flow_id=received.flow_id, job_id=received.job_id,
                     assignment_token=received.assignment_token)
    receipt = await owner.stop(fence)
    assert journal.load().stopped == receipt
    owner.on_stop_accepted(fence)
    assert manifest_json(pool) == before
    assert pool.get(binding).path == repo
    assert (repo / "README.md").read_text() == "stopped tracked edit"
    assert (repo / "untracked").read_text() == "stopped untracked edit"

    newer = binding.model_copy(update={"generation": binding.generation + 1})
    assert (await prepare_workspace(pool, newer)).path == repo
    assert pool.get(newer).path == repo
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "untracked").exists()


@pytest.mark.parametrize("kind", ["ask", "coding"])
async def test_late_job_cannot_follow_flow_to_another_checkout(tmp_path, initial_workspace, kind):
    # A delayed job still selects the original location after the Flow moves.
    journal, pool = initial_workspace
    assignment = journal.assignment
    target = journal.workspace_target(assignment)
    other = next(item for item in pool.inventory() if item.repository == target.repository and item.flow_id is None)
    moved = target.model_copy(update={"workspace": other.workspace, "generation": other.generation})
    repo = (await prepare_workspace(pool, moved)).path
    (repo / "draft").write_text("in progress")
    before = manifest_json(pool)
    agent = RecordingAgent()
    executor = WorkerExecutor(agent, workspaces=pool)
    if kind == "ask":
        assignment.task = execution_rpc.AskTask(
            flow_id=target.flow_id, attempt_id=1, repo=target.repository,
            input=execution_rpc.PreparationInput(issue_number=None, task_content="Name the branch"),
        )
        with pytest.raises(VcsVerificationError, match="ask workspace changed"):
            await executor.execute(assignment.task, None, context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
    else:
        result = await executor.execute(assignment.task, assignment_secret(), context=ExecutionContext(journal), tool_caller=RecordingToolCaller())
        assert (result.failure_stage, result.failure_detail) == ("binding", "coding workspace changed")
    assert not agent.started and not agent.resumed and not journal.load().workspace_bound
    assert manifest_json(pool) == before
    assert (repo / "draft").read_text() == "in progress"


async def test_ask_short_circuits_without_candidates_and_rejects_workspace_edits(tmp_path, initial_workspace):
    journal, pool = initial_workspace
    binding = journal.workspace_target(journal.assignment)
    repo = pool.get(binding).path

    def start_ask(name, job_id, task):
        state = ExecutionState(tmp_path / f"{name}-state", flow_id=journal.assignment.flow_id)
        state.record_received(assignment_args(
            flow_id=journal.assignment.flow_id, job_id=job_id, assignment_token=f"ask-{name}",
            workspace=binding.workspace, generation=binding.generation, task=task, with_secret=False,
        ))
        state.record_started()
        return ExecutionContext(state)

    # 1. Existing-branch Ask with no optional skills short-circuits with zero agent calls.
    idle_agent = RecordingAgent()
    idle_agent.start = AsyncMock(side_effect=AssertionError("short-circuit should not invoke agent"))
    ask_short = execution_rpc.AskTask(
        flow_id=journal.assignment.flow_id, attempt_id=1, repo="owner/repo",
        input=execution_rpc.PreparationInput(issue_number=None, task_content="Reuse branch", need_naming=False),
    )
    short_context = start_ask("short", 10, ask_short)
    executor = WorkerExecutor(idle_agent, workspaces=pool)
    result = await executor.execute(ask_short, None, context=short_context, tool_caller=RecordingToolCaller())
    assert result == execution_rpc.AskResult(output=execution_rpc.PreparationOutput())

    # 2. Ask mode rejects dirty edits and cleans them on retry while preserving ignored links.
    class DirtyAskAgent(RecordingAgent):
        async def start(self, task, cwd, *, context=None, **kwargs):
            assert context is not None and context.read_only is True
            (cwd / "dirty.txt").write_text("oops")
            return CodingExecutionResult("ask-dirty", '{"title":"Bad","branch_slug":"fix/dirty"}', 0)

    ask_named = ask_short.model_copy(deep=True)
    ask_named.input.need_naming = True
    dirty_context = start_ask("dirty", 11, ask_named)
    with pytest.raises(VcsVerificationError, match="uncommitted changes"):
        await WorkerExecutor(DirtyAskAgent(), workspaces=pool).execute(
            ask_named, None, context=dirty_context, tool_caller=RecordingToolCaller(),
        )
    assert (repo / "dirty.txt").exists()

    class CleanAskAgent(RecordingAgent):
        async def start(self, task, cwd, *, context=None, **kwargs):
            assert context is not None and context.read_only is True
            assert not (cwd / "dirty.txt").exists()
            assert context.skill_dirs == BUILTIN_DIRS
            for directory in BUILTIN_DIRS:
                assert (cwd / ".agents/skills" / directory.name).resolve() == directory
            return CodingExecutionResult("ask-clean", '{"title":"Good","branch_slug":"fix/clean"}', 0)

    retry_context = start_ask("retry", 12, ask_named)
    retried = await WorkerExecutor(CleanAskAgent(), workspaces=pool).execute(
        ask_named, None, context=retry_context, tool_caller=RecordingToolCaller(),
    )
    assert retried == execution_rpc.AskResult(
        output=execution_rpc.PreparationOutput(title="Good", branch_slug="fix/clean"),
    )


@pytest.mark.parametrize("detail,hint", [
    ("local commit does not match the remote branch", "本地提交与远程分支的最新提交不一致"),
    ("remote branch 'private' is missing", "未找到目标分支"),
    ("remote branch 'private' is missing or ambiguous", "无法唯一确定远程分支"),
    ("remote-ref query failed with exit 128", "查询远程分支失败"),
    ("git command timed out after 30s", "校验命令超时"),
    ("jj remote 'private' is not configured", "远程仓库配置未通过校验"),
    ("remote-ref query failed with exit 128 https://private", "无法确认本地提交"),
    (None, "无法确认本地提交"),
])
def test_push_failure_status_explains_verification_without_raw_details(detail, hint):
    result = execution_rpc.CodingResult(
        last_message="private", exit_code=65, failure_stage="push", failure_detail=detail,
    )
    status = coding_failure_status(result)
    assert status.startswith("推送校验失败（push，退出码 65）。")
    assert hint in status and "private" not in status
