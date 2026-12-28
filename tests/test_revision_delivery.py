"""Revision delivery must be proven even when the model exits successfully."""

import asyncio
import os
import shutil
import subprocess
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from psycopg.types.json import Jsonb
from pydantic import SecretStr, ValidationError

from app import github as gh
from app.contracts.protocol.execution import AssignmentArguments, CodingResult, CodingTask
from app.contracts.result_models import ResolveEffect
from app.controler.review.resolution import plan_resolution
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.revisions import revision_mismatch
from app.domain import models
from app.domain.review_models import FeedbackUpdate
from app.github import repositories as repo_api
from app.github.webhooks import normalize_webhook
from app.persistence.activity import ActivityStore
from app.worker.agent_models import (
    CodingExecutionContext,
    CodingExecutionResult,
    SessionUnavailable,
)
from app.worker.execution.executor import ExecutionContext, WorkerExecutor
from app.worker.state.execution import ExecutionState
from app.worker.workspace import checkout, vcs
from app.worker.workspace.vcs import (
    VcsVerificationError,
    local_commit,
    prepare_pr_context,
    verify_revision_outcome,
)
from app.worker.workspace.workspaces import RepositoryWorkspaces
from tests.flow_fixtures import sql_all, sql_exec
from tests.github import NATIVE_PULL_REQUEST_REFETCH, AsyncEndpoint, install_client, rest_client
from tests.review_memory import judge_decision
from tests.test_coordinator import apply_result
from tests.test_review_context import pr_data
from tests.test_review_resolution import feedback, human, snapshot
from tests.test_vcs import _git, _jj
from tests.test_worker_executor import RecordingAgent, RecordingToolCaller
from tests.worker_storage import manifest_json, prepare_workspace


def revision_output(**updates):
    return models.CodingOutput.model_validate({
        "summary": "Already satisfied",
        "addressed": [], "deferred": [], "input_request": None, **updates,
    })


@pytest.fixture
def revision_seed(tmp_path, coding_seed, request):
    root = tmp_path / "worker"
    remote = coding_seed(tmp_path, root, getattr(request, "param", "revision"))
    repo = root / "repos/owner/repo"
    sha = _git("rev-parse", "flow/1", cwd=repo)
    task = CodingTask(flow_id=1, attempt_id=1, repo="owner/repo", issue_number=None,
                      branch="flow/1", base_branch="main", pr_number=17, previous_head_sha=sha,
                      task_content="Fix the feedback")
    return repo, remote, task


@pytest.fixture
def revision_checkout(revision_seed):
    """VCS-only cases need a private checkout and remote, without a Worker or journal."""
    repo, _, task = revision_seed
    _git("checkout", task.branch, cwd=repo)
    return repo, task


@pytest.fixture
async def revision_workspace(tmp_path, revision_seed, fast_server_poll, offline_gh):
    root = tmp_path / "worker"
    _, _, task = revision_seed
    pool = RepositoryWorkspaces(root, "w", limit=1)
    await pool.provision("owner/repo")
    location = pool.inventory()[1]
    binding = models.WorkspaceBinding(repository="owner/repo", flow_id=1, workspace=location.workspace,
                               generation=location.generation)
    target = (await prepare_workspace(pool, binding)).path
    _git("checkout", "flow/1", cwd=target)
    secret = models.PushCapability(
        repository="owner/repo", token=SecretStr("fresh-token"),
        expires_at=datetime.now(UTC) + timedelta(minutes=30),
        bot_login="agentflow[bot]", bot_user_id=7654321,
    )
    from app.worker.state.sessions import bind_session
    bind_session(root, task.attempt_id, "session-1")
    journal = ExecutionState(root, 1)
    journal.record_received(
        AssignmentArguments(job_id=1, flow_id=1, assignment_token="token", task=task, secret=secret,
                            workspace=binding.workspace, generation=binding.generation)
    )
    journal.record_started()
    return root, target, task, secret, pool


@pytest.fixture
def revision_collaborator(revision_seed, tmp_path):
    _, remote, task = revision_seed
    collaborator = tmp_path / "collaborator"
    _git("clone", "--branch", task.branch, str(remote), str(collaborator), cwd=tmp_path)
    _git("config", "user.name", "Collaborator", cwd=collaborator)
    _git("config", "user.email", "collaborator@example.test", cwd=collaborator)
    return collaborator


def publish_external(collaborator, task, *, rewrite=False):
    if rewrite:
        _git("reset", "--hard", "origin/main", cwd=collaborator)
    (collaborator / "external.txt").write_text("external contents\n")
    _git("add", "external.txt", cwd=collaborator)
    _git("commit", "-m", "External update", cwd=collaborator)
    _git("push", "--force" if rewrite else "--no-force", "origin", task.branch, cwd=collaborator)
    return _git("rev-parse", "HEAD", cwd=collaborator)


@pytest.fixture(params=[models.VcsKind.GIT, models.VcsKind.JJ])
async def revision_backend(revision_workspace, request):
    _, repo, task, _, _ = revision_workspace
    if request.param is models.VcsKind.JJ:
        if shutil.which("jj") is None:
            pytest.skip("jj is not installed")
        env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
        await _jj("git", "init", "--colocate", cwd=repo, env=env)
        await _jj("bookmark", "track", task.branch, "--remote=origin", cwd=repo, env=env)
    return request.param


def assigned_state(root, task, secret):
    state = ExecutionState(root, task.flow_id)
    binding = state.load().workspace
    state.assignment = AssignmentArguments(job_id=1, flow_id=task.flow_id, assignment_token="token",
        task=task, workspace=binding.workspace, generation=binding.generation, secret=secret)
    return state


async def execute_revision(workspace, task, agent):
    root, _, _, secret, pool = workspace
    executor = WorkerExecutor(agent, workspaces=pool)
    return await executor.execute(task, secret, context=ExecutionContext(assigned_state(root, task, secret)), tool_caller=RecordingToolCaller())


class RevisionAgent:
    backend = "codex"

    async def read_usage(self, session_id: str) -> None:
        return None

    def __init__(self, repo: Path, behavior="noop"):
        self.repo, self.behavior = repo, behavior
        self.calls: list[tuple[str, CodingExecutionContext | None, str]] = []
        self.models: list[str | None] = []
        self.efforts: list[str | None] = []

    async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
        assert cwd == self.repo
        self.calls.append(("resume", context, prompt))
        if self.behavior == "missing":
            raise SessionUnavailable("session not found before execution")
        if self.behavior == "timeout":
            return CodingExecutionResult(session_id, "", 124, failure_detail="/private/agent-diagnostic")
        if len(self.calls) == 1 and self.behavior in {"unpushed", "dirty", "push"}:
            (self.repo / "change.txt").write_text("revision\n")
            if self.behavior != "dirty":
                _git("add", ".", cwd=self.repo)
                _git("commit", "-m", "revision", cwd=self.repo)
                if self.behavior == "push":
                    _git("push", "origin", "flow/1", cwd=self.repo)
        return CodingExecutionResult(session_id,
                        "" if self.behavior == "empty" else revision_output().model_dump_json(), 0)

    async def start(self, prompt, cwd, *, output_schema=None, context=None, model=None,
                    effort=None, max_output_bytes=None):
        assert cwd == self.repo
        self.models.append(model)
        self.efforts.append(effort)
        self.calls.append(("start", context, prompt))
        return CodingExecutionResult("new-session", revision_output().model_dump_json(), 0)


async def test_missing_merge_target_preserves_delivery(revision_workspace):
    _, repo, task, _, _ = revision_workspace
    task.base_branch = "deleted"
    agent = RevisionAgent(repo, "push")
    result = await execute_revision(revision_workspace, task, agent)
    assert result.exit_code == 0 and len(agent.calls) == 1
    assert "merge_check" not in result.model_dump()


async def test_revision_merge_conflict_resumes_once(revision_workspace, revision_collaborator):
    # A concurrent edit on the target should return to the same session even if it remains unresolved.
    _, repo, task, _, _ = revision_workspace
    target = revision_collaborator
    (target / "change.txt").write_text("target edit")
    _git("add", "change.txt", cwd=target)
    _git("commit", "-m", "Concurrent edit", cwd=target)
    _git("push", "origin", "HEAD:release", cwd=target)
    task.base_branch = "release"
    agent = RevisionAgent(repo, "push")
    result = await execute_revision(revision_workspace, task, agent)
    assert result.exit_code == 0 and "merge_check" not in result.model_dump()
    help_text = await asyncio.to_thread(
        subprocess.run, ["git", "merge-tree", "-h"], capture_output=True, text=True, check=False,
    )
    if "--write-tree" not in help_text.stdout:
        assert len(agent.calls) == 1
        return
    assert len(agent.calls) == 2
    prompt = agent.calls[1][2]
    target_sha = _git("rev-parse", "HEAD", cwd=target)
    assert f'Source: "flow/1" ({result.commit_sha})' in prompt
    assert f'Target: "release" ({target_sha})' in prompt
    assert '"change.txt": CONFLICT' in prompt and "add/add" in prompt
    assert "reproduce the merge locally" in prompt and "full list of conflicting files" in prompt
    assert "both diffs from the merge base" in prompt and "each side's intent" in prompt
    assert "ask for clarification" in prompt and "verify the merge is clean" in prompt
    assert "Auto-merging" not in prompt
    assert (repo / "change.txt").read_text() == "revision\n"


async def test_correction_keeps_backend_diagnostics_out_of_the_resumed_session(revision_workspace):
    _, repo, task, _, _ = revision_workspace
    agent = RevisionAgent(repo, behavior="timeout")
    result = await execute_revision(revision_workspace, task, agent)
    assert result.failure_detail == "/private/agent-diagnostic"
    _, _, correction = agent.calls[1]
    assert "124" in correction and "execution" in correction and result.failure_detail not in correction


@pytest.mark.parametrize("relationship", ["local-ahead", "remote-ahead", "diverged"])
async def test_explicit_retry_leaves_branch_reconciliation_to_original_session(
    revision_workspace, revision_collaborator, relationship,
):
    # A failed push can leave commits on either side. Only the resumed agent may reconcile them.
    _, repo, task, _, _ = revision_workspace
    baseline = task.previous_head_sha
    if relationship != "local-ahead":
        baseline = publish_external(revision_collaborator, task)
    if relationship != "remote-ahead":
        _git("commit", "--allow-empty", "-m", "Local work awaiting push", cwd=repo)
    before = _git("show-ref", cwd=repo)
    task = task.model_copy(update={"task_content": "Previous push failed. Keep my changes."})

    class ReconcilingAgent(RevisionAgent):
        async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
            assert session_id == "session-1"
            assert _git("show-ref", cwd=cwd) == before
            assert "Previous push failed." in prompt and "Keep my changes." in prompt
            assert task.task_content in prompt and task.previous_head_sha not in prompt
            assert baseline not in prompt
            _git("pull", "--no-rebase", "origin", task.branch, cwd=cwd)
            _git("push", "origin", task.branch, cwd=cwd)
            return await super().resume(session_id, prompt, cwd=cwd, context=context)

    agent = ReconcilingAgent(repo)
    result = await execute_revision(revision_workspace, task, agent)
    assert result.exit_code == 0, result.failure_detail
    assert result.baseline_sha == baseline
    assert result.remote_sha == result.commit_sha
    assert [call[0] for call in agent.calls] == ["resume"]


async def test_retry_keeps_unfinished_edits_but_does_not_accept_an_unpushed_commit(
    revision_workspace, revision_backend,
):
    # Even a jj inspection can snapshot unfinished edits; leave the working copy to the session.
    root, repo, task, _, _ = revision_workspace
    before = await local_commit(repo)
    (repo / "README.md").write_text("unfinished\n")
    task = task.model_copy(update={"task_content": "Delivery interrupted"})

    class UnpublishedAgent(RevisionAgent):
        async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
            assert (cwd / "README.md").read_text() == "unfinished\n"
            if (cwd / "README.md").read_text() == "unfinished\n" and await local_commit(cwd) != before:
                return CodingExecutionResult(session_id, revision_output().model_dump_json(), 0)
            if revision_backend is models.VcsKind.JJ:
                env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
                await _jj("commit", "-m", "Local change", cwd=cwd, env=env)
                await _jj("bookmark", "set", task.branch, "-r", "@-", cwd=cwd, env=env)
            else:
                _git("commit", "-am", "Local change", cwd=cwd)
            return CodingExecutionResult(session_id, revision_output().model_dump_json(), 0)

    result = await execute_revision(revision_workspace, task, UnpublishedAgent(repo))
    assert len(ExecutionState(root, task.flow_id).load().invocations) == 2
    assert result.exit_code != 0 and result.failure_stage in {"push", "delivery"}


@pytest.mark.parametrize("session", [None, "session-1"])
async def test_explicit_retry_reports_missing_session_without_fallback(revision_workspace, session):
    # Starting a fresh conversation would silently lose the failed agent's in-flight work.
    _, repo, task, _, _ = revision_workspace
    task = task.model_copy(update={"task_content": "Push failed"})
    if not session:
        from app.worker.state.database import transaction
        with transaction(revision_workspace[0], write=True) as db:
            db.execute("DELETE FROM kv WHERE key=?", (f"attempt/{task.attempt_id}/session",))
    agent = RevisionAgent(repo, "missing")
    result = await execute_revision(revision_workspace, task, agent)
    assert result.exit_code != 0 and result.failure_stage == "binding"
    assert [call[0] for call in agent.calls] == (["resume"] if session else [])


async def test_revision_accepts_local_work_published_only_in_new_history(
    revision_workspace, revision_collaborator, revision_backend,
):
    # A local tip need not descend from the historical delivery if the new remote publishes it.
    _, repo, task, _, _ = revision_workspace
    remote = publish_external(revision_collaborator, task, rewrite=True)
    if revision_backend is models.VcsKind.JJ:
        env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
        await _jj("git", "fetch", "--remote", "origin", "-b", task.branch, cwd=repo, env=env)
        await _jj("new", task.branch, cwd=repo, env=env)
    else:
        _git("fetch", "origin", task.branch, cwd=repo)
        _git("checkout", "-B", task.branch, "FETCH_HEAD", cwd=repo)
    context = await prepare_pr_context(repo, task.branch)
    outcome = await verify_revision_outcome(context, revision_backend)
    assert context.git_base_sha == outcome.commit_sha == remote


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("target_kind,retained", [
    ("directory", None), ("file", None), ("file", "ignored-file"), ("file", "ignored-symlink"),
])
async def test_jj_baseline_path_transitions_preserve_retained_leaves(
    revision_checkout, revision_collaborator, target_kind, retained,
):
    # A tracked file/directory may change shape, but an ignored leaf beside tracked content
    # must still block directory replacement. Warm-copy alignment must preserve those files.
    repo, task = revision_checkout
    path = repo / "shape"
    if target_kind == "file":
        (path / "nested").mkdir(parents=True)
        (path / "nested/tracked").write_text("old tracked contents")
    else:
        path.write_text("old tracked contents")
    _git("add", "shape", cwd=repo)
    _git("commit", "-m", "Publish original path shape", cwd=repo)
    _git("push", "origin", task.branch, cwd=repo)
    _git("pull", "--ff-only", cwd=revision_collaborator)
    env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await _jj("git", "init", "--colocate", cwd=repo, env=env)
    await _jj("bookmark", "track", task.branch, "--remote=origin", cwd=repo, env=env)
    with (repo / ".git/info/exclude").open("a") as excluded:
        excluded.write("\n/shape/nested/cache\n/unrelated-cache/\n")
    (repo / "unrelated-cache").mkdir()
    (repo / "unrelated-cache/keep").write_text("unrelated cache must survive")
    preserved = path / "nested/cache"
    if retained == "ignored-file":
        preserved.write_text("nested cache must survive")
    elif retained == "ignored-symlink":
        preserved.symlink_to(repo / "README.md")
    before_contents = preserved.read_bytes() if retained else None
    before = await local_commit(repo)
    _git("rm", "-r", "shape", cwd=revision_collaborator)
    replacement = revision_collaborator / "shape"
    if target_kind == "directory":
        (replacement / "nested").mkdir(parents=True)
        (replacement / "nested/tracked").write_text("new tracked contents")
    else:
        replacement.write_text("new tracked contents")
    _git("add", "shape", cwd=revision_collaborator)
    _git("commit", "-m", "Replace the tracked path shape", cwd=revision_collaborator)
    _git("push", "origin", task.branch, cwd=revision_collaborator)
    baseline = _git("rev-parse", "HEAD", cwd=revision_collaborator)
    await _jj("git", "init", "--colocate", cwd=revision_collaborator, env=env)
    with (pytest.raises(VcsVerificationError, match="overwrite retained cache")
          if retained else nullcontext()):
        await checkout.align_repository(repo, revision_collaborator, baseline)
    if retained:
        assert await local_commit(repo) == before
        assert (path / "nested/tracked").read_text() == "old tracked contents"
        assert preserved.read_bytes() == before_contents
        assert preserved.is_symlink() is (retained == "ignored-symlink")
    else:
        current = await vcs.prepare_vcs_context(repo, task.branch)
        assert current.git_base_sha == current.jj_ancestor_sha == baseline
        updated = path / "nested/tracked" if target_kind == "directory" else path
        assert updated.read_text() == "new tracked contents"
    assert (repo / "unrelated-cache/keep").read_text() == "unrelated cache must survive"
    await checkout.require_idle_repository(repo)


async def test_answer_does_not_synchronize_external_updates(
    revision_workspace, revision_collaborator, revision_backend,
):
    _, repo, task, _, _ = revision_workspace
    publish_external(revision_collaborator, task, rewrite=True)
    task = task.model_copy(update={"purpose": "answer"})
    before = await local_commit(repo)
    agent = RevisionAgent(repo)
    result = await execute_revision(revision_workspace, task, agent)
    assert result.exit_code == 0
    assert result.baseline_sha is None
    assert result.commit_sha == before == await local_commit(repo)
    assert (repo / "initial.txt").exists() and not (repo / "external.txt").exists()
    assert "Fetched coding baseline" not in agent.calls[0][2]


@pytest.mark.parametrize("state_at_expiry", ["dirty", "remote-changed", "agent-error", "invalid-output", "pushed"])
async def test_expired_revision_reconciles_before_resuming(revision_workspace, monkeypatch, state_at_expiry):
    root, repo, task, secret, pool = revision_workspace
    task = task.model_copy(update={"coding_agent": "amp"})
    state = assigned_state(root, task, secret)
    now = datetime.now(UTC)
    monkeypatch.setattr("app.worker.execution.executor.utcnow", lambda: now)
    agent = RevisionAgent(repo)
    original = None
    origin = _git("remote", "get-url", "origin", cwd=repo)

    async def resume(session_id, prompt, *, cwd, context, **kwargs):
        nonlocal now, original
        assert session_id == "session-1" and cwd == repo
        if original is None:
            assert "Workflows write" in prompt
            _git("commit", "--allow-empty", "-m", "revision before expiry", cwd=cwd)
            original = await local_commit(cwd)
            now += timedelta(hours=25)
            if state_at_expiry == "pushed":
                _git("push", "origin", task.branch, cwd=cwd)
            elif state_at_expiry == "remote-changed":
                _git("remote", "set-url", "origin", str(cwd / "wrong-remote"), cwd=cwd)
            elif state_at_expiry == "agent-error":
                return CodingExecutionResult(session_id, "", 1, "native stderr\x00fresh-token")
            elif state_at_expiry == "invalid-output":
                return CodingExecutionResult(session_id, "invalid JSON: fresh-token", 0)
            else:
                (cwd / "unfinished.txt").write_text("finish after renewal\n")
            return CodingExecutionResult(session_id, revision_output().model_dump_json(), 0)
        assert context.github.token.get_secret_value() == "replacement"

        assert "credential was renewed" in prompt
        if state_at_expiry == "remote-changed":
            _git("remote", "set-url", "origin", origin, cwd=cwd)
        elif state_at_expiry == "dirty":
            _git("add", "unfinished.txt", cwd=cwd)
            _git("commit", "-m", "finish after renewal", cwd=cwd)
        _git("push", "origin", task.branch, cwd=cwd)
        return CodingExecutionResult(session_id, revision_output().model_dump_json(), 0)

    monkeypatch.setattr(agent, "resume", resume)
    renewed = secret.model_copy(update={"expires_at": now + timedelta(hours=26), "token": SecretStr("replacement")})
    result = await WorkerExecutor(RecordingAgent(), allowed_agents={"amp": agent}, workspaces=pool,
                                  renew=AsyncMock(return_value=renewed)).execute(task, secret, context=ExecutionContext(state), tool_caller=RecordingToolCaller())
    assert result.exit_code == 0 and result.commit_sha == result.remote_sha == await local_commit(repo)
    assert (result.commit_sha != original) == (state_at_expiry == "dirty")
    assert len(state.load().invocations) == (1 if state_at_expiry == "pushed" else 2)
    assert revision_mismatch(task, result) is None


@pytest.mark.parametrize("behavior,success", [
    ("noop", True), ("push", True), ("unpushed", False), ("dirty", False), ("empty", False),
])
async def test_revision_verifies_real_git_delivery(revision_workspace, behavior, success, monkeypatch):
    if behavior == "push":
        # A verified delivery must retain its counts even when its patch cannot be previewed.
        monkeypatch.setattr("app.worker.workspace.workspace_diff.MAX_WORKSPACE_DIFF_BYTES", 1)
    # A successful process can leave unpushed or dirty work; neither closes review feedback.
    root, repo, task, secret, pool = revision_workspace
    binding = ExecutionState(root, task.flow_id).load().workspace
    assert pool.get(binding).path == repo
    before = manifest_json(pool)
    probe = AsyncMock(wraps=vcs.merge_conflict)
    monkeypatch.setattr(vcs, "merge_conflict", probe)
    agent = RevisionAgent(repo, behavior)
    result = await execute_revision(revision_workspace, task, agent)
    assert probe.await_count == int(behavior == "push")
    assert (result.exit_code == 0) is success
    assert manifest_json(pool) == before
    assert ExecutionState(root, 1).load().workspace == binding
    if behavior in {"dirty", "push"}:
        # Count the initial delivery and this revision's new line, even when it was not committed.
        assert result.workspace_diff.model_dump() == {"added": 2, "deleted": 0, "modified": 0}
    assert agent.calls[0][1].github.repository == task.repo
    assert agent.calls[0][1].github.token == secret.token
    assert "flow.open_pr" not in agent.calls[0][2]
    if success:
        assert result.commit_sha == result.remote_sha
        assert (result.commit_sha == task.previous_head_sha) is (behavior == "noop")
        if behavior == "push":
            commit = _git("log", "-1", "--format=%an <%ae>%n%cn <%ce>%n%B", cwd=repo)
            assert commit.splitlines()[:2] == [
                "agentflow[bot] <7654321+agentflow[bot]@users.noreply.github.com>",
            ] * 2
            assert "Co-authored-by: AgentFlow Test <agentflow@example.test>" in commit


@pytest.mark.parametrize("behavior,success", [
    ("noop", True), ("dirty", True), ("unpushed", False), ("push", False),
])
@pytest.mark.parametrize("revision_seed", ["answer"], indirect=True)
async def test_answer_checks_only_local_commit(revision_workspace, behavior, success):
    # A clean, committed change must fail; an uncommitted edit is outside this check's scope.
    _, repo, task, _, _ = revision_workspace
    task = task.model_copy(update={"purpose": "answer"})
    before_config = (repo / ".git/config").read_bytes()
    agent = RevisionAgent(repo, behavior)
    result = await execute_revision(revision_workspace, task, agent)
    assert (result.exit_code == 0) is success
    assert "Do not modify code" in agent.calls[0][2]
    assert "Modify, test, commit" not in agent.calls[0][2]
    assert (repo / ".git/config").read_bytes() == before_config
    assert not (repo / ".git/config.worktree").exists()
    if not success:
        assert result.failure_stage == "commit"
        head = _git("rev-parse", "HEAD", cwd=repo)
        assert head != task.previous_head_sha
    if behavior == "dirty":
        assert (repo / "change.txt").read_text() == "revision\n"


@pytest.mark.parametrize("finish", [
    {"message": "   "}, {"message": "ok", "notify": ["flow:0"]},
    {"message": "ok", "source": "user:alice"}, {"message": "x" * 4001},
])
def test_invalid_finish_cannot_trigger_delivery(finish):
    with pytest.raises(ValidationError):
        revision_output(finish=finish)


def test_coding_output_requires_summary_and_feedback_and_rejects_extra_data():
    schema = models.CodingOutput.model_json_schema()
    assert set(schema["required"]) == {"summary", "addressed", "deferred"}
    assert schema["additionalProperties"] is False

    with pytest.raises(ValidationError):
        models.CodingOutput.model_validate({"summary": "done"})
    with pytest.raises(ValidationError):
        models.CodingOutput.model_validate({**revision_output().model_dump(), "pushed": True})


@pytest.fixture
def revision_feedback():
    return [FeedbackUpdate(
        kind=models.ReviewItemKind.INLINE, github_id=500, author="reviewer", body="Please fix it.",
        updated_at=datetime.now(UTC), signal="request_changes", submitted=True,
    )]


@pytest.fixture
async def revision_control(store, completed_open_initial, revision_feedback, request):
    """Continue an actual delivered INITIAL through feedback ingestion and revision dispatch."""
    flow, subject, github, _, _ = completed_open_initial
    purpose = getattr(request, "param", "code")
    for index, update in enumerate(revision_feedback):
        if purpose == "answer":
            update = update.model_copy(update={"signal": "discussion"})
        assert store.reviews.ingest(
            flow.id, normalize_webhook("pull_request_review_comment", f"review-{index}", {}), update,
            settle_seconds=0, submit_grace_seconds=0,
        )
    batch, = store.reviews.claim_due()
    item = next(f for f in batch.feedback if f.kind is models.ReviewItemKind.INLINE)
    github.threads = [gh.ReviewThread(
        thread_id="T1", repo=flow.repo, pr_number=17, path="app.py", resolved=False,
        outdated=False, complete=True, comments=gh.Batch[gh.ReviewComment](items=(gh.ReviewComment(
            github_id=item.github_id, node_id="C500", author=item.author, is_bot=False,
            body=item.body, updated_at=item.updated_at,
        ),)),
    )]
    if purpose == "answer":
        judge = SimpleNamespace(triage=AsyncMock(side_effect=lambda context: judge_decision(
            models.TriageVerdict(verdict=models.Verdict.ANSWER, instruction="Explain the existing bound"), context)))
        await subject.triage(batch, judge)
        batch = store.reviews.get_batch(batch.id)
    assert batch.job_id is not None
    job = JobSchedulingService(store.database).assign_job("worker-a", "revision-token", "epoch")
    assert job is not None and job.id == batch.job_id and job.kind is models.JobKind.CODING
    task = await subject.prepare(job)
    assert isinstance(task, CodingTask)
    assert task.purpose == purpose
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "revision-token", "epoch")
    subject.mark_started(job, "worker-a")
    github.comments.clear()
    github.comment_bodies.clear()
    github.review_requests.clear()
    github.labels.clear()
    github.resource_calls.clear()
    return store, github, store.jobs.get_job(job.id), subject, task


def verified_result(task, **updates):
    values = {
        "last_message": "done", "exit_code": 0,
        "output": revision_output(), "branch": task.branch, "commit_sha": task.previous_head_sha,
        "remote_sha": task.previous_head_sha, "baseline_sha": task.previous_head_sha if task.purpose == "code" else None,
    }
    values.update(updates)
    return CodingResult(**values)


@pytest.mark.parametrize("revision_control", ["answer"], indirect=True)
@pytest.mark.parametrize("change", ["metadata", "head", "closed", "late-head"])
async def test_answer_publication_checks_pr_head_not_worker_delivery(revision_control, monkeypatch, change):
    store, github, job, subject, task = revision_control
    before = store.attempts.get_delivery(job.flow_id)
    original = gh.PullRequest.refetch
    reads = 0

    async def changed_pr(pr):
        nonlocal reads
        reads += 1
        return (await original(pr)).model_copy(update={
            "title": "Edited PR title", "body": "Updated description",
            "head_sha": "new" if change == "head" or (change == "late-head" and reads > 1) else task.previous_head_sha,
            "state": "closed" if change == "closed" else "open",
        })

    monkeypatch.setattr(gh.PullRequest, "refetch", changed_pr)
    # No ref fetch, clean-tree claim or worker SHA/remote SHA equality is required for answer.
    monkeypatch.setattr(repo_api, "fetch_ref", AsyncMock(side_effect=AssertionError("answer read a ref")))
    item = store.reviews.for_job(job).feedback[0]
    result = verified_result(task, commit_sha="local-jj-working-commit", remote_sha=None,
                             branch=None, output=revision_output(addressed=[
        models.AddressedComment(item_id=item.item_id, version=item.version, comment_id=item.github_id,
                         note="The bound is read in app.py:12."),
    ]))
    state = await apply_result(subject, job, result)
    await subject.results.apply(job.id)
    assert store.attempts.get_delivery(job.flow_id) == before
    assert github.review_requests == []
    if change != "closed":
        assert state is models.JobState.DONE
        assert bool(store.reviews.pending(job.flow_id)) == (change in {"head", "late-head"})
        assert len(github.thread_replies) == 1
        assert "app.py:12" in github.thread_replies[0]
        assert github.comments == ["问题答复：Already satisfied"]
    else:
        assert state is models.JobState.FAILED
        assert store.reviews.pending(job.flow_id)
        assert github.comments == github.thread_replies == []


async def test_resolve_payloads_only_carry_their_threads_current_and_historical_feedback(revision_control):
    store, _, job, _, task = revision_control
    threads, current, historical = [], [], []
    # Many long review threads must not duplicate the entire PR's history in every effect.
    for number in range(20):
        root = human(number * 2 + 1, body="Earlier request " + "x" * 1000)
        reply = human(number * 2 + 2, reply_to_id=root.github_id, body="New request " + "y" * 1000)
        threads.append(snapshot(root, reply).model_copy(update={"thread_id": f"T{number}"}))
        historical.extend([feedback(root), feedback(root, kind=models.ReviewItemKind.REVIEW_BODY)])
        current.append(feedback(reply))
    flow = store.flows.get_flow(job.flow_id)
    remote = gh.ReviewThreads(repo=flow.repo, pr_number=17, fetched_at=datetime.now(UTC), threads=threads)
    batch = store.reviews.for_job(job).model_copy(update={"feedback": current, "threads": remote})
    result = verified_result(task.model_copy(update={"feedback": current}), output=revision_output(
        addressed=[models.AddressedComment(item_id=f.item_id, version=f.version, comment_id=f.github_id,
                                    note="Fixed") for f in current]))
    plan = plan_resolution(flow, 17, batch, result, historical)
    resolves = [effect for effect in plan.effects if isinstance(effect, ResolveEffect)]
    assert len(resolves) == len(threads) and all(effect.allow_resolve for effect in resolves)
    assert all({f.github_id for f in effect.covered} == {c.github_id for c in effect.snapshot.comments.items}
               and all(f.kind is models.ReviewItemKind.INLINE for f in effect.covered) for effect in resolves)
    assert sum(len(effect.model_dump_json()) for effect in resolves) < 3 * len(remote.model_dump_json())


async def test_control_preserves_omitted_feedback_and_does_not_rereview_noop(revision_control):
    store, github, job, subject, task = revision_control
    result = verified_result(task)
    await apply_result(subject, job, result)
    await subject.results.apply(job.id)
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == [
        (f.item_id, f.version) for f in store.reviews.for_job(job).feedback
    ]
    assert store.reviews.for_job(job).state.value == "waiting"
    assert github.review_requests == []
    assert len(github.comments) == 1
    assert "已按 review 更新" not in github.comments[0]


@pytest.mark.parametrize("stage,detail,public", [
    ("workspace", "unregistered workspace unexpectedly exists", True),
    ("binding", "coding workspace changed", True),
    ("binding", "coding workspace changed: /private/token", False),
])
async def test_failed_revision_keeps_diagnostics_local(revision_control, stage, detail, public):
    # A failed execution must preserve feedback and binding without notifying PR participants.
    store, github, job, subject, task = revision_control
    result = verified_result(task, exit_code=65, output=None, failure_stage=stage,
                             failure_detail=detail)
    assert await apply_result(subject, job, result) is models.JobState.FAILED
    assert detail in store.jobs.get_job(job.id).last_error
    [failure] = [item for item in ActivityStore(store.database).page(job.flow_id).items
                 if item.kind == "failure"]
    assert failure.author == "Worker" and stage in failure.body
    assert (detail in failure.body) is public
    assert store.results.list_effects(job.id) == []
    assert github.comments == github.review_requests == []
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == [
        (f.item_id, f.version) for f in store.reviews.for_job(job).feedback
    ]
    assert store.flows.get_flow_execution(job.flow_id).released_at is None


@pytest.mark.parametrize("problem", ["incomplete", "missing_root"])
async def test_thread_mapping_errors_stay_local_without_consuming_feedback(revision_control, problem):
    # Internal snapshot errors leave feedback pending; they are not PR conversation content.
    store, github, job, subject, task = revision_control
    batch = store.reviews.for_job(job)
    threads = batch.threads
    if problem == "incomplete":
        threads = threads.model_copy(update={"limitations": ("page missing",)})
    else:
        thread = threads.threads[0]
        comments = thread.comments.model_copy(update={
            "items": tuple(c.model_copy(update={"reply_to_id": 999}) for c in thread.comments.items),
        })
        threads = threads.model_copy(update={
            "threads": (thread.model_copy(update={"comments": comments}),),
        })
    sql_exec(store, "UPDATE review_batches SET threads=%s WHERE id=%s",
                       (Jsonb(threads.model_dump(mode="json")), batch.id))
    item = store.reviews.for_job(job).feedback[0]
    result = verified_result(task, output=revision_output(addressed=[models.AddressedComment(
        item_id=item.item_id, version=item.version, comment_id=item.github_id, note="Fixed",
    )]))
    assert await apply_result(subject, job, result) is models.JobState.DONE
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == [
        (f.item_id, f.version) for f in store.reviews.for_job(job).feedback
    ]
    assert store.reviews.for_job(job).state.value == "waiting"
    assert github.comments == ["修订交付（无新提交）：Already satisfied"]
    assert github.thread_replies == github.review_requests == []


@pytest.mark.parametrize("change", ["closed", "base", "head", "renamed-repository"])
async def test_control_checks_actual_pr_and_lineage(revision_control, monkeypatch, change):
    store, github, job, subject, task = revision_control
    original = gh.PullRequest.refetch

    async def changed_pr(pr):
        pr = await original(pr)
        return pr.model_copy(update={
            "state": "closed" if change == "closed" else "open",
            "base_branch": "other" if change == "base" else task.base_branch,
            "head_sha": "new" if change == "head" else task.previous_head_sha,
        })

    if change == "renamed-repository":
        data = pr_data(task.previous_head_sha)
        data["head"]["ref"], data["base"]["ref"] = task.branch, task.base_branch
        data["head"]["repo"]["full_name"] = data["base"]["repo"]["full_name"] = "owner/renamed"
        endpoint = AsyncEndpoint(SimpleNamespace(raw_response=httpx.Response(200, json=data)))
        install_client(monkeypatch, lambda *args, **kwargs: rest_client(pulls={"async_get": endpoint}))
        monkeypatch.setattr(gh.PullRequest, "refetch", NATIVE_PULL_REQUEST_REFETCH)
    else:
        monkeypatch.setattr(gh.PullRequest, "refetch", changed_pr)
    result = verified_result(task)
    assert (await apply_result(subject, job, result)).value == "failed"
    assert store.attempts.get_delivery(job.flow_id).head_sha == task.previous_head_sha
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == [
        (f.item_id, f.version) for f in store.reviews.for_job(job).feedback
    ]
    assert not github.review_requests
    assert github.comments == []
    if change == "renamed-repository":
        assert endpoint.calls == [(("owner", "repo", task.pr_number), {})]


@pytest.mark.parametrize("pending", ["deferred", "clarification", "none"])
async def test_verified_partial_delivery_waits_without_rereview(revision_control, monkeypatch, pending):
    store, github, job, subject, task = revision_control
    original = gh.PullRequest.refetch

    async def current_pr(pr):
        return (await original(pr)).model_copy(update={"head_sha": "new"})

    async def ref(installation, full_name, branch, *, retry_transient=False):
        return gh.RemoteRef(branch=task.branch, sha="new")

    async def compare(repo, base, head):
        return True

    monkeypatch.setattr(gh.PullRequest, "refetch", current_pr)
    monkeypatch.setattr(repo_api, "fetch_ref", ref)
    monkeypatch.setattr(gh.Repository, "compare_commits", compare)
    item = store.reviews.for_job(job).feedback[0]
    identity = {"item_id": item.item_id, "version": item.version, "comment_id": item.github_id}
    output = revision_output(
        addressed=[models.AddressedComment(**identity, note="Fixed")] if pending != "deferred" else [],
        deferred=[models.DeferredComment(**identity, reason="Need a decision")] if pending == "deferred" else [],
        input_request="What timeout?" if pending == "clarification" else None,
    )
    result = verified_result(task, commit_sha="new", remote_sha="new", output=output)
    await apply_result(subject, job, result)
    await subject.results.apply(job.id)
    assert store.attempts.get_delivery(job.flow_id).head_sha == "new"
    assert bool(github.review_requests) is (pending == "none")
    assert store.reviews.for_job(job).state.value == ("completed" if pending == "none" else "waiting")
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == (
        [(item.item_id, item.version)] if pending == "deferred" else []
    )
    assert len(github.review_requests) <= 1


@pytest.mark.parametrize("kind", ["unknown", "conflict", "wrong_github_id"])
async def test_revision_rejects_fabricated_or_conflicting_feedback(revision_control, kind):
    store, github, job, subject, task = revision_control
    item = store.reviews.for_job(job).feedback[0]
    addressed = models.AddressedComment(item_id=item.item_id, version=item.version,
                                  comment_id=item.github_id, note="Fixed")
    if kind == "unknown":
        addressed = addressed.model_copy(update={"item_id": 999})
    if kind == "wrong_github_id":
        addressed = addressed.model_copy(update={"comment_id": 999})
    output = revision_output(
        addressed=[addressed],
        deferred=[models.DeferredComment(item_id=item.item_id, version=item.version,
                                  comment_id=item.github_id, reason="Later")] if kind == "conflict" else [],
    )
    assert (await apply_result(subject, job, verified_result(task, output=output))).value == "failed"
    assert [(f.item_id, f.version) for f in store.reviews.pending(job.flow_id)] == [
        (f.item_id, f.version) for f in store.reviews.for_job(job).feedback
    ]
    assert not github.review_requests
    assert github.comments == []


@pytest.mark.parametrize("behavior", ["noop", "push", "unpushed", "dirty", "wrong_branch"])
async def test_revision_checks_real_jj_repository(revision_checkout, behavior):
    if shutil.which("jj") is None:
        pytest.skip("jj is not installed")
    repo, task = revision_checkout
    env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await _jj("git", "init", "--colocate", cwd=repo, env=env)
    await _jj("bookmark", "track", task.branch, "--remote=origin", cwd=repo, env=env)
    context = await prepare_pr_context(repo, task.branch)
    if behavior == "wrong_branch":
        await _jj("new", "root()", cwd=repo, env=env)
    elif behavior != "noop":
        (repo / "README.md").write_text("revised by jj\n")
        if behavior != "dirty":
            await _jj("commit", "-m", "revision", cwd=repo, env=env)
            await _jj("bookmark", "set", task.branch, "-r", "@-", cwd=repo, env=env)
            if behavior == "push":
                await _jj("git", "push", "-b", task.branch, cwd=repo, env=env)
    if behavior in {"noop", "push"}:
        outcome = await verify_revision_outcome(context, models.VcsKind.JJ)
        assert outcome.commit_sha == outcome.remote_sha
        assert (outcome.commit_sha == task.previous_head_sha) is (behavior == "noop")
        if behavior == "push":
            assert await vcs.merge_conflict(context, outcome.commit_sha, task.base_branch, outcome.backend) is None
    else:
        with pytest.raises(VcsVerificationError):
            await verify_revision_outcome(context, models.VcsKind.JJ)


@pytest.mark.parametrize("changed_commit", [False, True])
async def test_answer_checks_real_jj_working_commit(revision_workspace, changed_commit):
    if shutil.which("jj") is None:
        pytest.skip("jj is not installed")
    root, repo, task, secret, pool = revision_workspace
    env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await _jj("git", "init", "--colocate", cwd=repo, env=env)
    # jj's working commit differs from the PR head even before a read-only task runs.
    task = task.model_copy(update={"purpose": "answer"})

    class AnswerAgent(RevisionAgent):
        async def resume(self, session_id, prompt, *, cwd, output_schema=None, context=None):
            if changed_commit:
                await _jj("new", "-m", "Unexpected new commit", cwd=repo, env=env)
            return CodingExecutionResult(session_id, revision_output().model_dump_json(), 0)

    result = await WorkerExecutor(AnswerAgent(repo), workspaces=pool).execute(
        task, secret, context=ExecutionContext(assigned_state(root, task, secret)), tool_caller=RecordingToolCaller())
    assert (result.exit_code == 0) is not changed_commit
    if not changed_commit:
        assert result.commit_sha != task.previous_head_sha


async def test_jj_sync_preserves_other_unpublished_changes(revision_checkout, revision_collaborator):
    if shutil.which("jj") is None:
        pytest.skip("jj is not installed")
    repo, task = revision_checkout
    env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await _jj("git", "init", "--colocate", cwd=repo, env=env)
    await _jj("bookmark", "track", task.branch, "--remote=origin", cwd=repo, env=env)
    (repo / "other-work").write_text("unpublished side change")
    await _jj("describe", "-m", "Keep this other change", cwd=repo, env=env)
    other = await local_commit(repo)
    await _jj("new", task.branch, cwd=repo, env=env)
    remote = publish_external(revision_collaborator, task, rewrite=True)
    context = await prepare_pr_context(repo, task.branch)
    assert context.git_base_sha == remote
    assert not (repo / "external.txt").exists()
    visible = (await asyncio.to_thread(
        subprocess.check_output,
        ["jj", "--ignore-working-copy", "log", "-r", f"{other} & ancestors(visible_heads())",
         "--no-graph", "-T", "commit_id"], cwd=repo, env=env, text=True,
    )).strip()
    assert visible == other
    assert await asyncio.to_thread(
        subprocess.check_output, ["jj", "file", "show", "-r", other, "other-work"],
        cwd=repo, env=env, text=True,
    ) == "unpublished side change"


@pytest.mark.parametrize("revision_feedback", [
    [FeedbackUpdate(
        kind=models.ReviewItemKind.INLINE, github_id=500, author="reviewer", body="Please fix it.",
        updated_at=datetime.now(UTC), signal="request_changes", submitted=True,
    ), FeedbackUpdate(
        kind=models.ReviewItemKind.REVIEW_BODY, github_id=501, author="reviewer", body="",
        updated_at=datetime.now(UTC), signal=signal, submitted=True,
    )] for signal in ("request_changes", "discussion")
])
async def test_empty_review_body_is_not_an_unresolved_obligation(revision_control, revision_feedback):
    store, _github, job, subject, task = revision_control
    item = next(f for f in store.reviews.for_job(job).feedback if f.kind is models.ReviewItemKind.INLINE)
    assert len(store.reviews.for_job(job).feedback) == len(revision_feedback) == 2
    result = verified_result(
        task,
        output=models.CodingOutput(summary="Fixed",
                          deferred=[], input_request=None, addressed=[models.AddressedComment(
            item_id=item.item_id, version=item.version, comment_id=item.github_id, note="Fixed",
        )]),
    )
    await apply_result(subject, job, result)
    assert store.reviews.for_job(job).state.value == "completed"
    assert store.reviews.pending(job.flow_id) == []
    consumed = sql_all(store, 
        "SELECT item_id,version,addressed_sha,addressed_job_id FROM review_versions WHERE consumed_at IS NOT NULL"
    )
    assert {(r["item_id"], r["version"], r["addressed_sha"], r["addressed_job_id"]) for r in consumed} == {
        (f.item_id, f.version, result.commit_sha, job.id) for f in store.reviews.for_job(job).feedback
    }


@pytest.mark.parametrize("revision_control", ["code", "answer"], indirect=True)
async def test_review_question_keeps_its_feedback_versions_after_user_reply(revision_control):
    from app.controler.workflow.service import ControlService
    from tests.workspace_fixtures import report_settled

    store, _, job, subject, task = revision_control
    feedback = store.reviews.for_job(job).feedback
    result = verified_result(task, input_request="Which limit?", commit_sha=None, remote_sha=None)
    assert await apply_result(subject, job, result) is models.JobState.DONE
    assert store.jobs.get_job(job.id).coding_purpose == task.purpose
    report_settled(store, job.id, epoch="epoch")
    ControlService(database=store.database).append_agent_task(job.flow_id, "Use five", "reply")
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "reply-token", "epoch")
    assert replacement.id != job.id and store.reviews.for_job(replacement).feedback == feedback
    continued = await subject.prepare(replacement)
    assert continued.purpose == task.purpose
    assert continued.attempt_id == task.attempt_id
    assert continued.task_content.endswith("# Current request\nUse five")
    assert "# Original task" not in continued.task_content
