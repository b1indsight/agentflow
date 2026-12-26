from __future__ import annotations

import asyncio
import atexit
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from dataclasses import replace
from functools import cache
from pathlib import Path

import pytest

from app.domain.models import VcsKind
from app.worker.workspace import vcs
from tests.test_worker_github_environment import capability


def _git(*args: str, cwd: Path) -> str:
    return subprocess.run(("git", *args), cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@cache
def _git_template(branch: str) -> Path:
    """Build once per starting branch. Only the copies below are ever handed to tests."""
    template = tempfile.TemporaryDirectory()
    atexit.register(template.cleanup)
    tmp_path = Path(template.name)
    remote = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    # These tiny, short-lived repositories need neither sample hooks nor auto-GC.
    _git("init", "--template=", "--bare", "-b", branch, str(remote), cwd=tmp_path)
    _git("init", "--template=", "-b", branch, str(seed), cwd=tmp_path)
    for repo in (seed, remote):
        _git("config", "maintenance.auto", "false", cwd=repo)
    (remote / "hooks").mkdir(exist_ok=True)
    (seed / ".git/info").mkdir(exist_ok=True)
    _git("config", "user.name", "AgentFlow Test", cwd=seed)
    _git("config", "user.email", "agentflow@example.test", cwd=seed)
    (seed / "README.md").write_text("base\n")
    (seed / ".gitignore").write_text(".venv/\nbuild/\n")
    _git("add", "README.md", ".gitignore", cwd=seed)
    _git("commit", "-m", "base", cwd=seed)
    _git("remote", "add", "origin", str(remote), cwd=seed)
    _git("push", "-u", "origin", branch, cwd=seed)
    return tmp_path


def _git_fixture(tmp_path: Path, branch: str = "main") -> tuple[Path, Path]:
    return copy_git(_git_template(branch), tmp_path)


def copy_git(template: Path, tmp_path: Path) -> tuple[Path, Path]:
    remote = shutil.copytree(template / "remote.git", tmp_path / "remote.git")
    seed = shutil.copytree(template / "seed", tmp_path / "seed")
    _git("remote", "set-url", "origin", str(remote), cwd=seed)
    return seed, remote


async def _jj(*args: str, cwd: Path, env: dict[str, str]) -> None:
    await asyncio.to_thread(
        subprocess.run,
        ("jj", *args),
        cwd=cwd,
        env=env,
        check=True,
        capture_output=True,
    )


async def test_git_outcome_rejects_a_branch_without_a_new_commit(tmp_path: Path) -> None:
    repo, _ = _git_fixture(tmp_path)
    context = await vcs.prepare_vcs_context(repo, "flow/one")
    _git("checkout", "-b", "flow/one", cwd=repo)
    _git("push", "-u", "origin", "flow/one", cwd=repo)

    with pytest.raises(vcs.VcsVerificationError, match="new commit") as error:
        await vcs.verify_vcs_outcome(context, VcsKind.GIT)

    assert error.value.stage == "commit"


async def test_declared_backend_must_match_repository_metadata(tmp_path: Path) -> None:
    repo, _ = _git_fixture(tmp_path)
    context = await vcs.prepare_vcs_context(repo, "flow/one")

    with pytest.raises(vcs.VcsVerificationError, match="jj") as error:
        await vcs.verify_vcs_outcome(context, VcsKind.JJ)

    assert error.value.stage == "discovery"


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
async def test_git_resume_ignores_enclosing_jj_workspace(tmp_path: Path) -> None:
    outer, _ = _git_fixture(tmp_path)
    await _jj("git", "init", "--colocate", cwd=outer, env=dict(os.environ))
    repo, _ = _git_fixture(outer)

    context = await vcs.prepare_pr_context(repo, "main")
    assert context.git_base_sha == _git("rev-parse", "HEAD", cwd=repo)
    assert context.jj_base_sha is None


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("branch", ["flow/jj", "feat/remove-login"])
async def test_jj_outcome_is_verified_from_a_colocated_repository(tmp_path: Path, branch: str) -> None:
    repo, _ = _git_fixture(tmp_path)
    env = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await _jj("git", "init", "--colocate", cwd=repo, env=env)
    context = await vcs.prepare_vcs_context(repo, branch)
    (repo / "README.md").write_text("changed by jj\n")
    await _jj("commit", "-m", "change", cwd=repo, env=env)
    await _jj("bookmark", "set", branch, "-r", "@-", cwd=repo, env=env)
    await _jj("git", "push", "-b", branch, cwd=repo, env=env)

    outcome = await vcs.verify_vcs_outcome(context, VcsKind.JJ)

    assert outcome.backend is VcsKind.JJ
    assert outcome.commit_sha == outcome.remote_sha
    # Naming must work in the jj revsets used for both delivery and the next revision.
    revision = await vcs.prepare_pr_context(repo, branch)
    assert revision.branch == branch and revision.jj_base_sha is not None


async def test_remote_verification_uses_only_current_push_token(monkeypatch, tmp_path):
    # Agent-local Git config and inherited worker/MCP credentials must not affect
    # verification of the fixed remote URL after a revision.
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKEN", "worker-secret")
    monkeypatch.setenv("AGENTFLOW_MCP_TOKEN", "mcp-secret")

    async def run(*args, cwd, stage, environment):
        assert args == (
            "git", "ls-remote", "--heads", "https://github.com/owner/repo.git",
            "refs/heads/flow/1",
        )
        assert cwd != tmp_path and cwd.is_dir()
        assert stage == "push"
        assert environment["AGENTFLOW_PUSH_TOKEN"] == "fresh-push-secret"
        assert "AGENTFLOW_WORKER_TOKEN" not in environment
        assert "AGENTFLOW_MCP_TOKEN" not in environment
        assert environment["GIT_CONFIG_GLOBAL"] == os.devnull
        return 0, "abc refs/heads/flow/1\n", ""

    monkeypatch.setattr("app.worker.workspace.vcs._run", run)
    assert await vcs._remote_sha(
        "https://github.com/owner/repo.git", "flow/1", capability("fresh-push-secret"),
    ) == "abc"


async def test_vcs_command_times_out_instead_of_occupying_the_worker() -> None:
    with pytest.raises(vcs.VcsVerificationError, match="timed out") as error:
        await vcs._run(
            "python3",
            "-c",
            "import time; time.sleep(10)",
            timeout=0.01,
            stage="test",
        )

    assert error.value.stage == "test"


async def test_outer_revision_deadline_kills_and_reaps_vcs_process_group(monkeypatch) -> None:
    processes = []
    killed = []
    spawn, killpg = asyncio.create_subprocess_exec, os.killpg

    async def record_process(*args, **kwargs):
        process = await spawn(*args, **kwargs)
        processes.append(process)
        return process

    def record_kill(pid, sig):
        killed.append((pid, sig))
        killpg(pid, sig)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", record_process)
    monkeypatch.setattr(os, "killpg", record_kill)
    try:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.1):
                await vcs._run(sys.executable, "-c", "import time; time.sleep(10)",
                           timeout=30, stage="revision_verification")
        assert len(processes) == 1
        assert killed == [(processes[0].pid, signal.SIGKILL)]
        assert processes[0].returncode is not None
    finally:
        for process in processes:
            if process.returncode is None:
                killpg(process.pid, signal.SIGKILL)
                await process.wait()


@pytest.mark.parametrize(("missing_base", "detail"), [
    (False, "does not descend"), (True, "ancestry query failed with exit 128"),
])
async def test_git_outcome_rejects_unrelated_history(tmp_path: Path, missing_base, detail) -> None:
    repo, _ = _git_fixture(tmp_path)
    context = await vcs.prepare_vcs_context(repo, "flow/one")
    if missing_base:
        context = replace(context, git_base_sha="f" * 40)
    _git("checkout", "--orphan", "flow/one", cwd=repo)
    _git("rm", "-rf", ".", cwd=repo)
    (repo / "README.md").write_text("unrelated\n")
    _git("add", "README.md", cwd=repo)
    _git("commit", "-m", "unrelated", cwd=repo)
    _git("push", "-u", "origin", "flow/one", cwd=repo)

    with pytest.raises(vcs.VcsVerificationError, match=detail) as error:
        await vcs.verify_vcs_outcome(context, VcsKind.GIT)

    assert error.value.stage == "commit"


async def test_git_outcome_rejects_remote_reconfiguration(tmp_path: Path) -> None:
    repo, _ = _git_fixture(tmp_path)
    context = await vcs.prepare_vcs_context(repo, "flow/one")
    replacement = tmp_path / "replacement.git"
    _git("init", "--bare", str(replacement), cwd=tmp_path)
    _git("checkout", "-b", "flow/one", cwd=repo)
    (repo / "README.md").write_text("changed\n")
    _git("add", "README.md", cwd=repo)
    _git("commit", "-m", "change", cwd=repo)
    _git("remote", "set-url", "origin", str(replacement), cwd=repo)

    with pytest.raises(vcs.VcsVerificationError, match="changed") as error:
        await vcs.verify_vcs_outcome(context, VcsKind.GIT)

    assert error.value.stage == "push"


def test_conflict_details_preserve_rename_groups_without_unmerged_files():
    # Directory renames can report a conflict solely in the message section.
    fields = [
        "tree", "", "1", "clean.txt", "Auto-merging", "Auto-merging clean.txt",
        "2", "old\nname", "new name", "CONFLICT (rename/delete)", "renamed on one side",
        "1", "next", "CONFLICT (contents)", "both modified", "",
    ]
    assert vcs._conflict_details("\0".join(fields)).splitlines() == [
        r'- "old\nname", "new name": CONFLICT (rename/delete) — "renamed on one side"',
        '- "next": CONFLICT (contents) — "both modified"',
    ]


@pytest.mark.parametrize("colocate_jj", [False, True])
async def test_reset_to_baseline_restores_dirty_checkouts_and_preserves_ignored(
    tmp_path: Path, colocate_jj: bool,
) -> None:
    if colocate_jj and shutil.which("jj") is None:
        pytest.skip("jj is not installed")
    repo, _ = _git_fixture(tmp_path)
    baseline = _git("rev-parse", "HEAD", cwd=repo)
    if colocate_jj:
        await vcs._required_stdout("workspace", "jj", "git", "init", "--colocate", cwd=repo)
    skills = repo / ".agents/skills"
    skills.mkdir(parents=True)
    (skills / ".gitignore").write_text("# FlowTool workspace links\n/.gitignore\n/style\n")
    (skills / "style").write_text("kept")

    (repo / "README.md").write_text("changed\n")
    (repo / "stray.txt").write_text("stray\n")
    if colocate_jj:
        await vcs._required_stdout("workspace", "jj", "commit", "-m", "stray", cwd=repo)
    else:
        _git("add", "README.md", "stray.txt", cwd=repo)
        _git("commit", "-m", "stray", cwd=repo)
    (repo / "untracked.txt").write_text("untracked\n")

    await vcs.reset_to_baseline(repo, baseline)
    await vcs.require_idle_repository(repo)
    assert _git("rev-parse", "HEAD", cwd=repo) == baseline
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "stray.txt").exists() and not (repo / "untracked.txt").exists()
    assert (skills / "style").read_text() == "kept"
    if colocate_jj:
        parent = await vcs._required_stdout(
            "workspace", "jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id", cwd=repo,
        )
        assert parent == baseline
