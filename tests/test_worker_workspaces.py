"""Public workspace lifecycle: bounded reuse, bootstrap and ownership fencing."""

import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from app.contracts.console import CreateFlowRequest
from app.domain.models import MAX_WORKSPACE_DIFF_BYTES, WorkspaceDiff, WorkspaceInventory
from app.worker.errors import VcsVerificationError
from app.worker.state.database import KeyValue
from app.worker.workspace import checkout
from app.worker.workspace.checkout import ensure_seed
from app.worker.workspace.filesystem import filesystem_operation
from app.worker.workspace.skill import SkillLinks, SkillService, version_key
from app.worker.workspace.workspace_diff import workspace_diff
from app.worker.workspace.workspaces import (
    RepositoryWorkspaces,
    WorkspaceBinding,
    WorkspaceOwnershipError,
)
from tests.test_vcs import _git, _git_fixture, _jj
from tests.test_worker_github_environment import capability
from tests.test_workspace_skills import BUILTIN_DIRS, BUILTINS, pin_style_skill
from tests.worker_storage import kv_text, manifest_json, prepare_workspace


def commit_and_push(cwd: Path, message: str, *, add: tuple[str, ...] = (), branch: str = "main") -> None:
    if add:
        _git("add", *add, cwd=cwd)
        _git("commit", "-m", message, cwd=cwd)
    else:
        _git("commit", "-am", message, cwd=cwd)
    _git("push", "origin", branch, cwd=cwd)


def managed_seed(tmp_path: Path, branch: str = "main") -> tuple[Path, Path]:
    seed, remote = _git_fixture(tmp_path, branch)
    root = tmp_path / "worker"
    target = root / "repos/owner/repo"
    target.parent.mkdir(parents=True)
    shutil.move(seed, target)
    return root, remote


def seeded_pool(tmp_path: Path, limit: int = 2) -> tuple[Path, Path, Path, RepositoryWorkspaces]:
    root, remote = managed_seed(tmp_path)
    return root, remote, root / "repos/owner/repo", RepositoryWorkspaces(root, "worker-a", limit=limit)


async def init_jj_seed(root: Path, remote: Path, seed: Path, colocated: bool, env: dict[str, str]) -> None:
    if colocated:
        await _jj("git", "init", "--colocate", cwd=seed, env=env)
    else:
        shutil.rmtree(seed)
        await _jj("git", "clone", "--no-colocate", "-b", "main", str(remote), str(seed), cwd=root, env=env)


@pytest.mark.parametrize("backend", [
    "git",
    pytest.param("jj", marks=pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")),
])
async def test_branch_diff_excludes_merged_target_but_keeps_live_edits(tmp_path, backend):
    repo, _ = _git_fixture(tmp_path, "release")
    allocation = _git("rev-parse", "HEAD", cwd=repo)
    _git("checkout", "-b", "feature", cwd=repo)
    (repo / "feature").write_text("owned\n")
    _git("add", "feature", cwd=repo)
    _git("commit", "-m", "feature", cwd=repo)
    _git("checkout", "release", cwd=repo)
    (repo / "target").write_text("upstream\n")
    commit_and_push(repo, "advance target", add=("target",), branch="release")
    _git("checkout", "feature", cwd=repo)
    _git("merge", "--no-edit", "release", cwd=repo)
    delivered = _git("rev-parse", "HEAD", cwd=repo)
    if backend == "jj":
        await _jj("git", "init", "--colocate", cwd=repo, env={"PATH": os.environ["PATH"]})

    ref = "refs/remotes/origin/release"
    counts, _ = await workspace_diff(repo, allocation, delivered=delivered, target_ref=ref)
    assert counts == WorkspaceDiff(added=1, deleted=0, modified=0)
    _, previous = await workspace_diff(repo, allocation, previous=True, target_ref=ref)
    assert b"+upstream" in previous and b"+owned" not in previous
    (repo / "live").write_text("pending\n")
    live, patch = await workspace_diff(repo, allocation, target_ref=ref)
    assert live == WorkspaceDiff(added=2, deleted=0, modified=0)
    assert b"+pending" in patch and b"+owned" in patch and b"+upstream" not in patch
    _, missing = await workspace_diff(repo, allocation, target_ref="refs/remotes/origin/missing")
    assert b"+upstream" in missing
    _, stale = await workspace_diff(repo, delivered, target_ref=ref)
    assert b"+pending" in stale and b"+owned" not in stale


async def test_delivery_counts_survive_oversized_patch_and_ignore_later_edits(tmp_path):
    repo, _ = _git_fixture(tmp_path)
    baseline = _git("rev-parse", "HEAD", cwd=repo)
    _git("checkout", "-b", "feature", cwd=repo)
    (repo / "README.md").write_bytes(b"x" * MAX_WORKSPACE_DIFF_BYTES + b"\nextra\n")
    commit_and_push(repo, "large line", branch="feature")
    delivered = _git("rev-parse", "HEAD", cwd=repo)

    with pytest.raises(VcsVerificationError, match="diff exceeds preview limit"):
        await workspace_diff(repo, baseline)
    (repo / "README.md").write_text("base\n")
    counts, patch = await workspace_diff(repo, baseline, delivered=delivered)
    assert counts == WorkspaceDiff(added=1, deleted=0, modified=1)
    assert not patch


async def test_workspace_diff_includes_context_without_pairing_separate_edits(tmp_path):
    # Nearby insertions and deletions now share a display hunk but count independently.
    repo, _ = _git_fixture(tmp_path)
    path = repo / "numbers"
    lines = [f"{number}\n" for number in range(100)]
    path.write_text("".join(lines))
    _git("add", "numbers", cwd=repo)
    _git("commit", "-m", "add numbers", cwd=repo)
    baseline = _git("rev-parse", "HEAD", cwd=repo)
    lines[75] = "replacement\n"
    del lines[30]
    lines.insert(20, "inserted\n")
    path.write_text("".join(lines))

    counts, patch = await workspace_diff(repo, baseline)

    assert counts.model_dump() == {"added": 1, "deleted": 1, "modified": 1}
    headers = [line.split(b" @@")[0] for line in patch.splitlines() if line.startswith(b"@@ ")]
    assert headers == [b"@@ -11,31 +11,31", b"@@ -66,21 +66,21"]


@pytest.mark.parametrize("backend", [
    "git",
    pytest.param("jj", marks=pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")),
])
async def test_previous_diff_excludes_earlier_commits_and_reads_live_edits(tmp_path, backend):
    # jj commit leaves an empty working change above the latest committed edit.
    repo, _ = _git_fixture(tmp_path)
    base = _git("rev-parse", "HEAD", cwd=repo)
    (repo / "earlier").write_text("earlier\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-m", "earlier edit", cwd=repo)
    (repo / "latest").write_text("latest\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-m", "latest edit", cwd=repo)
    if backend == "jj":
        await _jj("git", "init", "--colocate", cwd=repo, env={"PATH": os.environ["PATH"]})
    latest = _git("rev-parse", "HEAD", cwd=repo)
    _, patch = await workspace_diff(repo, latest, previous=True)
    assert not patch

    _, patch = await workspace_diff(repo, base, previous=True)
    assert b"+latest" in patch and b"+earlier" not in patch
    (repo / "live").write_text("live\n")
    _, patch = await workspace_diff(repo, base, previous=True)
    assert b"+live" in patch and b"+latest" not in patch and b"+earlier" not in patch
    _, patch = await workspace_diff(repo, base)
    assert b"+live" in patch and b"+latest" in patch and b"+earlier" in patch


async def acquire(
    pool: RepositoryWorkspaces, flow_id: int, *, previous: WorkspaceBinding | None = None,
) -> WorkspaceBinding:
    """Simulate controller selection, explicitly advancing a released allocation when supplied."""
    await pool.provision("owner/repo")
    inventory = pool.inventory()
    target: WorkspaceInventory | None
    generation: int | None
    if previous is not None:
        target = next(item for item in inventory if item.workspace == previous.workspace)
        assert target.generation == previous.generation
        generation = previous.generation + 1
    else:
        target = next((item for item in inventory if item.flow_id == flow_id), None)
        generation = target.generation if target is not None else None
    if target is None:
        target = next((item for item in inventory if item.repository == "owner/repo"
                       and item.flow_id is None), None)
    if target is None:
        raise VcsVerificationError("workspace", "repository workspace capacity exhausted")
    binding = WorkspaceBinding(repository="owner/repo", flow_id=flow_id, workspace=target.workspace,
                               generation=generation if generation is not None else target.generation)
    workspace = await prepare_workspace(pool, binding)
    return workspace.binding


async def test_reused_workspace_must_still_match_the_pinned_commit(tmp_path):
    # A repeated INITIAL for the same allocation skips fetch and clone.
    _, _, seed, pool = seeded_pool(tmp_path, limit=1)
    older = _git("rev-parse", "HEAD", cwd=seed)
    (seed / "README.md").write_text("updated\n")
    commit_and_push(seed, "advance main")
    binding = await acquire(pool, 1)
    with pytest.raises(VcsVerificationError, match="mismatched checkout commit"):
        await pool.prepare(binding, current_target=lambda: binding, base_branch="main", base_sha=older,
                       skills=SkillService.for_pool(pool))


@pytest.mark.parametrize("cold", [True, False])
async def test_pinned_dependency_baseline_contains_both_changes_after_branch_moves(tmp_path, monkeypatch, cold):
    from app.worker.workspace import vcs_cmd

    _, remote, seed, pool = seeded_pool(tmp_path, limit=1)
    publisher = tmp_path / "publisher"
    shutil.copytree(seed, publisher)
    for name in ("dates", "timezone"):
        (publisher / name).write_text(name)
        commit_and_push(publisher, name, add=(name,))
    head = _git("rev-parse", "HEAD", cwd=publisher)
    (publisher / "dates").write_text("later edit")
    commit_and_push(publisher, "after admission")
    if cold:
        seed.rename(tmp_path / "unused")
        run = vcs_cmd.run_vcs

        async def local_clone(*args, **kwargs):
            args = tuple(str(remote) if arg == "https://github.com/owner/repo.git" else arg for arg in args)
            return await run(*args, **kwargs)

        monkeypatch.setattr(vcs_cmd, "run_vcs", local_clone)
    await pool.provision("owner/repo")
    slot = next(s for s in pool.inventory() if s.repository == "owner/repo")
    binding = WorkspaceBinding(repository="owner/repo", flow_id=3, workspace=slot.workspace, generation=slot.generation)
    workspace = await pool.prepare(binding, current_target=lambda: binding, base_branch="main", base_sha=head,
                               skills=SkillService.for_pool(pool))
    assert workspace.baseline == head
    assert (workspace.path / "dates").read_text() == "dates"
    assert (workspace.path / "timezone").read_text() == "timezone"


async def test_creation_and_workspace_accept_the_same_base_branch(tmp_path):
    # A valid intake branch must survive the real worker fetch and checkout.
    _, _, seed, pool = seeded_pool(tmp_path, limit=1)
    await pool.provision("owner/repo")
    slot = next(s for s in pool.inventory() if s.repository == "owner/repo")
    args = {"repo": "owner/repo", "installation_id": 1, "issue_number": 1}
    branch = "release/中文"
    request = CreateFlowRequest(**args, base_branch=branch)
    _git("push", "origin", f"HEAD:refs/heads/{branch}", cwd=seed)
    binding = WorkspaceBinding(repository="owner/repo", flow_id=1, workspace=slot.workspace, generation=slot.generation)
    path = (await prepare_workspace(pool, binding, base_branch=request.base_branch, remote="origin", push_token=None)).path
    assert path.is_dir()
    with pytest.raises(ValueError, match="invalid base_branch"):
        CreateFlowRequest(**args, base_branch="release/../main")


@pytest.mark.parametrize("overflow", [False, True])
async def test_workspace_git_commits_use_bot_and_preserve_original_coauthor(
    tmp_path, monkeypatch, overflow,
):
    # --local leaks identity across linked worktrees; templates miss the agent's commit -m.
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    global_config = home / ".gitconfig"
    global_config.write_text("[user]\n\tname = Global Person\n\temail = global@example.test\n")
    _, _, seed, pool = seeded_pool(tmp_path, limit=3)
    _git("config", "user.name", "Original Person", cwd=seed)
    _git("config", "user.email", "original@example.test", cwd=seed)
    _git("config", "committer.name", "Different Committer", cwd=seed)
    _git("config", "committer.email", "committer@example.test", cwd=seed)
    bindings = [await acquire(pool, flow) for flow in (1, 2, 3)]
    binding = bindings[1 if overflow else 0]
    workspace = pool.get(binding)
    repo = workspace.path
    hooks = tmp_path / "original hooks"
    hooks.mkdir()
    original_hook = hooks / "prepare-commit-msg"
    original_hook.write_text('#!/bin/sh\ngit interpret-trailers --in-place '
                             '--trailer "Original-hook: ran" "$1"\n')
    original_hook.chmod(0o700)
    pre_commit = hooks / "pre-commit"
    pre_commit.write_text('#!/bin/sh\ntest ! -f reject-commit\n')
    pre_commit.chmod(0o700)
    _git("config", "core.hooksPath", str(hooks), cwd=repo)
    before_global = global_config.read_bytes()
    before_head = _git("rev-parse", "HEAD", cwd=repo)

    for _ in range(2):
        await workspace.configure_git_identity("example-app[bot]", 7654321)
    assert _git("rev-parse", "HEAD", cwd=repo) == before_head
    _git("commit", "--allow-empty", "-m", "Bot change", "-m",
         "Co-authored-by: Amp <amp@ampcode.com>\n"
         "Co-authored-by: Original Person <original@example.test>", cwd=repo)
    commit = _git("log", "-1", "--format=%an <%ae>%n%cn <%ce>%n%B", cwd=repo)
    bot = "example-app[bot] <7654321+example-app[bot]@users.noreply.github.com>"
    assert commit.splitlines()[:2] == [bot, bot]
    assert commit.count("Co-authored-by: Original Person <original@example.test>") == 1
    assert "Co-authored-by: Amp <amp@ampcode.com>" in commit and "Original-hook: ran" in commit
    editor = tmp_path / "editor"
    editor.write_text('#!/bin/sh\nprintf "Editor change\\n" > "$1"\n')
    editor.chmod(0o700)
    monkeypatch.setenv("GIT_EDITOR", str(editor))
    for args in [("-m", "No supplied trailer"), ()]:
        _git("commit", "--allow-empty", *args, cwd=repo)
        message = _git("log", "-1", "--format=%B", cwd=repo)
        assert message.count("Co-authored-by: Original Person <original@example.test>") == 1
    (repo / "reject-commit").touch()

    def reject_commit(*args):
        with pytest.raises(subprocess.CalledProcessError) as caught:
            _git("commit", "--allow-empty", "-m", "Rejected", *args, cwd=repo)
        return caught.value.stderr

    reject_commit()
    assert global_config.read_bytes() == before_global
    for other in (seed, *[pool.get(b).path for b in bindings if b != binding]):
        assert _git("config", "user.name", cwd=other) == "Original Person"

    # Later preparation must not reset identity: the commit hook rejects drift instead.
    (repo / "reject-commit").unlink()
    before_commit = _git("rev-parse", "HEAD", cwd=repo)
    for key, value in (("author.name", "Changed Author"),
                       ("committer.email", "changed@example.test")):
        previous = _git("config", key, cwd=repo)
        _git("config", "--worktree", key, value, cwd=repo)
        await workspace.configure_git_identity("example-app[bot]", 7654321)
        assert "identity" in reject_commit()
        assert _git("config", key, cwd=repo) == value
        assert _git("rev-parse", "HEAD", cwd=repo) == before_commit
        _git("config", "--worktree", key, previous, cwd=repo)
    assert "identity" in reject_commit("--author", "Someone Else <someone@example.test>")
    assert _git("rev-parse", "HEAD", cwd=repo) == before_commit
    for login, user_id in (("different-app[bot]", 7654321), ("example-app[bot]", 8765432)):
        with pytest.raises(VcsVerificationError, match="bot identity"):
            await workspace.configure_git_identity(login, user_id)


async def test_pool_reuses_warm_copy_and_overflow_only_on_newer_generation(tmp_path):
    # Local bindings remain allocation fences until the controller assigns a newer generation.
    root, _, _, pool = seeded_pool(tmp_path)
    first = await acquire(pool, 1)
    original = pool.get(first)
    repo = original.path
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("warm")
    assert await acquire(pool, 1) == first
    overflow = await acquire(pool, 2)
    linked = pool.get(overflow)
    worktree = linked.path
    assert (worktree / ".git").is_file()
    assert not (worktree / ".venv").exists()
    with pytest.raises(VcsVerificationError, match="capacity"):
        await acquire(pool, 3)
    # Lowering the startup limit must not evict a previously occupied location.
    smaller = RepositoryWorkspaces(root, "worker-a", limit=1)
    assert await acquire(smaller, 2) == overflow
    reused = await acquire(pool, 3, previous=first)
    assert reused.generation > first.generation
    assert (repo / ".venv/keep").read_text() == "warm"
    with pytest.raises(VcsVerificationError, match="ownership"):
        _ = original.baseline
    assert pool.get(reused).path == repo
    replacement = await acquire(pool, 2, previous=overflow)
    assert replacement.workspace == overflow.workspace and replacement.generation > overflow.generation
    with pytest.raises(VcsVerificationError, match="ownership"):
        _ = linked.baseline
    assert pool.get(replacement).path == worktree and worktree.exists()


@pytest.mark.parametrize("location", ["copy", "reused-copy", "worktree"])
async def test_allocations_refresh_remote_baseline_without_changing_seed_or_active_flow(
    tmp_path, location,
):
    # Each new Flow must see merged remote changes even while the seed's checkout stays old.
    _, remote, seed, pool = seeded_pool(tmp_path)
    previous = None
    if location != "copy":
        first = await acquire(pool, 1)
        if location == "reused-copy":
            previous = first

    publisher = tmp_path / "publisher"
    shutil.copytree(seed, publisher)
    (publisher / "README.md").write_text("latest remote baseline\n")
    _git("commit", "-am", "advance remote baseline", cwd=publisher)
    _git("push", "origin", "main", cwd=publisher)
    assert await asyncio.to_thread(subprocess.check_output,
        ["git", "show", "main:README.md"], cwd=remote, text=True,
    ) == "latest remote baseline\n"

    binding = await acquire(pool, 2, previous=previous)
    repo = pool.get(binding).path
    assert (repo / "README.md").read_text() == "latest remote baseline\n"
    assert (seed / "README.md").read_text() == "base\n"
    if location == "worktree":
        (pool.get(first).path / "README.md").write_text("ongoing work\n")
        assert await acquire(pool, 1) == first
        assert (pool.get(first).path / "README.md").read_text() == "ongoing work\n"

    # A newer allocation after stop must refresh too, without losing its ignored caches.
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("warm cache")
    (publisher / "README.md").write_text("next remote baseline\n")
    _git("commit", "-am", "advance remote again", cwd=publisher)
    _git("push", "origin", "main", cwd=publisher)
    reused = await acquire(pool, 3, previous=binding)
    assert pool.get(reused).path == repo
    assert (repo / "README.md").read_text() == "next remote baseline\n"
    assert (repo / ".venv/keep").read_text() == "warm cache"

    # Follow the remote even if its base is rewritten, without rewriting the seed branch.
    seed_sha = _git("rev-parse", "HEAD", cwd=seed)
    _git("update-ref", "refs/heads/main", seed_sha, cwd=remote)
    rewritten = await acquire(pool, 4, previous=reused)
    assert pool.get(rewritten).path == repo
    assert (repo / "README.md").read_text() == "base\n"
    assert (repo / ".venv/keep").read_text() == "warm cache"


@pytest.mark.parametrize("failure", ["missing-branch", "unreachable"])
async def test_refresh_failure_does_not_reuse_stale_code_or_change_allocation(tmp_path, failure):
    _, remote, seed, pool = seeded_pool(tmp_path, limit=1)
    binding = await acquire(pool, 1)
    before = manifest_json(pool)
    if failure == "missing-branch":
        _git("update-ref", "-d", "refs/heads/main", cwd=remote)
    else:
        remote.rename(tmp_path / "offline.git")
    with pytest.raises(VcsVerificationError) as error:
        await acquire(pool, 2, previous=binding)
    assert error.value.stage == "bootstrap"
    assert manifest_json(pool) == before
    assert (pool.get(binding).path / "README.md").read_text() == "base\n"
    if failure == "unreachable":
        (tmp_path / "offline.git").rename(remote)
    (seed / "README.md").write_text("recovered remote baseline\n")
    commit_and_push(seed, "advance recovered remote")
    reused = await acquire(pool, 2, previous=binding)
    assert reused.workspace == binding.workspace
    assert (pool.get(reused).path / "README.md").read_text() == "recovered remote baseline\n"


@pytest.mark.parametrize("overflow", [False, True])
async def test_duplicate_claim_preserves_ongoing_flow_content_after_restart(tmp_path, overflow):
    # Repeated binding verification must not reset an active Flow back to the seed baseline.
    root, _, _, pool = seeded_pool(tmp_path)
    if overflow:
        await acquire(pool, 999)
    binding = await acquire(pool, 1)
    original = pool.get(binding)
    repo, baseline = original.path, original.baseline
    _git("checkout", "-b", "flow/1", cwd=repo)
    (repo / "README.md").write_text("ongoing tracked edit")
    (repo / "new-file").write_text("ongoing untracked edit")
    before = manifest_json(pool)
    restarted = RepositoryWorkspaces(root, "worker-a", limit=2)
    current = restarted.get(binding)
    claimed = await prepare_workspace(restarted, binding)
    assert current.binding == claimed.binding == binding
    assert current.path == claimed.path == repo
    assert current.baseline == claimed.baseline == baseline
    _, patch = await current.diff()
    assert b"ongoing tracked edit" in patch
    assert manifest_json(restarted) == before
    assert (repo / "README.md").read_text() == "ongoing tracked edit"
    assert (repo / "new-file").read_text() == "ongoing untracked edit"
    assert _git("branch", "--show-current", cwd=repo) == "flow/1"


@pytest.mark.parametrize("overflow", [False, True])
async def test_workspace_operations_recheck_ownership_after_handoff(tmp_path, overflow):
    root, _, _, pool = seeded_pool(tmp_path)
    first, second = await acquire(pool, 1), await acquire(pool, 2)
    binding, other = (second, first) if overflow else (first, second)
    current = pool.get(binding)
    sibling = pool.get(other)
    (sibling.path / "draft").write_text("sibling")

    # Queue a read while the binding is still current, behind the next INITIAL.
    target = binding.model_copy(update={"flow_id": 3, "generation": binding.generation + 1})
    async with pool._repository_locks[binding.repository]:
        handoff = asyncio.create_task(prepare_workspace(pool, target))
        pending = asyncio.create_task(current.diff())
        await asyncio.sleep(0)
    successor = await handoff
    with pytest.raises(WorkspaceOwnershipError):
        await pending

    (successor.path / "draft").write_text("new work")
    await successor.configure_git_identity("current[bot]", 123)
    style = pin_style_skill(root, pool.inference_path, target.workspace, "a" * 40)
    skills = SkillService.for_pool(pool)
    active = skills.for_workspace(successor)
    stale = skills.for_workspace(current)
    assert [skill.name for skill in active.optional_candidates()] == ["style"]
    active.link_selected(["style"])

    with pytest.raises(WorkspaceOwnershipError):
        pool.get(binding)
    with pytest.raises(WorkspaceOwnershipError):
        _ = current.path
    with pytest.raises(WorkspaceOwnershipError):
        _ = current.baseline
    with pytest.raises(WorkspaceOwnershipError):
        await current.configure_git_identity("stale[bot]", 456)
    with pytest.raises(WorkspaceOwnershipError):
        await prepare_workspace(pool, binding)
    with pytest.raises(WorkspaceOwnershipError):
        stale.optional_candidates()
    with pytest.raises(WorkspaceOwnershipError):
        stale.link_selected([])
    with pytest.raises(WorkspaceOwnershipError):
        skills.directories(current)

    assert (successor.path / "draft").read_text() == "new work"
    name = _git("config", "user.name", cwd=successor.path)
    assert name == "current[bot]"
    reopened = await prepare_workspace(pool, target, skills=skills)
    assert skills.directories(reopened) == (*BUILTIN_DIRS, style,)
    assert (sibling.path / "draft").read_text() == "sibling"


@pytest.mark.parametrize("overflow", [False, True])
async def test_interrupted_cleanup_retries_before_handing_out_the_new_generation(tmp_path, monkeypatch, overflow):
    # After a failed cleanup the previous checkout still looks like a valid, nonempty repo.
    root, _, _, pool = seeded_pool(tmp_path)
    if overflow:
        await acquire(pool, 999)
    previous = await acquire(pool, 1)
    repo = pool.get(previous).path
    (repo / "README.md").write_text("old tracked edit")
    (repo / "old.txt").write_text("old untracked edit")
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("warm")
    target = previous.model_copy(update={"generation": previous.generation + 1, "flow_id": 2})

    async def fail_cleanup(path):
        raise OSError("temporary cleanup failure")

    with monkeypatch.context() as patch:
        patch.setattr("app.worker.workspace.checkout.clean_repository", fail_cleanup)
        with pytest.raises(OSError, match="temporary cleanup failure"):
            await prepare_workspace(pool, target)

    restarted = RepositoryWorkspaces(root, "worker-a")
    with pytest.raises(VcsVerificationError):
        restarted.get(target)
    workspace = await prepare_workspace(restarted, target)
    assert workspace.path == repo
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "old.txt").exists()
    assert (repo / ".venv/keep").read_text() == "warm"
    assert workspace.baseline


@pytest.mark.parametrize("failure", ["link", "completion"])
async def test_interrupted_skill_install_retries_only_skills(tmp_path, monkeypatch, failure):
    root, _, _, pool = seeded_pool(tmp_path)
    await pool.provision("owner/repo")
    target = pool.inventory()[1]
    binding = WorkspaceBinding(workspace=target.workspace, generation=1, repository="owner/repo", flow_id=1)
    sha = "a" * 40
    style = pin_style_skill(root, pool.inference_path, binding.workspace, sha)
    (style / "SKILL.md").write_text("---\nname: style\ndescription: Code style\nalways_on: true\n---\n")
    receipt = SkillLinks(root, binding.workspace)
    receipt.clear(root / "workspaces" / binding.workspace)
    skills = SkillService.for_pool(pool)
    skills.repository = "owner/skills"
    KeyValue(root, version_key(pool.inference_path.name, skills.repository)).set(sha)
    write = pool._save

    def interrupt_completion(workspace):
        if workspace.binding == binding and not workspace.preparing:
            raise OSError("interrupted completion")
        write(workspace)

    def interrupt_link(*args, **kwargs):
        raise OSError("interrupted link")

    with monkeypatch.context() as patch:
        if failure == "link":
            patch.setattr(Path, "symlink_to", interrupt_link)
        else:
            patch.setattr(pool, "_save", interrupt_completion)
        with pytest.raises(OSError, match="interrupted"):
            await prepare_workspace(pool, binding, skills=skills)
    interrupted = pool._owned(binding)
    repo = root / interrupted.relative_path
    assert interrupted.preparing and interrupted.revision
    assert receipt.entries() == BUILTINS | {"style": str(style)}
    assert receipt.pinned() == sha
    links = repo / ".agents/skills"
    assert (links / "style").is_symlink() == (failure == "completion")
    (repo / "README.md").write_text("preserve aligned checkout")
    (links / "project").mkdir()
    (style.parent / "project").mkdir()
    (style.parent / "project/SKILL.md").write_text(
        "---\nname: project\ndescription: Keep local\nalways_on: true\n---\n"
    )

    restarted = RepositoryWorkspaces(root, "worker-a")
    restored = SkillService.for_pool(restarted)
    restored.repository = skills.repository
    with pytest.raises(VcsVerificationError, match="not ready"):
        restarted.get(binding)
    workspace = await prepare_workspace(restarted, binding, skills=restored)
    assert workspace.baseline == interrupted.revision
    assert (repo / "README.md").read_text() == "preserve aligned checkout"
    assert restored.directories(workspace) == (*BUILTIN_DIRS, style,)
    assert (links / "project").is_dir() and not (links / "project").is_symlink()
    assert receipt.pinned() == sha

    # A completed INITIAL must retain the old snapshot even when the source is disabled.
    restored.reset()
    reopened = await prepare_workspace(restarted, binding, skills=restored)
    assert restored.directories(reopened) == (*BUILTIN_DIRS, style,)
    assert receipt.pinned() == sha


async def test_legacy_populated_checkout_without_baseline_is_preserved(tmp_path):
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    workspace = pool.get(binding)
    path = workspace.path
    (path / "draft").write_text("in progress")
    record = pool._owned(binding)
    assert "preparing" not in record.model_dump()
    pool._save(record.model_copy(update={"revision": None}))
    restarted = RepositoryWorkspaces(root, "worker-a")
    with pytest.raises(VcsVerificationError, match="not ready"):
        restarted.get(binding)
    with pytest.raises(VcsVerificationError, match="no allocation baseline"):
        await prepare_workspace(restarted, binding)
    assert (path / "draft").read_text() == "in progress"


async def test_initial_losing_authority_during_fetch_preserves_current_checkout(tmp_path, monkeypatch):
    _, _, _, pool = seeded_pool(tmp_path)
    previous = await acquire(pool, 1)
    path = pool.get(previous).path
    (path / "draft").write_text("in progress")
    target = previous.model_copy(update={"flow_id": 2, "generation": previous.generation + 1})
    current = target

    async def fetch(*args, **kwargs):
        nonlocal current
        revision = await ensure_seed(*args, **kwargs)
        current = previous
        return revision

    monkeypatch.setattr("app.worker.workspace.workspaces.ensure_seed", fetch)
    with pytest.raises(WorkspaceOwnershipError, match="target changed"):
        await pool.prepare(target, current_target=lambda: current, base_branch="main", skills=SkillService.for_pool(pool))
    assert pool.get(previous).path == path
    assert (path / "draft").read_text() == "in progress"


async def test_initial_authority_is_local_to_one_prepare_and_first_sync_does_not_block_siblings(tmp_path, monkeypatch):
    _, _, _, pool = seeded_pool(tmp_path)
    other = await acquire(pool, 1)
    sibling = pool.get(other)
    binding = WorkspaceBinding(workspace=pool.inventory()[2].workspace, repository="owner/repo",
                               generation=1, flow_id=2)
    skills = SkillService.for_pool(pool)
    with pytest.raises(WorkspaceOwnershipError, match="target changed"):
        await pool.prepare(other, current_target=lambda: binding, base_branch="main", skills=skills)

    async def fetch(*args, **kwargs):
        # Read-only lookups cannot inherit INITIAL authority.
        with pytest.raises(WorkspaceOwnershipError):
            pool.get(binding)
        assert pool.get(other).path == sibling.path
        return await ensure_seed(*args, **kwargs)

    monkeypatch.setattr("app.worker.workspace.workspaces.ensure_seed", fetch)
    waiting = asyncio.Event()
    resume = asyncio.Event()

    async def sync():
        waiting.set()
        await resume.wait()
        skills.reset()

    skills.repository = "owner/skills"
    skills.pending = asyncio.create_task(sync())
    initializing = asyncio.create_task(prepare_workspace(pool, binding, skills=skills))
    try:
        async with asyncio.timeout(5):
            await waiting.wait()
            while pool.inventory()[2].flow_id is None or pool._owned(binding).revision is None:
                await asyncio.sleep(0.01)
            with pytest.raises(VcsVerificationError, match="not ready"):
                pool.get(binding)
            counts, patch = await sibling.diff()
            assert counts == WorkspaceDiff(added=0, deleted=0, modified=0) and not patch
    finally:
        resume.set()
        await initializing
    assert pool.get(binding).baseline


@pytest.mark.parametrize("failure", ["seed", "copy"])
async def test_initial_preparation_retries_in_place_after_filesystem_repair(tmp_path, monkeypatch, failure):
    # A failed INITIAL retains its allocation; retry must not need a new generation or slot.
    root, _, _, pool = seeded_pool(tmp_path, limit=1)
    await pool.provision("owner/repo")
    target = pool.inventory()[1]

    async def failed_seed(*args, **kwargs):
        raise OSError("temporary seed IO failure")

    def failed_copy(source, destination, **kwargs):
        (destination / "partial").write_text("unfinished copy")
        raise OSError("temporary copy IO failure")

    with monkeypatch.context() as patch:
        if failure == "seed":
            patch.setattr("app.worker.workspace.workspaces.ensure_seed", failed_seed)
        else:
            patch.setattr("app.worker.workspace.workspaces.shutil.copytree", failed_copy)
        with pytest.raises(OSError, match="temporary"):
            await acquire(pool, 1)
    restarted = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(restarted, 1)
    assert (binding.workspace, binding.generation) == (target.workspace, target.generation)
    repo = restarted.get(binding).path
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "partial").exists()
    assert len(restarted.inventory()) == 2


async def test_pool_rejects_corrupt_manifest_and_unproven_missing_workspace(tmp_path):
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    shutil.rmtree(pool.get(binding).path)
    with pytest.raises(VcsVerificationError, match="missing"):
        pool.get(binding)
    manifest = KeyValue(root, "workspace/slot/" + binding.workspace)
    manifest.set("corrupt")
    with pytest.raises(VcsVerificationError, match="manifest"):
        await acquire(pool, 2)
    assert kv_text(manifest) == "corrupt"


async def test_pool_does_not_adopt_a_replacement_at_a_previously_removed_location(tmp_path):
    # An operator may populate an old path after archive; a manifest path alone is not ownership.
    _, _, seed, pool = seeded_pool(tmp_path)
    await acquire(pool, 1)
    removed = await acquire(pool, 2)
    path = pool.get(removed).path
    # Recreate the persisted state left by a pre-v53 worktree removal.
    _git("worktree", "remove", str(path), cwd=seed)
    pool._save(pool._owned(removed).model_copy(update={"directory_identity": None}))
    shutil.copytree(seed, path)
    with pytest.raises(VcsVerificationError, match="unexpectedly exists"):
        await acquire(pool, 3, previous=removed)
    assert (path / "README.md").read_text() == "base\n"


@pytest.mark.parametrize("empty", [False, True])
async def test_bootstrap_clones_atomically_with_current_token_and_task_baseline(
    tmp_path, monkeypatch, empty,
):
    cap = capability("push-token")
    seed, remote = _git_fixture(tmp_path)
    _git("branch", "trunk", cwd=seed)
    _git("push", "origin", "trunk", cwd=seed)
    root = tmp_path / "worker"
    target = root / "repos/owner/repo"
    if empty:
        target.mkdir(parents=True)
    from app.worker.workspace import vcs_cmd
    original = vcs_cmd.run_vcs
    clones = []
    refreshes = []

    async def local_remote(*args, **kwargs):
        if ("clone" in args or "fetch" in args) and "environment" in kwargs:
            env = kwargs["environment"]
            auth = await asyncio.to_thread(subprocess.check_output, ["git", "credential", "fill"],
                input="url=https://github.com/owner/repo.git\n\n", env=env, cwd=tmp_path, text=True)
            assert "password=push-token\n" in auth
        if "clone" in args:
            assert "https://github.com/owner/repo.git" in args
            assert "push-token" not in " ".join(args)
            clones.append(args)
            args = tuple(str(remote) if arg == "https://github.com/owner/repo.git" else arg
                         for arg in args)
        elif "fetch" in args and "environment" in kwargs:
            assert "push-token" not in " ".join(args)
            assert "+refs/heads/trunk:refs/agentflow/base" in args
            refreshes.append(args)
        return await original(*args, **kwargs)

    monkeypatch.setattr(vcs_cmd, "run_vcs", local_remote)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    await pool.provision("owner/repo")
    location = pool.inventory()[1]
    binding = WorkspaceBinding(repository="owner/repo", flow_id=1, workspace=location.workspace,
                               generation=location.generation)
    repo = (await prepare_workspace(pool, binding, base_branch="trunk", remote="upstream", push_token=cap)).path
    assert len(clones) == 1 and (target / ".git").is_dir()
    assert _git("remote", cwd=repo) == "upstream"
    assert pool.get(binding).target_ref == "refs/remotes/upstream/trunk"
    assert await asyncio.to_thread(subprocess.check_output,
                                   ["git", "show", "HEAD:README.md"], cwd=repo) == b"base\n"
    assert not refreshes  # A new clone already obtained the current remote baseline.
    _git("checkout", "trunk", cwd=seed)
    (seed / "README.md").write_text("updated trunk\n")
    _git("commit", "-am", "advance non-default baseline", cwd=seed)
    _git("push", "origin", "trunk", cwd=seed)
    newer = binding.model_copy(update={"flow_id": 2, "generation": binding.generation + 1})
    reused = (await prepare_workspace(pool, newer, base_branch="trunk", remote="upstream", push_token=cap)).path
    assert (reused / "README.md").read_text() == "updated trunk\n"
    assert len(refreshes) == 1 and len(clones) == 1
    assert "push-token" not in (target / ".git/config").read_text()
    assert not list(target.parent.glob("repo.clone-*"))
    assert "push-token" not in manifest_json(pool)


@pytest.mark.parametrize("failure", ["exit", "cancel"])
async def test_failed_clone_never_publishes_seed_or_leaves_owned_temporary_data(
    tmp_path, monkeypatch, failure,
):
    root = tmp_path / "worker"

    async def broken(*args, **kwargs):
        if "clone" in args:
            if failure == "cancel":
                raise asyncio.CancelledError()
            return 1, "", "push-token must not escape"
        raise AssertionError(args)

    monkeypatch.setattr("app.worker.workspace.vcs_cmd.run_vcs", broken)
    with pytest.raises(asyncio.CancelledError if failure == "cancel" else VcsVerificationError):
        await acquire(RepositoryWorkspaces(root, "worker-a", limit=2), 1)
    assert not (root / "repos/owner/repo").exists()
    assert not list((root / "repos/owner").glob("repo.clone-*"))


@pytest.mark.parametrize("repository", ["../escape", "owner/../escape", "owner/repo--flow-1"])
async def test_repository_identity_cannot_escape_managed_paths(tmp_path, repository):
    pool = RepositoryWorkspaces(tmp_path, "worker-a", limit=2)
    with pytest.raises(VcsVerificationError):
        await pool.provision(repository)
    assert not (tmp_path / "repos").exists()


async def test_unsupported_slot_fields_are_rejected_without_adopting_contents(tmp_path):
    root, _, _, pool = seeded_pool(tmp_path, limit=1)
    binding = await acquire(pool, 1)
    repo = pool.get(binding).path
    manifest = KeyValue(root, "workspace/slot/" + binding.workspace)
    payload = json.loads(kv_text(manifest))
    payload["state"] = "preparing"
    manifest.set(json.dumps(payload))
    before = kv_text(manifest)
    with pytest.raises(VcsVerificationError, match="manifest"):
        await acquire(RepositoryWorkspaces(root, "worker-a", limit=1), 1)
    assert kv_text(manifest) == before
    assert repo.exists()


async def test_reuse_refuses_baseline_that_would_overwrite_ignored_cache(tmp_path):
    _, _, seed, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    repo = pool.get(binding).path
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("cache must survive")
    (seed / ".venv").mkdir()
    (seed / ".venv/keep").write_text("new tracked source")
    commit_and_push(seed, "new baseline conflicts with old cache", add=("-f", ".venv/keep"))
    with pytest.raises(VcsVerificationError):
        await acquire(pool, 2, previous=binding)
    with pytest.raises(VcsVerificationError):
        await acquire(RepositoryWorkspaces(pool.root, "worker-a"), 2)
    assert (repo / ".venv/keep").read_text() == "cache must survive"


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("cache", ["quoted-path", "symlink-parent", "file-parent"])
async def test_jj_reuse_preserves_cache_with_unusual_paths_or_blocking_ancestors(tmp_path, cache):
    # A later baseline may track a formerly ignored cache path, including through an ancestor.
    _, _, seed, pool = seeded_pool(tmp_path, limit=1)
    (seed / ".gitignore").write_text(".venv\nbuild/\n")
    commit_and_push(seed, "ignore cache files as well as directories", add=(".gitignore",))
    await _jj("git", "init", "--colocate", cwd=seed, env={"PATH": os.environ["PATH"]})
    binding = await acquire(pool, 1)
    repo = pool.get(binding).path
    name = ' leading "quote"\nline' if cache == "quoted-path" else "keep"
    if cache == "file-parent":
        preserved = repo / ".venv"
        preserved.write_text("cache must survive")
    elif cache == "symlink-parent":
        outside = tmp_path / "outside-cache"
        outside.mkdir()
        preserved = outside / "untouched"
        preserved.write_text("cache must survive")
        (repo / ".venv").symlink_to(outside, target_is_directory=True)
    else:
        (repo / ".venv").mkdir()
        preserved = repo / ".venv" / name
        preserved.write_text("cache must survive")
    (seed / ".venv").mkdir()
    (seed / ".venv" / name).write_text("new tracked source")
    commit_and_push(seed, "new baseline conflicts with cache", add=("-f", f".venv/{name}"))
    with pytest.raises(VcsVerificationError, match="overwrite retained cache"):
        await acquire(pool, 2, previous=binding)
    assert preserved.read_text() == "cache must survive"
    if cache == "symlink-parent":
        assert not (outside / name).exists()


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("colocated", [True, False])
async def test_jj_copy_refreshes_remote_without_moving_seed_bookmarks(tmp_path, colocated):
    root, remote, seed, pool = seeded_pool(tmp_path)
    publisher = tmp_path / "publisher"
    shutil.copytree(seed, publisher)
    environment = {"PATH": os.environ["PATH"]}
    await init_jj_seed(root, remote, seed, colocated, environment)
    binding = await acquire(pool, 1)
    repo = pool.get(binding).path
    assert (repo / ".jj").is_dir()
    state_command = ["jj", "log", "-r", "@ | main | main@origin", "--no-graph", "-T", "commit_id"]
    before = await asyncio.to_thread(subprocess.check_output, state_command, cwd=seed, env=environment)
    (publisher / "README.md").write_text("updated committed baseline\n")
    commit_and_push(publisher, "advance remote baseline")
    reused = await acquire(pool, 2, previous=binding)
    assert pool.get(reused).path == repo
    assert (repo / "README.md").read_text() == "updated committed baseline\n"
    assert (seed / "README.md").read_text() == "base\n"
    assert await asyncio.to_thread(
        subprocess.check_output, state_command, cwd=seed, env=environment,
    ) == before


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("colocated", [True, False])
async def test_next_initial_cleans_stopped_jj_edits_when_reusing_directory(tmp_path, colocated):
    # Non-colocated jj has no .git checkout; Git reset alone cannot clean its working copy.
    root, remote, seed, pool = seeded_pool(tmp_path, limit=1)
    environment = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    await init_jj_seed(root, remote, seed, colocated, environment)
    binding = await acquire(pool, 1)
    repo = pool.get(binding).path
    (repo / "README.md").write_text("committed agent work\n")
    await _jj("commit", "-m", "agent commit", cwd=repo, env=environment)
    (repo / "README.md").write_text("cancelled edit")
    (repo / "untracked").write_text("cancelled file")
    # Stop leaves edits in place; only the next explicit allocation prepares a new baseline.
    reused = await acquire(pool, 1, previous=binding)
    assert reused.workspace == binding.workspace and reused.generation > binding.generation
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "untracked").exists()


@pytest.mark.parametrize("cancellations", [1, 2])
async def test_cancelled_copy_waits_for_thread_and_cleans_only_owned_partial(
    tmp_path, monkeypatch, cancellations,
):
    root, _, _, pool = seeded_pool(tmp_path)
    entered, release = asyncio.Event(), threading.Event()
    copytree = shutil.copytree
    loop = asyncio.get_running_loop()

    def delayed_copy(*args, **kwargs):
        loop.call_soon_threadsafe(entered.set)
        release.wait()
        return copytree(*args, **kwargs)

    monkeypatch.setattr("app.worker.workspace.workspaces.shutil.copytree", delayed_copy)
    task = asyncio.create_task(acquire(pool, 1))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        for _ in range(cancellations):
            task.cancel()
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    manifest = json.loads(manifest_json(pool))
    slot = manifest["slots"][0]
    assert "state" not in slot and slot["directory_identity"] is None
    assert slot["flow_id"] == 1
    assert slot["generation"] == 1
    assert not (root / slot["relative_path"]).exists()
    assert (root / "repos/owner/repo/README.md").exists()


@pytest.mark.parametrize("cancel", [False, True])
async def test_streaming_diff_only_kills_live_group_and_finishes_reaping(tmp_path, monkeypatch, cancel):
    # A failed Git exit already released its PID. Cancellation can recur during pipe cleanup.
    repo, _ = _git_fixture(tmp_path)
    baseline = _git("rev-parse", "HEAD", cwd=repo)
    spawn, killpg = asyncio.create_subprocess_exec, os.killpg
    started, draining, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    processes = []
    signals = []

    async def launch(*args, **kwargs):
        if "diff" not in args:
            return await spawn(*args, **kwargs)
        command = "import time; time.sleep(30)" if cancel else "raise SystemExit(2)"
        proc = await spawn(sys.executable, "-c", command, **kwargs)
        processes.append((proc, kwargs))
        communicate = proc.communicate

        async def drain():
            draining.set()
            await release.wait()
            return await communicate()

        if cancel:
            monkeypatch.setattr(proc, "communicate", drain)
        started.set()
        return proc

    def record_signal(pid, sig):
        signals.append((pid, sig))
        if cancel:
            killpg(pid, sig)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    monkeypatch.setattr(os, "killpg", record_signal)
    task = asyncio.create_task(workspace_diff(repo, baseline))
    async with asyncio.timeout(5):
        await started.wait()
        proc, options = processes[0]
        if cancel:
            task.cancel()
            await draining.wait()
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert signals == [(proc.pid, signal.SIGKILL)]
            assert proc.returncode == -signal.SIGKILL
        else:
            with pytest.raises(VcsVerificationError, match="diff unavailable"):
                await task
            assert not signals
            assert proc.returncode == 2
        assert options["stdin"] == asyncio.subprocess.DEVNULL


async def test_prepare_checkout_copy_checks_repo_idle_once_while_align_checks_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed, _ = _git_fixture(tmp_path)
    copy_path = tmp_path / "copy"
    shutil.copytree(seed, copy_path)
    (seed / "README.md").write_text("updated\n")
    _git("commit", "-am", "advance seed", cwd=seed)
    target = _git("rev-parse", "HEAD", cwd=seed)

    checked: list[Path] = []
    original = checkout.require_idle_repository

    async def spy_idle(path: Path) -> None:
        checked.append(path)
        await original(path)

    monkeypatch.setattr(checkout, "require_idle_repository", spy_idle)
    await checkout.prepare_checkout("copy", copy_path, seed, target)
    assert checked.count(copy_path) == 1
    assert checked.count(seed) == 1

    checked.clear()
    await checkout.align_repository(copy_path, seed, target)
    assert checked == [seed, copy_path]


async def test_provision_and_ready_prepare_avoid_redundant_loads_and_noop_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, _, pool = seeded_pool(tmp_path, limit=2)
    await pool.provision("owner/repo", target_count=1)
    first_slot = next(s.workspace for s in pool.inventory() if s.repository == "owner/repo")

    loads = 0
    saved_ids: list[str] = []
    original_load = pool._load
    original_save = pool._save

    def counting_load():
        nonlocal loads
        loads += 1
        return original_load()

    def recording_save(*workspaces):
        saved_ids.extend(w.id for w in workspaces)
        return original_save(*workspaces)

    monkeypatch.setattr(pool, "_load", counting_load)
    monkeypatch.setattr(pool, "_save", recording_save)

    await pool.provision("owner/repo", target_count=2)
    assert loads == 1
    assert first_slot not in saved_ids
    second_slot = next(
        s.workspace for s in pool.inventory()
        if s.repository == "owner/repo" and s.workspace != first_slot
    )
    assert saved_ids == [second_slot, second_slot]

    loads = 0
    saved_ids.clear()
    await pool.provision("owner/repo", target_count=2)
    assert loads == 1
    assert saved_ids == []

    binding = WorkspaceBinding(repository="owner/repo", flow_id=9, workspace=first_slot, generation=1)
    await prepare_workspace(pool, binding)
    loads = 0
    ready = await prepare_workspace(pool, binding)
    assert ready.binding == binding
    assert loads == 1


async def test_filesystem_operation_joins_worker_thread_when_cancelled_before_entry() -> None:
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def slow_work() -> str:
        entered.set()
        release.wait(timeout=3)
        finished.set()
        return "done"

    async def runner() -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await filesystem_operation(slow_work)

    task = asyncio.create_task(runner())
    await asyncio.to_thread(entered.wait, 3)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished.is_set()
