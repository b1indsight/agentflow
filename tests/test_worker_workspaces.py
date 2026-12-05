"""Public workspace lifecycle: bounded reuse, bootstrap and ownership fencing."""

import asyncio
import json
import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

from app.contracts.console import CreateFlowRequest
from app.domain.models import WorkspaceInventory
from app.worker.execution.vcs import VcsVerificationError
from app.worker.execution.workspace_diff import workspace_diff
from app.worker.execution.workspaces import RepositoryWorkspaces, WorkspaceBinding
from app.worker.state.database import KeyValue
from tests.test_vcs import _git, _git_fixture, _jj
from tests.test_worker_github_environment import capability
from tests.worker_storage import kv_text, manifest_json


def managed_seed(tmp_path: Path) -> tuple[Path, Path]:
    seed, remote = _git_fixture(tmp_path)
    root = tmp_path / "worker"
    target = root / "repos/owner/repo"
    target.parent.mkdir(parents=True)
    shutil.move(seed, target)
    (target / ".gitignore").write_text(".venv/\nbuild/\n")
    _git("add", ".gitignore", cwd=target)
    _git("commit", "-m", "ignore caches", cwd=target)
    _git("push", "origin", "main", cwd=target)
    return root, remote


async def test_workspace_diff_includes_context_without_pairing_separate_edits(tmp_path):
    # Nearby insertions and deletions now share a display hunk but count independently.
    repo, _ = _git_fixture(tmp_path)
    path = repo / "numbers"
    lines = [f"{number}\n" for number in range(100)]
    path.write_text("".join(lines))
    _git("add", "numbers", cwd=repo)
    _git("commit", "-m", "add numbers", cwd=repo)
    baseline = await asyncio.to_thread(subprocess.check_output, ["git", "rev-parse", "HEAD"], cwd=repo, text=True)
    lines[75] = "replacement\n"
    del lines[30]
    lines.insert(20, "inserted\n")
    path.write_text("".join(lines))

    counts, patch = await workspace_diff(repo, baseline.strip())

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
    base = (await asyncio.to_thread(subprocess.check_output, ["git", "rev-parse", "HEAD"], cwd=repo, text=True)).strip()
    (repo / "earlier").write_text("earlier\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-m", "earlier edit", cwd=repo)
    (repo / "latest").write_text("latest\n")
    _git("add", ".", cwd=repo)
    _git("commit", "-m", "latest edit", cwd=repo)
    if backend == "jj":
        await _jj("git", "init", "--colocate", cwd=repo, env={"PATH": os.environ["PATH"]})
    _, patch = await workspace_diff(repo, base, previous=True)
    assert b"+latest" in patch and b"+earlier" not in patch
    (repo / "live").write_text("live\n")
    _, patch = await workspace_diff(repo, base, previous=True)
    assert b"+live" in patch and b"+earlier" not in patch
    _, patch = await workspace_diff(repo, base)
    assert b"+live" in patch and b"+earlier" in patch


async def acquire(
    pool: RepositoryWorkspaces, flow_id: int, *, previous: WorkspaceBinding | None = None,
) -> WorkspaceBinding:
    """Simulate controller selection, explicitly advancing a released allocation when supplied."""
    inventory = await pool.provision("owner/repo")
    target: WorkspaceInventory | None
    generation: int | None
    if previous is not None:
        target = next(item for item in inventory if item.workspace == previous.slot_id)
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
    return await pool.claim("owner/repo", flow_id, target.workspace,
                            generation if generation is not None else target.generation,
                            base_branch="main", remote="origin",
                            push_token=None)


async def test_creation_and_workspace_accept_the_same_base_branch(tmp_path):
    # A valid intake branch must survive the real worker fetch and checkout.
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    slot = next(s for s in await pool.provision("owner/repo") if s.repository == "owner/repo")
    args = {"repo": "owner/repo", "installation_id": 1, "issue_number": 1}
    branch = "release/中文"
    request = CreateFlowRequest(**args, base_branch=branch)
    _git("push", "origin", f"HEAD:refs/heads/{branch}", cwd=root / "repos/owner/repo")
    binding = await pool.claim("owner/repo", 1, slot.workspace, slot.generation,
                               base_branch=request.base_branch, remote="origin", push_token=None)
    assert pool.path(binding).is_dir()
    with pytest.raises(ValueError, match="invalid base_branch"):
        CreateFlowRequest(**args, base_branch="release/../main")


async def release(pool, binding):
    return await pool.release(binding, job_id=100 + binding.flow_id,
                              token=f"release-{binding.flow_id}")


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
    root, _ = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    _git("config", "user.name", "Original Person", cwd=seed)
    _git("config", "user.email", "original@example.test", cwd=seed)
    _git("config", "committer.name", "Different Committer", cwd=seed)
    _git("config", "committer.email", "committer@example.test", cwd=seed)
    pool = RepositoryWorkspaces(root, "worker-a", limit=3)
    bindings = [await acquire(pool, flow) for flow in (1, 2, 3)]
    binding = bindings[1 if overflow else 0]
    repo = pool.path(binding)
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
    before_head = await asyncio.to_thread(subprocess.check_output,
                                          ["git", "rev-parse", "HEAD"], cwd=repo)

    for _ in range(2):
        await pool.configure_git_identity(binding, "example-app[bot]", 7654321)
    assert await asyncio.to_thread(subprocess.check_output,
                                    ["git", "rev-parse", "HEAD"], cwd=repo) == before_head
    _git("commit", "--allow-empty", "-m", "Bot change", "-m",
         "Co-authored-by: Amp <amp@ampcode.com>\n"
         "Co-authored-by: Original Person <original@example.test>", cwd=repo)
    commit = await asyncio.to_thread(subprocess.check_output,
        ["git", "log", "-1", "--format=%an <%ae>%n%cn <%ce>%n%B"], cwd=repo, text=True,
    )
    bot = "example-app[bot] <7654321+example-app[bot]@users.noreply.github.com>"
    assert commit.splitlines()[:2] == [bot, bot]
    assert commit.count("Co-authored-by: Original Person <original@example.test>") == 1
    assert "Co-authored-by: Amp <amp@ampcode.com>" in commit and "Original-hook: ran" in commit
    _git("commit", "--allow-empty", "-m", "No supplied trailer", cwd=repo)
    message = await asyncio.to_thread(subprocess.check_output,
                                      ["git", "log", "-1", "--format=%B"], cwd=repo, text=True)
    assert message.count("Co-authored-by: Original Person <original@example.test>") == 1
    editor = tmp_path / "editor"
    editor.write_text('#!/bin/sh\nprintf "Editor change\\n" > "$1"\n')
    editor.chmod(0o700)
    monkeypatch.setenv("GIT_EDITOR", str(editor))
    _git("commit", "--allow-empty", cwd=repo)
    message = await asyncio.to_thread(subprocess.check_output,
        ["git", "log", "-1", "--format=%B"], cwd=repo, text=True,
    )
    assert message.count("Co-authored-by: Original Person <original@example.test>") == 1
    (repo / "reject-commit").touch()
    rejected = await asyncio.to_thread(subprocess.run,
        ["git", "commit", "--allow-empty", "-m", "Rejected"], cwd=repo,
        capture_output=True, check=False,
    )
    assert rejected.returncode != 0
    assert global_config.read_bytes() == before_global
    for other in (seed, *(pool.path(b) for b in bindings if b != binding)):
        assert (await asyncio.to_thread(subprocess.check_output,
            ["git", "config", "user.name"], cwd=other, text=True,
        )).strip() == "Original Person"

    # Later preparation must not reset identity: the commit hook rejects drift instead.
    (repo / "reject-commit").unlink()
    before_commit = await asyncio.to_thread(subprocess.check_output,
                                           ["git", "rev-parse", "HEAD"], cwd=repo)
    for key, value in (("author.name", "Changed Author"),
                       ("committer.email", "changed@example.test")):
        previous = (await asyncio.to_thread(subprocess.check_output,
                                            ["git", "config", key], cwd=repo, text=True)).strip()
        _git("config", "--worktree", key, value, cwd=repo)
        await pool.configure_git_identity(binding, "example-app[bot]", 7654321)
        rejected = await asyncio.to_thread(subprocess.run,
            ["git", "commit", "--allow-empty", "-m", "Wrong identity"],
            cwd=repo, capture_output=True, text=True, check=False,
        )
        assert rejected.returncode != 0 and "identity" in rejected.stderr
        assert (await asyncio.to_thread(subprocess.check_output,
                                        ["git", "config", key], cwd=repo, text=True)).strip() == value
        assert await asyncio.to_thread(subprocess.check_output,
                                       ["git", "rev-parse", "HEAD"], cwd=repo) == before_commit
        _git("config", "--worktree", key, previous, cwd=repo)
    rejected = await asyncio.to_thread(subprocess.run,
        ["git", "commit", "--allow-empty", "-m", "Explicit author",
         "--author", "Someone Else <someone@example.test>"],
        cwd=repo, capture_output=True, text=True, check=False,
    )
    assert rejected.returncode != 0 and "identity" in rejected.stderr
    assert await asyncio.to_thread(subprocess.check_output,
                                   ["git", "rev-parse", "HEAD"], cwd=repo) == before_commit
    for login, user_id in (("different-app[bot]", 7654321), ("example-app[bot]", 8765432)):
        with pytest.raises(VcsVerificationError, match="bot identity"):
            await pool.configure_git_identity(binding, login, user_id)


async def test_pool_reuses_warm_copy_bounds_overflow_and_fences_late_archive(tmp_path):
    # Local bindings remain allocation fences until the controller assigns a newer generation.
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    first = await acquire(pool, 1)
    repo = pool.path(first)
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("warm")
    assert await acquire(pool, 1) == first
    overflow = await acquire(pool, 2)
    worktree = pool.path(overflow)
    assert (worktree / ".git").is_file()
    assert not (worktree / ".venv").exists()
    with pytest.raises(VcsVerificationError, match="capacity"):
        await acquire(pool, 3)
    # Lowering the startup limit must not evict a previously occupied location.
    smaller = RepositoryWorkspaces(root, "worker-a", limit=1)
    assert await acquire(smaller, 2) == overflow
    assert await release(pool, first) == "released"
    reused = await acquire(pool, 3, previous=first)
    assert pool.path(reused) == repo and reused.generation > first.generation
    assert (repo / ".venv/keep").read_text() == "warm"
    with pytest.raises(VcsVerificationError, match="ownership"):
        await release(pool, first)
    assert pool.lookup("owner/repo", 3) == reused
    assert await release(pool, overflow) == "removed"
    assert not worktree.exists()
    registry = await asyncio.to_thread(subprocess.check_output,
        ["git", "worktree", "list", "--porcelain"], cwd=root / "repos/owner/repo", text=True,
    )
    assert str(worktree) not in registry
    replacement = await acquire(pool, 2, previous=overflow)
    assert replacement.slot_id == overflow.slot_id and replacement.generation > overflow.generation
    with pytest.raises(VcsVerificationError, match="ownership"):
        await release(pool, overflow)
    assert pool.lookup("owner/repo", 2) == replacement and worktree.exists()


@pytest.mark.parametrize("location", ["copy", "reused-copy", "worktree"])
async def test_allocations_refresh_remote_baseline_without_changing_seed_or_active_flow(
    tmp_path, location,
):
    # Each new Flow must see merged remote changes even while the seed's checkout stays old.
    root, remote = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    previous = None
    if location != "copy":
        first = await acquire(pool, 1)
        if location == "reused-copy":
            await release(pool, first)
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
    assert (pool.path(binding) / "README.md").read_text() == "latest remote baseline\n"
    assert (seed / "README.md").read_text() == "base\n"
    if location == "worktree":
        (pool.path(first) / "README.md").write_text("ongoing work\n")
        assert await acquire(pool, 1) == first
        assert (pool.path(first) / "README.md").read_text() == "ongoing work\n"

    # A newer allocation after stop must refresh too, without losing its ignored caches.
    (pool.path(binding) / ".venv").mkdir()
    (pool.path(binding) / ".venv/keep").write_text("warm cache")
    (publisher / "README.md").write_text("next remote baseline\n")
    _git("commit", "-am", "advance remote again", cwd=publisher)
    _git("push", "origin", "main", cwd=publisher)
    reused = await acquire(pool, 3, previous=binding)
    assert pool.path(reused) == pool.path(binding)
    assert (pool.path(reused) / "README.md").read_text() == "next remote baseline\n"
    assert (pool.path(reused) / ".venv/keep").read_text() == "warm cache"

    # Follow the remote even if its base is rewritten, without rewriting the seed branch.
    seed_sha = (await asyncio.to_thread(
        subprocess.check_output, ["git", "rev-parse", "HEAD"], cwd=seed, text=True,
    )).strip()
    _git("update-ref", "refs/heads/main", seed_sha, cwd=remote)
    rewritten = await acquire(pool, 4, previous=reused)
    assert (pool.path(rewritten) / "README.md").read_text() == "base\n"
    assert (pool.path(rewritten) / ".venv/keep").read_text() == "warm cache"


@pytest.mark.parametrize("failure", ["missing-branch", "unreachable"])
async def test_refresh_failure_does_not_reuse_stale_code_or_change_allocation(tmp_path, failure):
    root, remote = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(pool, 1)
    await release(pool, binding)
    before = manifest_json(pool)
    if failure == "missing-branch":
        _git("update-ref", "-d", "refs/heads/main", cwd=remote)
    else:
        remote.rename(tmp_path / "offline.git")
    with pytest.raises(VcsVerificationError) as error:
        await acquire(pool, 2, previous=binding)
    assert error.value.stage == "bootstrap"
    assert manifest_json(pool) == before
    assert (pool.path(binding) / "README.md").read_text() == "base\n"
    if failure == "unreachable":
        (tmp_path / "offline.git").rename(remote)
    (seed / "README.md").write_text("recovered remote baseline\n")
    _git("commit", "-am", "advance recovered remote", cwd=seed)
    _git("push", "origin", "main", cwd=seed)
    reused = await acquire(pool, 2, previous=binding)
    assert reused.slot_id == binding.slot_id
    assert (pool.path(reused) / "README.md").read_text() == "recovered remote baseline\n"


@pytest.mark.parametrize("overflow", [False, True])
async def test_duplicate_claim_preserves_ongoing_flow_content_after_restart(tmp_path, overflow):
    # Repeated binding verification must not reset an active Flow back to the seed baseline.
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    if overflow:
        await acquire(pool, 999)
    binding = await acquire(pool, 1)
    repo = pool.path(binding)
    _git("checkout", "-b", "flow/1", cwd=repo)
    (repo / "README.md").write_text("ongoing tracked edit")
    (repo / "new-file").write_text("ongoing untracked edit")
    before = manifest_json(pool)
    restarted = RepositoryWorkspaces(root, "worker-a", limit=2)
    assert await acquire(restarted, 1) == binding
    assert manifest_json(restarted) == before
    assert (repo / "README.md").read_text() == "ongoing tracked edit"
    assert (repo / "new-file").read_text() == "ongoing untracked edit"
    assert (await asyncio.to_thread(subprocess.check_output,
        ["git", "branch", "--show-current"], cwd=repo, text=True,
    )).strip() == "flow/1"


@pytest.mark.parametrize("failure", ["seed", "copy"])
async def test_initial_preparation_retries_in_place_after_filesystem_repair(tmp_path, monkeypatch, failure):
    # A failed INITIAL retains its allocation; retry must not need a new generation or slot.
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    target = (await pool.provision("owner/repo"))[1]

    async def failed_seed(*args, **kwargs):
        raise OSError("temporary seed IO failure")

    def failed_copy(source, destination, **kwargs):
        (destination / "partial").write_text("unfinished copy")
        raise OSError("temporary copy IO failure")

    with monkeypatch.context() as patch:
        if failure == "seed":
            patch.setattr("app.worker.execution.workspaces.ensure_seed", failed_seed)
        else:
            patch.setattr("app.worker.execution.workspaces.shutil.copytree", failed_copy)
        with pytest.raises(OSError, match="temporary"):
            await acquire(pool, 1)
    restarted = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(restarted, 1)
    assert (binding.slot_id, binding.generation) == (target.workspace, target.generation)
    assert (restarted.path(binding) / "README.md").read_text() == "base\n"
    assert not (restarted.path(binding) / "partial").exists()
    assert len(restarted.inventory()) == 2


@pytest.mark.parametrize("problem", ["tracked", "unknown", "operation", "symlink"])
async def test_unsafe_release_preserves_contents_and_can_retry_after_repair(tmp_path, problem):
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(pool, 1)
    repo = pool.path(binding)
    before = manifest_json(pool)
    if problem == "tracked":
        (repo / "README.md").write_text("preserve changes")
    elif problem == "unknown":
        (repo / "unknown").write_text("preserve unknown")
    elif problem == "operation":
        (repo / ".git/MERGE_HEAD").write_text("unsettled")
    else:
        saved = tmp_path / "saved"
        repo.rename(saved)
        repo.symlink_to(saved, target_is_directory=True)
    with pytest.raises(VcsVerificationError):
        await release(pool, binding)
    assert manifest_json(pool) == before
    assert repo.exists()
    if problem == "tracked":
        assert (repo / "README.md").read_text() == "preserve changes"
        (repo / "README.md").write_text("base\n")
    elif problem == "unknown":
        assert (repo / "unknown").read_text() == "preserve unknown"
        (repo / "unknown").unlink()
    elif problem == "operation":
        assert (repo / ".git/MERGE_HEAD").read_text() == "unsettled"
        (repo / ".git/MERGE_HEAD").unlink()
    else:
        repo.unlink()
        saved.rename(repo)
    assert await release(pool, binding) == "released"
    assert pool.lookup("owner/repo", 1) == binding


async def test_pool_rejects_corrupt_manifest_and_unproven_missing_workspace(tmp_path):
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    binding = await acquire(pool, 1)
    shutil.rmtree(pool.path(binding))
    with pytest.raises(VcsVerificationError, match="missing"):
        await release(pool, binding)
    manifest = KeyValue(root, "workspace/slot/" + binding.slot_id)
    manifest.set("corrupt")
    with pytest.raises(VcsVerificationError, match="manifest"):
        await acquire(pool, 2)
    assert kv_text(manifest) == "corrupt"


async def test_pool_does_not_adopt_a_replacement_at_a_previously_removed_location(tmp_path):
    # An operator may populate an old path after archive; a manifest path alone is not ownership.
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    await acquire(pool, 1)
    removed = await acquire(pool, 2)
    path = pool.path(removed)
    assert await release(pool, removed) == "removed"
    shutil.copytree(root / "repos/owner/repo", path)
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
    from app.worker.execution import vcs
    original = vcs._run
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

    monkeypatch.setattr(vcs, "_run", local_remote)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    location = (await pool.provision("owner/repo"))[1]
    binding = await pool.claim("owner/repo", 1, location.workspace, location.generation,
                               base_branch="trunk", remote="upstream",
                               push_token=cap)
    assert len(clones) == 1 and (target / ".git").is_dir()
    repo = pool.path(binding)
    assert (await asyncio.to_thread(subprocess.check_output, ["git", "remote"], cwd=repo,
                                   text=True)).strip() == "upstream"
    assert await asyncio.to_thread(subprocess.check_output,
                                   ["git", "show", "HEAD:README.md"], cwd=repo) == b"base\n"
    assert not refreshes  # A new clone already obtained the current remote baseline.
    await release(pool, binding)
    _git("checkout", "trunk", cwd=seed)
    (seed / "README.md").write_text("updated trunk\n")
    _git("commit", "-am", "advance non-default baseline", cwd=seed)
    _git("push", "origin", "trunk", cwd=seed)
    reused = await pool.claim("owner/repo", 2, binding.slot_id, binding.generation + 1,
                              base_branch="trunk", remote="upstream",
                              push_token=cap)
    assert (pool.path(reused) / "README.md").read_text() == "updated trunk\n"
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

    monkeypatch.setattr("app.worker.execution.vcs._run", broken)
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
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(pool, 1)
    manifest = KeyValue(root, "workspace/slot/" + binding.slot_id)
    payload = json.loads(kv_text(manifest))
    payload["state"] = "preparing"
    manifest.set(json.dumps(payload))
    before = kv_text(manifest)
    with pytest.raises(VcsVerificationError, match="manifest"):
        await acquire(RepositoryWorkspaces(root, "worker-a", limit=1), 1)
    assert kv_text(manifest) == before
    assert pool.path(binding).exists()


async def test_reuse_refuses_baseline_that_would_overwrite_ignored_cache(tmp_path):
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    binding = await acquire(pool, 1)
    repo = pool.path(binding)
    (repo / ".venv").mkdir()
    (repo / ".venv/keep").write_text("cache must survive")
    await release(pool, binding)
    seed = root / "repos/owner/repo"
    (seed / ".venv").mkdir()
    (seed / ".venv/keep").write_text("new tracked source")
    _git("add", "-f", ".venv/keep", cwd=seed)
    _git("commit", "-m", "new baseline conflicts with old cache", cwd=seed)
    _git("push", "origin", "main", cwd=seed)
    with pytest.raises(VcsVerificationError):
        await acquire(pool, 2, previous=binding)
    assert (repo / ".venv/keep").read_text() == "cache must survive"


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("cache", ["quoted-path", "symlink-parent", "file-parent"])
async def test_jj_reuse_preserves_cache_with_unusual_paths_or_blocking_ancestors(tmp_path, cache):
    # A later baseline may track a formerly ignored cache path, including through an ancestor.
    root, _ = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    (seed / ".gitignore").write_text(".venv\nbuild/\n")
    _git("add", ".gitignore", cwd=seed)
    _git("commit", "-m", "ignore cache files as well as directories", cwd=seed)
    _git("push", "origin", "main", cwd=seed)
    await _jj("git", "init", "--colocate", cwd=seed, env={"PATH": os.environ["PATH"]})
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(pool, 1)
    repo = pool.path(binding)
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
    await release(pool, binding)
    (seed / ".venv").mkdir()
    (seed / ".venv" / name).write_text("new tracked source")
    _git("add", "-f", f".venv/{name}", cwd=seed)
    _git("commit", "-m", "new baseline conflicts with cache", cwd=seed)
    _git("push", "origin", "main", cwd=seed)
    with pytest.raises(VcsVerificationError, match="overwrite retained cache"):
        await acquire(pool, 2, previous=binding)
    assert preserved.read_text() == "cache must survive"
    if cache == "symlink-parent":
        assert not (outside / name).exists()


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("colocated", [True, False])
async def test_jj_copy_refreshes_remote_without_moving_seed_bookmarks(tmp_path, colocated):
    root, remote = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    publisher = tmp_path / "publisher"
    shutil.copytree(seed, publisher)
    environment = {"PATH": os.environ["PATH"]}
    if colocated:
        await _jj("git", "init", "--colocate", cwd=seed, env=environment)
    else:
        shutil.rmtree(seed)
        await _jj("git", "clone", "--no-colocate", "-b", "main", str(remote), str(seed),
                  cwd=root, env=environment)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    binding = await acquire(pool, 1)
    assert (pool.path(binding) / ".jj").is_dir()
    assert await release(pool, binding) == "released"
    state_command = ["jj", "log", "-r", "@ | main | main@origin", "--no-graph", "-T", "commit_id"]
    before = await asyncio.to_thread(subprocess.check_output, state_command, cwd=seed, env=environment)
    (publisher / "README.md").write_text("updated committed baseline\n")
    _git("commit", "-am", "advance remote baseline", cwd=publisher)
    _git("push", "origin", "main", cwd=publisher)
    reused = await acquire(pool, 2, previous=binding)
    assert pool.path(reused) == pool.path(binding)
    assert (pool.path(reused) / "README.md").read_text() == "updated committed baseline\n"
    assert (seed / "README.md").read_text() == "base\n"
    assert await asyncio.to_thread(
        subprocess.check_output, state_command, cwd=seed, env=environment,
    ) == before


@pytest.mark.skipif(shutil.which("jj") is None, reason="jj is not installed")
@pytest.mark.parametrize("colocated", [True, False])
async def test_next_initial_cleans_stopped_jj_edits_when_reusing_directory(tmp_path, colocated):
    # Non-colocated jj has no .git checkout; Git reset alone cannot clean its working copy.
    root, remote = managed_seed(tmp_path)
    seed = root / "repos/owner/repo"
    environment = os.environ | {"JJ_USER": "AgentFlow Test", "JJ_EMAIL": "agentflow@example.test"}
    if colocated:
        await _jj("git", "init", "--colocate", cwd=seed, env=environment)
    else:
        shutil.rmtree(seed)
        await _jj("git", "clone", "--no-colocate", "-b", "main", str(remote), str(seed),
                  cwd=root, env=environment)
    pool = RepositoryWorkspaces(root, "worker-a", limit=1)
    binding = await acquire(pool, 1)
    repo = pool.path(binding)
    (repo / "README.md").write_text("committed agent work\n")
    await _jj("commit", "-m", "agent commit", cwd=repo, env=environment)
    (repo / "README.md").write_text("cancelled edit")
    (repo / "untracked").write_text("cancelled file")
    # Stop leaves edits in place; only the next explicit allocation prepares a new baseline.
    reused = await acquire(pool, 1, previous=binding)
    assert reused.slot_id == binding.slot_id and reused.generation > binding.generation
    assert (repo / "README.md").read_text() == "base\n"
    assert not (repo / "untracked").exists()


@pytest.mark.parametrize("cancellations", [1, 2])
async def test_cancelled_copy_waits_for_thread_and_cleans_only_owned_partial(
    tmp_path, monkeypatch, cancellations,
):
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    entered, release = asyncio.Event(), threading.Event()
    copytree = shutil.copytree
    loop = asyncio.get_running_loop()

    def delayed_copy(*args, **kwargs):
        loop.call_soon_threadsafe(entered.set)
        release.wait()
        return copytree(*args, **kwargs)

    monkeypatch.setattr("app.worker.execution.workspaces.shutil.copytree", delayed_copy)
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
    assert slot["binding"]["flow_id"] == 1
    assert slot["generation"] == 1
    assert not (root / slot["relative_path"]).exists()
    assert (root / "repos/owner/repo/README.md").exists()
