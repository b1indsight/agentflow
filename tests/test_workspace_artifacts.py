"""Selective reclamation during checkout reuse, including interrupted preparation."""

import os
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from app.worker.workspace import artifacts, workspaces
from app.worker.workspace.skill import SkillService
from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceOwnershipError
from tests.test_vcs import _git
from tests.test_worker_workspaces import acquire, seeded_pool
from tests.worker_storage import prepare_workspace


@pytest.mark.parametrize("older", [0, 1])
async def test_only_reused_checkout_reclaims_by_priority_and_last_use(tmp_path, older):
    root, _, _, pool = seeded_pool(tmp_path)
    first, second = await acquire(pool, 1), await acquire(pool, 2)
    directory = (await pool.get(first)).path
    sibling = (await pool.get(second)).path
    unit = 1024**2
    for path in (directory, sibling):
        (path / "build/test-results").mkdir(parents=True)
        (path / "build/fresh.o").write_bytes(bytes(2 * unit))
        (path / "build/test-results/source.c").write_text("keep")
    temporary = [directory / f"build/test-results/{n}.tmp" for n in range(2)]
    for file in temporary:
        file.write_bytes(bytes(unit))
    os.utime(temporary[older], (1, 1))
    # Both workspaces count. Only this slot's object and oldest test file should go.
    restarted = RepositoryWorkspaces(root, pool.worker_id, budget_bytes=3 * unit + unit // 2)
    restarted.initialize()
    await prepare_workspace(restarted, first)
    assert all(file.exists() for file in temporary)
    assert (directory / "build/fresh.o").exists()
    await acquire(restarted, 3, previous=first)
    assert not (directory / "build/fresh.o").exists()
    assert not temporary[older].exists() and temporary[1 - older].exists()
    assert (sibling / "build/fresh.o").exists()
    assert (directory / "build/test-results/source.c").read_text() == "keep"


async def test_missing_worktree_index_protects_tracked_outputs(tmp_path):
    # Without its index Git reports even tracked outputs as ignored and untracked.
    _, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    directory = (await pool.get(binding)).path
    report = directory / ".coverage"
    report.write_text("tracked")
    _git("add", ".coverage", cwd=directory)
    _git("commit", "-m", "track report", cwd=directory)
    report.write_text("local edits")
    (directory / ".gitignore").write_text(".coverage\n")
    index = _git("rev-parse", "--path-format=absolute", "--git-path", "index", cwd=directory)
    Path(index).unlink()
    assert not await workspaces.ignored_files(directory)
    assert report.read_text() == "local edits"


async def test_missing_slot_does_not_block_mixed_directory(tmp_path, monkeypatch):
    _, _, _, pool = seeded_pool(tmp_path)
    first, second = await acquire(pool, 1), await acquire(pool, 2)
    missing = (await pool.get(first)).path
    directory = (await pool.get(second)).path
    missing.rename(missing.with_suffix(".detached"))
    pool.budget_bytes = 0
    build = directory / "build"
    build.mkdir()
    for name in ("one.o", "two.o", "source.c"):
        (build / name).touch()
    received = build / "received"
    received.mkdir()
    (received / "old.o").write_bytes(b"private")
    (build / "alias").symlink_to(received, target_is_directory=True)
    queries = AsyncMock(wraps=workspaces.ignored_files)
    monkeypatch.setattr(workspaces, "ignored_files", queries)
    await prepare_workspace(pool, second.model_copy(update={"generation": 2, "flow_id": 3}))
    assert {entry.name for entry in build.iterdir()} == {"source.c", "received", "alias"}
    assert (received / "old.o").read_bytes() == b"private"
    assert {call.args[1] for call in queries.await_args_list if len(call.args) == 2} == {
        Path("build/one.o"), Path("build/two.o"),
    }


async def test_lost_initialization_authority_stops_removal_and_retry_rescans(tmp_path, monkeypatch):
    root, _, _, pool = seeded_pool(tmp_path)
    pool.budget_bytes = 0
    previous = await acquire(pool, 1)
    directory = (await pool.get(previous)).path
    build = directory / "build"
    build.mkdir()
    output = build / "old.o"
    output.write_bytes(b"cached")
    target = previous.model_copy(update={"generation": 2, "flow_id": 2})
    current = target
    query = workspaces.ignored_files

    async def lose_authority(path, relative=Path(".")):
        nonlocal current
        result = await query(path, relative)
        if relative != Path("."):
            current = previous
        return result

    with monkeypatch.context() as patch:
        patch.setattr(workspaces, "ignored_files", lose_authority)
        with pytest.raises(WorkspaceOwnershipError, match="target changed"):
            await pool.get(target, initial_target=lambda: current, base_branch="main", skills=SkillService.for_pool(pool))
    assert output.exists()
    output.rename(build / "keep.c")
    (build / "new.o").write_bytes(b"new")
    restarted = RepositoryWorkspaces(root, pool.worker_id, budget_bytes=0)
    await prepare_workspace(restarted, target)
    assert (build / "keep.c").read_bytes() == b"cached"
    assert not (build / "new.o").exists()


@pytest.mark.parametrize(("failure", "required"), [("unlink", 100), ("rmdir", 300), ("unlink", 110)])
async def test_partial_removal_counts_successful_unlinks(tmp_path, monkeypatch, failure, required):
    # A later failure must not cause the next candidate to be deleted after reaching budget.
    _, _, _, pool = seeded_pool(tmp_path, limit=1)
    binding = await acquire(pool, 1)
    directory = (await pool.get(binding)).path
    build = directory / "build/target"
    build.mkdir(parents=True)
    (build / "a.o").write_bytes(b"a" * 100)
    (build / "b.o").write_bytes(b"b" * 200)
    fallback = build.parent / ".coverage"
    fallback.write_bytes(b"keep")
    # Exclude variable Git metadata from the exact byte budget.
    scan = artifacts.scan

    def measured(*args):
        _, candidates = scan(*args)
        return 404, candidates

    monkeypatch.setattr(artifacts, "scan", measured)
    pool.budget_bytes = 404 - required
    warning = Mock()
    monkeypatch.setattr(workspaces.logger, "warning", warning)
    original = getattr(os, failure)

    def deny_removal(name, *args, **kwargs):
        if name == ("b.o" if failure == "unlink" else "target") and "dir_fd" in kwargs:
            raise PermissionError
        return original(name, *args, **kwargs)

    monkeypatch.setattr(os, failure, deny_removal)
    await acquire(pool, 2, previous=binding)
    assert build.is_dir() and not (build / "a.o").exists()
    assert (build / "b.o").exists() == (failure == "unlink")
    if required == 110:
        assert not fallback.exists()
        assert warning.call_args.args[-1] == 6  # Only a.o (100) and the fallback (4) were removed.
    else:
        assert fallback.exists()
        assert all("budget" not in call.args[0] for call in warning.call_args_list)
