"""Selective reclamation after release, across Worker restarts and slot reuse."""

import os
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.protocol.common import message_header
from app.contracts.protocol.messages import ReleasedWorkspaces
from app.worker.transport.state import WorkerStateCallbacks
from app.worker.workspace import artifacts, workspaces
from app.worker.workspace.workspaces import RepositoryWorkspaces
from tests.test_vcs import _git
from tests.test_worker_workspaces import acquire, seeded_pool


@pytest.mark.parametrize("older", [0, 1])
async def test_reclaim_released_artifacts_by_priority_and_last_use(tmp_path, older):
    root, _, _, pool = seeded_pool(tmp_path, limit=3)
    bindings = [await acquire(pool, i) for i in (1, 2, 3)]
    directories = [(await pool.get(binding)).path for binding in bindings]
    temporary = []
    for directory in directories:
        (directory / ".gitignore").write_text("build/\ntest-results/\nreceived/\n")
        output = directory / "test-results"
        output.mkdir()
        (output / "fixture.py").write_text("handwritten")
        temporary.append(output / "run.tmp")
        temporary[-1].write_bytes(b"x" * 100)
    os.utime(temporary[older], (1, 1))
    build = directories[0] / "build"
    build.mkdir()
    (build / "fresh.o").write_bytes(b"x" * 200)
    received = directories[0] / "received/build"
    received.mkdir(parents=True)
    (received / "old.o").write_bytes(b"private")
    (build / "outside").symlink_to(received, target_is_directory=True)
    size = sum(artifacts.scan(root, path, None, set())[0] for path in directories)

    restarted = RepositoryWorkspaces(root, pool.worker_id, limit=3)
    restarted.initialize()
    assert await restarted.reclaim(bindings[:2], size - 300, lambda _: True) == 0
    assert not (build / "fresh.o").exists()
    assert not temporary[older].exists()
    assert temporary[1 - older].exists()
    assert await restarted.reclaim(bindings[:2], 0, lambda _: False) > 0
    assert temporary[1 - older].exists()
    assert await restarted.reclaim(bindings[:2], 0, lambda _: True) > 0
    assert not temporary[1 - older].exists()
    assert temporary[2].exists()
    assert (received / "old.o").read_bytes() == b"private"
    for directory in directories:
        assert (directory / "test-results/fixture.py").read_text() == "handwritten"
        assert (directory / ".git").exists()

    await acquire(restarted, 4, previous=bindings[0])
    build.mkdir(exist_ok=True)
    (directories[0] / ".gitignore").write_text("build/\n")
    (build / "new.o").write_bytes(b"current")
    await restarted.reclaim(bindings[:2], 0, lambda _: True)
    assert (build / "new.o").exists()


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
    await pool.reclaim([binding], 0, lambda _: True)
    assert report.read_text() == "local edits"


async def test_missing_slot_does_not_block_mixed_directory(tmp_path, monkeypatch):
    _, _, _, pool = seeded_pool(tmp_path)
    first, second = await acquire(pool, 1), await acquire(pool, 2)
    missing = (await pool.get(first)).path
    directory = (await pool.get(second)).path
    missing.rename(missing.with_suffix(".detached"))
    (directory / ".gitignore").write_text("build/\n")
    build = directory / "build"
    build.mkdir()
    for name in ("one.o", "two.o", "source.c"):
        (build / name).touch()
    queries = AsyncMock(wraps=workspaces.ignored_files)
    monkeypatch.setattr(workspaces, "ignored_files", queries)
    await pool.reclaim([first, second], 0, lambda _: True)
    assert list(build.iterdir()) == [build / "source.c"]
    assert {call.args[1] for call in queries.await_args_list if len(call.args) == 2} == {
        Path("build/one.o"), Path("build/two.o"),
    }


async def test_rescan_after_active_checkout_grows(tmp_path, monkeypatch):
    root, _, _, pool = seeded_pool(tmp_path)
    released, active = await acquire(pool, 1), await acquire(pool, 2)
    directory = (await pool.get(released)).path
    other = (await pool.get(active)).path
    (directory / ".gitignore").write_text(".coverage\n")
    output = directory / ".coverage"
    output.write_bytes(b"cached")
    budget = sum(artifacts.scan(root, path, None, set())[0] for path in (directory, other)) + 1024
    runtime = Mock(workspaces=pool, settings=Mock(execute=True, worker_workspace_budget_bytes=budget))
    runtime.workspace_idle.return_value = True
    callbacks = WorkerStateCallbacks(worker_id="worker", session=Mock(epoch="epoch"), runtime=runtime,
                                     on_ready=Mock(), inference=None, inference_callbacks=Mock())
    callbacks.ready = True
    frame = ReleasedWorkspaces(**message_header("epoch"), control="released", payload=[],
                               bindings=[released], complete=True)
    clock = Mock(return_value=1000.0)
    monkeypatch.setattr("app.worker.transport.state.monotonic", clock)
    await callbacks.on_message(frame)
    first = callbacks._cleanup
    await first
    assert output.exists()
    (other / "large").write_bytes(bytes(4096))
    clock.return_value += 299
    await callbacks.on_message(frame)
    assert callbacks._cleanup is first
    clock.return_value += 1
    await callbacks.on_message(frame)
    await callbacks._cleanup
    assert not output.exists()


@pytest.mark.parametrize(("failure", "required"), [("unlink", 100), ("rmdir", 300), ("unlink", 110)])
async def test_partial_removal_counts_successful_unlinks(tmp_path, monkeypatch, failure, required):
    # A later failure must not cause the next candidate to be deleted after reaching budget.
    root, _, _, pool = seeded_pool(tmp_path, limit=1)
    binding = await acquire(pool, 1)
    directory = (await pool.get(binding)).path
    (directory / ".gitignore").write_text("build/\n.coverage\n")
    build = directory / "build"
    build.mkdir()
    (build / "a.o").write_bytes(b"a" * 100)
    (build / "b.o").write_bytes(b"b" * 200)
    fallback = directory / ".coverage"
    fallback.write_bytes(b"keep")
    size, _ = artifacts.scan(root, directory, None, set())
    original = getattr(os, failure)

    def deny_removal(name, *args, **kwargs):
        if name == ("b.o" if failure == "unlink" else "build") and "dir_fd" in kwargs:
            raise PermissionError
        return original(name, *args, **kwargs)

    monkeypatch.setattr(os, failure, deny_removal)
    excess = await pool.reclaim([binding], size - required, lambda _: True)
    assert build.is_dir() and not (build / "a.o").exists()
    assert (build / "b.o").exists() == (failure == "unlink")
    if required == 110:
        assert not fallback.exists()
        assert excess == 6  # Only a.o (100) and the fallback (4) were removed.
    else:
        assert fallback.exists()
        assert excess == 0
