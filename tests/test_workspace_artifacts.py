"""Selective reclamation after release, across Worker restarts and slot reuse."""

import os

import pytest

from app.worker.workspace import artifacts
from app.worker.workspace.workspaces import RepositoryWorkspaces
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
