"""Workspace handoff waits for writers, independently of result/stop acknowledgement."""

import asyncio

import pytest
from pydantic import SecretStr

from app.contracts.protocol import StopFence
from app.domain.models import JobState
from app.worker.config import WorkerSettings
from app.worker.execution.lifecycle import WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import ExecutionStateError
from tests.test_workspace_inventory import init_assignment
from tests.worker_storage import journal_json, manifest_json


async def runtime_at(root):
    runtime = WorkerRuntime(WorkerSettings(
        worker_id="worker-a", worker_token=SecretStr("test"), serve_ws_url="wss://test.invalid/ws",
        worker_root=root, worker_repo_workspace_limit=1,
    ))
    runtime.initialize()
    target = (await runtime.workspaces.provision("owner/repo"))[1]
    return runtime, target


@pytest.mark.parametrize("outcome", ["terminal", "stop", "unknown"])
async def test_new_generation_requires_quiescence_but_not_ack(tmp_path, outcome):
    runtime, target = await runtime_at(tmp_path)
    first = runtime.receive(init_assignment(1, target.workspace))
    first.state.record_started()
    if outcome == "terminal":
        first.state.complete(RuntimeError("finished"))
    elif outcome == "stop":
        # Failed preparation can stop before a pool binding was ever journaled.
        first.state.complete(RuntimeError("preparation failed"))
        await first.stop(StopFence(request_id="stop", flow_id=1, job_id=1, assignment_token="token-1"))
    before = journal_json(first.state)
    next_assignment = init_assignment(2, target.workspace, generation=2)
    if outcome == "unknown":
        with pytest.raises(WorkerProtocolError, match="execution"):
            runtime.receive(next_assignment)
        assert 2 not in runtime.executions
    else:
        second = runtime.receive(next_assignment)
        assert second.state.load().selected_generation == 2
        assert not first.state.load().acknowledged
    assert journal_json(first.state) == before


async def test_cancelled_executor_must_finish_its_writes_before_handoff(tmp_path):
    runtime, target = await runtime_at(tmp_path)
    first = runtime.receive(init_assignment(1, target.workspace))
    entered, cancelling, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class Executor:
        async def execute(self, *args, **kwargs):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelling.set()
                await finish.wait()
                raise

    first.executor = Executor()
    first.start()
    await entered.wait()
    stop = asyncio.create_task(first.stop(
        StopFence(request_id="stop", flow_id=1, job_id=1, assignment_token="token-1"),
    ))
    try:
        await cancelling.wait()
        assert first.lease() is None
        with pytest.raises(WorkerProtocolError, match="execution"):
            runtime.receive(init_assignment(2, target.workspace, generation=2))
        assert first.state.load().stopped is None
    finally:
        finish.set()
        await stop
    runtime.receive(init_assignment(2, target.workspace, generation=2))
    assert first.state.load().stopped is not None


async def test_inventory_io_failure_does_not_persist_workspace_faults(tmp_path, monkeypatch):
    runtime, _ = await runtime_at(tmp_path)
    pool = runtime.workspaces
    before = manifest_json(pool)
    managed = pool._managed

    def fail_shared_parent(relative):
        if relative.parts and relative.parts[0] == "workspaces":
            raise OSError("temporary shared-parent IO failure")
        return managed(relative)

    with monkeypatch.context() as patch:
        patch.setattr(pool, "_managed", fail_shared_parent)
        assert len(pool.inventory()) == 2
        with pytest.raises(OSError):
            await pool.provision("owner/repo")
    assert manifest_json(pool) == before
    assert len(await pool.provision("owner/repo")) == 2


async def test_failed_lost_executor_keeps_workspace_fenced_after_ack(tmp_path):
    # A separate process group can still be writing after the worker itself dies.
    runtime, target = await runtime_at(tmp_path)
    work = init_assignment(1, target.workspace)
    runtime.receive(work).state.record_started()
    restarted, _ = await runtime_at(tmp_path)
    owner = restarted.executions[1]
    assert owner.recovery() is None
    owner.state.acknowledge(1, JobState.FAILED)
    recovered, _ = await runtime_at(tmp_path)
    owner = recovered.executions[1]
    assert owner.may_modify_workspace()
    with pytest.raises(WorkerProtocolError, match="Flow"):
        recovered.stop_target(StopFence(request_id="stop", flow_id=2, job_id=1, assignment_token="token-1"))
    with pytest.raises(WorkerProtocolError, match="ownership is unknown"):
        await owner.stop(StopFence(request_id="stop", flow_id=1, job_id=1, assignment_token="token-1"))
    assert owner.state.load().stopped is None
    with pytest.raises(ExecutionStateError, match="ownership"):
        owner.state.record_received(work.model_copy(update={"job_id": 3, "assignment_token": "new"}))
    with pytest.raises(WorkerProtocolError, match="execution"):
        recovered.receive(init_assignment(2, target.workspace, generation=2))
