import asyncio
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest

from app.contracts.protocol import execution as execution_rpc
from app.contracts.protocol.common import StopArguments
from app.contracts.protocol.tools import FlowToolResponse
from app.domain.delivery_models import DeliveryReceipt, PreparedDelivery
from app.domain.models import JobState, VcsKind, WorkspaceBinding
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.state.database import transaction
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.workspace.vcs import VcsOutcome
from tests.wire import assignment_args
from tests.worker_storage import journal_json


def test_journal_persists_terminal_result_until_ack(tmp_path: Path) -> None:
    journal = ExecutionState(tmp_path, 3)
    assignment = assignment_args()
    journal.record_received(assignment)
    assert "push-secret" not in journal_json(journal)
    journal.record_started()
    terminal = execution_rpc.Succeeded(
        job_id=assignment.job_id,
        assignment_token=assignment.assignment_token,
        result=execution_rpc.CodingResult(session_id="session-1", last_message="done", exit_code=0),
    )
    journal.record_terminal(terminal)

    recovered = ExecutionState(tmp_path, 3).load()
    assert recovered is not None
    assert recovered.state == "succeeded"
    assert recovered.result_digest
    assert recovered.terminal == terminal

    journal.acknowledge(assignment.job_id, JobState.DONE)
    retained = journal.load()
    assert retained is not None and retained.acknowledged


def test_scan_rejects_incomplete_allocation_evidence(tmp_path: Path) -> None:
    journal = ExecutionState(tmp_path, 3)
    journal.record_received(assignment_args())
    journal.record_started()
    journal.bind_workspace(WorkspaceBinding(repository="owner/repo", workspace="a" * 32, generation=1, flow_id=3))
    # A surviving bound flag must not recover without workspace identity.
    with transaction(tmp_path, write=True) as db:
        db.execute("UPDATE executions SET workspace=NULL WHERE flow_id=3")
    with pytest.raises(ExecutionStateError, match="invalid worker journal in SQLite"):
        ExecutionState.scan(tmp_path)


def test_flow_records_preserve_previous_evidence_and_recover_current(tmp_path: Path) -> None:
    # Restart enumerates each Flow explicitly, regardless of job ordering.
    journal = ExecutionState(tmp_path, 3)
    journal.record_received(assignment_args())
    journal.record_started()
    journal.complete(RuntimeError("first result"))
    journal.acknowledge(5, JobState.FAILED)
    first, original = journal, journal_json(journal)

    journal = ExecutionState(tmp_path, 4)
    journal.record_received(assignment_args(job_id=4, flow_id=4))
    journal.record_started()
    journal.complete(RuntimeError("second result"))
    journal.acknowledge(4, JobState.FAILED)
    assert journal_json(first) == original

    assert ExecutionState.scan(tmp_path) == [3, 4]
    restarted = ExecutionState(tmp_path, 4)
    record = restarted.load()
    assert record is not None and record.job_id == 4
    current = journal_json(restarted)
    with pytest.raises(ExecutionStateError, match="acknowledgement"):
        restarted.acknowledge(5, JobState.FAILED)
    assert journal_json(restarted) == current
    assert journal_json(first) == original
    record = restarted.load()
    assert record is not None and record.root_identity is not None and record.root_identity[0] == str(tmp_path.resolve())


@pytest.mark.parametrize("phase", ["received", "started", "terminal", "stopped"])
@pytest.mark.parametrize("flow_id", [3, 4])
def test_pending_journal_cannot_be_replaced(tmp_path: Path, phase: str, flow_id: int) -> None:
    journal = ExecutionState(tmp_path, 3)
    record = journal.record_received(assignment_args())
    if phase != "received":
        record = journal.record_started()
    if phase == "terminal":
        journal.complete(RuntimeError("result awaiting ACK"))
    elif phase == "stopped":
        assert record.execution_nonce is not None
        journal.record_stopped(execution_rpc.ExecutionStopped(
            request_id="stop-1", job_id=5, flow_id=3, assignment_token="assignment-1",
            execution_nonce=record.execution_nonce,
        ))
    before = journal_json(journal)
    with pytest.raises(ExecutionStateError, match="unacknowledged" if flow_id == 3 else "Flow"):
        journal.record_received(assignment_args(job_id=6, flow_id=flow_id))
    assert journal_json(journal) == before


@pytest.mark.parametrize("snapshot", ["absent", "settled", "old_job", "old_ack", "old_stop", "altered"])
def test_supplied_snapshot_cannot_replace_live_evidence(tmp_path, snapshot):
    # An earlier delivery or ACK may carry a snapshot from before a stop or reassignment.
    journal = ExecutionState(tmp_path, 3)
    current = assignment_args()
    journal.record_received(current)
    journal.record_started()
    terminal = journal.complete(RuntimeError("awaiting confirmation"))
    next_job = assignment_args(job_id=6, assignment_token="next")
    if snapshot in {"old_job", "old_ack"}:
        journal.acknowledge(5, JobState.FAILED)
        if snapshot == "old_ack":
            terminal = journal.load()
        current = next_job
        journal.record_received(current)
        journal.record_started()
    elif snapshot == "old_stop":
        journal.record_stopped(execution_rpc.ExecutionStopped(
            request_id="cancel", flow_id=3, job_id=5, assignment_token=current.assignment_token,
            execution_nonce=terminal.execution_nonce,
        ))
    elif snapshot == "altered":
        terminal = terminal.model_copy(update={"execution_nonce": "forged"})
    before = journal_json(journal)
    with pytest.raises(ExecutionStateError):
        if snapshot in {"absent", "settled"}:
            previous = None if snapshot == "absent" else terminal.model_copy(update={"acknowledged": True})
            journal.record_received(next_job, previous=previous)
        else:
            journal.acknowledge(5, JobState.FAILED, terminal)
    assert journal_json(journal) == before
    assert journal.assignment is current


@pytest.mark.parametrize("has_previous", [False, True])
def test_interrupted_flow_write_does_not_change_other_flow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, has_previous: bool,
) -> None:
    from app.worker.state import execution

    journal = ExecutionState(tmp_path, 3)
    if has_previous:
        journal.record_received(assignment_args())
        journal.record_started()
        journal.complete(RuntimeError("previous result"))
        journal.acknowledge(5, JobState.FAILED)
    write = execution.save_execution

    def fail_write(db, record):
        write(db, record)
        raise OSError("journal write interrupted")

    monkeypatch.setattr(execution, "save_execution", fail_write)
    with pytest.raises(OSError, match="journal write interrupted"):
        ExecutionState(tmp_path, 4).record_received(assignment_args(job_id=6, flow_id=4))
    restarted = ExecutionState(tmp_path, 3)
    record = restarted.load()
    assert (record.job_id if record else None) == (5 if has_previous else None)
    monkeypatch.setattr(execution, "save_execution", write)
    restarted = ExecutionState(tmp_path, 4)
    restarted.record_received(assignment_args(job_id=6, flow_id=4))
    restarted.record_started()
    record = ExecutionState(tmp_path, 4).load()
    assert record is not None and record.job_id == 6


async def test_owner_reuses_tool_future_and_matches_original_item(tmp_path: Path) -> None:
    # A reconnect borrows the same item; an MCP retry may reuse call_id but not the item ID.
    state = ExecutionState(tmp_path, 3)
    executor = Mock(spec=WorkerExecutor)
    blocked = asyncio.Event()

    async def execute(*args: object, **kwargs: object) -> execution_rpc.ExecutionResult:
        await blocked.wait()
        return execution_rpc.CodingResult(session_id="s", last_message="done", exit_code=0)

    executor.execute.side_effect = execute
    changed = asyncio.Event()
    owner = WorkerExecution(worker_id="worker", executor=executor, state=state, on_change=changed.set)
    owner.receive(assignment_args())
    owner.start()
    outcome = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")
    first = asyncio.create_task(
        owner.call_tool("flow.open_pr", {}, call_id="call", vcs_outcome=outcome)
    )
    second: asyncio.Task[DeliveryReceipt] | None = None
    try:
        await asyncio.wait_for(changed.wait(), 1)
        changed.clear()
        pending = owner.pending_tool_call()
        assert pending is not None
        assert UUID(hex=pending.request.message_id).version == 4
        assert pending.request.reply_to is None
        owner.resume(execution_rpc.RecoveryDecision(action="resume", job_id=5, assignment_token="assignment-1"))
        assert owner.pending_tool_call() is pending
        receipt = PreparedDelivery(head_sha="abc", delivery_version=1)
        response = FlowToolResponse(
            type="tool_result",
            message_id=uuid4().hex,
            reply_to=pending.request.message_id,
            method=pending.request.method,
            call_id="call",
            result=receipt,
        )
        for field, value in (
            ("method", "flow.other"),
            ("reply_to", uuid4().hex),
            ("call_id", "other"),
        ):
            with pytest.raises(WorkerProtocolError, match="does not match"):
                owner.finish_tool_call(pending, response.model_copy(update={field: value}))
            assert not pending.future.done()
            assert owner.pending_tool_call() is pending
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(
            owner.call_tool("flow.open_pr", {}, call_id="call", vcs_outcome=outcome)
        )
        await asyncio.wait_for(changed.wait(), 1)
        changed.clear()
        retry = owner.pending_tool_call()
        assert retry is not None
        assert retry.request.message_id != pending.request.message_id
        assert retry.request.arguments.call_id == pending.request.arguments.call_id
        owner.finish_tool_call(pending, response)
        assert not retry.future.done()
        with pytest.raises(WorkerProtocolError, match="does not match"):
            owner.finish_tool_call(retry, response)
        owner.finish_tool_call(
            retry, response.model_copy(update={"reply_to": retry.request.message_id})
        )
        assert await second == receipt
    finally:
        first.cancel()
        if second is not None:
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)
        await asyncio.gather(first, return_exceptions=True)
        await owner.shutdown()


async def test_registration_result_is_withheld_during_stop_and_shutdown(tmp_path: Path) -> None:
    # A disconnected stop observer cannot abandon the join or accept a late result during it,
    # and workspace admission rejects competing work until stop completes and persists its receipt.
    from app.worker.runtime import WorkerRuntime
    from tests.worker_fixtures import worker_settings

    runtime = WorkerRuntime(worker_settings(tmp_path, worker_id="worker"))
    runtime.initialize()
    await runtime.workspaces.provision("owner/repo", target_count=1)
    slot = next(item for item in runtime.workspaces.inventory() if item.repository == "owner/repo")

    executor = Mock(spec=WorkerExecutor)
    entered, joining, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def execute(*args, **kwargs):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            joining.set()
            await release.wait()

    executor.execute.side_effect = execute
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker", executor=executor, state=state)
    runtime.executions[3] = owner
    owner.receive(assignment_args(workspace=slot.workspace, generation=slot.generation))
    owner.start()
    await asyncio.wait_for(entered.wait(), 1)
    fence = StopArguments(request_id="stop", flow_id=3, job_id=5, assignment_token="assignment-1")
    competing = assignment_args(
        job_id=6, flow_id=4, assignment_token="assignment-2",
        workspace=slot.workspace, generation=slot.generation + 1,
        task=execution_rpc.WorkspaceInitTask(
            flow_id=4, attempt_id=1, repo="owner/repo", base_branch="main", base_sha=None,
        ),
    )
    observer = asyncio.create_task(owner.stop(fence))
    try:
        await asyncio.wait_for(joining.wait(), 1)
        record = state.load()
        assert record is not None and record.stopped is None
        with pytest.raises(WorkerProtocolError, match="workspace has another live or unknown execution"):
            runtime.receive(competing)
        observer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await observer
        assert owner.result_for_registration() is None
        with pytest.raises(WorkerProtocolError, match="does not match"):
            owner.on_result_accepted(
                execution_rpc.ResultAcceptance(job_id=5, assignment_token="assignment-1", state="failed")
            )
        with pytest.raises(WorkerProtocolError, match="conflicts"):
            await owner.stop(fence.model_copy(update={"request_id": "other"}))
        release.set()
        receipt = await owner.stop(StopArguments.model_validate(fence.model_dump()))
        assert await owner.stop(fence) is receipt
        executor.execute.assert_awaited_once()
        record = state.load()
        assert record is not None and record.stopped == receipt
        admitted, _ = runtime.receive(competing)
        assert admitted.state.flow_id == 4
        restarted = WorkerExecution(
            worker_id="worker", executor=executor, state=ExecutionState(tmp_path, 3)
        )
        assert restarted.result_for_registration() is None
        owner.on_stop_accepted(fence)
        assert state.assignment is None
    finally:
        release.set()
        await asyncio.gather(observer, return_exceptions=True)
        await owner.shutdown()
    other = ExecutionState(tmp_path / "shutdown", 3)
    other.record_received(assignment_args())
    other.record_started()
    other.complete(RuntimeError("finished"))
    shutting_down = WorkerExecution(worker_id="worker", executor=executor, state=other)
    await shutting_down.shutdown()
    assert shutting_down.result_for_registration() is None


async def test_reject_recovery_without_active_run_does_not_fence_next_execution(tmp_path):
    # Regression guard: binding cancel_requested to _ActiveRun prevents stale flags from masking
    # a subsequent assignment's terminal result after an unlaunched delivery was rejected.
    from unittest.mock import AsyncMock

    state = ExecutionState(tmp_path, 7)
    executor = Mock()
    executor.execute = AsyncMock(
        return_value=execution_rpc.CodingResult(session_id="s2", last_message="ok", exit_code=0),
    )
    owner = WorkerExecution(worker_id="worker", executor=executor, state=state)
    first = assignment_args(job_id=10, flow_id=7, assignment_token="tok-1")
    owner.receive(first)
    await owner.reject_recovery(10)

    second = assignment_args(job_id=11, flow_id=7, assignment_token="tok-2")
    owner.receive(second)
    owner.start()
    assert owner._run is not None
    await owner._run.task
    terminal = owner.result_for_registration()
    assert terminal is not None and terminal.job_id == 11 and terminal.assignment_token == "tok-2"
