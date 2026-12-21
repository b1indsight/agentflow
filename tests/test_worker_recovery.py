from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock, call

import pytest

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol import execution
from app.contracts.protocol.common import StopFence, call_header, result_header
from app.contracts.protocol.execution import (
    Failed,
    RecoveryDescriptor,
    execution_call_id,
    terminal_digest,
)
from app.contracts.protocol.messages import InventoryPage
from app.contracts.receipts import ResultInbox
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.recovery import RecoveryAction, RecoveryResult, RecoveryUpdate, decide
from app.domain.models import Job, JobKind, JobState, WorkerStatus, WorkspaceInventory
from tests import wire

NOW = datetime(2026, 1, 1, tzinfo=UTC)
JOB = Job(id=7, flow_id=1, attempt_id=1, kind=JobKind.CODING, state=JobState.RUNNING,
          assigned_worker_id="worker", assignment_token="t7", started_at=NOW)
STARTED = RecoveryDescriptor(job_id=7, assignment_token="t7", state="started", executor_active=True)
RECEIVED = RecoveryDescriptor(job_id=7, assignment_token="t7", state="received")
FAILED = Failed(job_id=7, assignment_token="t7", error="failed")
APPLIED = JOB.model_copy(update={
    "state": JobState.FAILED, "result_applied_at": NOW, "result_digest": terminal_digest(FAILED),
    "result_payload": ResultInbox(source="worker", terminal=FAILED).model_dump(mode="json"),
})


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(ServerCallbacks, "_begin_stop", AsyncMock())
    monkeypatch.setattr(ServerCallbacks, "_send_recovery_rejection", AsyncMock())
    callbacks = ServerCallbacks(
        Mock(), worker_id="worker", register=Mock(), session=Mock(epoch="epoch"),
        database=Mock(), results=Mock(), metrics=Mock(),
    )
    callbacks.routes = Mock()
    callbacks.database.now.return_value = NOW
    callbacks.registration.workers.list_workspaces = Mock(return_value=[])
    callbacks.stops.pending_for_worker = Mock(return_value=[])
    callbacks.jobs.get_job = Mock(return_value=JOB)
    return callbacks


async def test_routes_follow_first_message_order_not_registration_order(server):
    second = JOB.model_copy(update={"id": 8, "flow_id": 2, "assignment_token": "t8"})
    server.jobs.get_job.side_effect = {7: JOB, 8: second}.get
    resume = server.assignments.resume_assignment = Mock(return_value=True)
    batch = await server.recovery.reconcile([
        STARTED, RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed", result_digest="d8"),
    ], final=False)
    assert [e.result for e in batch.entries] == [RecoveryResult.AWAITING_REPORT, RecoveryResult.AWAITING_REPLAY]
    resume.assert_not_called()
    assert not server.matches_current(8, "t8")
    assert set(server.dispatch.flows) == {2}
    with pytest.raises(ProtocolViolation, match="registration digest"):
        server.recovery.synchronize(8, "t8", digest="wrong")
    resume.assert_not_called()
    server.recovery.synchronize(8, "t8", digest="d8")
    server.recovery.synchronize(7, "t7")
    server.recovery.synchronize(7, "t7")
    assert resume.call_args_list == [call(8, "worker", "t8", "epoch"), call(7, "worker", "t7", "epoch")]
    assert list(server.dispatch.executions) == [(8, "t8"), (7, "t7")]
    assert server.routes.expect_reply.call_count == 1
    assert server.routes.expect_reply.call_args.args[0].message_id == execution_call_id(7, "t7")


@pytest.mark.parametrize("pending", [True, False])
async def test_stop_precedes_assignment_lookup_even_for_stale_token(server, pending):
    intent = Mock(job_id=7, assignment_token="t7", request_id="stop")
    server.stops.pending_for_worker.return_value = [intent] if pending else []
    receipt = server.stops.receipt_request = Mock(return_value=intent)
    report = STARTED.model_copy(update={"assignment_token": "old", "stop_request_id": "stop"})
    await server.recovery.reconcile([report], final=False)
    assert receipt.call_args_list == ([] if pending else [call("worker", "stop")])
    server._begin_stop.assert_awaited_once_with(intent)
    server.jobs.get_job.assert_not_called()


@pytest.mark.parametrize(("requeued", "state", "authorized", "reject"), [
    (True, JobState.RUNNING, None, True),
    (False, JobState.RUNNING, None, False),
    (False, JobState.DONE, None, True),
    (False, JobState.FAILED, NOW, False),
])
async def test_received_obeys_atomic_requeue_result(server, requeued, state, authorized, reject):
    server.jobs.get_job.return_value = JOB.model_copy(update={
        "state": state, "started_at": None, "dispatch_authorized_at": authorized,
    })
    requeue = server.assignments.requeue_assignment = Mock(return_value=requeued)
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    await server.recovery.reconcile([RECEIVED], final=True)
    requeue.assert_not_called()
    server.bind(server.routes)
    server.registration.ready = True
    server.database.now.return_value = NOW + timedelta(minutes=1)
    server._dispatch_one = AsyncMock(return_value=False)
    server.register.execute = False
    await server.poll()
    if state is JobState.DONE:
        requeue.assert_not_called()
    else:
        requeue.assert_called_once_with(7, "worker", "t7", "epoch")
    if reject:
        server._send_recovery_rejection.assert_awaited_once_with(7, "unstarted assignment abandoned")
    else:
        server._send_recovery_rejection.assert_not_awaited()


async def test_failed_resume_does_not_restore_route(server):
    server.assignments.resume_assignment = Mock(return_value=False)
    await server.recovery.reconcile([STARTED], final=False)
    with pytest.raises(ProtocolViolation, match="assignment can no longer be resumed"):
        server.recovery.synchronize(7, "t7")
    assert server.recovery.pending()
    assert not server.dispatch.executions
    server.routes.expect_reply.assert_not_called()


@pytest.mark.parametrize("outcome", ["applied", "conflict", "rejected"])
async def test_applied_replay_requires_durable_verification_before_dispatch(server, outcome):
    server.jobs.get_job.return_value = APPLIED
    record = server.assignments.record_assignment_result = Mock(return_value=outcome)
    server.assignments.resume_assignment = Mock()
    report = RecoveryDescriptor(job_id=7, assignment_token="t7", state="failed", result_digest=APPLIED.result_digest)
    await server.recovery.reconcile([report], final=False)
    record.assert_not_called()
    if outcome == "applied":
        server.recovery.synchronize(7, "t7", digest=APPLIED.result_digest)
        assert (7, "t7") in server.dispatch.executions
        server.metrics.replays.inc.assert_called_once_with()
    else:
        with pytest.raises(ProtocolViolation, match="invalid assignment/result identity"):
            server.recovery.synchronize(7, "t7", digest=APPLIED.result_digest)
        assert not server.matches_current(7, "t7")
        server.metrics.replays.inc.assert_not_called()
    assert server.jobs.get_job.call_args_list == [call(7), call(7), call(7)]
    record.assert_called_once_with(7, "worker", "t7", "epoch", FAILED)
    server.assignments.resume_assignment.assert_not_called()
    server.routes.expect_reply.assert_not_called()


@pytest.mark.parametrize(("job", "report", "expected"), [
    (None, STARTED, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB.model_copy(update={"kind": JobKind.SESSION_ARCHIVE}), STARTED, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB.model_copy(update={"assigned_worker_id": "other"}), STARTED, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB, STARTED.model_copy(update={"assignment_token": "old"}), RecoveryAction.REJECT_ASSIGNMENT),
    (APPLIED, RECEIVED.model_copy(update={"result_digest": "other"}), RecoveryAction.REJECT_DIGEST),
    (APPLIED, RECEIVED.model_copy(update={"result_digest": APPLIED.result_digest}), RecoveryAction.REPLAY_APPLIED),
    (APPLIED, RECEIVED, RecoveryAction.REQUEUE),
    (JOB, RECEIVED, RecoveryAction.REQUEUE),
    (JOB, STARTED.model_copy(update={"executor_active": False}), RecoveryAction.RETAIN),
    (JOB, STARTED, RecoveryAction.RESUME),
    (JOB, STARTED.model_copy(update={"state": "succeeded"}), RecoveryAction.REPLAY),
    (JOB, STARTED.model_copy(update={"state": "failed"}), RecoveryAction.REPLAY),
])
def test_recovery_decision(job, report, expected):
    assert decide("worker", report, job) is expected


async def test_inactive_executor_without_stop_retains_assignment(server):
    server.assignments.resume_assignment = Mock()
    report = STARTED.model_copy(update={"executor_active": False})
    await server.recovery.reconcile([report], final=False)
    server.assignments.resume_assignment.assert_not_called()
    server._send_recovery_rejection.assert_not_awaited()
    assert not server.dispatch.executions


async def test_final_page_checks_default_workspace_between_report_and_missing_checks(server):
    server.register.workspace = "a" * 32
    server.session.send = AsyncMock()
    server.registration.workers.worker_ready = Mock()
    last = InventoryPage(inventory=[], recoveries=[STARTED], inventory_complete=True)
    with pytest.raises(ProtocolViolation, match="default inference workspace"):
        await server._handle_inventory_page(last)
    assert server.recovery.pending()[0].report == STARTED
    server.registration.workers.list_workspaces.assert_not_called()
    server.registration.workers.worker_ready.assert_not_called()
    server.session.send.assert_not_awaited()


@pytest.mark.parametrize("requeued", [True, False])
async def test_missing_unstarted_job_waits_full_interval_after_last_page(server, requeued):
    registration = server.registration
    server.register.workspace = "a" * 32
    server.register.inference = None
    registration.workers.report_workspace = Mock(return_value=True)
    registration.workers.list_workspaces.return_value = [workspace(7), workspace(8)]
    server.jobs.get_job.side_effect = {7: JOB, 8: JOB.model_copy(update={"id": 8, "assignment_token": "t8", "started_at": None})}.get
    events = Mock()
    server.assignments.requeue_assignment = events.requeue
    events.requeue.return_value = requeued
    registration.workers.worker_ready = events.ready
    server.assignments.resume_assignment = Mock(return_value=True)

    item = WorkspaceInventory(workspace=server.register.workspace, generation=1, repository="owner/repo", flow_id=1)
    first = InventoryPage(inventory=[item], recoveries=[STARTED], inventory_complete=False)
    server.session.send = AsyncMock()
    await server._handle_inventory_page(first)
    assert not server.session.send.await_args.args[0].ready
    registration.workers.list_workspaces.assert_not_called()
    last = InventoryPage(inventory=[], recoveries=[], inventory_complete=True)
    server.database.now.return_value = NOW + timedelta(minutes=1)
    await server._handle_inventory_page(last)
    assert server.session.send.await_args.args[0].ready
    assert server.jobs.get_job.call_args_list == [call(7), call(8)]
    assert not server.recovery.reconcile_due(server.database.now()).entries
    assert events.mock_calls == [call.ready("worker", "epoch", None)]
    server.recovery.reconcile_due(NOW + timedelta(minutes=2))
    assert events.mock_calls[-1] == call.requeue(8, "worker", "t8", "epoch")
    server._send_recovery_rejection.assert_not_awaited()


def workspace(job_id):
    return Mock(current_job_id=job_id, connection_epoch="epoch", status=WorkerStatus.ONLINE)


async def test_recovery_ledger_settles_each_assignment_independently(server):
    recovery = server.recovery
    jobs = {
        7: JOB,
        8: JOB.model_copy(update={"id": 8, "assignment_token": "t8", "flow_id": 2}),
        9: JOB.model_copy(update={"id": 9, "assignment_token": "t9", "started_at": None,
                                  "dispatch_authorized_at": NOW}),
    }
    server.jobs.get_job.side_effect = jobs.get
    server.registration.workers.list_workspaces.return_value = [workspace(i) for i in jobs]
    server.assignments.resume_assignment = Mock(return_value=True)
    server.assignments.requeue_assignment = Mock(return_value=False)
    ledger = recovery.build_ledger()
    assert {e.job_id for e in ledger.entries} == {7, 8, 9}
    assert all(e.result is RecoveryResult.AWAITING_REPORT for e in recovery.pending())

    failed = Failed(job_id=8, assignment_token="t8", error="failed")
    batch = await recovery.reconcile([
        STARTED, RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed",
                                    result_digest=terminal_digest(failed)),
    ], final=False)
    assert [e.result for e in batch.entries] == [RecoveryResult.AWAITING_REPORT, RecoveryResult.AWAITING_REPLAY]
    final = await recovery.reconcile([], final=True)
    assert [(e.job_id, e.result) for e in final.entries] == [(9, RecoveryResult.RETAINED)]
    assert {e.job_id for e in recovery.pending()} == {7, 8, 9}
    server.bind(server.routes)
    server.registration.ready = True
    server.assignments.heartbeat_assignment = Mock(return_value=True)
    async with server.message_scope(wire.heartbeat_message("epoch", 7, "t7")):
        pass
    assert {e.job_id for e in recovery.pending()} == {8, 9}

    server.assignments.record_assignment_result = Mock(side_effect=["pending", "applied"])
    server.results.apply = AsyncMock()
    server._send = AsyncMock(return_value=True)
    result, accept = wire.terminal_items(failed)
    message = wire.worker_message(result, accept, epoch="epoch")
    await server.on_unmatched_reply(result, message)
    server.results.apply.assert_awaited_once_with(8)
    assert recovery.pending()[0].result is RecoveryResult.AWAITING_RESULT_ACK
    assert not recovery.update(RecoveryUpdate("old", 8, "t8", "result_confirmed")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 8, "old", "result_confirmed")).entries
    jobs[8] = jobs[8].model_copy(update={
        "state": JobState.FAILED, "result_applied_at": NOW, "result_digest": terminal_digest(failed),
        "result_payload": ResultInbox(source="worker", terminal=failed).model_dump(mode="json"),
    })
    await server.on_accept_result(accept, message)
    assert [e.job_id for e in recovery.pending()] == [9]
    assert not recovery.update(RecoveryUpdate("epoch", 8, "t8", "result_confirmed")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 8, "t8", "result_received")).entries

    server.jobs.get_job.reset_mock()
    due = NOW + timedelta(seconds=server.poll_interval)
    assert not recovery.reconcile_due(NOW).entries
    server.jobs.get_job.assert_not_called()
    assert recovery.reconcile_due(due).entries[0].result is RecoveryResult.RETAINED
    assert not recovery.reconcile_due(due).entries
    jobs[9] = jobs[9].model_copy(update={"state": JobState.QUEUED, "assignment_token": None,
                                       "assigned_worker_id": None})
    later = recovery.reconcile_due(due + timedelta(seconds=server.poll_interval))
    assert [(e.job_id, e.result) for e in later.entries] == [(9, RecoveryResult.REQUEUED)]
    assert not recovery.pending()
    assert server.jobs.get_job.call_args_list == [call(9), call(9)]
    server.assignments.requeue_assignment.assert_called_once_with(9, "worker", "t9", "epoch")
    assert server.routes.expect_reply.call_count == 1


@pytest.mark.parametrize("stopping", [False, True])
async def test_late_heartbeat_rechecks_stops_before_binding(server, stopping):
    server.bind(server.routes)
    server.registration.ready = True
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    server.assignments.resume_assignment = Mock(return_value=True)
    server.assignments.heartbeat_assignment = Mock(return_value=True)
    await server.recovery.reconcile([STARTED], final=True)
    checked = server.recovery.reconcile_due(NOW + timedelta(minutes=1))
    assert checked.entries[0].result is RecoveryResult.RETAINED
    server.assignments.resume_assignment.assert_not_called()
    if stopping:
        intent = Mock(job_id=7, assignment_token="t7", request_id="stop", flow_id=1)
        server.stops.pending_for_worker.return_value = [intent]
        server._begin_stop.side_effect = server.dispatch.stopping
    async with server.message_scope(wire.heartbeat_message("epoch", 7, "t7")):
        pass
    if stopping:
        server._begin_stop.assert_awaited_once_with(intent)
        server.assignments.resume_assignment.assert_not_called()
        server.assignments.heartbeat_assignment.assert_not_called()
        assert server.recovery.pending()
    else:
        server.assignments.resume_assignment.assert_called_once_with(7, "worker", "t7", "epoch")
        server.assignments.heartbeat_assignment.assert_called_once_with(7, "worker", "t7", "epoch")
        assert not server.recovery.pending()


async def test_rejection_does_not_settle_live_assignment_or_requeue_it_as_missing(server):
    recovery = server.recovery
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    server.assignments.requeue_assignment = Mock()
    recovery.build_ledger()
    stale = STARTED.model_copy(update={"assignment_token": "old"})
    rejected = await recovery.reconcile([stale], final=False)
    assert rejected.entries[0].result is RecoveryResult.REJECTED
    await recovery.reconcile([], final=True)
    assert [e.assignment_token for e in recovery.pending()] == ["t7"]
    server.assignments.requeue_assignment.assert_not_called()
    server.jobs.get_job.return_value = JOB.model_copy(update={"assignment_token": "new"})
    due = recovery.reconcile_due(NOW + timedelta(seconds=10))
    assert due.entries[0].result is RecoveryResult.SUPERSEDED
    assert not recovery.pending()


async def test_stop_requires_matching_confirmation_even_after_persisted_receipt(server):
    recovery = server.recovery
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    stop = Mock(job_id=7, assignment_token="t7", request_id="stop")
    server.stops.pending_for_worker.return_value = [stop]
    recovery.build_ledger()
    batch = await recovery.reconcile([STARTED], final=False)
    assert batch.entries[0].result is RecoveryResult.AWAITING_STOP_ACK
    server.stops.pending_for_worker.return_value = []
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "stop_confirmed", "other")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed")).entries
    assert recovery.reconcile_due(NOW + timedelta(seconds=5)).entries[0].result is RecoveryResult.AWAITING_STOP_ACK
    confirmed = recovery.update(RecoveryUpdate("epoch", 7, "t7", "stop_confirmed", "stop"))
    assert confirmed.entries[0].result is RecoveryResult.STOP_CONFIRMED
    assert not recovery.pending()


def test_only_completed_outcomes_settle_an_entry():
    assert {result for result in RecoveryResult if result.settled} == {
        RecoveryResult.RESUMED, RecoveryResult.REQUEUED, RecoveryResult.REJECTED,
        RecoveryResult.RESULT_CONFIRMED, RecoveryResult.STOP_CONFIRMED, RecoveryResult.SUPERSEDED, RecoveryResult.RETIRED,
    }


async def test_replayed_result_requires_successful_acceptance_write(server):
    recovery = server.recovery
    server.jobs.get_job.return_value = APPLIED
    server.assignments.record_assignment_result = Mock(return_value="applied")
    server._send = AsyncMock(side_effect=[False, True])
    server.registration.ready = True
    report = RecoveryDescriptor(job_id=7, assignment_token="t7", state="failed", result_digest=APPLIED.result_digest)
    await recovery.reconcile([report], final=False)
    result, accept = wire.terminal_items(FAILED)
    message = wire.worker_message(result, accept, epoch="epoch")
    await server.on_result(result, message)
    await server.on_accept_result(accept, message)
    assert recovery.pending()[0].result is RecoveryResult.AWAITING_RESULT_ACK
    await server.on_accept_result(accept, message)
    assert not recovery.pending()


async def test_replaced_epoch_discards_pending_work_without_rechecking_job(server):
    recovery = server.recovery
    slot = workspace(7)
    server.registration.workers.list_workspaces.return_value = [slot]
    recovery.build_ledger()
    await recovery.reconcile([], final=True)
    slot.connection_epoch = "replacement"
    server.jobs.get_job.reset_mock()
    assert not recovery.reconcile_due(NOW + timedelta(seconds=5)).entries
    assert not recovery.pending()
    server.jobs.get_job.assert_not_called()


@pytest.mark.parametrize("missing", [False, True])
async def test_stop_settles_after_the_last_required_confirmation(server, missing):
    recovery = server.recovery
    fence = StopFence(job_id=7, assignment_token="t7", request_id="stop", flow_id=1)
    stop = Mock(**fence.model_dump(), workspace="a" * 32)
    server.registration.reported_at_registration = Mock(return_value=True)
    stop.fence.return_value = fence
    server.stops.pending_for_worker.return_value = [stop]
    server.stops.confirm = Mock(return_value=True)
    server._send = AsyncMock(side_effect=[False, True])
    recovery.build_ledger()
    server.dispatch.stopping(stop)
    if missing:
        receipt = execution.MissingExecution(**fence.model_dump(), outcome="not_received")
    else:
        receipt = execution.ExecutionStopped(**fence.model_dump(), execution_nonce="owned")
    result = execution.StopResult(
        **result_header(execution.stop_call_id(fence), execution.stop_receipt_id(receipt)),
        method="worker.stop", result=receipt,
    )
    await server.on_stopped(result, wire.worker_message(result, epoch="epoch"))
    if not missing:
        accept = execution.AcceptStop(
            **call_header(execution.accept_stop_id(result.message_id)), method="server.accept_stop",
            arguments=execution.AcceptStopArguments(**fence.model_dump(), receipt_id=result.message_id),
        )
        message = wire.worker_message(accept, epoch="epoch")
        await server.on_accept_stop(accept, message)
        assert recovery.pending()[0].result is RecoveryResult.AWAITING_STOP_ACK
        await server.on_accept_stop(accept, message)
    assert not recovery.pending()


async def test_final_inventory_cannot_reopen_an_early_confirmation(server):
    # A receipt from the prior connection can arrive before the last workspace page.
    recovery = server.recovery
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    recovery.build_ledger()
    recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed"))
    await recovery.reconcile([], final=True)
    assert not recovery.pending()


def test_disconnection_drops_evidence_and_reconnect_rebuilds_from_server(server):
    recovery = server.recovery
    server.registration.workers.list_workspaces.return_value = [workspace(7)]
    server.registration.workers.worker_disconnected = Mock()
    recovery.build_ledger()
    server.on_closed()
    assert not recovery.pending()
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed")).entries
    server.jobs.get_job.return_value = JOB.model_copy(update={"assignment_token": "new"})
    assert [e.assignment_token for e in recovery.build_ledger().entries] == ["new"]


@pytest.mark.parametrize("phase", ["build", "final", "due"])
@pytest.mark.parametrize("cause", ["archive", "control"])
async def test_unstarted_terminal_assignment_needs_no_worker_at_any_phase(server, phase, cause):
    # Inventory can straddle archive or background application of a preparation failure.
    recovery = server.recovery
    slot = workspace(7)
    recovery.workers.list_workspaces.return_value = [slot]
    job = JOB.model_copy(update={"started_at": None})
    if cause == "control":
        job = job.model_copy(update={
            "result_received_at": NOW, "result_digest": terminal_digest(FAILED),
            "result_payload": ResultInbox(source="control", terminal=FAILED).model_dump(mode="json"),
        })
    server.jobs.get_job.return_value = job
    server.assignments.requeue_assignment = Mock(return_value=False)
    if phase != "build":
        recovery.build_ledger()
        if phase == "due":
            await recovery.reconcile([], final=True)
            pending = recovery.reconcile_due(NOW + timedelta(seconds=3))
            assert pending.entries[0].result is RecoveryResult.RETAINED
        slot.current_job_id = None

    server.jobs.get_job.return_value = job.model_copy(update={
        "state": JobState.FAILED, "result_applied_at": NOW if cause == "control" else None,
    })
    if phase == "build":
        # The job may have retired after list_workspaces returned its ID.
        assert not recovery.build_ledger().entries
    elif phase == "final":
        assert (await recovery.reconcile([], final=True)).entries[0].result is RecoveryResult.RETIRED
    else:
        assert recovery.reconcile_due(NOW + timedelta(seconds=6)).entries[0].result is RecoveryResult.RETIRED
    assert not recovery.pending()
    assert not recovery.reconcile_due(NOW + timedelta(seconds=9)).entries


@pytest.mark.parametrize("source", ["worker", "control"])
async def test_released_slot_does_not_confirm_a_started_execution(server, source):
    # Even a committed failure cannot stand in for an executor's exit or a worker acknowledgement.
    recovery = server.recovery
    slot = workspace(7)
    recovery.workers.list_workspaces.return_value = [slot]
    recovery.build_ledger()
    await recovery.reconcile([], final=True)
    slot.current_job_id = None
    server.jobs.get_job.return_value = APPLIED.model_copy(update={
        "result_received_at": NOW,
        "result_payload": ResultInbox(source=source, terminal=FAILED).model_dump(mode="json"),
    })
    recovery.reconcile_due(NOW + timedelta(seconds=3))
    expected = RecoveryResult.AWAITING_RESULT_ACK if source == "worker" else RecoveryResult.RETAINED
    assert recovery.pending()[0].result is expected


@pytest.mark.parametrize("evidence", ["pending_stop", "invalid_digest", "authorized"])
async def test_terminal_state_alone_does_not_retire_an_assignment(server, evidence):
    # The worker may still own the workspace despite a terminal Job or an unreadable receipt.
    recovery = server.recovery
    recovery.workers.list_workspaces.return_value = [workspace(7)]
    job = JOB.model_copy(update={"state": JobState.FAILED, "started_at": None})
    if evidence == "pending_stop":
        server.stops.pending_for_worker.return_value = [Mock(job_id=7, assignment_token="t7", request_id="stop")]
    elif evidence == "invalid_digest":
        job = job.model_copy(update={
            "result_received_at": NOW, "result_applied_at": NOW, "result_digest": "mismatch",
            "result_payload": ResultInbox(source="control", terminal=FAILED).model_dump(mode="json"),
        })
    else:
        job = job.model_copy(update={"dispatch_authorized_at": NOW})
    server.jobs.get_job.return_value = job
    server.assignments.requeue_assignment = Mock(return_value=False)
    assert len(recovery.build_ledger().entries) == 1
    await recovery.reconcile([], final=True)
    recovery.reconcile_due(NOW + timedelta(seconds=3))
    expected = RecoveryResult.AWAITING_STOP_ACK if evidence == "pending_stop" else RecoveryResult.RETAINED
    assert recovery.pending()[0].result is expected
