from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock, call

import pytest

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol import execution
from app.contracts.protocol.common import (
    MAX_PAYLOAD_ITEMS,
    StopArguments,
    ValidationErrorResult,
    call_header,
    result_header,
)
from app.contracts.protocol.execution import (
    Failed,
    RecoveryDescriptor,
    execution_call_id,
    terminal_digest,
)
from app.contracts.protocol.messages import InventoryPage
from app.contracts.receipts import ResultInbox
from app.contracts.result_models import ResultPending
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.recovery import RecoveryAction, RecoveryResult, RecoveryUpdate, decide
from app.controler.workflow.preparation import ExecutionInputs
from app.domain.models import Job, JobKind, JobState, WorkerStatus, WorkspaceInventory
from app.persistence.stops import StopIntent
from tests import wire
from tests.worker_fixtures import bind_recovered_job

NOW = datetime(2026, 1, 1, tzinfo=UTC)
JOB = Job(trace_id="1" * 32, id=7, flow_id=1, attempt_id=1, kind=JobKind.CODING, state=JobState.RUNNING,
          assigned_worker_id="worker", assignment_token="t7", started_at=NOW)
STARTED = RecoveryDescriptor(job_id=7, assignment_token="t7", state="started", executor_active=True)
RECEIVED = RecoveryDescriptor(job_id=7, assignment_token="t7", state="received")
FAILED = Failed(job_id=7, assignment_token="t7", error="failed")
APPLIED = JOB.model_copy(update={
    "state": JobState.FAILED, "result_applied_at": NOW, "result_digest": terminal_digest(FAILED),
    "result_payload": ResultInbox(source="worker", terminal=FAILED).model_dump(mode="json"),
})
DUE = NOW + timedelta(seconds=2)
REPLAY = RecoveryDescriptor(job_id=7, assignment_token="t7", state="failed", result_digest=APPLIED.result_digest)


@pytest.mark.parametrize(("job", "report", "expected"), [
    (None, STARTED, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB.model_copy(update={"kind": JobKind.ATTEMPT_ARCHIVE}), STARTED, RecoveryAction.REJECT_ASSIGNMENT),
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


def test_only_completed_outcomes_settle_an_entry():
    assert {result for result in RecoveryResult if result.settled} == {
        RecoveryResult.RESUMED, RecoveryResult.REQUEUED, RecoveryResult.REJECTED,
        RecoveryResult.RESULT_CONFIRMED, RecoveryResult.STOP_CONFIRMED, RecoveryResult.SUPERSEDED, RecoveryResult.RETIRED,
    }


def workspace(job_id):
    return Mock(repository="owner/repo", current_job_id=job_id, connection_epoch="epoch", status=WorkerStatus.ONLINE)


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(ServerCallbacks, "_begin_stop", AsyncMock())
    monkeypatch.setattr(ServerCallbacks, "_send_recovery_rejection", AsyncMock())
    callbacks = ServerCallbacks(
        Mock(), worker_id="worker", register=Mock(workspace="a" * 32, inference=None, execute=False),
        session=Mock(epoch="epoch", closed=False, send=AsyncMock(), send_payload=AsyncMock(return_value=True)),
        database=Mock(), results=Mock(apply=AsyncMock()), metrics=Mock(), poll_interval=2,
    )
    callbacks.bind(Mock())
    callbacks.database.now.return_value = NOW
    workers = callbacks.registration.workers
    workers.list_workspaces = Mock(return_value=[workspace(7)])
    workers.worker_ready = Mock(return_value=True)
    workers.report_inventory = Mock()
    workers.worker_disconnected = Mock()
    callbacks.stops.pending_for_worker = Mock(return_value=[])
    callbacks.jobs.get_job = Mock(return_value=JOB)
    callbacks.assignments.resume_assignment = Mock(return_value=True)
    callbacks.assignments.heartbeat_assignment = Mock(return_value=True)
    callbacks.assignments.requeue_assignment = Mock(return_value=False)
    callbacks.assignments.record_assignment_result = Mock()
    return callbacks


async def test_final_page_checks_default_workspace_between_report_and_missing_checks(server):
    last = InventoryPage(inventory=[], recoveries=[STARTED], inventory_complete=True)
    with pytest.raises(ProtocolViolation, match="default inference workspace"):
        await server._handle_inventory_page(last)
    assert server.recovery.pending()[0].report == STARTED
    server.registration.workers.list_workspaces.assert_not_called()
    server.registration.workers.worker_ready.assert_not_called()
    server.session.send.assert_not_awaited()


async def test_default_slot_with_pending_result_never_requires_journal_replay(server):
    slot = workspace(7)
    slot.repository = None
    server.recovery.workers.list_workspaces.return_value = [slot]
    assert not server.recovery.build_ledger().entries
    assert not (await server.recovery.reconcile([], final=True)).entries
    server.jobs.get_job.assert_not_called()


async def test_slow_inventory_delays_missing_job_requeue_until_after_ready(server):
    server.assignments.requeue_assignment.return_value = True
    item = WorkspaceInventory(workspace=server.register.workspace, generation=1, repository="owner/repo", flow_id=1)
    inactive = STARTED.model_copy(update={"job_id": 8, "assignment_token": "t8", "executor_active": False})
    server.jobs.get_job.side_effect = {
        7: JOB.model_copy(update={"started_at": None}),
        8: JOB.model_copy(update={"id": 8, "assignment_token": "t8"}),
    }.get
    await server._handle_inventory_page(InventoryPage(inventory=[item], recoveries=[inactive], inventory_complete=False))
    assert not server.session.send.await_args.args[0].ready
    server.registration.workers.list_workspaces.assert_not_called()

    server.database.now.return_value = DUE
    await server._handle_inventory_page(InventoryPage(inventory=[], recoveries=[], inventory_complete=True))
    assert server.session.send.await_args.args[0].ready
    assert not server.recovery.reconcile_due(DUE).entries
    server.assignments.requeue_assignment.assert_not_called()
    due = server.recovery.reconcile_due(DUE + server.recovery.interval)
    assert {e.job_id: e.result for e in due.entries} == {7: RecoveryResult.REQUEUED, 8: RecoveryResult.RETAINED}
    server.assignments.resume_assignment.assert_not_called()
    assert not server.dispatch.executions()
    server.assignments.requeue_assignment.assert_called_once_with(7, "worker", "t7", "epoch")
    server._send_recovery_rejection.assert_not_awaited()


@pytest.mark.parametrize(("state", "requeued", "reject"), [
    (JobState.RUNNING, True, True),
    (JobState.RUNNING, False, False),
    (JobState.DONE, False, True),
    (JobState.FAILED, False, False),
])
async def test_received_rejected_only_after_safe_release(server, state, requeued, reject):
    server.jobs.get_job.return_value = JOB.model_copy(update={
        "state": state, "started_at": None, "dispatch_authorized_at": NOW if state is JobState.FAILED else None,
    })
    requeue = server.assignments.requeue_assignment
    requeue.return_value = requeued
    await server.recovery.reconcile([RECEIVED], final=True)
    requeue.assert_not_called()
    server.registration.ready = True
    server.database.now.return_value = DUE
    server._dispatch_one = AsyncMock(return_value=False)
    await server.poll()
    assert requeue.call_args_list == ([] if state is JobState.DONE else [call(7, "worker", "t7", "epoch")])
    assert server._send_recovery_rejection.await_args_list == (
        [call(7, "unstarted assignment abandoned")] if reject else []
    )


async def test_recovery_ledger_settles_each_assignment_independently(server):
    recovery = server.recovery
    jobs = {
        7: JOB,
        8: JOB.model_copy(update={"id": 8, "assignment_token": "t8", "flow_id": 2}),
        9: JOB.model_copy(update={"id": 9, "assignment_token": "t9", "started_at": None, "dispatch_authorized_at": NOW}),
    }
    server.jobs.get_job.side_effect = jobs.get
    recovery.workers.list_workspaces.return_value = [workspace(i) for i in jobs]
    assert {e.job_id for e in recovery.build_ledger().entries} == {7, 8, 9}
    failed = Failed(job_id=8, assignment_token="t8", error="failed")
    report = RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed", result_digest=terminal_digest(failed))
    batch = await recovery.reconcile([STARTED, report], final=True)
    assert [e.result for e in batch.entries] == [
        RecoveryResult.AWAITING_REPORT, RecoveryResult.AWAITING_REPLAY, RecoveryResult.RETAINED,
    ]
    assert server.occupied_flows() == {("worker", "epoch", 1), ("worker", "epoch", 2)}
    assert not server.matches_current(7, "t7")
    assert not server.matches_current(8, "t8")
    server.registration.ready = True
    with pytest.raises(ProtocolViolation, match="registration digest"):
        recovery.synchronize(8, "t8", digest="wrong")
    server.assignments.resume_assignment.assert_not_called()

    # The terminal payload can arrive before the first job's heartbeat.
    server.assignments.record_assignment_result.side_effect = ["pending", "applied"]
    result, accept = wire.terminal_items(failed)
    message = wire.worker_message(result, accept, epoch="epoch")
    await server.on_unmatched_reply(result, message)
    server.results.apply.assert_awaited_once_with(8)
    assert not recovery.update(RecoveryUpdate("old", 8, "t8", "result_confirmed")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 8, "old", "result_confirmed")).entries
    async with server.message_scope(wire.heartbeat_message("epoch", 7, "t7")):
        pass
    recovery.synchronize(7, "t7")
    assert server.assignments.resume_assignment.call_args_list == [
        call(8, "worker", "t8", "epoch"), call(7, "worker", "t7", "epoch"),
    ]
    assert server.matches_current(7, "t7") and server.matches_current(8, "t8")
    assert server.routes.expect_reply.call_count == 1
    assert server.routes.expect_reply.call_args.args[0].message_id == execution_call_id(7, "t7")
    assert [(e.job_id, e.result) for e in recovery.pending()] == [
        (8, RecoveryResult.AWAITING_RESULT_ACK), (9, RecoveryResult.RETAINED),
    ]
    jobs[8] = jobs[8].model_copy(update={
        "state": JobState.FAILED, "result_applied_at": NOW, "result_digest": terminal_digest(failed),
        "result_payload": ResultInbox(source="worker", terminal=failed).model_dump(mode="json"),
    })
    server._send = AsyncMock(return_value=True)
    await server.on_accept_result(accept, message)
    assert [e.job_id for e in recovery.pending()] == [9]
    assert not recovery.update(RecoveryUpdate("epoch", 8, "t8", "result_confirmed")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 8, "t8", "result_received")).entries

    server.jobs.get_job.reset_mock()
    assert not recovery.reconcile_due(NOW).entries
    assert recovery.reconcile_due(DUE).entries[0].result is RecoveryResult.RETAINED
    assert not recovery.reconcile_due(DUE).entries
    jobs[9] = jobs[9].model_copy(update={"state": JobState.QUEUED, "assignment_token": None})
    assert recovery.reconcile_due(DUE + recovery.interval).entries[0].result is RecoveryResult.REQUEUED
    assert not recovery.pending()
    assert server.jobs.get_job.call_args_list == [call(9), call(9)]
    server.assignments.requeue_assignment.assert_called_once_with(9, "worker", "t9", "epoch")


@pytest.mark.parametrize("outcome", ["conflict", "rejected"])
async def test_replay_requires_durable_verification(server, outcome):
    server.jobs.get_job.return_value = APPLIED
    record = server.assignments.record_assignment_result
    record.return_value = outcome
    await server.recovery.reconcile([REPLAY], final=False)
    record.assert_not_called()
    with pytest.raises(ProtocolViolation, match="invalid assignment/result identity"):
        server.recovery.synchronize(7, "t7", digest=APPLIED.result_digest)
    record.assert_called_once_with(7, "worker", "t7", "epoch", FAILED)
    server.assignments.resume_assignment.assert_not_called()
    server.routes.expect_reply.assert_not_called()
    assert not server.matches_current(7, "t7")
    server.metrics.replays.inc.assert_not_called()


async def test_applied_result_waits_for_successful_ack_without_resuming(server, job_events):
    server.jobs.get_job.return_value = APPLIED
    server.assignments.record_assignment_result.return_value = "applied"
    server.session.send_payload.side_effect = [False, True]
    server.registration.ready = True
    await server.recovery.reconcile([REPLAY], final=False)
    result, accept = wire.terminal_items(FAILED)
    message = wire.worker_message(result, accept, epoch="epoch")
    await server.on_result(result, message)
    replay, = job_events
    assert replay["event"] == "job_result_replayed"
    assert (replay["trace_id"], replay["attempt_id"], replay["job_id"]) == (APPLIED.trace_id, APPLIED.attempt_id, 7)
    server.metrics.replays.inc.assert_called_once_with()
    server.assignments.resume_assignment.assert_not_called()
    server.routes.expect_reply.assert_not_called()
    server.results.apply.assert_not_awaited()
    await server.on_accept_result(accept, message)
    assert server.matches_current(7, "t7")
    assert server.recovery.pending()[0].result is RecoveryResult.AWAITING_RESULT_ACK
    await server.on_accept_result(accept, message)
    assert not server.recovery.pending()


@pytest.mark.parametrize("receipt", ["applied", "conflict"])
async def test_late_replay_uses_original_job_after_recovery_retires(server, job_events, receipt):
    # A newer Attempt owns the dispatch slot when the old worker result arrives again.
    server.registration.ready = True
    server.jobs.get_job.return_value = APPLIED
    server.assignments.record_assignment_result.return_value = receipt
    bind_recovered_job(server, JOB.model_copy(update={"id": 8, "attempt_id": 2, "assignment_token": "t8"}))
    result, _ = wire.terminal_items(FAILED)
    message = wire.worker_message(result, epoch="epoch")
    if receipt == "conflict":
        with pytest.raises(ProtocolViolation, match="conflicts with persisted assignment facts"):
            await server.on_unmatched_reply(result, message)
        assert not job_events
        server.metrics.replays.inc.assert_not_called()
    else:
        await server.on_unmatched_reply(result, message)
        replay, = job_events
        assert replay["event"] == "job_result_replayed"
        assert (replay["trace_id"], replay["attempt_id"], replay["job_id"]) == (APPLIED.trace_id, APPLIED.attempt_id, 7)
        server.metrics.replays.inc.assert_called_once_with()
    assert server.matches_current(8, "t8")
    server.results.apply.assert_not_awaited()


async def test_live_reservation_blocks_inference_until_superseded(server):
    server.registration.ready = True
    server._dispatch_one = AsyncMock(return_value=False)
    await server.recovery.reconcile([STARTED], final=True)
    await server.poll()
    assert server.blocked_ask_flows() == {("worker", "epoch", 1)}
    server.session.set_receive_timeout.assert_called_with(server.heartbeat_timeout)
    assert not server.matches_current(7, "t7")
    server.assignments.resume_assignment.assert_not_called()

    # Still reserved if the heartbeat is late. Changing the token retires only the old claim.
    assert server.recovery.reconcile_due(DUE).entries[0].result is RecoveryResult.RETAINED
    assert server.blocked_ask_flows() == {("worker", "epoch", 1)}
    server.jobs.get_job.return_value = JOB.model_copy(update={"assignment_token": "replacement"})
    assert server.recovery.reconcile_due(DUE + server.recovery.interval).entries[0].result is RecoveryResult.SUPERSEDED
    assert not server.occupied_flows()


async def test_failed_resume_does_not_restore_route(server):
    server.assignments.resume_assignment.return_value = False
    await server.recovery.reconcile([STARTED], final=False)
    with pytest.raises(ProtocolViolation, match="assignment can no longer be resumed"):
        server.recovery.synchronize(7, "t7")
    assert server.recovery.pending()
    assert not server.matches_current(7, "t7")
    server.routes.expect_reply.assert_not_called()


async def test_rejection_does_not_settle_live_assignment_or_requeue_it_as_missing(server):
    recovery = server.recovery
    recovery.build_ledger()
    stale = STARTED.model_copy(update={"assignment_token": "old"})
    rejected = await recovery.reconcile([stale], final=False)
    assert rejected.entries[0].result is RecoveryResult.REJECTED
    await recovery.reconcile([], final=True)
    assert [e.assignment_token for e in recovery.pending()] == ["t7"]
    server.assignments.requeue_assignment.assert_not_called()
    server.jobs.get_job.return_value = JOB.model_copy(update={"assignment_token": "new"})
    due = recovery.reconcile_due(DUE)
    assert due.entries[0].result is RecoveryResult.SUPERSEDED
    assert not recovery.pending()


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


@pytest.mark.parametrize("stopping", [False, True])
async def test_late_heartbeat_rechecks_stops_before_binding(server, stopping):
    server.registration.ready = True
    await server.recovery.reconcile([STARTED], final=True)
    assert server.recovery.reconcile_due(DUE).entries[0].result is RecoveryResult.RETAINED
    server.assignments.resume_assignment.assert_not_called()
    if stopping:
        intent = Mock(job_id=7, assignment_token="t7", request_id="stop", flow_id=1)
        server.stops.pending_for_worker.return_value = [intent]
        server._begin_stop.side_effect = lambda stop: server.dispatch.ensure(1, 7, "t7").stopping(stop)
    async with server.message_scope(wire.heartbeat_message("epoch", 7, "t7")):
        pass
    calls = [] if stopping else [call(7, "worker", "t7", "epoch")]
    assert server.assignments.resume_assignment.call_args_list == calls
    assert server.assignments.heartbeat_assignment.call_args_list == calls
    assert server._begin_stop.await_count == int(stopping)
    assert bool(server.recovery.pending()) is stopping


@pytest.mark.parametrize("missing", [False, True])
async def test_stop_settles_after_the_last_required_confirmation(server, missing):
    recovery = server.recovery
    fence = StopArguments(job_id=7, assignment_token="t7", request_id="stop", flow_id=1)
    stop = Mock(**fence.model_dump(), workspace="a" * 32)
    server.registration.reported_at_registration = Mock(return_value=True)
    stop.fence.return_value = fence
    server.stops.pending_for_worker.return_value = [stop]
    server.stops.confirm = Mock(return_value=True)
    server.session.send_payload.side_effect = [False, True]
    server.jobs.get_job.return_value = JOB.model_copy(update={"state": JobState.FAILED, "started_at": None})
    assert recovery.build_ledger().entries[0].result is RecoveryResult.AWAITING_STOP_ACK
    await recovery.reconcile([STARTED], final=True)
    server.stops.pending_for_worker.return_value = []
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "stop_confirmed", "other")).entries
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed")).entries
    assert recovery.reconcile_due(DUE).entries[0].result is RecoveryResult.AWAITING_STOP_ACK
    server.dispatch.ensure(1, 7, "t7").stopping(stop)
    if missing:
        receipt = execution.MissingExecution(**fence.model_dump(), outcome="not_received")
    else:
        receipt = execution.ExecutionStopped(**fence.model_dump(), execution_nonce="owned")
    result = wire.stop_result(receipt)
    await server.on_stopped(result, wire.worker_message(result, epoch="epoch"))
    if not missing:
        accept = wire.accept_stop(fence, result)
        message = wire.worker_message(accept, epoch="epoch")
        await server.on_accept_stop(accept, message)
        assert recovery.pending()[0].result is RecoveryResult.AWAITING_STOP_ACK
        await server.on_accept_stop(accept, message)
    assert not recovery.pending()
    assert not server.dispatch.executions() and not server.dispatch.entries(1)
    # The old confirmed receipt can arrive again after the same key has been rebound.
    if not missing:
        # Force the retry through durable receipt validation instead of cached StopAccepted.
        server.session.send_payload.side_effect = None
        for i in range(MAX_PAYLOAD_ITEMS * 2):
            await server._send(execution.AcceptResultResponse(
                **result_header(call_header()["message_id"]), method="server.accept_result",
                result=execution.ResultAcceptance(job_id=i + 8, assignment_token="other", state="done"),
            ))
        assert not server.replies.confirmed_stop(7, "t7")
    replacement = bind_recovered_job(server, JOB)
    stop.state = "confirmed"
    server.stops.receipt_request = Mock(return_value=stop)
    server.routes.forget_reply.reset_mock()
    await server.on_stopped(result, wire.worker_message(result, epoch="epoch"))
    if not missing:
        wrong = accept.model_copy(update={"arguments": accept.arguments.model_copy(update={"flow_id": 2})})
        with pytest.raises(ProtocolViolation, match="conflicts with persisted facts"):
            await server.on_accept_stop(wrong, wire.worker_message(wrong, epoch="epoch"))
        server.session.send_payload.side_effect = [False, True]
        await server.on_accept_stop(accept, message)
        await server.on_accept_stop(accept, message)
        assert server.session.send_payload.await_args.args[0].result == fence
    assert server.dispatch.entries(1) == (replacement,)
    assert server.dispatch.get(7, "t7") is replacement and replacement.stop is None
    server.routes.forget_reply.assert_not_called()


@pytest.mark.parametrize("closed", [False, True])
async def test_connection_loss_discards_old_evidence(server, closed):
    recovery = server.recovery
    recovery.build_ledger()
    if closed:
        server.on_closed()
    else:
        recovery.workers.list_workspaces.return_value[0].connection_epoch = "replacement"
        server.jobs.get_job.reset_mock()
        assert not recovery.reconcile_due(DUE).entries
        server.jobs.get_job.assert_not_called()
    assert not recovery.pending()
    assert not recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed")).entries
    recovery.workers.list_workspaces.return_value = [workspace(7)]
    server.jobs.get_job.return_value = JOB.model_copy(update={"assignment_token": "new"})
    assert [e.assignment_token for e in recovery.build_ledger().entries] == ["new"]


async def test_final_inventory_cannot_reopen_an_early_confirmation(server):
    recovery = server.recovery
    recovery.build_ledger()
    recovery.update(RecoveryUpdate("epoch", 7, "t7", "result_confirmed"))
    await recovery.reconcile([], final=True)
    assert not recovery.pending()


def failure(source, **changes):
    return APPLIED.model_copy(update={
        "result_received_at": NOW,
        "result_payload": ResultInbox(source=source, terminal=FAILED).model_dump(mode="json"),
        **changes,
    })


@pytest.mark.parametrize("job", [
    JOB.model_copy(update={"started_at": None, "state": JobState.FAILED}),
    failure("control", started_at=None),
], ids=["archived", "controller-failure"])
async def test_retirement_before_or_during_inventory_and_at_recheck(server, job):
    recovery = server.recovery
    server.jobs.get_job.return_value = job
    assert not recovery.build_ledger().entries

    server.jobs.get_job.return_value = JOB.model_copy(update={"started_at": None})
    recovery.build_ledger()
    server.jobs.get_job.return_value = job
    slot = recovery.workers.list_workspaces.return_value[0]
    slot.current_job_id = None
    assert (await recovery.reconcile([], final=True)).entries[0].result is RecoveryResult.RETIRED
    slot.current_job_id = 7

    server.jobs.get_job.return_value = JOB.model_copy(update={"started_at": None})
    recovery.build_ledger()
    await recovery.reconcile([], final=True)
    slot.current_job_id = None
    server.jobs.get_job.return_value = job
    assert recovery.reconcile_due(DUE).entries[0].result is RecoveryResult.RETIRED
    assert not recovery.pending()


@pytest.mark.parametrize(("job", "expected"), [
    (failure("worker"), RecoveryResult.AWAITING_RESULT_ACK),
    (failure("control"), RecoveryResult.RETAINED),
    (failure("control", started_at=None, result_digest="invalid"), RecoveryResult.RETAINED),
    (JOB.model_copy(update={"started_at": None, "state": JobState.FAILED, "dispatch_authorized_at": NOW}),
     RecoveryResult.RETAINED),
])
async def test_terminal_state_without_exit_proof_remains_pending(server, job, expected):
    server.jobs.get_job.return_value = job
    recovery = server.recovery
    assert recovery.build_ledger().entries
    await recovery.reconcile([], final=True)
    recovery.workers.list_workspaces.return_value[0].current_job_id = None
    recovery.reconcile_due(DUE)
    assert recovery.pending()[0].result is expected


@pytest.mark.parametrize("during", ["apply", "send"])
@pytest.mark.parametrize("change", ["stop", "replace"])
async def test_result_confirmation_rechecks_execution_after_wait(server, during, change):
    # Poll can register a stop or replace a route while application or the socket write waits.
    server.jobs.get_job.return_value = APPLIED if during == "send" else APPLIED.model_copy(
        update={"result_applied_at": None, "state": JobState.RUNNING}
    )
    server.registration.ready = True
    await server.recovery.reconcile([REPLAY], final=False)
    entry = bind_recovered_job(server, JOB)
    stop = Mock(job_id=7, flow_id=1, assignment_token="t7", request_id="stop")
    _, accept = wire.terminal_items(FAILED)

    async def interrupt(_):
        server.jobs.get_job.return_value = APPLIED
        if change == "stop":
            entry.stopping(stop)
            server.recovery.update(RecoveryUpdate("epoch", 7, "t7", "stopping", "stop"))
        else:
            assert server.dispatch.remove(1, entry)
            bind_recovered_job(server, JOB)
        return True

    server.session.send_payload.side_effect = interrupt if during == "send" else None
    if during == "apply":
        server.results.apply.side_effect = interrupt
    await server.on_accept_result(accept, wire.worker_message(accept, epoch="epoch"))
    assert server.session.send_payload.await_count == int(during == "send")
    assert server.recovery.pending()
    current, = server.dispatch.entries(1)
    assert server.dispatch.get(7, "t7") is current
    if change == "stop":
        assert current is entry and entry.stop is stop
        assert entry.job is (None if during == "send" else JOB)
    else:
        assert current is not entry and current.job is JOB
        assert not server.dispatch.remove(1, entry)
        assert server.dispatch.get(7, "t7") is current
    if during == "send" and change == "stop":
        server.routes.forget_reply.assert_called_once_with(execution_call_id(7, "t7"))
    else:
        server.routes.forget_reply.assert_not_called()


@pytest.mark.parametrize("change", ["replace", "new_stop", "disconnect", "exception"])
async def test_stop_confirmation_does_not_release_changed_execution(server, change):
    # A late write completion must not consume another request or its reply route.
    fence = StopArguments(job_id=7, assignment_token="t7", request_id="stop", flow_id=1)
    stop = Mock(**fence.model_dump())
    stop.fence.return_value = fence
    entry = bind_recovered_job(server, JOB)
    entry.stopping(stop)
    server.stops.confirm = Mock(return_value=True)
    receipt = execution.ExecutionStopped(**fence.model_dump(), execution_nonce="owned")
    result = wire.stop_result(receipt)
    await server.on_stopped(result, wire.worker_message(result, epoch="epoch"))
    accept = wire.accept_stop(fence, result)
    message = wire.worker_message(accept, epoch="epoch")

    async def write(_):
        if change == "replace":
            assert server.dispatch.remove(1, entry)
            bind_recovered_job(server, JOB)
        elif change == "new_stop":
            entry.stopping(Mock(job_id=7, flow_id=1, assignment_token="t7", request_id="new"))
        elif change == "disconnect":
            server.session.closed = True
        else:
            raise ConnectionError("response lost")
        return True

    server.session.send_payload.side_effect = write
    if change == "exception":
        with pytest.raises(ConnectionError):
            await server.on_accept_stop(accept, message)
    else:
        await server.on_accept_stop(accept, message)
    server.routes.forget_reply.assert_not_called()
    current, = server.dispatch.entries(1)
    assert server.dispatch.get(7, "t7") is current
    if change == "new_stop":
        assert current.stop.request_id == "new" and current.receipt is None
    if change == "exception":
        assert current.receipt is result
        server.session.send_payload.side_effect = None
        await server.on_accept_stop(accept, message)
        assert not server.dispatch.entries(1) and not server.dispatch.executions()


@pytest.mark.parametrize("retired", [True, False])
async def test_expired_dispatch_only_discards_retired_claim(server, retired):
    # Authorization can expire while prepared inputs wait behind another Flow head.
    args = wire.assignment_args(job_id=7, flow_id=1, attempt_id=1, assignment_token="t7")
    server.enqueue_job(JOB, ExecutionInputs(args.task, args.secret, args.model, args.effort))
    server.assignments.authorize_dispatch = Mock(return_value=None)
    server.coordinator.claim_retired.return_value = retired
    if retired:
        assert not await server._dispatch_one()
        server.session.wake.assert_called_once()
        assert not server.dispatch.entries(1)
    else:
        with pytest.raises(ProtocolViolation, match="before dispatch authorization"):
            await server._dispatch_one()
        assert server.waiting_jobs() == (JOB,)
    server.assignments.authorize_dispatch.assert_called_once_with(7, "worker", "t7", "epoch")
    server.routes.expect_reply.assert_not_called()
    server.session.send_payload.assert_not_awaited()


@pytest.mark.parametrize("accepted", [True, False])
async def test_started_notifies_workflow_only_after_committing_once(server, accepted):
    # A stale or duplicate Started must never generate a second Workflow transition.
    entry = bind_recovered_job(server, JOB)
    entry.dispatched()
    server.assignments.start_assignment = Mock(return_value=accepted)
    item = wire.started_item(7, "t7")
    message = wire.worker_message(item, epoch="epoch")
    if accepted:
        await server.on_started(item, message)
        server.coordinator.mark_started.assert_called_once_with(JOB, "worker")
        assert not entry.awaiting_start
    with pytest.raises(ProtocolViolation):
        await server.on_started(item, message)
    server.assignments.start_assignment.assert_called_once_with(7, 1, "worker", "t7", "epoch")
    if not accepted:
        server.coordinator.mark_started.assert_not_called()
        assert entry.awaiting_start


@pytest.fixture
def rejected_execution(server):
    entry = bind_recovered_job(server, JOB)
    entry.dispatched()
    server.assignments.reject_assignment = Mock(return_value=True)
    error = ValidationErrorResult(
        **result_header(execution_call_id(7, "t7")), method="worker.execute",
        error={"code": "validation_error", "message": "message payload failed validation"},
    )
    return entry, error


@pytest.mark.parametrize("change", ["stop", "replace", "none"])
async def test_rejected_assignment_releases_only_original_job_after_commit(server, rejected_execution, change):
    # Result application yields while the connection can acquire a stop or a replacement.
    entry, error = rejected_execution

    async def commit(_):
        assert server.dispatch.get(7, "t7") is entry
        server.routes.forget_reply.assert_not_called()
        if change == "stop":
            entry.stopping(Mock(job_id=7, flow_id=1, assignment_token="t7", request_id="stop"))
        elif change == "replace":
            assert server.dispatch.remove(1, entry)
            bind_recovered_job(server, JOB)
        server.jobs.get_job.return_value = APPLIED

    server.results.apply.side_effect = commit
    await server.on_error(error, wire.worker_message(error, epoch="epoch"))
    if change == "replace":
        server.routes.forget_reply.assert_not_called()
        assert server.matches_current(7, "t7") and server.dispatch.get(7, "t7") is not entry
    else:
        server.routes.forget_reply.assert_called_once_with(error.reply_to)
        if change == "stop":
            assert server.dispatch.entries(1) == (entry,) and entry.stop is not None
            assert entry.job is None and not entry.awaiting_start
        else:
            assert not server.dispatch.entries(1) and not server.dispatch.executions()


@pytest.mark.parametrize("change", ["pending", "closed", "worker", "token"])
async def test_rejection_retains_execution_when_commit_or_identity_is_lost(server, rejected_execution, change):
    # The old connection can finish applying the failure after a replacement takes ownership.
    entry, error = rejected_execution

    async def apply(_):
        server.session.closed = change == "closed"
        updates = {
            "pending": {"result_applied_at": None},
            "worker": {"assigned_worker_id": "other"},
            "token": {"assignment_token": "next"},
        }
        server.jobs.get_job.return_value = APPLIED.model_copy(update=updates.get(change, {}))

    server.results.apply.side_effect = apply
    with pytest.raises(ResultPending if change == "pending" else ProtocolViolation):
        await server.on_error(error, wire.worker_message(error, epoch="epoch"))
    assert server.dispatch.get(7, "t7") is entry and entry.awaiting_start
    server.routes.forget_reply.assert_not_called()


async def test_rejection_keeps_existing_stop_blocked(server, rejected_execution):
    # Even a worker that rejected the payload must supply separate stop evidence.
    entry, error = rejected_execution
    intent = Mock(job_id=7, flow_id=1, assignment_token="t7", request_id="stop")
    entry.stopping(intent)
    await server.on_error(error, wire.worker_message(error, epoch="epoch"))
    server.assignments.reject_assignment.assert_not_called()
    server._begin_stop.assert_not_awaited()
    server.routes.forget_reply.assert_not_called()
    assert server.dispatch.get(7, "t7") is entry and entry.stop is intent


@pytest.mark.parametrize("cancelled", [True, False])
async def test_rejection_rechecks_pending_stop_on_failed_write(server, rejected_execution, cancelled):
    # Cancellation can win the database lock before its stop reaches this connection.
    entry, error = rejected_execution
    server.assignments.reject_assignment.return_value = False
    message = wire.worker_message(error, epoch="epoch")
    if cancelled:
        intent = Mock(spec=StopIntent, job_id=7)
        server.stops.pending_for_worker.return_value = [Mock(job_id=8), intent]
        await server.on_error(error, message)
        server._begin_stop.assert_awaited_once_with(intent)
    else:
        with pytest.raises(ProtocolViolation, match="rejection fence expired"):
            await server.on_error(error, message)
        server._begin_stop.assert_not_awaited()
    server.results.apply.assert_not_awaited()
    server.routes.forget_reply.assert_not_called()
    assert server.dispatch.get(7, "t7") is entry
