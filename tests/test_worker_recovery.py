from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call

import pytest

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.execution import (
    Failed,
    RecoveryDescriptor,
    execution_call_id,
    terminal_digest,
)
from app.contracts.receipts import ResultInbox
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.recovery import RecoveryAction, decide
from app.domain.models import Job, JobKind, JobState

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
    callbacks.stops.pending_for_worker = Mock(return_value=[])
    callbacks.jobs.get_job = Mock(return_value=JOB)
    return callbacks


async def test_registration_restores_routes_in_report_order(server):
    second = JOB.model_copy(update={"id": 8, "flow_id": 2, "assignment_token": "t8"})
    server.jobs.get_job.side_effect = [JOB, second]
    resume = server.assignments.resume_assignment = Mock(return_value=True)
    decisions = await server.registration.reconcile([
        STARTED, RecoveryDescriptor(job_id=8, assignment_token="t8", state="failed", result_digest="d8"),
    ])
    assert [(d.job_id, d.action) for d in decisions] == [(7, "resume"), (8, "replay")]
    assert resume.call_args_list == [call(7, "worker", "t7", "epoch"), call(8, "worker", "t8", "epoch")]
    assert list(server.dispatch.executions) == [(7, "t7"), (8, "t8")]
    assert [args[0].message_id for args, _ in server.routes.expect_reply.call_args_list] == [
        execution_call_id(7, "t7"), execution_call_id(8, "t8"),
    ]


@pytest.mark.parametrize("pending", [True, False])
async def test_stop_precedes_assignment_lookup_even_for_stale_token(server, pending):
    intent = Mock(job_id=7)
    server.stops.pending_for_worker.return_value = [intent] if pending else []
    receipt = server.stops.receipt_request = Mock(return_value=intent)
    report = STARTED.model_copy(update={"assignment_token": "old", "stop_request_id": "stop"})
    assert await server.registration.reconcile([report]) == []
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
    assert await server.registration.reconcile([RECEIVED]) == []
    requeue.assert_called_once_with(7, "worker", "t7", "epoch")
    if reject:
        server._send_recovery_rejection.assert_awaited_once_with(7, "unstarted assignment abandoned")
    else:
        server._send_recovery_rejection.assert_not_awaited()


async def test_failed_resume_does_not_restore_route(server):
    server.assignments.resume_assignment = Mock(return_value=False)
    assert await server.registration.reconcile([STARTED]) == []
    server._send_recovery_rejection.assert_awaited_once_with(7, "assignment can no longer be resumed")
    assert not server.dispatch.executions
    server.routes.expect_reply.assert_not_called()


@pytest.mark.parametrize("outcome", ["applied", "conflict", "rejected"])
async def test_applied_replay_requires_durable_verification_before_dispatch(server, outcome):
    server.jobs.get_job.return_value = APPLIED
    record = server.assignments.record_assignment_result = Mock(return_value=outcome)
    server.assignments.resume_assignment = Mock()
    report = RecoveryDescriptor(job_id=7, assignment_token="t7", state="failed", result_digest=APPLIED.result_digest)
    if outcome == "applied":
        decision, = await server.registration.reconcile([report])
        assert decision.action == "replay"
        assert (7, "t7") in server.dispatch.executions
        server.metrics.replays.inc.assert_called_once_with()
    else:
        with pytest.raises(ProtocolViolation, match="invalid assignment/result identity"):
            await server.registration.reconcile([report])
        assert not server.dispatch.executions
        server.metrics.replays.inc.assert_not_called()
    assert server.jobs.get_job.call_args_list == [call(7), call(7)]
    record.assert_called_once_with(7, "worker", "t7", "epoch", FAILED)
    server.assignments.resume_assignment.assert_not_called()
    server.routes.expect_reply.assert_not_called()


@pytest.mark.parametrize(("job", "report", "stop", "expected"), [
    (None, STARTED, Mock(job_id=7), RecoveryAction.STOP),
    (None, STARTED, None, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB.model_copy(update={"kind": JobKind.SESSION_ARCHIVE}), STARTED, None, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB.model_copy(update={"assigned_worker_id": "other"}), STARTED, None, RecoveryAction.REJECT_ASSIGNMENT),
    (JOB, STARTED.model_copy(update={"assignment_token": "old"}), None, RecoveryAction.REJECT_ASSIGNMENT),
    (APPLIED, RECEIVED.model_copy(update={"result_digest": "other"}), None, RecoveryAction.REJECT_DIGEST),
    (APPLIED, RECEIVED.model_copy(update={"result_digest": APPLIED.result_digest}), None, RecoveryAction.REPLAY_APPLIED),
    (APPLIED, RECEIVED, None, RecoveryAction.REQUEUE),
    (JOB, RECEIVED, None, RecoveryAction.REQUEUE),
    (JOB, STARTED.model_copy(update={"executor_active": False}), None, RecoveryAction.RETAIN),
    (JOB, STARTED, None, RecoveryAction.RESUME),
    (JOB, STARTED.model_copy(update={"state": "succeeded"}), None, RecoveryAction.REPLAY),
    (JOB, STARTED.model_copy(update={"state": "failed"}), None, RecoveryAction.REPLAY),
])
def test_recovery_decision(job, report, stop, expected):
    assert decide("worker", report, stop, job) is expected
