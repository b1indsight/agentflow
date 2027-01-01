import asyncio
from unittest.mock import AsyncMock

import pytest
from fastapi import WebSocketDisconnect

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.contracts.protocol import common, execution, messages
from app.contracts.protocol.queries import ConversationResult
from app.contracts.result_models import ResultPending
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.conversation import ConversationBroker
from app.controler.workers.recovery import RecoveryResult, WorkerRecovery
from app.controler.workers.transport import serve_worker
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import JobKind, JobState, WorkerStatus
from app.persistence.console import ConsoleStore
from app.persistence.database import required
from app.persistence.workers import WorkerStore
from tests import wire, worker_fixtures
from tests.async_helpers import managed_tasks
from tests.fakes import ScriptedSocket, Socket
from tests.flow_fixtures import enqueue_job, sql_exec
from tests.test_workflow_transactions import accepted_coding
from tests.workspace_fixtures import register_worker, report_settled

pytestmark = pytest.mark.usefixtures("recording_resources")


def failed_items(args, error):
    return wire.terminal_items(
        execution.Failed(job_id=args.job_id, assignment_token=args.assignment_token, error=error)
    )


async def initialized_claim(callbacks):
    claims = callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch]
    (token, (job, initializing)), = claims.pending.items()
    await initializing
    return token, job


@pytest.fixture
def queued_coding(store):
    # These scripted peers exercise a coding dispatch after workspace initialization.
    flow = store.flows.create_flow("owner/repo", 8, 42)
    sql_exec(store, 
        "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at)"
        " VALUES(%s,'worker-1',%s,1,now())",
        (flow.id, "a" * 32),
    )
    task = execution.CodingTask(
        flow_id=flow.id,
        attempt_id=flow.required_attempt_id,
        repo=flow.repo,
        issue_number=8,
        task_content="Real issue",
        branch="flow/implement-task",
        base_branch="trunk",
    )
    enqueue_job(store, flow.id, JobKind.CODING, {"coding": task.model_dump(mode="json")})
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/implement-task")
    delivery.base_branch = "trunk"
    store.attempts.update_delivery(delivery)
    job, = store.jobs.list_jobs(flow.id)
    return flow, job


@pytest.mark.parametrize("across_pages", [False, True])
async def test_registration_rejects_duplicate_job_before_reconciling_page(server_runtime, across_pages):
    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker", "epoch")
    reconcile = callbacks.recovery.reconcile = AsyncMock()
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.on_published()
    recovery = execution.RecoveryDescriptor(job_id=1, assignment_token="token", state="received")
    first = callbacks.register.model_copy(
        update={"inventory_complete": False, "recoveries": [recovery]}
    )
    if across_pages:
        await callbacks._handle_inventory_page(first)
        reconcile.reset_mock()
        repeated = first.model_copy(update={"inventory": []})
    else:
        repeated = first.model_copy(update={"recoveries": [recovery, recovery]})
    with pytest.raises(ProtocolViolation, match="duplicate execution"):
        await callbacks._handle_inventory_page(repeated)
    reconcile.assert_not_awaited()
    assert not callbacks.registered


@pytest.mark.parametrize("superseded", [False, True])
async def test_registration_gates_dispatch_until_the_current_epoch_finishes(
    store, queued_coding, server_runtime, superseded
):
    _, job = queued_coding
    runtime = server_runtime()
    callbacks = await worker_fixtures.open_coding_session(runtime, inventory_complete=False)

    # The workspace is known, but a later page can still contain execution journals.
    assert callbacks.session.send.await_args.args[0].ready is False
    await callbacks.routes.prepare()
    assert await callbacks.poll() is None
    assert store.jobs.get_job(job.id).state is JobState.QUEUED

    last = messages.Inventory(
        **common.message_header(callbacks.epoch),
        control="inventory",
        payload=[],
        inventory=[],
        recoveries=[],
        inventory_complete=True,
    )
    if superseded:
        worker_fixtures.server_callbacks(runtime, "worker-1", "new-epoch").on_published()
        with pytest.raises(ProtocolViolation, match="no longer owns"):
            await callbacks.on_message(last)
        assert not callbacks.registered
        callbacks.session.send.assert_awaited_once()
    else:
        await callbacks.on_message(last)
        assert callbacks.session.send.await_args.args[0].ready is True
        await callbacks.routes.prepare()
        assert store.jobs.get_job(job.id).state is JobState.RUNNING
        await callbacks.aclose()


async def test_claim_and_start_advance_the_overview_version(store, queued_coding, server_runtime):
    # A claim already says "running", but the explanation changes again on Started.
    flow, job = queued_coding
    runtime = server_runtime()
    callbacks = worker_fixtures.server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher[messages.WorkerMessageUnion]())
    callbacks.on_published()
    await callbacks.on_opened()
    callbacks.routes.freeze()
    console = ConsoleStore(store.database)
    queued = console.detail(flow.id)
    await worker_fixtures.prepare_and_poll(callbacks)
    claimed = console.detail(flow.id)
    assert claimed.state_version > queued.state_version
    assert claimed.action == "coding:running" and "等待 Worker 确认开始" in claimed.reason
    token, job = await initialized_claim(callbacks)
    await worker_fixtures.prepare_and_poll(callbacks)
    started = wire.started_item(job.id, token)
    await callbacks.on_started(started, wire.worker_message(started, epoch="epoch"))
    executing = console.detail(flow.id)
    assert executing.state_version > claimed.state_version
    assert "正在执行" in executing.reason and executing.next_condition == "等待 Worker 返回执行结果"


async def test_queue_head_drops_a_superseded_claim_without_sending_or_closing(
    store, queued_coding, server_runtime
):
    runtime = server_runtime()
    callbacks = await worker_fixtures.open_coding_session(runtime)
    try:
        await callbacks.routes.prepare()
        token, job = await initialized_claim(callbacks)
        assert callbacks.waiting_jobs() == (job,)
        # The initialized job reaches its head after another scheduler reclaimed it.
        assert store.assignments.requeue_assignment(job.id, "worker-1", token, "epoch")
        replacement = required(JobSchedulingService(store.database).assign_job("worker-1", "reassigned-token", "epoch"))
        assert replacement.id == job.id
        await callbacks.poll()
        assert not callbacks.waiting_jobs()
        assert not any(
            isinstance(item, execution.ExecuteRequest)
            for call in callbacks.session.send.call_args_list
            for item in call.args[0].payload
        )
        persisted = required(store.jobs.get_job(job.id))
        assert persisted.started_at is None and persisted.dispatch_authorized_at is None
        assert persisted.assignment_token == "reassigned-token"
    finally:
        await callbacks.aclose()


async def test_gateway_never_acknowledges_an_uncommitted_result(
    store, queued_coding, monkeypatch, server_runtime
):
    handler, socket = server_runtime(), ScriptedSocket()

    async def unfinished(*args):
        raise ResultPending("GitHub outcome requires reconciliation")

    monkeypatch.setattr(handler.results, "_apply", unfinished)
    await worker_fixtures.serve_socket(handler, socket, worker_id="worker-1")
    persisted = required(store.jobs.get_job(queued_coding[1].id))
    assert persisted.result_payload is not None and persisted.result_received_at is not None
    assert persisted.result_applied_at is None
    assert not any(isinstance(item, execution.AcceptResultResponse) for item in socket.sent_items())
    assert socket.closed == 1013


async def test_gateway_rejects_bad_credentials_before_accepting(monkeypatch):
    socket = ScriptedSocket(token="wrong")
    receive = AsyncMock(side_effect=AssertionError("unauthenticated socket must not be read"))
    monkeypatch.setattr(socket, "receive_text", receive)
    serve = AsyncMock()
    await serve_worker(socket, serve=serve, authenticate={"worker-secret": "worker-1"}.get)
    assert not socket.accepted and socket.closed == 1008
    receive.assert_not_awaited()
    serve.assert_not_awaited()


async def test_disconnected_predecessor_does_not_reject_replacement(store, server_runtime):
    # The peer may already be gone when replacement closes its still-registered Session.
    def fail_close(_sock: ScriptedSocket, _code: int) -> None:
        raise WebSocketDisconnect(1006)

    handler = server_runtime()
    peers = handler.gateway
    first = ScriptedSocket(wait_forever=True, on_close=fail_close)
    second = ScriptedSocket(wait_forever=True)
    async with managed_tasks(
        worker_fixtures.serve_socket(handler, first, worker_id="worker-1")
    ) as tasks:
        await asyncio.wait_for(first.registered.wait(), 2)
        previous = peers.get("worker-1")
        assert previous is not None
        tasks.spawn(worker_fixtures.serve_socket(handler, second, worker_id="worker-1"))
        await asyncio.wait_for(tasks[0], 2)
        await asyncio.wait_for(second.registered.wait(), 2)
        current = peers.get("worker-1")
        assert current is not None and current is not previous
        assert current.session.epoch != previous.session.epoch
        worker, = store.workers.list_workers()
        assert worker.connection_epoch == current.session.epoch and worker.status is WorkerStatus.ONLINE
        assert previous.session.closed and first.closed == 1012


async def test_overlapping_replacements_do_not_republish_old_route(store, server_runtime):
    # B waits for A's close while C supersedes B. Finishing A must not publish B again.
    closing, release = asyncio.Event(), asyncio.Event()

    async def slow_close(_sock: Socket, _code: int) -> None:
        closing.set()
        await release.wait()

    handler = server_runtime()
    gateway = handler.gateway
    broker = ConversationBroker(gateway)
    first = Socket(incoming=[wire.register_message()], on_close=slow_close)
    second = Socket(incoming=[wire.register_message()])
    third = Socket(incoming=[wire.register_message()])

    async def next_business(socket: Socket):
        while True:
            raw = await asyncio.wait_for(socket.sent.get(), 2)
            assert isinstance(raw, str)
            message = messages.parse_server_message(raw)
            if message.control is not None or message.payload:
                return message

    def only_receipt_acks(socket: Socket):
        while not socket.sent.empty():
            raw = socket.sent.get_nowait()
            assert isinstance(raw, str)
            message = messages.parse_server_message(raw)
            assert message.control is None and message.payload == [] and message.ack

    try:
        async with managed_tasks(
            worker_fixtures.serve_socket(handler, first, worker_id="worker-1")
        ) as tasks:
            assert isinstance(await next_business(first), messages.Registered)
            query = asyncio.create_task(broker.query("worker-1", HistoryQuery(attempt_id=1)))
            await next_business(first)
            tasks.spawn(worker_fixtures.serve_socket(handler, second, worker_id="worker-1"))
            await asyncio.wait_for(closing.wait(), 2)
            with pytest.raises(ConversationFailure, match="worker_unavailable"):
                await asyncio.wait_for(query, 2)
            only_receipt_acks(second)
            tasks.spawn(worker_fixtures.serve_socket(handler, third, worker_id="worker-1"))
            reg = await next_business(third)
            assert isinstance(reg, messages.Registered)
            newest = gateway.get("worker-1")
            assert newest is not None
            release.set()
            await asyncio.wait_for(asyncio.gather(*tasks[:2]), 2)
            assert gateway.get("worker-1") is newest
            assert newest.session.epoch == reg.connection_epoch
            only_receipt_acks(second)
            worker, = store.workers.list_workers()
            assert worker.connection_epoch == newest.session.epoch and worker.status is WorkerStatus.ONLINE
    finally:
        release.set()


@pytest.mark.parametrize("disconnect_after_start", [False, True])
async def test_gateway_disconnect_policy(
    store, queued_coding, disconnect_after_start, server_runtime
):
    async def script(sock: ScriptedSocket):
        yield sock.registration
        if disconnect_after_start:
            await sock.assignment_sent.wait()
            args, epoch = sock.assignment()
            yield wire.worker_message(wire.started_item(args.job_id, args.assignment_token), epoch=epoch)

    await worker_fixtures.serve_socket(server_runtime(), ScriptedSocket(script=script), worker_id="worker-1")
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert job.state is JobState.RUNNING and job.result_received_at is None
    assert (job.started_at is not None) == disconnect_after_start
    binding = required(store.flows.get_flow_execution(job.flow_id))
    assert binding.released_at is None
    assert (
        next(w for w in store.workers.list_workspaces("worker-1") if w.workspace == job.workspace)
        .current_job_id
        == job.id
    )


@pytest.mark.parametrize("cause", ["control", "archive"])
async def test_reconnect_retires_unstarted_job_without_worker_ack(store, server_runtime, cause):
    flow = store.flows.create_flow("owner/repo", 1, None)
    enqueue_job(store, flow.id, JobKind.INITIAL)
    register_worker(store, "worker", repo=flow.repo, epoch="epoch")
    job = required(JobSchedulingService(store.database).assign_job("worker", "token", "epoch"))
    runtime = server_runtime()
    recovery = worker_fixtures.server_callbacks(runtime, "worker", "epoch").recovery
    if cause == "control":
        terminal = execution.Failed(job_id=job.id, assignment_token="token", error="preparation failed")
        with store.transaction() as tx:
            tx.database.lock_workflow(flow.id)
            locked = required(tx.database.lock_job(job.id))
            tx.jobs.record_control_result(locked, terminal, terminal.error)

    assert [e.job_id for e in recovery.build_ledger().entries] == [job.id]
    if cause == "archive":
        runtime.service.cancel(required(store.flows.get_flow(flow.id)))
        batch = await recovery.reconcile([], final=True)
    else:
        # A restart can separate writing the failure receipt from applying it.
        await recovery.reconcile([], final=True)
        due = store.database.now() + recovery.interval
        assert recovery.reconcile_due(due).entries[0].result is RecoveryResult.RETAINED
        pending = required(store.jobs.get_job(job.id))
        assert pending.result_received_at is not None and pending.result_applied_at is None
        assert pending.started_at is None and pending.state is JobState.RUNNING
        await runtime.results.recover_pending_results()
        assert required(store.jobs.get_job(job.id)).result_applied_at is not None
        batch = recovery.reconcile_due(due + recovery.interval)

    assert required(store.jobs.get_job(job.id)).state is JobState.FAILED
    assert all(w.current_job_id != job.id for w in store.workers.list_workspaces("worker"))
    assert [e.result for e in batch.entries] == [RecoveryResult.RETIRED]
    assert not recovery.pending()
    assert not recovery.build_ledger().entries


@pytest.mark.parametrize("applied", [False, True])
async def test_worker_cannot_replay_an_identical_control_failure(
    store, issue_flow, server_runtime, monkeypatch, job_events, applied,
):
    # A restart can leave a control rejection pending when the worker sends the same failure.
    register_worker(store, "worker", repo=issue_flow.repo, epoch="epoch")
    job = enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker", "token", "epoch")
    assert store.assignments.authorize_dispatch(job.id, "worker", "token", "epoch")
    assert store.assignments.reject_assignment(job.id, "worker", "token", "epoch")
    monkeypatch.setattr("app.controler.runtime.configure_logging", lambda *_: None)
    runtime = server_runtime()
    if applied:
        await runtime.results.recover_pending_results()
    register_worker(store, "worker", repo=issue_flow.repo, epoch="restart")
    callbacks = worker_fixtures.server_callbacks(runtime, "worker", "restart")
    callbacks.recovery.build_ledger()
    await callbacks.recovery.reconcile([], final=True)
    callbacks.registration.ready = True
    before = callbacks.recovery.pending()
    assert [entry.result for entry in before] == ([] if applied else [RecoveryResult.RETAINED])
    stored = required(store.jobs.get_job(job.id))
    assert (stored.result_applied_at is not None) == applied
    result, _ = wire.terminal_items(store.jobs.read_terminal(stored))

    with pytest.raises(ProtocolViolation, match="conflicts with persisted assignment facts"):
        await callbacks.on_unmatched_reply(result, wire.worker_message(result, epoch="restart"))
    assert callbacks.recovery.pending() == before
    assert store.jobs.get_job(job.id) == stored
    assert not any(event["event"] == "job_result_replayed" for event in job_events)
    if not applied:
        await runtime.results.recover_pending_results()
        callbacks.recovery.reconcile_due(store.database.now() + callbacks.recovery.interval)
        assert not callbacks.recovery.pending()
        assert required(store.jobs.get_job(job.id)).state is JobState.FAILED


async def test_gateway_resumes_started_assignment_under_a_new_epoch(store, server_runtime):
    job, _ = accepted_coding(store, receive=False)
    registration = worker_fixtures.recovery_registration(store, job, state="started", executor_active=True)

    async def script(sock: ScriptedSocket):
        yield registration
        await sock.registered.wait()
        yield wire.heartbeat_message(sock.registered_epoch(), job.id, job.assignment_token)

    socket = ScriptedSocket(worker_id="worker-a", registration=registration, script=script)
    await worker_fixtures.serve_socket(server_runtime(), socket, worker_id="worker-a")
    resumed = socket.registered_message()
    assert not resumed.recoveries
    worker, = store.workers.list_workers()
    assert worker.connection_epoch == resumed.connection_epoch != "epoch-a"
    persisted = required(store.jobs.get_job(job.id))
    assert persisted.state is JobState.RUNNING and persisted.heartbeat_at is not None
    assert store.assignments.assignment_active(job.id, "worker-a", job.assignment_token, worker.connection_epoch)
    assert not store.assignments.assignment_active(job.id, "worker-a", job.assignment_token, "epoch-a")


@pytest.mark.parametrize(
    "first,code",
    [
        (
            wire.worker_message(
                ConversationResult(**common.result_header("1" * 32), method="worker.history", error="query_busy"),
                epoch="old",
            ),
            "protocol_violation",
        ),
        (wire.register_message(worker_id="other-worker"), "protocol_violation"),
        (wire.register_message().model_copy(update={"protocol_version": 99}), "invalid_message"),
    ],
)
async def test_transport_checks_actual_first_message_before_session_dispatch(first, code):
    socket, serve = ScriptedSocket(incoming=[first]), AsyncMock()
    await serve_worker(socket, authenticate={"worker-secret": "worker-1"}.get, serve=serve)
    serve.assert_not_called()
    assert socket.accepted and socket.closed == 1008 and len(socket.sent) == 1
    error = messages.parse_server_message(socket.sent[0])
    assert isinstance(error, messages.ProtocolError) and error.code == code


async def test_failed_ledger_build_disconnects_published_worker(store, server_runtime, monkeypatch):
    # Snapshot reads can fail after worker_connected commits but before the first Registered reply.
    runtime = server_runtime()
    socket = ScriptedSocket()

    def fail_snapshot(recovery):
        worker, = store.workers.list_workers()
        assert worker.status is WorkerStatus.ONLINE
        raise RuntimeError("ledger snapshot failed")

    monkeypatch.setattr(WorkerRecovery, "build_ledger", fail_snapshot)
    with pytest.raises(RuntimeError, match="ledger snapshot failed"):
        await worker_fixtures.serve_socket(runtime, socket, worker_id="worker-1")

    worker, = store.workers.list_workers()
    assert worker.status is WorkerStatus.OFFLINE
    assert runtime.gateway.get("worker-1") is None
    assert not socket.registered.is_set()


@pytest.mark.parametrize("failure", ["disconnected", "runtime", "database", "cancel", "sealed"])
async def test_handler_cleanup_joins_communication_before_presence_and_propagates_errors(
    store, monkeypatch, failure, server_runtime
):
    closing, release, joined, disconnect = (asyncio.Event() for _ in range(4))

    async def script(sock: ScriptedSocket):
        yield sock.registration
        await disconnect.wait()

    async def on_close(_sock: ScriptedSocket, _code: int) -> None:
        closing.set()
        await release.wait()
        joined.set()
        if failure == "disconnected":
            raise WebSocketDisconnect(1006)
        if failure == "runtime":
            raise RuntimeError("invalid socket close state")

    disconnected = WorkerStore.worker_disconnected

    def record_disconnect(repository, worker_id, reason=None, connection_epoch=""):
        assert joined.is_set()
        disconnected(repository, worker_id, reason, connection_epoch)
        if failure == "database":
            raise ConnectionError("database disconnect failed")

    monkeypatch.setattr(WorkerStore, "worker_disconnected", record_disconnect)
    handler = server_runtime()
    socket = ScriptedSocket(script=script, on_close=on_close)
    peers = handler.gateway
    if failure == "sealed":
        peers.seal()
    try:
        async with managed_tasks(
            worker_fixtures.serve_socket(handler, socket, worker_id="worker-1")
        ) as (running,):
            if failure != "sealed":
                await asyncio.wait_for(socket.registered.wait(), 2)
                assert peers.get("worker-1") is not None
                disconnect.set()
            await asyncio.wait_for(closing.wait(), 2)
            assert all(worker.status is WorkerStatus.ONLINE for worker in store.workers.list_workers())
            if failure == "cancel":
                for _ in range(2):
                    running.cancel()
                    await asyncio.sleep(0)
                    assert not running.done()
            release.set()
            if failure in {"runtime", "database", "cancel"}:
                error = {
                    "cancel": asyncio.CancelledError,
                    "runtime": RuntimeError,
                    "database": ConnectionError,
                }[failure]
                with pytest.raises(error):
                    await asyncio.wait_for(running, 2)
            else:
                await asyncio.wait_for(running, 2)
            workers = store.workers.list_workers()
            assert not workers if failure == "sealed" else workers[0].status is WorkerStatus.OFFLINE
            assert peers.get("worker-1") is None
            assert all(
                isinstance(message, messages.Registered) or (message.ack and not message.payload)
                for message in socket.sent_messages()
            )
    finally:
        release.set()
        await asyncio.gather(peers.close(), return_exceptions=True)


@pytest.mark.parametrize("fail", [False, True])
async def test_only_successful_execution_message_refreshes_its_deadline(
    server_runtime, monkeypatch, fail
):
    # A history reply can finish during an execution handler without changing its liveness decision.
    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker-1", "epoch")
    routes = Dispatcher[messages.WorkerMessageUnion](callbacks.session.record_peer_activity)
    history = ConversationResult(
        **common.result_header("1" * 32), method="worker.history", error="query_busy"
    )
    callbacks.session.set_receive_timeout(45)
    deadline = callbacks.session.receive_deadline

    async def handle_started(item, message):
        await routes.route(wire.worker_message(history, epoch="epoch")).run()
        assert callbacks.session.receive_deadline == deadline
        if fail:
            raise ValueError("handler failed")

    monkeypatch.setattr(callbacks, "on_started", handle_started)
    callbacks.bind(routes)
    routes.freeze()
    started = wire.started_item(1, "token")
    reaction = routes.route(wire.worker_message(started, epoch="epoch"))
    if fail:
        with pytest.raises(ValueError, match="handler failed"):
            await reaction.run()
        assert callbacks.session.receive_deadline == deadline
    else:
        await reaction.run()
        assert callbacks.session.receive_deadline > deadline


@pytest.mark.parametrize("batch", ["started", "heartbeat", "wrong_epoch", "ack", "reversed"])
async def test_control_and_payload_keep_order_and_trailing_acceptance(
    store, queued_coding, batch, server_runtime
):
    # Started/T/A and heartbeat/history/T/A must not lose trailing lifecycle entries.
    async def script(sock: ScriptedSocket):
        yield sock.registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        started = wire.started_item(args.job_id, args.assignment_token)
        if batch in {"heartbeat", "wrong_epoch", "ack"}:
            yield wire.worker_message(started, epoch=epoch)
        terminal, accept = failed_items(args, "executor exited")
        if batch in {"heartbeat", "wrong_epoch"}:
            history = ConversationResult(
                **common.result_header("1" * 32), method="worker.history", error="query_busy"
            )
            yield wire.heartbeat_message(
                "old" if batch == "wrong_epoch" else epoch,
                args.job_id,
                args.assignment_token,
                history,
                terminal,
                accept,
            )
        elif batch == "ack":
            yield messages.WorkerMessage(
                **(common.message_header(epoch) | {"ack": True, "ack_id": "1" * 32}),
                control=None,
                payload=[terminal, accept],
            )
        elif batch == "reversed":
            yield wire.worker_message(terminal, started, accept, epoch=epoch)
        else:
            yield wire.worker_message(started, terminal, accept, epoch=epoch)

    socket = ScriptedSocket(script=script)
    await worker_fixtures.serve_socket(server_runtime(), socket, worker_id="worker-1")
    responses = [item for item in socket.sent_items() if isinstance(item, execution.AcceptResultResponse)]
    job = required(store.jobs.get_job(queued_coding[1].id))
    if batch in {"reversed", "wrong_epoch"}:
        assert (job.started_at is not None) == (batch == "wrong_epoch")
        assert job.result_payload is None and responses == [] and socket.closed == 1008
    else:
        assert job.started_at is not None and job.state is JobState.FAILED
        assert job.result_applied_at is not None
        assert len(responses) == 1 and responses[0].result.state == "failed" and socket.closed == 1000


@pytest.mark.parametrize("acceptance", ["later", "heartbeat", "absent", "write_failed"])
async def test_terminal_waits_for_actual_acceptance_write_before_retiring_assignment(
    store, queued_coding, acceptance, monkeypatch, server_runtime
):
    applied = asyncio.Event()
    callbacks: list[ServerCallbacks] = []

    class ObservedCallbacks(ServerCallbacks):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            callbacks.append(self)

    monkeypatch.setattr("app.controler.runtime.ServerCallbacks", ObservedCallbacks)

    def on_send(_sock: ScriptedSocket, _raw: str, message) -> None:
        if acceptance == "write_failed" and any(
            isinstance(item, execution.AcceptResultResponse) for item in message.payload
        ):
            raise ConnectionError("response lost")

    async def script(sock: ScriptedSocket):
        yield sock.registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield wire.worker_message(wire.started_item(args.job_id, args.assignment_token), epoch=epoch)
        terminal, accept = failed_items(args, "executor exited")
        yield wire.worker_message(terminal, epoch=epoch)
        await applied.wait()
        assert {(e.job_id, e.token) for e in callbacks[0].dispatch.executions()} == {(args.job_id, args.assignment_token)}
        assert required(store.jobs.get_job(args.job_id)).result_applied_at is not None
        assert not any(isinstance(item, execution.AcceptResultResponse) for item in sock.sent_items())
        if acceptance == "heartbeat":
            yield wire.heartbeat_message(epoch, args.job_id, args.assignment_token)
            yield wire.worker_message(accept, epoch=epoch)
        elif acceptance != "absent":
            yield wire.worker_message(accept, epoch=epoch)

    handler, socket = server_runtime(), ScriptedSocket(script=script, on_send=on_send)
    apply = handler.results._apply

    async def commit(job_id):
        state = await apply(job_id)
        applied.set()
        return state

    monkeypatch.setattr(handler.results, "_apply", commit)
    await worker_fixtures.serve_socket(handler, socket, worker_id="worker-1")
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert job.result_applied_at is not None
    assert (callbacks[0].dispatch.get(job.id, required(job.assignment_token)) is None) == (
        acceptance in {"later", "heartbeat"}
    )


@pytest.mark.parametrize("defect", ["execution_id", "terminal_id", "accept_id", "result_id", "missing"])
async def test_result_identities_and_durable_inbox_are_required(
    store, queued_coding, defect, server_runtime
):
    async def script(sock: ScriptedSocket):
        yield sock.registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield wire.worker_message(wire.started_item(args.job_id, args.assignment_token), epoch=epoch)
        terminal, accept = failed_items(args, "failed")
        if defect == "execution_id":
            terminal.reply_to = "1" * 32
        elif defect == "terminal_id":
            terminal.message_id = "1" * 32
        elif defect == "accept_id":
            accept.message_id = "1" * 32
        elif defect == "result_id":
            accept.arguments.result_id = "1" * 32
        yield wire.worker_message(*([accept] if defect == "missing" else [terminal, accept]), epoch=epoch)

    socket = ScriptedSocket(script=script)
    await worker_fixtures.serve_socket(server_runtime(), socket, worker_id="worker-1")
    assert socket.closed == 1008
    assert not any(isinstance(item, execution.AcceptResultResponse) for item in socket.sent_items())
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert (job.result_payload is not None) == (defect in {"accept_id", "result_id"})


@pytest.mark.parametrize(
    "committed,with_accept,last_page",
    [(True, True, True), (True, False, True), (False, True, True), (True, True, False)],
)
async def test_registration_only_answers_actual_committed_acceptance(
    store, prepared_initial, monkeypatch, committed, with_accept, last_page, server_runtime
):
    _flow, subject, _, request, _ = prepared_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    terminal = execution.Failed(job_id=job.id, assignment_token=job.assignment_token, error="failed offline")
    assert (
        store.assignments.record_assignment_result(
            job.id, "worker-a", job.assignment_token, "epoch", terminal
        )
        == "pending"
    )
    if committed:
        await subject.results.apply(job.id)
    _, accept = wire.terminal_items(terminal)
    initial = worker_fixtures.recovery_registration(
        store, job, state="failed", result_digest=execution.terminal_digest(terminal),
    )
    # A recovered execution may finish confirming its result before the final inventory page.
    initial.inventory_complete = last_page

    def on_send(_sock: ScriptedSocket, _raw: str, message) -> None:
        if isinstance(message, messages.Registered):
            assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed

    async def script(sock: ScriptedSocket):
        yield initial
        await sock.registered.wait()
        if with_accept:
            assert not any(isinstance(item, execution.AcceptResultResponse) for item in sock.sent_items())
            yield wire.worker_message(accept, epoch=sock.registered_epoch())

    async def pending(job_id):
        raise ResultPending("result application is not committed")

    handler = server_runtime()
    socket = ScriptedSocket(worker_id="worker-a", registration=initial, script=script, on_send=on_send)
    monkeypatch.setattr(handler.results, "_apply", pending)
    await worker_fixtures.serve_socket(handler, socket, worker_id="worker-a")
    responses = [item for item in socket.sent_items() if isinstance(item, execution.AcceptResultResponse)]
    assert len(responses) == int(committed and with_accept)
    if responses:
        assert responses[0].reply_to == accept.message_id
    assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed
    reg = socket.registered_message()
    assert not reg.recoveries
    assert reg.ready is last_page
    assert socket.closed == (1013 if with_accept and not committed else 1000)


async def test_duplicate_prior_job_result_does_not_retire_current_assignment(
    store, service, prepared_initial, server_runtime
):
    flow, subject, _, request, _ = prepared_initial
    previous = required(store.jobs.get_job(request.arguments.job_id))
    old_terminal = execution.Failed(
        job_id=previous.id, assignment_token=previous.assignment_token, error="old failure"
    )
    old_t, old_a = wire.terminal_items(old_terminal)
    assert (
        store.assignments.record_assignment_result(
            previous.id, "worker-a", previous.assignment_token, "epoch", old_terminal
        )
        == "pending"
    )
    await subject.results.apply(previous.id)
    report_settled(store, previous.id, epoch="epoch")
    assert service.retry(flow)
    following = next(job for job in store.jobs.list_jobs(flow.id) if job.state is JobState.QUEUED)
    registration = worker_fixtures.recovery_registration(store, previous)

    async def script(sock: ScriptedSocket):
        yield registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield wire.worker_message(wire.started_item(args.job_id, args.assignment_token), epoch=epoch)
        new_t, new_a = failed_items(args, "new failure")
        yield wire.worker_message(old_t, old_a, new_t, new_a, epoch=epoch)

    socket = ScriptedSocket(worker_id="worker-a", registration=registration, script=script)
    await worker_fixtures.serve_socket(server_runtime(), socket, worker_id="worker-a")
    responses = [item for item in socket.sent_items() if isinstance(item, execution.AcceptResultResponse)]
    assert [item.result.job_id for item in responses] == [previous.id, following.id]
    assert required(store.jobs.get_job(following.id)).result_applied_at is not None
    assert socket.closed == 1000


async def test_split_result_acceptance_orders_same_flow_successor_after_ack(
    store, service, queued_coding, server_runtime, monkeypatch
):
    # Completion releases the DB claim before A. A prepared successor must wait for
    # the ACK that makes this Flow's worker journal replaceable on the ordered writer.
    built = []
    from_job = execution.ExecuteRequest.from_job

    def build(job, task, **settings):
        built.append(job.id)
        return from_job(job, task, **settings)

    monkeypatch.setattr(execution.ExecuteRequest, "from_job", staticmethod(build))
    callbacks = await worker_fixtures.open_coding_session(server_runtime())
    await worker_fixtures.prepare_and_poll(callbacks)
    token, job = await initialized_claim(callbacks)
    assert built == []
    await worker_fixtures.prepare_and_poll(callbacks)
    started = wire.started_item(job.id, token)
    await callbacks.on_started(started, wire.worker_message(started, epoch="epoch"))
    terminal, accept = wire.terminal_items(execution.Failed(job_id=job.id, assignment_token=token, error="failed"))
    await callbacks.on_result(terminal, wire.worker_message(terminal, epoch="epoch"))
    assert required(store.jobs.get_job(job.id)).result_applied_at is not None
    assert service.retry(queued_coding[0])
    report_settled(store, job.id, epoch="epoch")
    await worker_fixtures.prepare_and_poll(callbacks)
    following_token, following = await initialized_claim(callbacks)
    try:
        await worker_fixtures.prepare_and_poll(callbacks)
        assert (
            following_token not in callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending
            and required(callbacks.dispatch.get(following.id, following_token)).inputs is not None
        )
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is None
        assert built == [job.id]  # The initialized successor is queued without a wire call.
        await callbacks.on_accept_result(accept, wire.worker_message(accept, epoch="epoch"))
        await worker_fixtures.prepare_and_poll(callbacks)
        sent = [item for call in callbacks.session.send.call_args_list for item in call.args[0].payload]
        assert [type(item) for item in sent] == [execution.ExecuteRequest, execution.AcceptResultResponse, execution.ExecuteRequest]
        assert built == [job.id, following.id]
        assert (
            {(e.job_id, e.token) for e in callbacks.dispatch.executions()} == {(following.id, following_token)}
            and not callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending
        )
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is not None
    finally:
        await callbacks.aclose()


async def test_repeated_result_acceptance_checks_identity_before_replaying(server_runtime):
    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    _, accept = wire.terminal_items(execution.Failed(job_id=42, assignment_token="claim", error="failed"))
    reply = execution.AcceptResultResponse(
        **common.result_header(accept.message_id),
        method=accept.method,
        result=execution.ResultAcceptance(job_id=42, assignment_token="claim", state="failed"),
    )
    await callbacks._send(reply)
    # An already acknowledged call is answered even after the execution left this connection's queues.
    await callbacks.on_accept_result(accept, wire.worker_message(accept, epoch="epoch"))
    assert callbacks.session.send.await_args.args[0].payload == [reply]
    collision = accept.model_copy(
        update={"arguments": accept.arguments.model_copy(update={"job_id": 43})}
    )
    with pytest.raises(ProtocolViolation):
        await callbacks.on_accept_result(collision, wire.worker_message(collision, epoch="epoch"))
    assert callbacks.session.send.await_count == 2


async def test_result_response_cache_is_bounded_and_idempotent_without_inventory_ack(
    store, server_runtime
):
    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    for job_id in range(1, common.MAX_PAYLOAD_ITEMS * 3):
        reply = execution.AcceptResultResponse(
            **common.result_header(common.call_header()["message_id"]),
            method="server.accept_result",
            result=execution.ResultAcceptance(job_id=job_id, assignment_token="token", state="done"),
        )
        await callbacks._send(reply)
        await callbacks._send(reply.model_copy(update={"message_id": common.call_header()["message_id"]}))
        last = callbacks.session.send.call_args_list[-2:]
        assert last[0].args[0].payload == last[1].args[0].payload
    assert len(callbacks.replies._sent) == common.MAX_PAYLOAD_ITEMS * 2


async def test_recovery_rejection_is_correlated_to_register_before_registered(
    store, completed_open_initial, server_runtime
):
    _, _, _, request, _ = completed_open_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    initial = worker_fixtures.recovery_registration(
        store, job, assignment_token="stale", state="started", executor_active=True,
    )
    socket = ScriptedSocket(worker_id="worker-a", incoming=[initial])
    await worker_fixtures.serve_socket(server_runtime(), socket, worker_id="worker-a")
    business = [message for message in socket.sent_messages() if message.control or message.payload]
    rejected = business[0].payload[0]
    assert isinstance(rejected, execution.RecoveryRejected)
    assert rejected.arguments.register_message_id == initial.message_id
    assert isinstance(business[1], messages.Registered)
    assert required(store.jobs.get_job(job.id)).state is JobState.DONE
