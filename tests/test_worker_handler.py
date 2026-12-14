import asyncio
from unittest.mock import AsyncMock

import pytest
from fastapi import WebSocketDisconnect

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.contracts.protocol import (
    MAX_PAYLOAD_ITEMS,
    AcceptResultResponse,
    CodingTask,
    ConversationResult,
    ExecuteRequest,
    Failed,
    Inventory,
    ProtocolError,
    RecoveryDescriptor,
    RecoveryRejected,
    Registered,
    ResultAcceptance,
    WorkerMessage,
    WorkerMessageUnion,
    call_header,
    message_header,
    parse_server_message,
    result_header,
    terminal_digest,
)
from app.contracts.result_models import ResultPending
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.conversation import ConversationBroker
from app.controler.workers.transport import serve_worker
from app.controler.workflow.service import ControlService
from app.domain.models import JobKind, JobState, WorkerStatus
from app.persistence.console import ConsoleStore
from app.persistence.database import required
from app.persistence.workers import WorkerStore
from tests.fakes import ScriptedSocket, Socket
from tests.flow_fixtures import enqueue_job
from tests.test_conversation_history import SESSION
from tests.test_workflow_transactions import accepted_coding
from tests.wire import (
    heartbeat_message,
    register_message,
    started_item,
    terminal_items,
    worker_message,
)
from tests.worker_fixtures import (
    managed_tasks,
    recovery_registration,
    server_callbacks,
)
from tests.workspace_fixtures import report_settled

pytestmark = pytest.mark.usefixtures("recording_resources")


@pytest.fixture
def queued_coding(store):
    # These scripted peers exercise a coding dispatch after workspace initialization.
    flow = store.flows.create_flow("owner/repo", 8, 42)
    with store.connection() as conn:
        conn.execute(
            "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at)"
            " VALUES(%s,'worker-1',%s,1,now())",
            (flow.id, "a" * 32),
        )
    task = CodingTask(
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
async def test_registration_rejects_duplicate_job_before_reconciling_page(
    server_runtime, across_pages
):
    callbacks = server_callbacks(server_runtime(), "worker", "epoch")
    registration = callbacks.registration
    registration.reconcile = AsyncMock(return_value=[])
    callbacks.on_published()
    recovery = RecoveryDescriptor(job_id=1, assignment_token="token", state="received")
    first = callbacks.register.model_copy(
        update={"inventory_complete": False, "recoveries": [recovery]}
    )
    if across_pages:
        await registration.handle_page(first)
        registration.reconcile.reset_mock()
        repeated = first.model_copy(update={"inventory": []})
    else:
        repeated = first.model_copy(update={"recoveries": [recovery, recovery]})
    with pytest.raises(ProtocolViolation, match="duplicate execution"):
        await registration.handle_page(repeated)
    registration.reconcile.assert_not_awaited()
    assert not registration.ready


@pytest.mark.parametrize("superseded", [False, True])
async def test_registration_gates_dispatch_until_the_current_epoch_finishes(
    store, queued_coding, server_runtime, superseded
):
    _, job = queued_coding
    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.register.inventory_complete = False
    callbacks.on_published()
    await callbacks.on_opened()

    # The workspace is known, but a later page can still contain execution journals.
    assert callbacks.session.send.await_args.args[0].ready is False
    await callbacks.routes.prepare()
    assert await callbacks.poll() is None
    assert store.jobs.get_job(job.id).state is JobState.QUEUED

    last = Inventory(
        **message_header(callbacks.epoch),
        control="inventory",
        payload=[],
        inventory=[],
        recoveries=[],
        inventory_complete=True,
    )
    if superseded:
        server_callbacks(runtime, "worker-1", "new-epoch").on_published()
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
    callbacks = server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher[WorkerMessageUnion]())
    callbacks.on_published()
    await callbacks.on_opened()
    callbacks.routes.freeze()
    console = ConsoleStore(store.database)
    queued = console.detail(flow.id)
    await callbacks.routes.prepare()
    await callbacks.poll()
    claimed = console.detail(flow.id)
    assert claimed.state_version > queued.state_version
    assert claimed.action == "coding:running" and "等待 Worker 确认开始" in claimed.reason
    (token, (job, initializing)), = (
        callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    )
    await initializing
    await callbacks.routes.prepare()
    await callbacks.poll()
    started = started_item(job.id, token)
    await callbacks.on_started(started, worker_message(started, epoch="epoch"))
    executing = console.detail(flow.id)
    assert executing.state_version > claimed.state_version
    assert "正在执行" in executing.reason and executing.next_condition == "等待 Worker 返回执行结果"


async def test_queue_head_drops_a_superseded_claim_without_sending_or_closing(
    store, queued_coding, server_runtime
):
    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()
    try:
        await callbacks.routes.prepare()
        (token, (job, initializing)), = runtime.coordinator.claims["worker-1", "epoch"].pending.items()
        await initializing
        assert callbacks.dispatch.waiting_jobs() == (job,)
        # The initialized job reaches its head after another scheduler reclaimed it.
        assert store.assignments.requeue_assignment(job.id, "worker-1", token, "epoch")
        replacement = required(store.assignments.assign_job("worker-1", "reassigned-token", "epoch"))
        assert replacement.id == job.id
        await callbacks.poll()
        assert not callbacks.dispatch.waiting_jobs()
        assert not any(
            isinstance(item, ExecuteRequest)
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
    await serve_worker(
        socket, serve=handler.serve_worker_session, worker_tokens={"worker-1": "worker-secret"}
    )
    persisted = required(store.jobs.get_job(queued_coding[1].id))
    assert persisted.result_payload is not None and persisted.result_received_at is not None
    assert persisted.result_applied_at is None
    assert not any(isinstance(item, AcceptResultResponse) for item in socket.sent_items())
    assert socket.closed == 1013


async def test_gateway_rejects_bad_credentials_before_accepting(monkeypatch):
    socket = ScriptedSocket(token="wrong")
    receive = AsyncMock(side_effect=AssertionError("unauthenticated socket must not be read"))
    monkeypatch.setattr(socket, "receive_text", receive)
    serve = AsyncMock()
    await serve_worker(socket, serve=serve, worker_tokens={"worker-1": "worker-secret"})
    assert not socket.accepted and socket.closed == 1008
    receive.assert_not_awaited()
    serve.assert_not_awaited()


async def test_disconnected_predecessor_does_not_reject_replacement(store, server_runtime):
    # The peer may already be gone when replacement closes its still-registered Session.
    def fail_close(_sock: ScriptedSocket, _code: int) -> None:
        raise WebSocketDisconnect(1006)

    handler = server_runtime()
    peers = handler.gateway
    tokens = {"worker-1": "worker-secret"}
    first = ScriptedSocket(wait_forever=True, on_close=fail_close)
    second = ScriptedSocket(wait_forever=True)
    async with managed_tasks(
        serve_worker(first, serve=handler.serve_worker_session, worker_tokens=tokens)
    ) as tasks:
        await asyncio.wait_for(first.registered.wait(), 2)
        previous = peers.get("worker-1")
        assert previous is not None
        tasks.spawn(serve_worker(second, serve=handler.serve_worker_session, worker_tokens=tokens))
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
    tokens = {"worker-1": "worker-secret"}
    first = Socket(incoming=[register_message()], on_close=slow_close)
    second = Socket(incoming=[register_message()])
    third = Socket(incoming=[register_message()])

    async def next_business(socket: Socket):
        while True:
            raw = await asyncio.wait_for(socket.sent.get(), 2)
            assert isinstance(raw, str)
            message = parse_server_message(raw)
            if message.control is not None or message.payload:
                return message

    def only_receipt_acks(socket: Socket):
        while not socket.sent.empty():
            raw = socket.sent.get_nowait()
            assert isinstance(raw, str)
            message = parse_server_message(raw)
            assert message.control is None and message.payload == [] and message.ack

    try:
        async with managed_tasks(
            serve_worker(first, serve=handler.serve_worker_session, worker_tokens=tokens)
        ) as tasks:
            assert isinstance(await next_business(first), Registered)
            query = asyncio.create_task(broker.query("worker-1", HistoryQuery(session_id=SESSION)))
            await next_business(first)
            tasks.spawn(serve_worker(second, serve=handler.serve_worker_session, worker_tokens=tokens))
            await asyncio.wait_for(closing.wait(), 2)
            with pytest.raises(ConversationFailure, match="worker_unavailable"):
                await asyncio.wait_for(query, 2)
            only_receipt_acks(second)
            tasks.spawn(serve_worker(third, serve=handler.serve_worker_session, worker_tokens=tokens))
            reg = await next_business(third)
            assert isinstance(reg, Registered)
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
            yield worker_message(started_item(args.job_id, args.assignment_token), epoch=epoch)

    await serve_worker(
        ScriptedSocket(script=script),
        serve=server_runtime().serve_worker_session,
        worker_tokens={"worker-1": "worker-secret"},
    )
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


async def test_gateway_resumes_started_assignment_under_a_new_epoch(store, server_runtime):
    job, _ = accepted_coding(store, receive=False)
    registration = recovery_registration(
        store,
        job,
        RecoveryDescriptor(
            job_id=job.id, assignment_token=job.assignment_token, state="started", executor_active=True
        ),
    )

    async def script(sock: ScriptedSocket):
        yield registration
        await sock.registered.wait()
        yield heartbeat_message(sock.registered_epoch(), job.id, job.assignment_token)

    socket = ScriptedSocket(worker_id="worker-a", registration=registration, script=script)
    await serve_worker(
        socket, serve=server_runtime().serve_worker_session, worker_tokens={"worker-a": "worker-secret"}
    )
    resumed = socket.registered_message()
    assert len(resumed.recoveries) == 1 and resumed.recoveries[0].action == "resume"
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
            worker_message(
                ConversationResult(**result_header("1" * 32), method="worker.history", error="query_busy"),
                epoch="old",
            ),
            "protocol_violation",
        ),
        (register_message(worker_id="other-worker"), "protocol_violation"),
        (register_message().model_copy(update={"protocol_version": 99}), "invalid_message"),
    ],
)
async def test_transport_checks_actual_first_message_before_session_dispatch(first, code):
    socket, serve = ScriptedSocket(incoming=[first]), AsyncMock()
    await serve_worker(socket, worker_tokens={"worker-1": "worker-secret"}, serve=serve)
    serve.assert_not_called()
    assert socket.accepted and socket.closed == 1008 and len(socket.sent) == 1
    error = parse_server_message(socket.sent[0])
    assert isinstance(error, ProtocolError) and error.code == code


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
            serve_worker(
                socket, worker_tokens={"worker-1": "worker-secret"}, serve=handler.serve_worker_session
            )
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
                isinstance(message, Registered) or (message.ack and not message.payload)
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
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    routes = Dispatcher[WorkerMessageUnion](callbacks.session.record_peer_activity)
    history = ConversationResult(
        **result_header("1" * 32), method="worker.history", error="query_busy"
    )
    callbacks.session.set_receive_timeout(45)
    deadline = callbacks.session.receive_deadline

    async def handle_started(item, message):
        await routes.route(worker_message(history, epoch="epoch")).run()
        assert callbacks.session.receive_deadline == deadline
        if fail:
            raise ValueError("handler failed")

    monkeypatch.setattr(callbacks, "on_started", handle_started)
    callbacks.bind(routes)
    routes.freeze()
    started = started_item(1, "token")
    reaction = routes.route(worker_message(started, epoch="epoch"))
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
        started = started_item(args.job_id, args.assignment_token)
        if batch in {"heartbeat", "wrong_epoch", "ack"}:
            yield worker_message(started, epoch=epoch)
        terminal, accept = terminal_items(
            Failed(job_id=args.job_id, assignment_token=args.assignment_token, error="executor exited")
        )
        if batch in {"heartbeat", "wrong_epoch"}:
            history = ConversationResult(
                **result_header("1" * 32), method="worker.history", error="query_busy"
            )
            yield heartbeat_message(
                "old" if batch == "wrong_epoch" else epoch,
                args.job_id,
                args.assignment_token,
                history,
                terminal,
                accept,
            )
        elif batch == "ack":
            yield WorkerMessage(
                **(message_header(epoch) | {"ack": True, "ack_id": "1" * 32}),
                control=None,
                payload=[terminal, accept],
            )
        elif batch == "reversed":
            yield worker_message(terminal, started, accept, epoch=epoch)
        else:
            yield worker_message(started, terminal, accept, epoch=epoch)

    socket = ScriptedSocket(script=script)
    await serve_worker(
        socket, serve=server_runtime().serve_worker_session, worker_tokens={"worker-1": "worker-secret"}
    )
    responses = [item for item in socket.sent_items() if isinstance(item, AcceptResultResponse)]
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
            isinstance(item, AcceptResultResponse) for item in message.payload
        ):
            raise ConnectionError("response lost")

    async def script(sock: ScriptedSocket):
        yield sock.registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield worker_message(started_item(args.job_id, args.assignment_token), epoch=epoch)
        terminal, accept = terminal_items(
            Failed(job_id=args.job_id, assignment_token=args.assignment_token, error="executor exited")
        )
        yield worker_message(terminal, epoch=epoch)
        await applied.wait()
        assert set(callbacks[0].dispatch.executions) == {(args.job_id, args.assignment_token)}
        assert required(store.jobs.get_job(args.job_id)).result_applied_at is not None
        assert not any(isinstance(item, AcceptResultResponse) for item in sock.sent_items())
        if acceptance == "heartbeat":
            yield heartbeat_message(epoch, args.job_id, args.assignment_token)
            yield worker_message(accept, epoch=epoch)
        elif acceptance != "absent":
            yield worker_message(accept, epoch=epoch)

    handler, socket = server_runtime(), ScriptedSocket(script=script, on_send=on_send)
    apply = handler.results._apply

    async def commit(job_id):
        state = await apply(job_id)
        applied.set()
        return state

    monkeypatch.setattr(handler.results, "_apply", commit)
    await serve_worker(
        socket, serve=handler.serve_worker_session, worker_tokens={"worker-1": "worker-secret"}
    )
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert job.result_applied_at is not None
    assert ((job.id, job.assignment_token) not in callbacks[0].dispatch.executions) == (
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
        yield worker_message(started_item(args.job_id, args.assignment_token), epoch=epoch)
        terminal, accept = terminal_items(
            Failed(job_id=args.job_id, assignment_token=args.assignment_token, error="failed")
        )
        if defect == "execution_id":
            terminal.reply_to = "1" * 32
        elif defect == "terminal_id":
            terminal.message_id = "1" * 32
        elif defect == "accept_id":
            accept.message_id = "1" * 32
        elif defect == "result_id":
            accept.arguments.result_id = "1" * 32
        yield worker_message(*([accept] if defect == "missing" else [terminal, accept]), epoch=epoch)

    socket = ScriptedSocket(script=script)
    await serve_worker(
        socket, serve=server_runtime().serve_worker_session, worker_tokens={"worker-1": "worker-secret"}
    )
    assert socket.closed == 1008
    assert not any(isinstance(item, AcceptResultResponse) for item in socket.sent_items())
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
    terminal = Failed(job_id=job.id, assignment_token=job.assignment_token, error="failed offline")
    assert (
        store.assignments.record_assignment_result(
            job.id, "worker-a", job.assignment_token, "epoch", terminal
        )
        == "pending"
    )
    if committed:
        await subject.results.apply(job.id)
    _, accept = terminal_items(terminal)
    initial = recovery_registration(
        store,
        job,
        RecoveryDescriptor(
            job_id=job.id,
            assignment_token=job.assignment_token,
            state="failed",
            result_digest=terminal_digest(terminal),
        ),
    )
    # A recovered execution may finish confirming its result before the final inventory page.
    initial.inventory_complete = last_page

    def on_send(_sock: ScriptedSocket, _raw: str, message) -> None:
        if isinstance(message, Registered):
            assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed

    async def script(sock: ScriptedSocket):
        yield initial
        await sock.registered.wait()
        if with_accept:
            assert not any(isinstance(item, AcceptResultResponse) for item in sock.sent_items())
            yield worker_message(accept, epoch=sock.registered_epoch())

    async def pending(job_id):
        raise ResultPending("result application is not committed")

    handler = server_runtime()
    socket = ScriptedSocket(worker_id="worker-a", registration=initial, script=script, on_send=on_send)
    monkeypatch.setattr(handler.results, "_apply", pending)
    await serve_worker(
        socket, serve=handler.serve_worker_session, worker_tokens={"worker-a": "worker-secret"}
    )
    responses = [item for item in socket.sent_items() if isinstance(item, AcceptResultResponse)]
    assert len(responses) == int(committed and with_accept)
    if responses:
        assert responses[0].reply_to == accept.message_id
    assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed
    reg = socket.registered_message()
    assert len(reg.recoveries) == 1
    assert reg.recoveries[0].action == "replay"
    assert reg.ready is last_page
    assert socket.closed == (1013 if with_accept and not committed else 1000)


async def test_duplicate_prior_job_result_does_not_retire_current_assignment(
    store, prepared_initial, server_runtime
):
    flow, subject, _, request, _ = prepared_initial
    previous = required(store.jobs.get_job(request.arguments.job_id))
    old_terminal = Failed(
        job_id=previous.id, assignment_token=previous.assignment_token, error="old failure"
    )
    old_t, old_a = terminal_items(old_terminal)
    assert (
        store.assignments.record_assignment_result(
            previous.id, "worker-a", previous.assignment_token, "epoch", old_terminal
        )
        == "pending"
    )
    await subject.results.apply(previous.id)
    report_settled(store, previous.id, epoch="epoch")
    assert ControlService(database=store.database).retry(flow)
    following = next(job for job in store.jobs.list_jobs(flow.id) if job.state is JobState.QUEUED)
    registration = recovery_registration(store, previous, None)

    async def script(sock: ScriptedSocket):
        yield registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield worker_message(started_item(args.job_id, args.assignment_token), epoch=epoch)
        new_t, new_a = terminal_items(
            Failed(job_id=args.job_id, assignment_token=args.assignment_token, error="new failure")
        )
        yield worker_message(old_t, old_a, new_t, new_a, epoch=epoch)

    socket = ScriptedSocket(worker_id="worker-a", registration=registration, script=script)
    await serve_worker(
        socket, serve=server_runtime().serve_worker_session, worker_tokens={"worker-a": "worker-secret"}
    )
    responses = [item for item in socket.sent_items() if isinstance(item, AcceptResultResponse)]
    assert [item.result.job_id for item in responses] == [previous.id, following.id]
    assert required(store.jobs.get_job(following.id)).result_applied_at is not None
    assert socket.closed == 1000


async def test_split_result_acceptance_orders_same_flow_successor_after_ack(
    store, queued_coding, server_runtime, monkeypatch
):
    # Completion releases the DB claim before A. A prepared successor must wait for
    # the ACK that makes this Flow's worker journal replaceable on the ordered writer.
    built = []
    from_job = ExecuteRequest.from_job

    def build(job, task, **settings):
        built.append(job.id)
        return from_job(job, task, **settings)

    monkeypatch.setattr(ExecuteRequest, "from_job", staticmethod(build))
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    routes = Dispatcher[WorkerMessageUnion]()
    callbacks.bind(routes)
    routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()
    await callbacks.routes.prepare()
    await callbacks.poll()
    (token, (job, initializing)), = (
        callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    )
    await initializing
    assert built == []
    await callbacks.routes.prepare()
    await callbacks.poll()
    started = started_item(job.id, token)
    await callbacks.on_started(started, worker_message(started, epoch="epoch"))
    terminal, accept = terminal_items(Failed(job_id=job.id, assignment_token=token, error="failed"))
    await callbacks.on_result(terminal, worker_message(terminal, epoch="epoch"))
    assert required(store.jobs.get_job(job.id)).result_applied_at is not None
    assert ControlService(database=store.database).retry(queued_coding[0])
    report_settled(store, job.id, epoch="epoch")
    await callbacks.routes.prepare()
    await callbacks.poll()
    (following_token, (following, initializing)), = (
        callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    )
    await initializing
    try:
        await callbacks.routes.prepare()
        await callbacks.poll()
        assert (
            following_token not in callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending
            and callbacks.dispatch.executions[following.id, following_token].inputs is not None
        )
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is None
        assert built == [job.id]  # The initialized successor is queued without a wire call.
        await callbacks.on_accept_result(accept, worker_message(accept, epoch="epoch"))
        await callbacks.routes.prepare()
        await callbacks.poll()
        sent = [item for call in callbacks.session.send.call_args_list for item in call.args[0].payload]
        assert [type(item) for item in sent] == [ExecuteRequest, AcceptResultResponse, ExecuteRequest]
        assert built == [job.id, following.id]
        assert (
            set(callbacks.dispatch.executions) == {(following.id, following_token)}
            and not callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending
        )
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is not None
    finally:
        await callbacks.aclose()


async def test_repeated_result_acceptance_checks_identity_before_replaying(server_runtime):
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    _, accept = terminal_items(Failed(job_id=42, assignment_token="claim", error="failed"))
    reply = AcceptResultResponse(
        **result_header(accept.message_id),
        method=accept.method,
        result=ResultAcceptance(job_id=42, assignment_token="claim", state="failed"),
    )
    await callbacks._send(reply)
    # An already acknowledged call is answered even after the execution left this connection's queues.
    await callbacks.on_accept_result(accept, worker_message(accept, epoch="epoch"))
    assert callbacks.session.send.await_args.args[0].payload == [reply]
    collision = accept.model_copy(
        update={"arguments": accept.arguments.model_copy(update={"job_id": 43})}
    )
    with pytest.raises(ProtocolViolation):
        await callbacks.on_accept_result(collision, worker_message(collision, epoch="epoch"))
    assert callbacks.session.send.await_count == 2


async def test_result_response_cache_is_bounded_and_idempotent_without_inventory_ack(
    store, server_runtime
):
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    for job_id in range(1, MAX_PAYLOAD_ITEMS * 3):
        reply = AcceptResultResponse(
            **result_header(call_header()["message_id"]),
            method="server.accept_result",
            result=ResultAcceptance(job_id=job_id, assignment_token="token", state="done"),
        )
        await callbacks._send(reply)
        await callbacks._send(reply.model_copy(update={"message_id": call_header()["message_id"]}))
        last = callbacks.session.send.call_args_list[-2:]
        assert last[0].args[0].payload == last[1].args[0].payload
    assert len(callbacks.replies._sent) == MAX_PAYLOAD_ITEMS * 2


async def test_recovery_rejection_is_correlated_to_register_before_registered(
    store, completed_open_initial, server_runtime
):
    _, _, _, request, _ = completed_open_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    initial = recovery_registration(
        store,
        job,
        RecoveryDescriptor(
            job_id=job.id, assignment_token="stale", state="started", executor_active=True
        ),
    )
    socket = ScriptedSocket(worker_id="worker-a", incoming=[initial])
    await serve_worker(
        socket, serve=server_runtime().serve_worker_session, worker_tokens={"worker-a": "worker-secret"}
    )
    business = [message for message in socket.sent_messages() if message.control or message.payload]
    rejected = business[0].payload[0]
    assert isinstance(rejected, RecoveryRejected)
    assert rejected.arguments.register_message_id == initial.message_id
    assert isinstance(business[1], Registered)
    assert required(store.jobs.get_job(job.id)).state is JobState.DONE
