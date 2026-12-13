import asyncio
from unittest.mock import AsyncMock

import pytest
from fastapi import WebSocketDisconnect

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.contracts.protocol import (
    MAX_PAYLOAD_ITEMS,
    AcceptResultArguments,
    AcceptResultRequest,
    AcceptResultResponse,
    AssignmentArguments,
    CodingResult,
    ConversationResult,
    ExecuteRequest,
    ExecuteResult,
    ExecutionIdentity,
    Failed,
    FlowReceipt,
    Heartbeat,
    InitialTaskResult,
    Inventory,
    ProtocolError,
    RecoveryDecision,
    RecoveryDescriptor,
    Register,
    Registered,
    ResultAcceptance,
    ServerPayload,
    Started,
    Succeeded,
    TerminalPayload,
    WorkerMessage,
    WorkerMessageUnion,
    accept_result_id,
    call_header,
    execution_call_id,
    message_header,
    parse_server_message,
    result_header,
    terminal_id,
)
from app.contracts.result_models import ResultPending
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.conversation import ConversationBroker
from app.controler.workers.transport import serve_worker
from app.controler.workflow.service import ControlService
from app.domain.models import FlowState, JobState, WorkerStatus, WorkspaceInventory
from app.persistence.console import ConsoleStore
from app.persistence.records import required
from app.persistence.workers import WorkerStore
from tests.test_communication_session import Socket
from tests.test_conversation_history import SESSION
from tests.test_workflow_transactions import accepted_coding
from tests.wire import worker_message
from tests.worker_fixtures import inventory, server_callbacks
from tests.workspace_fixtures import report_settled

pytestmark = pytest.mark.usefixtures("recording_resources")


@pytest.fixture
def queued_coding(store):
    from app.domain.models import JobKind
    from tests.flow_fixtures import enqueue_job

    # These scripted peers exercise a coding dispatch after workspace initialization.
    flow = store.flows.create_flow("owner/repo", 8, 42)
    with store.connection() as conn:
        conn.execute("INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at)"
                     " VALUES(%s,'worker-1',%s,1,now())", (flow.id, "a" * 32))
    from app.contracts.protocol import CodingTask
    task = CodingTask(flow_id=flow.id, attempt_id=flow.required_attempt_id, repo=flow.repo,
                      issue_number=8, task_content="Real issue", branch="flow/implement-task",
                      base_branch="trunk")
    enqueue_job(store, flow.id, JobKind.CODING, {"coding": task.model_dump(mode="json")})
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/implement-task")
    delivery.base_branch = "trunk"
    store.attempts.update_delivery(delivery)
    job, = store.jobs.list_jobs(flow.id)
    return flow, job


def register_message(
    worker_id: str = "worker-1", recovery: RecoveryDescriptor | None = None,
    *, inventory_items: list[WorkspaceInventory] | None = None,
) -> Register:
    items = inventory() if inventory_items is None else inventory_items
    return Register(
        **message_header(None), control="register", worker_id=worker_id,
        coding_agent="codex",
        workspace=next(item.workspace for item in items if item.repository is None),
        repo_workspace_limit=2, inventory=items,
        recoveries=[recovery] if recovery is not None else [],
        inventory_complete=True, inference=None, payload=[],
    )


def recovery_registration(store, job, recovery=None):
    """Report the same concrete locations and binding selected by the real repository."""
    items = []
    for workspace in store.workers.list_workspaces(job.assigned_worker_id):
        binding = store.flows.get_worker_execution(job.assigned_worker_id, workspace.workspace)
        items.append(WorkspaceInventory(
            workspace=workspace.workspace, repository=workspace.repository,
            generation=workspace.generation, flow_id=binding.flow_id if binding else None,
        ))
    return register_message(job.assigned_worker_id, recovery, inventory_items=items)


def terminal_items(terminal: TerminalPayload) -> tuple[ExecuteResult, AcceptResultRequest]:
    identity = terminal_id(terminal)
    payload = terminal.result if isinstance(terminal, Succeeded) else None
    assert not isinstance(payload, InitialTaskResult)
    result = ExecuteResult(
        **result_header(execution_call_id(terminal.job_id, terminal.assignment_token), identity),
        method="worker.execute", job_id=terminal.job_id, assignment_token=terminal.assignment_token,
        result=payload,
        error=terminal.error if isinstance(terminal, Failed) else None,
    )
    accept = AcceptResultRequest(
        **call_header(accept_result_id(identity)), method="server.accept_result",
        arguments=AcceptResultArguments(
            job_id=terminal.job_id, assignment_token=terminal.assignment_token, result_id=identity,
        ),
    )
    return result, accept


def sent_items(raws: list[str]) -> list[ServerPayload]:
    return [item for raw in raws for item in parse_server_message(raw).payload]


class ScriptedSocket:
    """Script an external worker while the server owns actual assignment/result transitions."""

    def __init__(self, *, worker_id="worker-1", token="worker-secret", registration=None):
        self.worker_id = worker_id
        self.registration = registration or register_message(worker_id)
        self.headers = {"x-flowtool-worker-id": worker_id, "authorization": f"Bearer {token}"}
        self.accepted = False
        self.closed = None
        self.sent: list[str] = []
        self._step = 0
        self.assignment_sent = asyncio.Event()

    async def accept(self):
        self.accepted = True

    async def close(self, code=1000):
        self.closed = code

    async def send_text(self, data):
        self.sent.append(data)
        if any(isinstance(item, ExecuteRequest) for item in parse_server_message(data).payload):
            self.assignment_sent.set()

    def assignment(self) -> tuple[AssignmentArguments, str]:
        for raw in self.sent:
            message = parse_server_message(raw)
            for item in message.payload:
                if isinstance(item, ExecuteRequest):
                    assert message.connection_epoch is not None
                    return item.arguments, message.connection_epoch
        raise AssertionError("assignment not sent")

    async def receive_text(self):
        self._step += 1
        if self._step == 1:
            return self.registration.model_dump_json()
        await self.assignment_sent.wait()
        assignment, epoch = self.assignment()
        if self._step == 2:
            started = Started(
                **call_header(), method="server.execution_started",
                arguments=ExecutionIdentity(job_id=assignment.job_id,
                                             assignment_token=assignment.assignment_token),
            )
            return worker_message(started, epoch=epoch).model_dump_json()
        if self._step == 3:
            return worker_message(*terminal_items(Succeeded(
                job_id=assignment.job_id, assignment_token=assignment.assignment_token,
                result=CodingResult(session_id="session-1", last_message="failed", exit_code=1),
            )), epoch=epoch).model_dump_json()
        raise WebSocketDisconnect()


class WaitingSocket(ScriptedSocket):
    async def receive_text(self):
        if self._step == 0:
            self._step = 1
            return self.registration.model_dump_json()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")


@pytest.mark.parametrize("across_pages", [False, True])
async def test_registration_rejects_duplicate_job_before_reconciling_page(server_runtime, across_pages):
    callbacks = server_callbacks(server_runtime(), "worker", "epoch")
    registration = callbacks.registration
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.on_published()
    recovery = RecoveryDescriptor(job_id=1, assignment_token="token", state="received")
    first = callbacks.register.model_copy(update={"inventory_complete": False, "recoveries": [recovery]})
    if across_pages:
        await callbacks._handle_inventory_page(first)
        callbacks.session.send.reset_mock()
        repeated = first.model_copy(update={"inventory": []})
    else:
        repeated = first.model_copy(update={"recoveries": [recovery, recovery]})
    with pytest.raises(ProtocolViolation, match="duplicate execution"):
        await callbacks._handle_inventory_page(repeated)
    callbacks.session.send.assert_not_awaited()
    assert not registration.ready


@pytest.mark.parametrize("superseded", [False, True])
async def test_registration_gates_dispatch_until_the_current_epoch_finishes(store, queued_coding, server_runtime, superseded):
    _, job = queued_coding
    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-1", "epoch")

    async def send(reply):
        assert not callbacks.registered
        return True

    callbacks.session.send = AsyncMock(side_effect=send)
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

    last = Inventory(**message_header(callbacks.epoch), control="inventory", payload=[],
                     inventory=[], recoveries=[], inventory_complete=True)
    if superseded:
        server_callbacks(runtime, "worker-1", "new-epoch").on_published()
        with pytest.raises(ProtocolViolation, match="no longer owns"):
            await callbacks.routes.route(last).run()
        assert not callbacks.registered
        callbacks.session.send.assert_awaited_once()
    else:
        await callbacks.routes.route(last).run()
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
    (token, (job, initializing)), = callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    await initializing
    await callbacks.routes.prepare()
    await callbacks.poll()
    started = Started(**call_header(), method="server.execution_started",
                      arguments=ExecutionIdentity(job_id=job.id, assignment_token=token))
    await callbacks.on_started(started, worker_message(started, epoch="epoch"))
    executing = console.detail(flow.id)
    assert executing.state_version > claimed.state_version
    assert "正在执行" in executing.reason and executing.next_condition == "等待 Worker 返回执行结果"


async def test_queue_head_drops_a_superseded_claim_without_sending_or_closing(store, queued_coding, server_runtime):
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
        assert not any(isinstance(item, ExecuteRequest) for call in callbacks.session.send.call_args_list
                       for item in call.args[0].payload)
        persisted = required(store.jobs.get_job(job.id))
        assert persisted.started_at is None and persisted.dispatch_authorized_at is None
        assert persisted.assignment_token == "reassigned-token"
    finally:
        await callbacks.aclose()


async def test_gateway_never_acknowledges_an_uncommitted_result(store, queued_coding, monkeypatch, server_runtime):
    handler, socket = server_runtime(), ScriptedSocket()

    async def unfinished(*args):
        raise ResultPending("GitHub outcome requires reconciliation")

    monkeypatch.setattr(handler.results, "_apply", unfinished)
    await serve_worker(socket, serve=handler.serve_worker_session,
                       worker_tokens={"worker-1": "worker-secret"})
    persisted = required(store.jobs.get_job(queued_coding[1].id))
    assert persisted.result_payload is not None and persisted.result_received_at is not None
    assert persisted.result_applied_at is None
    assert not any(isinstance(item, AcceptResultResponse) for item in sent_items(socket.sent))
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
    class ObservedSocket(WaitingSocket):
        def __init__(self):
            super().__init__()
            self.registered = asyncio.Event()

        async def send_text(self, data):
            await super().send_text(data)
            if isinstance(parse_server_message(data), Registered):
                self.registered.set()

        async def close(self, code=1000):
            await super().close(code)
            if self is first:
                raise WebSocketDisconnect(1006)

    handler = server_runtime()
    peers = handler.gateway
    first, second = ObservedSocket(), ObservedSocket()
    first_session = asyncio.create_task(serve_worker(
        first, serve=handler.serve_worker_session, worker_tokens={"worker-1": "worker-secret"},
    ))
    tasks = [first_session]
    try:
        await asyncio.wait_for(first.registered.wait(), 2)
        previous = peers.get("worker-1")
        assert previous is not None
        tasks.append(asyncio.create_task(serve_worker(
            second, serve=handler.serve_worker_session, worker_tokens={"worker-1": "worker-secret"},
        )))
        await asyncio.wait_for(first_session, 2)
        await asyncio.wait_for(second.registered.wait(), 2)
        current = peers.get("worker-1")
        assert current is not None and current is not previous
        assert current.session.epoch != previous.session.epoch
        worker, = store.workers.list_workers()
        assert worker.connection_epoch == current.session.epoch and worker.status is WorkerStatus.ONLINE
        assert previous.session.closed and first.closed == 1012
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_overlapping_replacements_do_not_republish_old_route(store, server_runtime):
    # B waits for A's close while C supersedes B. Finishing A must not publish B again.
    closing, release = asyncio.Event(), asyncio.Event()

    class ClosingSocket(Socket):
        def __init__(self, slow=False):
            super().__init__()
            self.slow = slow
            self.headers = {"x-flowtool-worker-id": "worker-1",
                            "authorization": "Bearer worker-secret"}
            self.incoming.put_nowait(register_message().model_dump_json())

        async def accept(self):
            pass

        async def close(self, code=1000):
            if self.slow:
                closing.set()
                await release.wait()

    handler = server_runtime()
    gateway = handler.gateway
    broker = ConversationBroker(gateway)
    tokens = {"worker-1": "worker-secret"}
    first, second, third = ClosingSocket(True), ClosingSocket(), ClosingSocket()
    tasks = [asyncio.create_task(serve_worker(first, serve=handler.serve_worker_session, worker_tokens=tokens))]

    async def next_business(socket):
        while True:
            message = parse_server_message(await asyncio.wait_for(socket.sent.get(), 2))
            if message.control is not None or message.payload:
                return message

    def only_receipt_acks(socket):
        while not socket.sent.empty():
            message = parse_server_message(socket.sent.get_nowait())
            assert message.control is None and message.payload == [] and message.ack

    try:
        assert isinstance(await next_business(first), Registered)
        query = asyncio.create_task(broker.query("worker-1", HistoryQuery(session_id=SESSION)))
        await next_business(first)
        tasks.append(asyncio.create_task(serve_worker(second, serve=handler.serve_worker_session, worker_tokens=tokens)))
        await asyncio.wait_for(closing.wait(), 2)
        with pytest.raises(ConversationFailure, match="worker_unavailable"):
            await asyncio.wait_for(query, 2)
        only_receipt_acks(second)
        tasks.append(asyncio.create_task(serve_worker(third, serve=handler.serve_worker_session, worker_tokens=tokens)))
        registered = await next_business(third)
        assert isinstance(registered, Registered)
        newest = gateway.get("worker-1")
        assert newest is not None
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks[:2]), 2)
        assert gateway.get("worker-1") is newest
        assert newest.session.epoch == registered.connection_epoch
        only_receipt_acks(second)
        worker, = store.workers.list_workers()
        assert worker.connection_epoch == newest.session.epoch and worker.status is WorkerStatus.ONLINE
    finally:
        release.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("disconnect_after_start", [False, True])
async def test_gateway_disconnect_policy(store, queued_coding, disconnect_after_start, server_runtime):
    class DisconnectingSocket(ScriptedSocket):
        async def receive_text(self):
            if self._step == (2 if disconnect_after_start else 1):
                raise WebSocketDisconnect()
            return await super().receive_text()

    await serve_worker(DisconnectingSocket(), serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-1": "worker-secret"})
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert job.state is JobState.RUNNING and job.result_received_at is None
    assert (job.started_at is not None) == disconnect_after_start
    binding = required(store.flows.get_flow_execution(job.flow_id))
    assert binding.released_at is None
    assert next(w for w in store.workers.list_workspaces("worker-1")
                if w.workspace == job.workspace).current_job_id == job.id


@pytest.mark.parametrize("evidence", ["received", "started", "missing", "live", "result_first", "signing_failed"])
async def test_redelivery_accepts_live_traffic_without_a_second_started(store, queued_coding, server_runtime, evidence, monkeypatch):
    # Started may be lost or already persisted. Either way the worker can resume
    # with a heartbeat, or finish offline before the resend reaches the wire.
    runtime = server_runtime()
    original = server_callbacks(runtime, "worker-1", "old")
    original.session.send = AsyncMock(return_value=True)
    original.on_published()
    await original.on_opened()
    job = store.assignments.assign_job("worker-1", "token", "old")
    assert store.assignments.authorize_dispatch(job.id, "worker-1", "token", "old")
    if evidence == "live":
        assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-1", "token", "old")
    original.on_closed()

    if evidence == "signing_failed":
        monkeypatch.setattr(runtime.coordinator, "issue_push_secret", AsyncMock(side_effect=RuntimeError("signing")))
    callbacks = server_callbacks(runtime, "worker-1", "new")
    if evidence == "started":
        callbacks.register.unconfirmed_writers = [job.flow_id]
        callbacks.register.receipts = [FlowReceipt(flow_id=job.flow_id, job_id=job.id, assignment_token="token")]
    if evidence == "received":
        callbacks.register.recoveries = [
            RecoveryDescriptor(job_id=job.id, assignment_token="token", state=evidence)
        ]
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.on_published()
    try:
        await callbacks.on_opened()
        await callbacks.routes.prepare()
        if evidence == "started":
            assert not callbacks.session.send.await_args.args[0].recoveries
            terminal, accept = terminal_items(Failed(job_id=job.id, assignment_token="token", error="lost executor"))
            await callbacks.routes.route(worker_message(terminal, accept, epoch="new")).run()
            assert store.jobs.get_job(job.id).state is JobState.FAILED
            assert store.flows.get_flow(job.flow_id).state is FlowState.BLOCKED
            return
        if evidence == "result_first":
            terminal, accept = terminal_items(Failed(job_id=job.id, assignment_token="token", error="offline"))
            await callbacks.routes.route(worker_message(terminal, accept, epoch="new")).run()
            assert store.jobs.get_job(job.id).result_applied_at is not None
            assert not callbacks.dispatch.executions
            return
        for _, task in list(runtime.coordinator.claims["worker-1", "new"].pending.values()):
            await task
        await callbacks.routes.prepare()
        await callbacks.poll()
        sent = [item for call in callbacks.session.send.call_args_list for item in call.args[0].payload]
        if evidence == "signing_failed":
            # Speculative signing failure must not finish a live job or hide its deadline.
            assert not sent and store.jobs.get_job(job.id).recovery_deadline is not None
        else:
            request, = sent
            assert isinstance(request, ExecuteRequest)
            assert (request.arguments.job_id, request.arguments.assignment_token) == (job.id, "token")
        if evidence != "received":
            heartbeat = Heartbeat(**message_header("new"), control="heartbeat", payload=[],
                                  job_id=job.id, assignment_token="token")
            await callbacks.routes.route(heartbeat).run()
            assert callbacks.matches_current(job.id, "token")
            current = store.jobs.get_job(job.id)
            assert current.started_at is not None and current.recovery_deadline is None
    finally:
        await callbacks.aclose()


@pytest.mark.parametrize("piggyback", [False, True])
async def test_expired_initial_receipt_needs_no_new_lease(store, server_runtime, piggyback):
    # No delivery branch exists yet. An expired lease must not prevent terminal replay.
    from tests.test_workspace_claims import claim, queued

    runtime = server_runtime(clock=store.now)
    original = server_callbacks(runtime, "worker-1", "old")
    original.session.send = AsyncMock(return_value=True)
    original.on_published()
    await original.on_opened()
    queued(store)
    job = claim(store, "worker-1", "claim", "old")
    assert store.assignments.authorize_dispatch(job.id, "worker-1", "claim", "old")
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-1", "claim", "old")
    original.on_closed()
    deadline = store.jobs.get_job(job.id).recovery_deadline
    assert deadline is not None
    store._db._clock = lambda: deadline
    store.assignments.sweep_expired_assignments()
    items = terminal_items(Failed(job_id=job.id, assignment_token="claim", error="executor lost"))
    for epoch in ("new", "ack-lost"):
        cb = server_callbacks(runtime, "worker-1", epoch)
        cb.register.unconfirmed_writers = [job.flow_id]
        cb.register.receipts = [FlowReceipt(flow_id=job.flow_id, job_id=job.id, assignment_token="claim")]
        cb.session.send = AsyncMock(return_value=True)
        cb.bind(Dispatcher())
        cb.routes.freeze()
        cb.on_published()
        await cb.on_opened()
        try:
            message = Heartbeat(
                **message_header(epoch), control="heartbeat", job_id=job.id,
                assignment_token="claim", payload=list(items),
            ) if piggyback else worker_message(*items, epoch=epoch)
            await cb.routes.route(message).run()
            assert isinstance(cb.session.send.await_args.args[0].payload[0], AcceptResultResponse)
            assert store.jobs.get_job(job.id).state is JobState.FAILED
            assert store.flows.get_flow(job.flow_id).state is FlowState.BLOCKED
            assert not cb.dispatch.executions
        finally:
            await cb.aclose()
            cb.on_closed()


async def test_reconnect_confirms_each_flow_only_on_its_own_traffic(store, server_runtime):
    # One lost executor must not block a sibling's offline result or renew the lost lease.
    from tests.test_workspace_claims import claim, queued

    runtime = server_runtime()
    original = server_callbacks(runtime, "worker-1", "old")
    original.register.inventory.append(WorkspaceInventory(
        workspace="c" * 32, repository="owner/repo", generation=1, flow_id=None,
    ))
    original.on_published()
    original.session.send = AsyncMock(return_value=True)
    await original.on_opened()
    jobs = []
    for issue in (1, 2):
        queued(store, issue)
        job = claim(store, "worker-1", str(issue), "old")
        assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-1", str(issue), "old")
        jobs.append(job)
    lost, completed = jobs
    original.on_closed()
    with store.transaction() as tx:
        tx.lock_workflow(lost.flow_id)
        tx.stops.request(lost.flow_id)
    assert store.stops.pending_for_worker("worker-1")
    deadline = store.jobs.get_job(lost.id).recovery_deadline
    assert deadline is not None

    callbacks = server_callbacks(runtime, "worker-1", "new")
    callbacks.register.inventory = original.register.inventory
    # The stop target is the 33rd writer, on the final page.
    callbacks.register.inventory_complete = False
    callbacks.register.unconfirmed_writers = list(range(1000, 1000 + MAX_PAYLOAD_ITEMS))
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()
    callbacks.session.send.assert_awaited_once()
    assert not callbacks.registered and not callbacks.is_stopping(lost.id)
    last = Inventory(**message_header("new"), control="inventory", payload=[], inventory=[], recoveries=[],
                     unconfirmed_writers=[lost.flow_id], inventory_complete=True)
    await callbacks.routes.route(last).run()
    assert callbacks.session.send.await_count == 2
    assert callbacks.registered and not callbacks.session.send.await_args.args[0].recoveries
    assert not callbacks.matches_current(lost.id, "1")
    assert not callbacks.matches_current(completed.id, "2")
    assert set(callbacks.dispatch.flows) == {lost.flow_id, completed.flow_id}

    result, accept = terminal_items(Failed(job_id=completed.id, assignment_token="2", error="offline"))
    await callbacks.routes.route(worker_message(result, accept, epoch="new")).run()
    assert store.jobs.get_job(completed.id).result_applied_at is not None
    assert set(callbacks.dispatch.flows) == {lost.flow_id}
    await callbacks.poll()
    assert callbacks.session.receive_deadline is None
    assert store.stops.pending_for_worker("worker-1")
    assert store.jobs.get_job(lost.id).recovery_deadline == deadline
    assert not callbacks.matches_current(lost.id, "1")


async def test_gateway_resumes_started_assignment_under_a_new_epoch(store, server_runtime):
    job, _ = accepted_coding(store, receive=False)
    registration = recovery_registration(store, job)

    class RecoveringSocket(ScriptedSocket):
        def __init__(self):
            super().__init__(worker_id="worker-a", registration=registration)
            self.resumed = asyncio.Event()

        async def send_text(self, raw):
            await super().send_text(raw)
            if isinstance(parse_server_message(raw), Registered):
                self.resumed.set()

        async def receive_text(self):
            self._step += 1
            if self._step == 1:
                return registration.model_dump_json()
            if self._step == 2:
                await self.resumed.wait()
                resumed = next(m for m in map(parse_server_message, self.sent) if isinstance(m, Registered))
                return Heartbeat(
                    **message_header(resumed.connection_epoch), control="heartbeat", payload=[],
                    job_id=job.id, assignment_token=job.assignment_token,
                ).model_dump_json()
            raise WebSocketDisconnect()

    socket = RecoveringSocket()
    await serve_worker(socket, serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-a": "worker-secret"})
    resumed = next(m for m in map(parse_server_message, socket.sent) if isinstance(m, Registered))
    assert not resumed.recoveries
    worker, = store.workers.list_workers()
    assert worker.connection_epoch == resumed.connection_epoch != "epoch-a"
    persisted = required(store.jobs.get_job(job.id))
    assert persisted.state is JobState.RUNNING and persisted.heartbeat_at is not None
    assert store.assignments.assignment_active(job.id, "worker-a", job.assignment_token, worker.connection_epoch)
    assert not store.assignments.assignment_active(job.id, "worker-a", job.assignment_token, "epoch-a")


@pytest.mark.parametrize("first,code", [
    (worker_message(ConversationResult(
        **result_header("1" * 32), method="worker.history", error="query_busy",
    ), epoch="old"), "protocol_violation"),
    (register_message(worker_id="other-worker"), "protocol_violation"),
    (register_message().model_copy(update={"protocol_version": 99}), "invalid_message"),
])
async def test_transport_checks_actual_first_message_before_session_dispatch(first, code):
    class BadFirstSocket(ScriptedSocket):
        async def receive_text(self):
            return first.model_dump_json()

    socket, serve = BadFirstSocket(), AsyncMock()
    await serve_worker(socket, worker_tokens={"worker-1": "worker-secret"}, serve=serve)
    serve.assert_not_called()
    assert socket.accepted and socket.closed == 1008 and len(socket.sent) == 1
    error = parse_server_message(socket.sent[0])
    assert isinstance(error, ProtocolError) and error.code == code


@pytest.mark.parametrize("failure", ["disconnected", "runtime", "database", "cancel", "sealed"])
async def test_handler_cleanup_joins_communication_before_presence_and_propagates_errors(
    store, monkeypatch, failure, server_runtime,
):
    closing, release, joined, registered, disconnect = (asyncio.Event() for _ in range(5))

    class ClosingSocket(WaitingSocket):
        async def receive_text(self):
            if self._step == 0:
                return await super().receive_text()
            await disconnect.wait()
            raise WebSocketDisconnect()

        async def send_text(self, raw):
            await super().send_text(raw)
            if isinstance(parse_server_message(raw), Registered):
                registered.set()

        async def close(self, code=1000):
            closing.set()
            await release.wait()
            joined.set()
            if failure == "disconnected":
                raise WebSocketDisconnect(1006)
            if failure == "runtime":
                raise RuntimeError("invalid socket close state")
            await super().close(code)

    disconnected = WorkerStore.worker_disconnected

    def record_disconnect(repository, worker_id, reason=None, connection_epoch=""):
        assert joined.is_set()
        disconnected(repository, worker_id, reason, connection_epoch)
        if failure == "database":
            raise ConnectionError("database disconnect failed")

    monkeypatch.setattr(WorkerStore, "worker_disconnected", record_disconnect)
    handler, socket = server_runtime(), ClosingSocket()
    peers = handler.gateway
    if failure == "sealed":
        peers.seal()
    running = asyncio.create_task(serve_worker(
        socket, worker_tokens={"worker-1": "worker-secret"}, serve=handler.serve_worker_session,
    ))
    try:
        if failure != "sealed":
            await asyncio.wait_for(registered.wait(), 2)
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
            error = {"cancel": asyncio.CancelledError, "runtime": RuntimeError,
                     "database": ConnectionError}[failure]
            with pytest.raises(error):
                await asyncio.wait_for(running, 2)
        else:
            await asyncio.wait_for(running, 2)
        workers = store.workers.list_workers()
        assert not workers if failure == "sealed" else workers[0].status is WorkerStatus.OFFLINE
        assert peers.get("worker-1") is None
        assert all(isinstance(message, Registered) or (message.ack and not message.payload)
                   for message in map(parse_server_message, socket.sent))
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, peers.close(), return_exceptions=True)


@pytest.mark.parametrize("fail", [False, True])
async def test_only_successful_execution_message_refreshes_its_deadline(server_runtime, monkeypatch, fail):
    # A history reply can finish during an execution handler without changing its liveness decision.
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    routes = Dispatcher[WorkerMessageUnion](callbacks.session.record_peer_activity)
    history = ConversationResult(**result_header("1" * 32), method="worker.history", error="query_busy")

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
    started = Started(**call_header(), method="server.execution_started",
                      arguments=ExecutionIdentity(job_id=1, assignment_token="token"))
    reaction = routes.route(worker_message(started, epoch="epoch"))
    if fail:
        with pytest.raises(ValueError, match="handler failed"):
            await reaction.run()
        assert callbacks.session.receive_deadline == deadline
    else:
        await reaction.run()
        assert callbacks.session.receive_deadline > deadline


@pytest.mark.parametrize("batch", ["started", "heartbeat", "wrong_epoch", "ack", "reversed"])
async def test_control_and_payload_keep_order_and_trailing_acceptance(store, queued_coding, batch, server_runtime):
    # Started/T/A and heartbeat/history/T/A must not lose trailing lifecycle entries.
    class BatchedSocket(ScriptedSocket):
        async def receive_text(self):
            separate_started = batch in {"heartbeat", "wrong_epoch", "ack"}
            if self._step < 1 or (self._step == 1 and separate_started):
                return await super().receive_text()
            if self._step > (2 if separate_started else 1):
                raise WebSocketDisconnect()
            self._step += 1
            await self.assignment_sent.wait()
            args, epoch = self.assignment()
            started = Started(
                **call_header(), method="server.execution_started",
                arguments=ExecutionIdentity(job_id=args.job_id, assignment_token=args.assignment_token),
            )
            terminal, accept = terminal_items(Failed(
                job_id=args.job_id, assignment_token=args.assignment_token, error="executor exited",
            ))
            if batch in {"heartbeat", "wrong_epoch"}:
                history = ConversationResult(
                    **result_header("1" * 32), method="worker.history", error="query_busy",
                )
                return Heartbeat(
                    **message_header("old" if batch == "wrong_epoch" else epoch), control="heartbeat",
                    job_id=args.job_id, assignment_token=args.assignment_token,
                    payload=[history, terminal, accept],
                ).model_dump_json()
            if batch == "ack":
                return WorkerMessage(
                    **(message_header(epoch) | {"ack": True, "ack_id": "1" * 32}),
                    control=None, payload=[terminal, accept],
                ).model_dump_json()
            items = [terminal, started, accept] if batch == "reversed" else [started, terminal, accept]
            return worker_message(*items, epoch=epoch).model_dump_json()

    socket = BatchedSocket()
    await serve_worker(socket, serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-1": "worker-secret"})
    responses = [item for item in sent_items(socket.sent) if isinstance(item, AcceptResultResponse)]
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
    store, queued_coding, acceptance, monkeypatch, server_runtime,
):
    applied = asyncio.Event()
    callbacks = []

    class ObservedCallbacks(ServerCallbacks):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            callbacks.append(self)

    monkeypatch.setattr("app.controler.runtime.ServerCallbacks", ObservedCallbacks)

    class SplitSocket(ScriptedSocket):
        async def receive_text(self):
            if self._step < 2:
                return await super().receive_text()
            self._step += 1
            args, epoch = self.assignment()
            terminal, accept = terminal_items(Failed(
                job_id=args.job_id, assignment_token=args.assignment_token, error="executor exited",
            ))
            if self._step == 3:
                return worker_message(terminal, epoch=epoch).model_dump_json()
            if self._step == 4:
                await applied.wait()
                assert set(callbacks[0].dispatch.executions) == {(args.job_id, args.assignment_token)}
                assert required(store.jobs.get_job(args.job_id)).result_applied_at is not None
                assert not any(isinstance(item, AcceptResultResponse) for item in sent_items(self.sent))
                if acceptance == "heartbeat":
                    return Heartbeat(
                        **message_header(epoch), control="heartbeat", job_id=args.job_id,
                        assignment_token=args.assignment_token, payload=[],
                    ).model_dump_json()
                if acceptance != "absent":
                    return worker_message(accept, epoch=epoch).model_dump_json()
            if self._step == 5 and acceptance == "heartbeat":
                return worker_message(accept, epoch=epoch).model_dump_json()
            raise WebSocketDisconnect()

        async def send_text(self, raw):
            if acceptance == "write_failed" and any(
                isinstance(item, AcceptResultResponse) for item in parse_server_message(raw).payload
            ):
                raise ConnectionError("response lost")
            await super().send_text(raw)

    handler, socket = server_runtime(), SplitSocket()
    apply = handler.results._apply

    async def commit(job_id):
        state = await apply(job_id)
        applied.set()
        return state

    monkeypatch.setattr(handler.results, "_apply", commit)
    await serve_worker(socket, serve=handler.serve_worker_session,
                       worker_tokens={"worker-1": "worker-secret"})
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert job.result_applied_at is not None
    assert ((job.id, job.assignment_token) not in callbacks[0].dispatch.executions) == (acceptance in {"later", "heartbeat"})


@pytest.mark.parametrize("defect", ["execution_id", "terminal_id", "accept_id", "result_id", "missing"])
async def test_result_identities_and_durable_inbox_are_required(store, queued_coding, defect, server_runtime):
    class InvalidResultSocket(ScriptedSocket):
        async def receive_text(self):
            if self._step < 2:
                return await super().receive_text()
            if self._step > 2:
                raise WebSocketDisconnect()
            self._step += 1
            args, epoch = self.assignment()
            terminal, accept = terminal_items(Failed(
                job_id=args.job_id, assignment_token=args.assignment_token, error="failed",
            ))
            if defect == "execution_id":
                terminal.reply_to = "1" * 32
            elif defect == "terminal_id":
                terminal.message_id = "1" * 32
            elif defect == "accept_id":
                accept.message_id = "1" * 32
            elif defect == "result_id":
                accept.arguments.result_id = "1" * 32
            return worker_message(*([accept] if defect == "missing" else [terminal, accept]),
                                  epoch=epoch).model_dump_json()

    socket = InvalidResultSocket()
    await serve_worker(socket, serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-1": "worker-secret"})
    assert socket.closed == 1008
    assert not any(isinstance(item, AcceptResultResponse) for item in sent_items(socket.sent))
    job = required(store.jobs.get_job(queued_coding[1].id))
    assert (job.result_payload is not None) == (defect in {"accept_id", "result_id"})


@pytest.mark.parametrize("committed,with_accept,last_page", [
    (True, True, True), (True, False, True), (False, True, True), (True, True, False),
])
async def test_registration_only_answers_actual_committed_acceptance(
    store, prepared_initial, monkeypatch, committed, with_accept, last_page, server_runtime,
):
    _flow, subject, _, request, _ = prepared_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    terminal = Failed(job_id=job.id, assignment_token=job.assignment_token, error="failed offline")
    assert store.assignments.record_assignment_result(job.id, "worker-a", job.assignment_token,
                                                  "epoch", terminal) == "pending"
    if committed:
        await subject.results.apply(job.id)
    _, accept = terminal_items(terminal)
    initial = recovery_registration(store, job)

    # A recovered execution may finish confirming its result before the final inventory page.
    initial.inventory_complete = last_page

    class RegistrationSocket(WaitingSocket):
        def __init__(self):
            super().__init__(worker_id="worker-a", registration=initial)
            self.registered = asyncio.Event()

        async def receive_text(self):
            if self._step == 0:
                return await super().receive_text()
            await self.registered.wait()
            if self._step == 1 and with_accept:
                self._step += 1
                assert not any(isinstance(item, AcceptResultResponse) for item in sent_items(self.sent))
                registered = next(m for m in map(parse_server_message, self.sent) if isinstance(m, Registered))
                return worker_message(accept, epoch=registered.connection_epoch).model_dump_json()
            raise WebSocketDisconnect()

        async def send_text(self, raw):
            await super().send_text(raw)
            if isinstance(parse_server_message(raw), Registered):
                assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed
                self.registered.set()

    async def pending(job_id):
        raise ResultPending("result application is not committed")

    handler, socket = server_runtime(), RegistrationSocket()
    monkeypatch.setattr(handler.results, "_apply", pending)
    await serve_worker(socket, serve=handler.serve_worker_session,
                       worker_tokens={"worker-a": "worker-secret"})
    responses = [item for item in sent_items(socket.sent) if isinstance(item, AcceptResultResponse)]
    assert len(responses) == int(committed and with_accept)
    if responses:
        assert responses[0].reply_to == accept.message_id
    assert (required(store.jobs.get_job(job.id)).result_applied_at is not None) == committed
    registered = next(m for m in map(parse_server_message, socket.sent) if isinstance(m, Registered))
    assert not registered.recoveries
    assert registered.ready is last_page
    assert socket.closed == (1013 if with_accept and not committed else 1000)


async def test_duplicate_prior_job_result_does_not_retire_current_assignment(store, prepared_initial, server_runtime):
    flow, subject, _, request, _ = prepared_initial
    previous = required(store.jobs.get_job(request.arguments.job_id))
    old_terminal = Failed(job_id=previous.id, assignment_token=previous.assignment_token, error="old failure")
    old_t, old_a = terminal_items(old_terminal)
    assert store.assignments.record_assignment_result(previous.id, "worker-a", previous.assignment_token,
                                                  "epoch", old_terminal) == "pending"
    await subject.results.apply(previous.id)
    report_settled(store, previous.id, epoch="epoch")
    assert ControlService(database=store.database).retry(flow)
    following = next(job for job in store.jobs.list_jobs(flow.id) if job.state is JobState.QUEUED)
    registration = recovery_registration(store, previous, None)

    class DuplicateSocket(ScriptedSocket):
        async def receive_text(self):
            if self._step == 2:
                self._step += 1
                args, epoch = self.assignment()
                new_t, new_a = terminal_items(Failed(
                    job_id=args.job_id, assignment_token=args.assignment_token, error="new failure",
                ))
                return worker_message(old_t, old_a, new_t, new_a, epoch=epoch).model_dump_json()
            return await super().receive_text()

    socket = DuplicateSocket(worker_id="worker-a", registration=registration)
    await serve_worker(socket, serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-a": "worker-secret"})
    responses = [item for item in sent_items(socket.sent) if isinstance(item, AcceptResultResponse)]
    assert [item.result.job_id for item in responses] == [previous.id, following.id]
    assert required(store.jobs.get_job(following.id)).result_applied_at is not None
    assert socket.closed == 1000


async def test_split_result_acceptance_orders_same_flow_successor_after_ack(store, queued_coding, server_runtime, monkeypatch):
    # Completion releases the DB claim before A. A prepared successor must wait for
    # the ACK that makes this Flow's worker journal replaceable on the ordered writer.
    built = []
    from_job = ExecuteRequest.from_job

    def build(job, task, **settings):
        built.append(job.id)
        return from_job(job, task, **settings)

    monkeypatch.setattr(ExecuteRequest, "from_job", staticmethod(build))
    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    routes = Dispatcher[WorkerMessageUnion]()
    callbacks.bind(routes)
    routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()
    await callbacks.routes.prepare()
    await callbacks.poll()
    (token, (job, initializing)), = callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    await initializing
    assert built == []
    await callbacks.routes.prepare()
    await callbacks.poll()
    started = Started(**call_header(), method="server.execution_started",
                      arguments=ExecutionIdentity(job_id=job.id, assignment_token=token))
    await callbacks.on_started(started, worker_message(started, epoch="epoch"))
    terminal, accept = terminal_items(Failed(job_id=job.id, assignment_token=token, error="failed"))
    await callbacks.on_result(terminal, worker_message(terminal, epoch="epoch"))
    assert required(store.jobs.get_job(job.id)).result_applied_at is not None
    assert ControlService(database=store.database).retry(queued_coding[0])
    report_settled(store, job.id, epoch="epoch")
    await callbacks.routes.prepare()
    await callbacks.poll()
    (following_token, (following, initializing)), = callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending.items()
    await initializing
    try:
        await callbacks.routes.prepare()
        await callbacks.poll()
        assert following_token not in callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending and callbacks.dispatch.executions[following.id, following_token].inputs is not None
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is None
        assert built == [job.id]  # The initialized successor is queued without a wire call.
        await callbacks.on_accept_result(accept, worker_message(accept, epoch="epoch"))
        await callbacks.routes.prepare()
        await callbacks.poll()
        sent = [item for call in callbacks.session.send.call_args_list for item in call.args[0].payload]
        assert [type(item) for item in sent] == [ExecuteRequest, AcceptResultResponse, ExecuteRequest]
        assert built == [job.id, following.id]
        assert set(callbacks.dispatch.executions) == {(following.id, following_token)} and not callbacks.coordinator.claims[callbacks.worker_id, callbacks.epoch].pending
        assert required(store.jobs.get_job(following.id)).dispatch_authorized_at is not None
    finally:
        await callbacks.aclose()

    callbacks.on_closed()
    # Lose the ACK and B twice, then lose only B. The same durable claim must
    # follow each missing ACK and never need another result after it was received.
    for epoch, acknowledged in (("second", False), ("third", False), ("fourth", True)):
        callbacks = server_callbacks(runtime, "worker-1", epoch)
        callbacks.register.receipts = [] if acknowledged else [FlowReceipt(
            flow_id=job.flow_id, job_id=job.id, assignment_token=token,
        )]
        callbacks.session.send = AsyncMock(return_value=True)
        callbacks.bind(Dispatcher())
        callbacks.routes.freeze()
        callbacks.on_published()
        try:
            await callbacks.on_opened()
            await callbacks.routes.prepare()
            await callbacks.poll()
            if not acknowledged:
                assert not any(call.args[0].payload for call in callbacks.session.send.call_args_list)
                await callbacks.routes.route(worker_message(terminal, accept, epoch=epoch)).run()
            await callbacks.routes.prepare()
            for _, task in list(callbacks.coordinator.claims["worker-1", epoch].pending.values()):
                await task
            await callbacks.routes.prepare()
            await callbacks.poll()
            sent = [item for call in callbacks.session.send.call_args_list for item in call.args[0].payload]
            assert [type(item) for item in sent] == (
                [ExecuteRequest] if acknowledged else [AcceptResultResponse, ExecuteRequest]
            )
            assert (sent[-1].arguments.job_id, sent[-1].arguments.assignment_token) == (following.id, following_token)
            if acknowledged:
                # An old assignment cannot renew a newer one. Started still allows
                # the same request to be resent to the original executor.
                assert store.assignments.reopen_dispatch(
                    following.id, "worker-1", "old", epoch, job.flow_id,
                ) is None
                assert store.assignments.start_assignment(
                    following.id, following.attempt_id, "worker-1", following_token, epoch,
                )
                assert store.assignments.reopen_dispatch(
                    following.id, "worker-1", following_token, epoch, job.flow_id,
                ) is not None
        finally:
            await callbacks.aclose()
            callbacks.on_closed()


async def test_repeated_result_acceptance_checks_identity_before_replaying(server_runtime):
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    _, accept = terminal_items(Failed(job_id=42, assignment_token="claim", error="failed"))
    reply = AcceptResultResponse(
        **result_header(accept.message_id), method=accept.method,
        result=ResultAcceptance(job_id=42, assignment_token="claim", state="failed"),
    )
    await callbacks._send(reply)
    # An already acknowledged call is answered even after the execution left this connection's queues.
    await callbacks.on_accept_result(accept, worker_message(accept, epoch="epoch"))
    assert callbacks.session.send.await_args.args[0].payload == [reply]
    collision = accept.model_copy(update={"arguments": accept.arguments.model_copy(update={"job_id": 43})})
    with pytest.raises(ProtocolViolation):
        await callbacks.on_accept_result(collision, worker_message(collision, epoch="epoch"))
    assert callbacks.session.send.await_count == 2


async def test_result_response_cache_is_bounded_and_idempotent_without_inventory_ack(store, server_runtime):
    callbacks = server_callbacks(server_runtime(), "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    for job_id in range(1, MAX_PAYLOAD_ITEMS * 3):
        reply = AcceptResultResponse(
            **result_header(call_header()["message_id"]), method="server.accept_result",
            result=ResultAcceptance(job_id=job_id, assignment_token="token", state="done"),
        )
        await callbacks._send(reply)
        await callbacks._send(reply.model_copy(update={"message_id": call_header()["message_id"]}))
        last = callbacks.session.send.call_args_list[-2:]
        assert last[0].args[0].payload == last[1].args[0].payload
    assert len(callbacks.replies._sent) == MAX_PAYLOAD_ITEMS * 2


@pytest.mark.parametrize("state", ["received", "archive"])
async def test_only_unstarted_stale_journal_is_rejected(store, completed_open_initial, server_runtime, state):
    _, _, _, request, _ = completed_open_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    initial = recovery_registration(store, job, RecoveryDescriptor(
        job_id=job.id, assignment_token="stale", state=state,
    ))

    class RejectedSocket(WaitingSocket):
        async def receive_text(self):
            if self._step == 0:
                return await super().receive_text()
            raise WebSocketDisconnect()

    socket = RejectedSocket(worker_id="worker-a", registration=initial)
    await serve_worker(socket, serve=server_runtime().serve_worker_session,
                       worker_tokens={"worker-a": "worker-secret"})
    business = [message for message in map(parse_server_message, socket.sent)
                if message.control or message.payload]
    reply, = business
    assert isinstance(reply, Registered)
    expected = RecoveryDecision(job_id=job.id, assignment_token="stale", action="reject")
    assert reply.recoveries == ([expected] if state == "received" else [])
    assert required(store.jobs.get_job(job.id)).state is JobState.DONE


@pytest.mark.parametrize("outcome", ["heartbeat", "timeout", "cancel", "late_start"])
async def test_silent_job_redelivers_once_without_disrupting_active_sibling(
    store, queued_coding, server_runtime, outcome,
):
    from tests.test_workspace_claims import claim, queued

    runtime = server_runtime(clock=store.now)
    cb = server_callbacks(runtime, "worker-1", "epoch")
    cb.register.inventory.append(WorkspaceInventory(
        workspace="c" * 32, repository="owner/repo", generation=1, flow_id=None,
    ))
    cb.session.send = AsyncMock(return_value=True)
    cb.bind(Dispatcher())
    cb.routes.freeze()
    cb.on_published()
    await cb.on_opened()
    try:
        job = claim(store, "worker-1", "silent", "epoch")
        inputs = await runtime.coordinator.initialize_execution(job, "worker-1", "silent", "epoch")
        cb.dispatch.add(job, inputs)
        await cb.poll()
        started = Started(**call_header(), method="server.execution_started",
                          arguments=ExecutionIdentity(job_id=job.id, assignment_token="silent"))
        if outcome != "late_start":
            await cb.routes.route(worker_message(started, epoch="epoch")).run()
        queued(store, 2)
        sibling = claim(store, "worker-1", "live", "epoch")
        assert store.assignments.authorize_dispatch(sibling.id, "worker-1", "live", "epoch")
        assert store.assignments.start_assignment(sibling.id, sibling.attempt_id, "worker-1", "live", "epoch")
        cb.dispatch.add(sibling)
        with store.connection() as conn:
            conn.execute("UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (store.now(), job.id))
        await cb.poll()
        await runtime.coordinator.claims["worker-1", "epoch"].pending["silent"][1]
        if outcome == "late_start":
            # The original Started arrives with the resend ready but not yet written.
            await cb.routes.route(worker_message(started, epoch="epoch")).run()
            await cb.poll()
            assert store.jobs.get_job(job.id).started_at is not None
            assert store.jobs.get_job(job.id).recovery_deadline is None
            assert sum(isinstance(i, ExecuteRequest) for c in cb.session.send.call_args_list for i in c.args[0].payload) == 1
        else:
            await cb.poll()
            requests = [i for c in cb.session.send.call_args_list for i in c.args[0].payload if isinstance(i, ExecuteRequest)]
            assert [r.arguments.assignment_token for r in requests] == ["silent", "silent"]
            assert requests[0].message_id == requests[1].message_id
            deadline = store.jobs.get_job(job.id).recovery_deadline
            assert deadline is not None
            if outcome == "cancel":
                # A running job might never acknowledge a probe. Stop must not wait for it.
                with store.transaction() as tx:
                    tx.lock_workflow(job.flow_id)
                    tx.stops.request(job.flow_id)
                await cb.poll()
                assert cb.is_stopping(job.id)
            elif outcome == "heartbeat":
                heartbeat = Heartbeat(**message_header("epoch"), control="heartbeat", payload=[],
                                      job_id=job.id, assignment_token="silent")
                await cb.routes.route(heartbeat).run()
                assert store.jobs.get_job(job.id).recovery_deadline is None
            else:
                store._db._clock = lambda: deadline
                assert store.assignments.heartbeat_assignment(sibling.id, "worker-1", "live", "epoch")
                await cb.poll()
                store.assignments.sweep_expired_assignments()
                assert store.flows.get_flow(job.flow_id).state is FlowState.BLOCKED
        assert store.flows.get_flow(sibling.flow_id).state is FlowState.RUNNING
        assert store.jobs.get_job(sibling.id).recovery_deadline is None
    finally:
        await cb.aclose()
