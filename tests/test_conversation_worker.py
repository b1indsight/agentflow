import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryPage
from app.contracts.protocol import (
    MAX_PAYLOAD_ITEMS,
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    CodingResult,
    ConversationQuery,
    ConversationResult,
    ExecuteResult,
    HistoryArguments,
    Inventory,
    RecoveryDecision,
    Register,
    ResultAcceptance,
    ServerMessage,
    StopAccepted,
    StopExecution,
    StopFence,
    StopResult,
    WorkerMessageUnion,
    accept_result_id,
    accept_stop_id,
    call_header,
    message_header,
    parse_worker_message,
    result_header,
    stop_call_id,
    stop_receipt_id,
    terminal_id,
)
from app.domain.models import JobState
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.state.execution import ExecutionState
from tests.test_conversation_history import SESSION, rollout
from tests.test_worker_client import registered_message
from tests.test_worker_session import _assignment
from tests.wire import registered, server_message
from tests.worker_fixtures import run_worker, worker_runtime


class Connection:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()

    async def recv(self):
        return await self.incoming.get()

    async def send(self, value):
        await self.outgoing.put(value)

    async def close(self, code=1000):
        pass

    async def receive_message(self) -> WorkerMessageUnion:
        """Ignore transport receipts, never ACK them or drop a business-bearing message."""
        async with asyncio.timeout(5):
            while True:
                message = parse_worker_message(await self.outgoing.get())
                if message.control is not None or message.payload:
                    return message


@pytest.mark.asyncio
@pytest.mark.parametrize("registered_first", [False, True])
async def test_history_does_not_block_separate_registration(tmp_path, registered_first) -> None:
    # History can register files over this same connection, so the driver must
    # continue dispatching control/replies even while history IO is suspended.
    connection = Connection()
    started, release = threading.Event(), threading.Event()

    class State(ExecutionState):
        def read(self, query):
            started.set()
            assert release.wait(timeout=5)
            return HistoryPage(session_id=query.session_id)

    state = State(tmp_path, 3)
    client = await worker_runtime(
        worker_token="token",
        execution=WorkerExecution(
            worker_id="worker-1", executor=Mock(spec=WorkerExecutor), state=state,
        ),
        read_history=state.read,
    )
    query = ConversationQuery(
        **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
    )
    if registered_first:
        await connection.incoming.put(registered(epoch="e1").model_dump_json())
        await connection.incoming.put(server_message(query, epoch="e1").model_dump_json())
    else:
        await connection.incoming.put(server_message(query, epoch="e1").model_dump_json())
        await connection.incoming.put(registered(epoch="e1").model_dump_json())
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await connection.outgoing.get()  # Registration request.
        assert await asyncio.to_thread(started.wait, 5)
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
        assert not release.is_set()
        release.set()
        message = await connection.receive_message()
        assert len(message.payload) == 1 and message.connection_epoch == "e1"
        result = message.payload[0]
        assert isinstance(result, ConversationResult)
        assert result.reply_to == query.message_id
        assert result.page is not None
        assert result.page.session_id == SESSION
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


async def test_history_reply_masks_task_push_tokens_without_rewriting_rollout(tmp_path, monkeypatch):
    # The history request runs outside the executor's credential context.
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    state = ExecutionState(tmp_path, 3)
    state.record_received(_assignment())
    state.record_started()
    state.push_tokens.update(map(SecretStr, ["opaque-old", "opaque-renewed"]))
    client = await worker_runtime(execution=WorkerExecution(
        worker_id="worker", executor=Mock(spec=WorkerExecutor), state=state,
    ))
    source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "function_call_output", "call_id": "call", "output": "old=opaque-old new=opaque-renewed",
    }}])
    original = source.read_bytes()
    connection = Connection()
    query = ConversationQuery(**call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION))
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await connection.receive_message()  # Registration request.
        await connection.incoming.put(server_message(query, epoch="e1").model_dump_json())
        result = (await connection.receive_message()).payload[0]
        assert isinstance(result, ConversationResult) and result.page is not None
        assert result.page.items[0].content.text == "old=[REDACTED] new=[REDACTED]"
        assert source.read_bytes() == original
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


async def test_history_is_bounded_and_disconnect_joins_pending_reads(tmp_path, monkeypatch):
    # A disconnected page must relinquish its registration waits, never reply on
    # a later connection or prevent that connection from reading history.
    connection = Connection()
    started, released = asyncio.Event(), []

    async def read(query):
        released.append(False)
        index = len(released) - 1
        if len(released) == 2:
            started.set()
        try:
            await asyncio.Event().wait()
        finally:
            released[index] = True

    state = ExecutionState(tmp_path, 3)
    client = await worker_runtime(
        execution=WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state),
    )
    monkeypatch.setattr(client, "read_history", read)
    requests = [ConversationQuery(
        **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION),
    ) for _ in range(3)]
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await connection.receive_message()  # Register.
        await connection.incoming.put(registered(epoch="old").model_dump_json())
        for query in requests:
            await connection.incoming.put(server_message(query, epoch="old").model_dump_json())
        await asyncio.wait_for(started.wait(), 2)
        result = (await connection.receive_message()).payload[0]
        assert isinstance(result, ConversationResult)
        assert result.reply_to == requests[-1].message_id and result.error == "query_busy"
    finally:
        running.cancel()
        await asyncio.wait_for(asyncio.gather(running, return_exceptions=True), 2)
    assert released == [True, True]

    async def available(query):
        return HistoryPage(session_id=query.session_id)

    monkeypatch.setattr(client, "read_history", available)
    connection = Connection()
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await connection.receive_message()
        await connection.incoming.put(registered(epoch="new").model_dump_json())
        query = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION),
        )
        await connection.incoming.put(server_message(query, epoch="new").model_dump_json())
        response = await connection.receive_message()
        assert response.connection_epoch == "new"
        result = response.payload[0]
        assert isinstance(result, ConversationResult) and result.reply_to == query.message_id
        assert result.page == HistoryPage(session_id=SESSION)
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
async def test_bad_cursor_returns_correlated_query_error(tmp_path):
    connection = Connection()
    state = ExecutionState(tmp_path, 3)
    client = await worker_runtime(
        worker_token="token",
        execution=WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state),
    )
    request = ConversationQuery(
        **call_header(),
        method="worker.history",
        arguments=HistoryArguments(session_id=SESSION, cursor="invalid-base64"),
    )
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await connection.outgoing.get()  # Register must be the first outbound message.
        await connection.incoming.put(server_message(request, epoch="epoch").model_dump_json())
        message = await connection.receive_message()
        assert message.connection_epoch == "epoch" and len(message.payload) == 1
        result = message.payload[0]
        assert isinstance(result, ConversationResult)
        assert result.reply_to == request.message_id and result.error == "cursor_invalid"
        assert not client._connected  # A query cannot confirm registration or the epoch.
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.parametrize("invalid_tail", [False, True])
async def test_registered_rejection_releases_only_the_reported_unstarted_assignment(tmp_path, invalid_tail):
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state)
    work = _assignment()
    owner.receive(work)
    client = await worker_runtime(worker_token="test", execution=owner)
    connection = Connection()
    running = asyncio.create_task(run_worker(client, connection))
    try:
        request = await connection.receive_message()
        assert isinstance(request, Register) and request.recoveries[0].state == "received"
        reply = registered(epoch="new")
        reply.recoveries = [RecoveryDecision(
            job_id=work.job_id, assignment_token=work.assignment_token, action="reject",
        )]
        if invalid_tail:
            reply.recoveries.append(reply.recoveries[0])
            await connection.incoming.put(reply.model_dump_json())
            with pytest.raises(WorkerProtocolError, match="unexpected recovery decision"):
                await asyncio.wait_for(running, 1)
            assert not state.load().acknowledged and state.assignment == work
            return
        await connection.incoming.put(reply.model_dump_json())
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
        journal = state.load()
        assert journal is not None and journal.acknowledged and state.assignment is None
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.parametrize("operation", ["stop", "reject"])
async def test_handshake_stop_allows_history_but_rejection_retains_started_evidence(tmp_path, operation):
    # Stops join asynchronously, so another workspace's history can proceed during cleanup.
    # A rejection is not a stop receipt: started evidence must remain reconcilable.
    started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class Executor:
        async def execute(self, task, secret=None, *, tool_caller):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()

    work = _assignment()
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker", executor=Executor(), state=state)
    owner.receive(work)
    owner.start()
    connection = Connection()
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
        read_history=lambda query: HistoryPage(session_id=query.session_id),
    )
    fence = StopFence(
        job_id=work.job_id,
        flow_id=work.flow_id,
        assignment_token=work.assignment_token,
        request_id="stop",
    )
    request = StopExecution(
        **call_header(stop_call_id(fence)), method="worker.stop", arguments=fence
    )
    running = asyncio.create_task(run_worker(client, connection))
    try:
        await started.wait()
        register = await connection.receive_message()
        assert isinstance(register, Register)
        assert not register.recoveries and register.inventory_complete
        if operation == "reject":
            reply = registered(epoch="new")
            reply.recoveries = [RecoveryDecision(
                job_id=work.job_id, assignment_token=work.assignment_token, action="reject",
            )]
            await connection.incoming.put(reply.model_dump_json())
            with pytest.raises(WorkerProtocolError, match="unexpected recovery decision"):
                await asyncio.wait_for(running, 1)
            assert owner.lease() == work and not cleaning.is_set()
            assert state.load().state == "started" and not state.load().acknowledged
            assert not client._connected
            return
        await connection.incoming.put(server_message(request, epoch="new").model_dump_json())
        await asyncio.wait_for(cleaning.wait(), 1)
        query = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
        )
        await connection.incoming.put(server_message(query, epoch="new").model_dump_json())
        message = await connection.receive_message()
        assert message.connection_epoch == "new" and len(message.payload) == 1
        result = message.payload[0]
        assert isinstance(result, ConversationResult) and result.page is not None
        assert result.reply_to == query.message_id
        assert not release.is_set()
        assert not client._connected
        release.set()
        stopped = await connection.receive_message()
        assert stopped.connection_epoch == "new" and len(stopped.payload) == 2
        receipt, acceptance = stopped.payload
        assert isinstance(receipt, StopResult) and isinstance(acceptance, AcceptStop)
        assert receipt.reply_to == request.message_id
        assert receipt.message_id == stop_receipt_id(receipt.result)
        assert acceptance.message_id == accept_stop_id(receipt.message_id)
        assert acceptance.arguments.receipt_id == receipt.message_id
        journal = state.load()
        assert journal is not None and not journal.acknowledged
        accepted = StopAccepted(
            **result_header(acceptance.message_id), method="server.accept_stop", result=fence
        )
        await connection.incoming.put(server_message(accepted, epoch="new").model_dump_json())
        assert not client._connected
        await connection.incoming.put(registered(epoch="new").model_dump_json())
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
        journal = state.load()
        assert journal is not None and journal.acknowledged
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        await owner.shutdown()


@pytest.mark.parametrize("conflict", [False, True])
async def test_registration_without_recovery_allows_terminal_replay_and_fences_ack_epoch(tmp_path, conflict):
    # Only the new connection epoch permits replay. A receipt ACK or history request is insufficient.
    work = _assignment()
    state = ExecutionState(tmp_path, 3)
    state.record_received(work)
    state.record_started()
    state.complete(CodingResult(session_id=SESSION, last_message="done", exit_code=0))
    owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state)
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    connection = Connection()
    running = asyncio.create_task(run_worker(client, connection))
    try:
        register = await connection.receive_message()
        assert isinstance(register, Register) and register.payload == []
        assert register.inventory_complete and not register.recoveries
        terminal = state.replay()
        receipt_header = message_header(None)
        receipt_header["ack"] = True
        receipt_header["ack_id"] = register.message_id
        await connection.incoming.put(
            ServerMessage(**receipt_header, control=None, payload=[]).model_dump_json()
        )
        barrier = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
        )
        await connection.incoming.put(server_message(barrier, epoch="query-only").model_dump_json())
        response = await connection.receive_message()
        assert len(response.payload) == 1 and isinstance(response.payload[0], ConversationResult)
        assert response.payload[0].reply_to == barrier.message_id
        journal = state.load()
        assert journal is not None and not journal.acknowledged and not client._connected
        await connection.incoming.put(registered_message("new").model_dump_json())
        replay = await connection.receive_message()
        result, acceptance = replay.payload
        assert isinstance(result, ExecuteResult) and result.terminal() == terminal
        assert isinstance(acceptance, AcceptResultRequest)
        assert acceptance.arguments.result_id == terminal_id(terminal)
        assert acceptance.message_id == accept_result_id(terminal_id(terminal))
        accepted = AcceptResultResponse(
            **result_header(acceptance.message_id),
            method="server.accept_result",
            result=ResultAcceptance(
                job_id=work.job_id, assignment_token=work.assignment_token, state="done"
            ),
        )
        await connection.incoming.put(
            server_message(accepted, epoch="conflict" if conflict else "new").model_dump_json()
        )
        if conflict:
            with pytest.raises(WorkerProtocolError, match="epoch"):
                await asyncio.wait_for(running, 1)
        else:
            async with asyncio.timeout(1):
                while not state.load().acknowledged:
                    await asyncio.sleep(0)
        journal = state.load()
        assert journal is not None and journal.acknowledged is not conflict
        assert (state.assignment is None) is not conflict
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


async def test_lost_executor_persists_failure_and_replays_without_relaunch(tmp_path):
    work = _assignment()
    state = ExecutionState(tmp_path, 3)
    state.record_received(work)
    state.record_started()
    for _ in range(2):
        owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=ExecutionState(tmp_path, 3))
        client = await worker_runtime(worker_token="test", execution=owner)
        connection = Connection()
        running = asyncio.create_task(run_worker(client, connection))
        try:
            request = await connection.receive_message()
            reply = registered(epoch="new")
            assert not request.recoveries and request.receipts[0].job_id == work.job_id
            assert request.unconfirmed_writers == [work.flow_id]
            await connection.incoming.put(reply.model_dump_json())
            result, accept = (await connection.receive_message()).payload
            assert isinstance(result, ExecuteResult) and "executor" in result.error
            assert isinstance(accept, AcceptResultRequest)
            assert state.load().terminal == result.terminal()
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)


async def test_acknowledged_writers_page_independently_of_receipts(tmp_path):
    # The only evidence on page two can be an old writer whose failure was already ACKed.
    for flow in range(1, MAX_PAYLOAD_ITEMS + 2):
        state = ExecutionState(tmp_path, flow)
        state.record_received(_assignment(job_id=flow, flow_id=flow))
        state.record_started()
        state.record_lost_executor()
        state.acknowledge(flow, JobState.FAILED)
    owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state)
    runtime = await worker_runtime(execution=owner)
    connection = Connection()
    running = asyncio.create_task(run_worker(runtime, connection))
    try:
        first = await connection.receive_message()
        assert isinstance(first, Register) and not first.inventory_complete
        assert first.unconfirmed_writers == list(range(1, MAX_PAYLOAD_ITEMS + 1))
        reply = registered(epoch="new")
        reply.ready = False
        await connection.incoming.put(reply.model_dump_json())
        last = await connection.receive_message()
        assert isinstance(last, Inventory) and last.inventory_complete
        assert last.unconfirmed_writers == [MAX_PAYLOAD_ITEMS + 1]
        assert not last.receipts and not last.recoveries
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


async def test_unconfirmed_writer_does_not_interrupt_sibling_messages(tmp_path):
    # After failure ACK, neither a retry nor cancellation proves an orphan stopped.
    from tests.test_worker_client import assignment_message

    work = _assignment()
    state = ExecutionState(tmp_path, 3)
    state.record_received(work)
    state.record_started()
    state.record_lost_executor()
    state.acknowledge(work.job_id, JobState.FAILED)
    owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state)
    client = await worker_runtime(execution=owner, read_history=lambda query: HistoryPage(session_id=query.session_id))
    connection = Connection()
    running = asyncio.create_task(run_worker(client, connection))
    try:
        assert (await connection.receive_message()).unconfirmed_writers == [work.flow_id]
        await connection.incoming.put(registered(epoch="new").model_dump_json())
        fence = StopFence(job_id=work.job_id, flow_id=3, assignment_token=work.assignment_token, request_id="stop")
        stop = StopExecution(**call_header(stop_call_id(fence)), method="worker.stop", arguments=fence)
        await connection.incoming.put(server_message(stop, epoch="new").model_dump_json())
        retry = work.model_copy(update={"job_id": 7, "assignment_token": "retry"})
        await connection.incoming.put(assignment_message(retry, epoch="new").model_dump_json())
        cancel = fence.model_copy(update={"job_id": 7, "assignment_token": "retry", "request_id": "cancel"})
        cancel_call = StopExecution(**call_header(stop_call_id(cancel)), method="worker.stop", arguments=cancel)
        await connection.incoming.put(server_message(cancel_call, epoch="new").model_dump_json())
        query = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION),
        )
        await connection.incoming.put(server_message(query, epoch="new").model_dump_json())
        reply, = (await connection.receive_message()).payload
        assert isinstance(reply, ConversationResult) and reply.reply_to == query.message_id
        assert state.load().job_id == work.job_id and state.load().stopped is None
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
