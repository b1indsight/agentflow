import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryPage
from app.contracts.protocol import execution
from app.contracts.protocol.common import StopArguments, call_header, message_header, result_header
from app.contracts.protocol.messages import Register, ServerMessage
from app.contracts.protocol.queries import (
    ConversationQuery,
    ConversationResult,
    FileQuery,
    FileResult,
    HistoryArguments,
)
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.state.execution import ExecutionState, ExecutionStateError
from tests.async_helpers import managed_tasks
from tests.fakes import QueueConnection, StubExecutor
from tests.test_conversation_history import SESSION, import_attempt, rollout
from tests.wire import assignment_args, registered, server_message
from tests.worker_fixtures import run_worker, worker_runtime


@pytest.mark.parametrize("registered_first", [False, True])
async def test_history_does_not_block_separate_registration(tmp_path, registered_first) -> None:
    # History can register files over this same connection, so the driver must
    # continue dispatching control/replies even while history IO is suspended.
    connection = QueueConnection()
    started, release = threading.Event(), threading.Event()

    def read_history(query):
        started.set()
        assert release.wait(timeout=5)
        return HistoryPage(session_id=query.session_id)

    state = ExecutionState(tmp_path, 3)
    client = await worker_runtime(
        worker_token="token",
        execution=WorkerExecution(
            worker_id="worker-1", executor=Mock(spec=WorkerExecutor), state=state,
        ),
        read_history=read_history,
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
    try:
        async with managed_tasks(run_worker(client, connection)):
            await connection.outgoing.get()  # Registration request.
            assert await asyncio.to_thread(started.wait, 5)
            async with asyncio.timeout(1):
                while not client.connected:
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


async def test_history_reply_masks_task_push_tokens_without_rewriting_rollout(tmp_path, monkeypatch):
    # The history request runs outside the executor's credential context.
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    state = ExecutionState(tmp_path, 3)
    state.record_received(assignment_args())
    state.record_started()
    state.push_tokens.update(map(SecretStr, ["opaque-old", "opaque-renewed"]))
    client = await worker_runtime(execution=WorkerExecution(
        worker_id="worker", executor=Mock(spec=WorkerExecutor), state=state,
    ))
    source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "function_call_output", "call_id": "call", "output": "old=opaque-old new=opaque-renewed",
    }}])
    await import_attempt(client, source)
    original = source.read_bytes()
    connection = QueueConnection()
    query = ConversationQuery(**call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION, attempt_id=1))
    async with managed_tasks(run_worker(client, connection)):
        await connection.receive_message()  # Registration request.
        await connection.incoming.put(server_message(query, epoch="e1").model_dump_json())
        result = (await connection.receive_message()).payload[0]
        assert isinstance(result, ConversationResult) and result.page is not None
        assert result.page.items[0].content.text == "old=[REDACTED] new=[REDACTED]"
        assert source.read_bytes() == original


async def test_history_is_bounded_and_disconnect_joins_pending_reads(tmp_path, monkeypatch):
    # A disconnected page must relinquish its registration waits, never reply on
    # a later connection or prevent that connection from reading history.
    connection = QueueConnection()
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
    files_started, files_closed = asyncio.Event(), set()
    reading = set()

    async def read_file(self, file_id, *args, **kwargs):
        reading.add(file_id)
        if len(reading) == 4:
            files_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            files_closed.add(file_id)

    monkeypatch.setattr(type(client.files), "read", read_file)
    requests = [ConversationQuery(
        **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION),
    ) for _ in range(3)]
    async with managed_tasks(run_worker(client, connection)):
        await connection.receive_message()  # Register.
        await connection.incoming.put(registered(epoch="old").model_dump_json())
        for query in requests:
            await connection.incoming.put(server_message(query, epoch="old").model_dump_json())
        await asyncio.wait_for(started.wait(), 2)
        result = (await connection.receive_message()).payload[0]
        assert isinstance(result, ConversationResult)
        assert result.reply_to == requests[-1].message_id and result.error == "query_busy"

        # History slots are full, but file reads have their own four slots.
        files = [FileQuery(**call_header(), method="worker.file_read", file_id=f"{i:032x}") for i in range(5)]
        for file in files:
            await connection.incoming.put(server_message(file, epoch="old").model_dump_json())
        await asyncio.wait_for(files_started.wait(), 2)
        packet = await connection.receive_message()
        busy, = packet.payload
        assert packet.connection_epoch == "old" and isinstance(busy, FileResult)
        assert busy.reply_to == files[-1].message_id and busy.error == "query_busy"
    assert files_closed == {file.file_id for file in files[:4]}
    assert released == [True, True]

    async def available(query):
        return HistoryPage(session_id=query.session_id)

    monkeypatch.setattr(client, "read_history", available)
    connection = QueueConnection()
    async with managed_tasks(run_worker(client, connection)):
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

        async def available_file(*args, **kwargs):
            return b"new"

        monkeypatch.setattr(type(client.files), "read", available_file)
        retry = FileQuery(**call_header(), method="worker.file_read", file_id=files[0].file_id)
        await connection.incoming.put(server_message(retry, epoch="new").model_dump_json())
        packet = await connection.receive_message()
        reply, = packet.payload
        assert packet.connection_epoch == "new" and reply.reply_to == retry.message_id
        assert isinstance(reply, FileResult) and reply.content_base64 == "bmV3"


async def test_bad_cursor_returns_correlated_query_error(tmp_path):
    connection = QueueConnection()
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
    async with managed_tasks(run_worker(client, connection)):
        await connection.outgoing.get()  # Register must be the first outbound message.
        await connection.incoming.put(server_message(request, epoch="epoch").model_dump_json())
        message = await connection.receive_message()
        assert message.connection_epoch == "epoch" and len(message.payload) == 1
        result = message.payload[0]
        assert isinstance(result, ConversationResult)
        assert result.reply_to == request.message_id and result.error == "cursor_invalid"
        assert not client.connected  # A query cannot confirm registration or the epoch.


@pytest.mark.parametrize("operation", ["stop", "reject"])
async def test_handshake_stop_allows_history_but_rejection_retains_started_evidence(tmp_path, operation):
    # Stops join asynchronously, so another workspace's history can proceed during cleanup.
    # A rejection is not a stop receipt: started evidence must remain reconcilable.
    cleaning, release = asyncio.Event(), asyncio.Event()

    async def execute(_task, _secret, _tool_caller):
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    work = assignment_args()
    state, executor = ExecutionState(tmp_path, 3), StubExecutor(execute)
    owner = WorkerExecution(worker_id="worker", executor=executor, state=state)
    owner.receive(work)
    owner.start()
    connection = QueueConnection()
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
        read_history=lambda query: HistoryPage(session_id=query.session_id),
    )
    fence = StopArguments(
        job_id=work.job_id, flow_id=work.flow_id, assignment_token=work.assignment_token, request_id="stop",
    )
    request = execution.StopExecution(**call_header(execution.stop_call_id(fence)), method="worker.stop", arguments=fence)
    try:
        async with managed_tasks(run_worker(client, connection)) as (running,):
            await executor.started.wait()
            register = await connection.receive_message()
            assert isinstance(register, Register)
            assert len(register.recoveries) == 1 and register.inventory_complete
            first = (
                request
                if operation == "stop"
                else execution.RecoveryRejected(
                    **call_header(),
                    method="worker.reject_recovery",
                    arguments=execution.RecoveryRejectedArguments(
                        job_id=work.job_id, reason="expired", register_message_id=register.message_id
                    ),
                )
            )
            await connection.incoming.put(server_message(first, epoch="new").model_dump_json())
            if operation == "reject":
                with pytest.raises(ExecutionStateError, match="retain execution evidence"):
                    await asyncio.wait_for(running, 1)
                assert owner.lease() == work and not cleaning.is_set()
                assert state.load().state == "started" and not state.load().acknowledged
                assert not client.connected
                return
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
            assert not client.connected
            release.set()
            stopped = await connection.receive_message()
            assert stopped.connection_epoch == "new" and len(stopped.payload) == 2
            receipt, acceptance = stopped.payload
            assert isinstance(receipt, execution.StopResult) and isinstance(acceptance, execution.AcceptStop)
            assert receipt.reply_to == request.message_id
            assert receipt.message_id == execution.stop_receipt_id(receipt.result)
            assert acceptance.message_id == execution.accept_stop_id(receipt.message_id)
            assert acceptance.arguments.receipt_id == receipt.message_id
            journal = state.load()
            assert journal is not None and not journal.acknowledged
            accepted = execution.StopAccepted(
                **result_header(acceptance.message_id), method="server.accept_stop", result=fence
            )
            await connection.incoming.put(server_message(accepted, epoch="new").model_dump_json())
            assert not client.connected
            await connection.incoming.put(registered(epoch="new").model_dump_json())
            async with asyncio.timeout(1):
                while not client.connected:
                    await asyncio.sleep(0)
            journal = state.load()
            assert journal is not None and journal.acknowledged
    finally:
        release.set()
        await owner.shutdown()


@pytest.mark.parametrize("conflict", [False, True])
async def test_ready_triggers_terminal_replay_without_decision_and_fences_ack_epoch(tmp_path, conflict):
    # Registration carries only evidence. Neither receipt ACK nor history permits replay.
    work = assignment_args()
    state = ExecutionState(tmp_path, 3)
    state.record_received(work)
    state.record_started()
    state.complete(execution.CodingResult(session_id=SESSION, last_message="done", exit_code=0))
    owner = WorkerExecution(worker_id="worker", executor=SimpleNamespace(), state=state)
    client = await worker_runtime(worker_token="test", execution=owner)
    connection = QueueConnection()
    async with managed_tasks(run_worker(client, connection)) as (running,):
        register = await connection.receive_message()
        assert isinstance(register, Register) and register.payload == []
        assert register.inventory_complete and len(register.recoveries) == 1
        terminal = owner.result_for_registration()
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
        assert journal is not None and not journal.acknowledged and not client.connected
        await connection.incoming.put(registered("new").model_dump_json())
        replay = await connection.receive_message()
        result, acceptance = replay.payload
        assert isinstance(result, execution.ExecuteResult) and result.terminal() == terminal
        assert isinstance(acceptance, execution.AcceptResultRequest)
        assert acceptance.arguments.result_id == execution.terminal_id(terminal)
        assert acceptance.message_id == execution.accept_result_id(execution.terminal_id(terminal))
        accepted = execution.AcceptResultResponse(
            **result_header(acceptance.message_id),
            method="server.accept_result",
            result=execution.ResultAcceptance(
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
