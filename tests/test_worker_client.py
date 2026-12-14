import asyncio
from contextlib import asynccontextmanager
from unittest.mock import Mock

import httpx
import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryPage
from app.contracts.protocol import (
    AcceptResultRequest,
    AssignmentArguments,
    CodingResult,
    ConversationQuery,
    ConversationResult,
    ExecuteResult,
    ExecutionResult,
    ExecutionTask,
    FlowToolRequest,
    Heartbeat,
    HistoryArguments,
    Register,
    Started,
    call_header,
    parse_worker_message,
)
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import JobState, VcsKind
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.execution.vcs import VcsExecutionContext, VcsOutcome
from app.worker.state.execution import ExecutionState
from app.worker.transport.mcp import FlowToolCaller, WorkerMCP
from tests.fakes import QueueConnection, ScriptedConnection, StubExecutor
from tests.test_conversation_history import SESSION
from tests.test_worker_session import _assignment
from tests.wire import (
    accepted_message,
    assignment_message,
    registered,
    server_message,
    tool_response_message,
)
from tests.worker_fixtures import managed_tasks, run_worker, worker_runtime
from tests.worker_storage import journal_json

DELIVERY = PreparedDelivery(head_sha="abc", delivery_version=1)
OUTCOME = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")


def _recording_executor() -> StubExecutor:
    return StubExecutor(expect_repo="owner/repo")


async def _call_open_pr(
    _task: ExecutionTask, _secret=None, tool_caller: FlowToolCaller | None = None
) -> ExecutionResult:
    assert tool_caller is not None
    result = await tool_caller.call_tool(
        "flow.open_pr", {"title": "Implement", "body": "Done"}, vcs_outcome=OUTCOME
    )
    assert result == DELIVERY
    return CodingResult(session_id="session-1", last_message="done", exit_code=0)


def _tool_executor() -> StubExecutor:
    return StubExecutor(_call_open_pr)


def _broken_heartbeat_connection(assignment: AssignmentArguments) -> ScriptedConnection:
    def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if isinstance(message, Heartbeat):
            raise ConnectionError("connection lost")

    return ScriptedConnection(
        assignment,
        incoming=[registered(interval=0.01), assignment_message(assignment)],
        hold=True,
        on_send=on_send,
    )


async def test_stop_during_dial_never_registers_or_borrows_execution(tmp_path, monkeypatch):
    # stop() may run while connect.__aenter__ is still waiting for the server.
    dialing, release = asyncio.Event(), asyncio.Event()
    connection = ScriptedConnection()
    owner = WorkerExecution(
        worker_id="w", executor=_recording_executor(), state=ExecutionState(tmp_path, 3)
    )
    owner.state.record_received(_assignment())
    owner.state.record_started()
    owner.state.complete(CodingResult(session_id="session", last_message="done", exit_code=0))
    owner.state.acknowledge(5, JobState.DONE)
    recovery = Mock(wraps=owner.recovery)
    result = Mock(wraps=owner.pending_receipt)
    monkeypatch.setattr(owner, "recovery", recovery)
    monkeypatch.setattr(owner, "pending_receipt", result)

    @asynccontextmanager
    async def connect(*args, **kwargs):
        dialing.set()
        await release.wait()
        yield connection

    monkeypatch.setattr("app.worker.runtime.connect", connect)
    client = await worker_runtime(worker_token="test", execution=owner)
    running = asyncio.create_task(client._run_connections())
    await dialing.wait()
    client.stop()
    release.set()
    await asyncio.wait_for(running, 1)
    assert connection.sent == []
    recovery.assert_not_called()
    result.assert_not_called()
    assert owner.state.load().acknowledged


async def test_overlapping_connection_cannot_borrow_owner_or_change_online_state(
    tmp_path, monkeypatch
):
    # A rejected second socket must not reset the first connection's readiness.
    owner = WorkerExecution(
        worker_id="w", executor=_recording_executor(), state=ExecutionState(tmp_path, 3)
    )
    owner.state.record_received(_assignment())
    owner.state.record_started()
    owner.state.complete(CodingResult(session_id="session", last_message="done", exit_code=0))
    owner.state.acknowledge(5, JobState.DONE)
    recovery = Mock(side_effect=[None, AssertionError("second connection borrowed owner")])
    monkeypatch.setattr(owner, "recovery", recovery)
    client = await worker_runtime(worker_token="test", execution=owner)
    idle = ScriptedConnection(incoming=[registered()], hold=True)
    async with managed_tasks(run_worker(client, idle)):
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
        second = ScriptedConnection()
        with pytest.raises(RuntimeError, match="peer already registered"):
            await run_worker(client, second)
        assert second.sent == []
        assert client._connected
        recovery.assert_called_once_with()
    assert owner.state.load().acknowledged


@pytest.mark.parametrize("failure", ["send", "cancel", "journal"])
async def test_assignment_never_launches_before_started_is_sent_and_persisted(
    tmp_path, monkeypatch, failure
):
    # A disconnected Started send or failed journal write must not start untracked work.
    state = ExecutionState(tmp_path, 3)
    executor = _recording_executor()
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=state)
    client = await worker_runtime(worker_token="test", execution=owner)
    work = _assignment(workspace=client.workspaces.inventory()[1].workspace)

    def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if any(isinstance(item, Started) for item in message.payload):
            assert state.load().state == "received"
            if failure == "send":
                raise ConnectionError("send failed")
            if failure == "cancel":
                raise asyncio.CancelledError

    connection = ScriptedConnection(work, on_send=on_send)
    orig_record_started = state.record_started

    def record_started():
        assert any(isinstance(item, Started) for item in connection.sent_items())
        if failure == "journal":
            raise OSError("journal unavailable")
        return orig_record_started()

    monkeypatch.setattr(state, "record_started", record_started)
    owner.receive(work)
    error = asyncio.CancelledError if failure == "cancel" else OSError
    with pytest.raises(error):
        await run_worker(client, connection)
    await owner.shutdown()
    assert state.load().state == "received"
    assert executor.invocations == 0


    # The new process has only the received journal, without the in-memory assignment.
    restarted = WorkerExecution(worker_id="worker-1", executor=executor, state=ExecutionState(tmp_path, 3))
    client = await worker_runtime(execution=restarted)
    replay = ScriptedConnection(work)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(run_worker(client, replay), 3)
    assert executor.invocations == 1 and restarted.state.load().acknowledged



@pytest.mark.parametrize("journal_unavailable", [False, True])
async def test_completion_during_registration_is_persisted_without_reexecution(
    tmp_path, monkeypatch, journal_unavailable
):
    # A live task can finish between Register and resume, even failing its first journal write.
    finish, collected = asyncio.Event(), asyncio.Event()
    blocked = journal_unavailable
    state = ExecutionState(tmp_path, 3)
    orig_record_terminal = state.record_terminal

    def record_terminal(terminal):
        collected.set()
        if blocked:
            raise OSError("journal unavailable")
        return orig_record_terminal(terminal)

    monkeypatch.setattr(state, "record_terminal", record_terminal)

    async def execute(_task, _secret, _tool_caller):
        await finish.wait()
        return CodingResult(session_id="session-1", last_message="push-secret", exit_code=0)

    executor = StubExecutor(execute, expect_repo="owner/repo")
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=state)
    assignment = _assignment()
    owner.receive(assignment)
    owner.start()
    assert owner.lease() is assignment
    assert owner.pending_receipt() is None
    assert owner.recovery() is None

    async def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if isinstance(message, Register) and not collected.is_set():
            assert not message.recoveries
            finish.set()
            await collected.wait()
        for item in message.payload:
            if isinstance(item, ExecuteResult):
                terminal = item.terminal()
                assert isinstance(item.result, CodingResult)
                assert item.result.last_message == "[REDACTED]"
                assert state.load().terminal == terminal == await owner.wait_terminal()
                assert owner.pending_receipt() == terminal
                assert state.assignment is assignment and owner.lease() is None
                assert not state.load().acknowledged

    async def script(conn: ScriptedConnection):
        yield registered("epoch-2")
        yield assignment_message(assignment, "epoch-2")
        await conn.result_ready.wait()
        yield conn.accept_result()

    async def reconnect():
        connection = ScriptedConnection(epoch="epoch-2", script=script, on_send=on_send)
        client = await worker_runtime(worker_token="test", execution=owner)
        await asyncio.wait_for(run_worker(client, connection), 2)

    try:
        if journal_unavailable:
            with pytest.raises(OSError, match="journal unavailable"):
                await reconnect()
            assert owner.lease() is None
            assert state.load().state == "started"
            blocked = False
        with pytest.raises(ConnectionError, match="script complete"):
            await reconnect()
        assert executor.invocations == 1
        assert state.load().acknowledged and state.load().terminal is not None
        assert state.assignment is None and owner.lease() is None
        assert owner.pending_receipt() is None
        assert owner.recovery() is None
        assert "push-secret" not in journal_json(state)
    finally:
        finish.set()
        blocked = False
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_worker_redacts_echoed_push_capability_before_journal_and_wire(
    tmp_path, monkeypatch, fails
):
    state = ExecutionState(tmp_path, 3)
    orig_record_terminal = state.record_terminal

    def record_terminal(terminal):
        assert "push-secret" not in terminal.model_dump_json()
        assert "rotated-secret" not in terminal.model_dump_json()
        return orig_record_terminal(terminal)

    monkeypatch.setattr(state, "record_terminal", record_terminal)

    async def execute(_task, _secret, _tool_caller):
        state.push_tokens.add(SecretStr("rotated-secret"))
        message = "command echoed push-secret and rotated-secret"
        if fails:
            raise RuntimeError(message)
        return CodingResult(session_id="session", last_message=message, exit_code=0)

    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=state)
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    connection = ScriptedConnection(_assignment(workspace=client.workspaces.inventory()[1].workspace))
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await run_worker(client, connection)
    terminals = [item for item in connection.sent_items() if isinstance(item, ExecuteResult)]
    assert len(terminals) == 1
    terminal = terminals[0]
    assert (terminal.error is not None) == fails
    assert "push-secret" not in terminal.model_dump_json()
    assert "[REDACTED]" in terminal.model_dump_json()


@pytest.mark.asyncio
async def test_replacing_connection_preserves_running_executor_and_renews_lease(
    tmp_path, monkeypatch
) -> None:
    # Join Runtime's connection driver, not just one Session; execution outlives either.
    executor = StubExecutor(block_forever=True)
    session = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=executor), state=session,
    )
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(assignment)
    disconnected = asyncio.Event()

    @asynccontextmanager
    async def connect(*args, **kwargs):
        try:
            yield _broken_heartbeat_connection(assignment)
        finally:
            disconnected.set()

    monkeypatch.setattr("app.worker.runtime.connect", connect)
    try:
        async with managed_tasks(client._run_connections()):
            await executor.started.wait()
            await asyncio.wait_for(disconnected.wait(), 1)
        assert executor.cancelled.is_set() is False
        heartbeat = asyncio.Event()

        def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
            if isinstance(message, Heartbeat):
                assert message.job_id == assignment.job_id
                assert message.assignment_token == assignment.assignment_token
                assert message.connection_epoch == "epoch-2"
                heartbeat.set()

        resumed_conn = ScriptedConnection(
            incoming=[
                registered(
                    "epoch-2",
                    interval=0.01,
                )
            ],
            hold=True,
            on_send=on_send,
        )
        async with managed_tasks(run_worker(client, resumed_conn)):
            await asyncio.wait_for(heartbeat.wait(), 1)
            assert client._connected  # Recovery succeeded even though the executor is still busy.
            assert executor.invocations == 1
            assert not executor.cancelled.is_set()
    finally:
        await owner.shutdown()
    assert executor.cancelled.is_set() is True


@pytest.mark.asyncio
async def test_heartbeat_failure_interrupts_waiting_for_tool_reply(tmp_path) -> None:
    # A stalled control-side tool reply must not prevent a failed heartbeat from reconnecting.
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=_tool_executor()), state=state
    )
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(assignment)
    connection = _broken_heartbeat_connection(assignment)
    try:
        with pytest.raises(ConnectionError, match="connection lost"):
            await asyncio.wait_for(run_worker(client, connection), timeout=1)
        assert owner.lease() == assignment
        pending = await asyncio.wait_for(owner.next_tool_call(), 1)
        assert pending.request.method == "flow.open_pr"
        assert not pending.future.done()
    finally:
        await owner.shutdown()


@pytest.mark.parametrize("finish_before_reconnect", [False, True])
async def test_cancelled_disconnected_tool_does_not_leak_into_resumed_or_next_assignment(
    tmp_path, monkeypatch, finish_before_reconnect
):
    # MCP can cancel a requeued tool during a disconnect. The live executor may
    # resume, or its terminal may replay before another assignment uses the socket.
    cancel_tool, cancelled = asyncio.Event(), asyncio.Event()
    invocations = []

    async def execute(task, secret, tool_caller):
        invocations.append(task)
        if len(invocations) == 1:
            call = asyncio.create_task(
                tool_caller.call_tool("flow.open_pr", {}, call_id="retired", vcs_outcome=OUTCOME)
            )
            try:
                await cancel_tool.wait()
            finally:
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)
                cancelled.set()
            if finish_before_reconnect:
                return CodingResult(session_id="session-1", last_message="timed out", exit_code=124)
        return await _call_open_pr(task, secret, tool_caller)

    state = ExecutionState(tmp_path, 3)
    orig_record_received = state.record_received

    def record_received(work):
        if work.job_id == 6:
            # Continuous reading may prefetch the next ExecuteRequest; application still waits for ACK.
            assert state.assignment is None and state.load().acknowledged
        return orig_record_received(work)

    monkeypatch.setattr(state, "record_received", record_received)
    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=state)
    client = await worker_runtime(worker_token="test", execution=owner)
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    following = assignment.model_copy(update={"job_id": 6, "assignment_token": "next-token"})
    owner.receive(assignment)

    async def disconnect_script(conn: ScriptedConnection):
        yield registered("epoch-1")
        yield assignment_message(assignment, "epoch-1")
        await conn.tool_ready.wait()
        yield ConnectionError("controller stopped")

    def on_reconnect_send(conn: ScriptedConnection, _raw: str, message) -> None:
        # This peer authorizes recovery first; only the subsequent T/A batch is accepted.
        if isinstance(message, Register):
            return
        for item in message.payload:
            if isinstance(item, Started) and item.arguments.job_id == 6:
                assert state.assignment is not None and state.assignment.job_id == 6
                assert state.load().state == "received"
            if isinstance(item, FlowToolRequest):
                assert item.arguments.call_id != "retired"
                assert message.connection_epoch == "epoch-2"
                conn.enqueue(tool_response_message(item, DELIVERY, epoch="epoch-2"))
            elif isinstance(item, AcceptResultRequest):
                conn.enqueue(accepted_message(item, "epoch-2"))
                conn.enqueue(
                    assignment_message(following, "epoch-2")
                    if item.arguments.job_id == 5
                    else ConnectionError("script complete")
                )
                if item.arguments.job_id == 5:
                    # A duplicate old ACK can arrive after the next job replaced this journal.
                    conn.enqueue(accepted_message(item, "epoch-2"))

    try:
        with pytest.raises(ConnectionError, match="controller stopped"):
            await asyncio.wait_for(
                run_worker(client, ScriptedConnection(assignment, script=disconnect_script)), 2
            )
        cancel_tool.set()
        await asyncio.wait_for(cancelled.wait(), 2)
        if finish_before_reconnect:
            await owner.wait_terminal()
        recovered = ScriptedConnection(
            epoch="epoch-2",
            use_queue=True,
            incoming=[
                registered(
                    "epoch-2",
                )
            ],
            on_send=on_reconnect_send,
        )
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, recovered), 2)
        calls = [item for item in recovered.sent_items() if isinstance(item, FlowToolRequest)]
        assert [item.arguments.job_id for item in calls] == (
            [6] if finish_before_reconnect else [5, 6]
        )
        assert len(invocations) == 2
        assert state.load().job_id == 6 and state.load().acknowledged
        assert state.assignment is None
    finally:
        cancel_tool.set()
        await owner.shutdown()


@pytest.mark.parametrize("sent_before_disconnect", [False, True])
async def test_reconnection_replays_original_tool_call(tmp_path, sent_before_disconnect):
    # Both a ready-but-unsent call and a lost reply retain their caller across connections.
    assignment = _assignment()
    session = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=_tool_executor(), state=session)
    owner.receive(assignment)
    owner.start()
    client = await worker_runtime(worker_token="test", execution=owner)
    pending = await asyncio.wait_for(owner.next_tool_call(), 1)

    async def disconnect_script(conn: ScriptedConnection):
        yield registered("epoch-1")
        if sent_before_disconnect:
            await conn.tool_ready.wait()
        yield ConnectionError("controller stopped")

    async def recover_script(conn: ScriptedConnection):
        yield registered("epoch-2")
        await conn.tool_ready.wait()
        assert len(conn.tool_requests) == 1
        yield conn.tool_response(DELIVERY)
        await conn.result_ready.wait()
        yield conn.accept_result()

    try:
        with pytest.raises(ConnectionError, match="controller stopped"):
            await asyncio.wait_for(
                run_worker(client, ScriptedConnection(epoch="epoch-1", script=disconnect_script)), 1
            )
        assert not pending.future.done()
        recovered = ScriptedConnection(epoch="epoch-2", script=recover_script)
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, recovered), 1)
        requests = [item for item in recovered.sent_items() if isinstance(item, FlowToolRequest)]
        assert requests == [pending.request]
        assert all(
            parse_worker_message(raw).connection_epoch == "epoch-2"
            for raw in recovered.sent
            if parse_worker_message(raw).payload
        )
        assert pending.future.result() == DELIVERY
        assert session.load().acknowledged
    finally:
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_completed_disconnected_executor_is_journaled_before_recovery(
    tmp_path, monkeypatch, fails
):
    # No communication object exists when execution finishes. Reading the journal must suffice.
    written = asyncio.Event()
    journal = ExecutionState(tmp_path, 3)
    orig_record_terminal = journal.record_terminal

    def record_terminal(terminal):
        record = orig_record_terminal(terminal)
        written.set()
        return record

    monkeypatch.setattr(journal, "record_terminal", record_terminal)
    executor = (
        StubExecutor(error=RuntimeError("push-secret was echoed"))
        if fails
        else StubExecutor(result=CodingResult(session_id="session", last_message="push-secret", exit_code=0))
    )
    owner = WorkerExecution(worker_id="worker-a", executor=executor, state=journal)
    owner.receive(_assignment())
    owner.start()
    await asyncio.wait_for(written.wait(), 1)
    assert journal.load().terminal is not None
    assert owner.recovery() is None
    assert journal.load().state == ("failed" if fails else "succeeded")
    assert journal.load().terminal is not None
    assert "push-secret" not in journal_json(journal)
    assert "[REDACTED]" in journal_json(journal)


@pytest.mark.parametrize("subsequent_call", [False, True])
async def test_tool_cancelled_after_borrow_is_not_sent_or_blocking_completion(
    tmp_path, monkeypatch, subsequent_call
):
    # MCP may cancel after the queue observer returns, before the socket driver resumes sending.
    caller = None

    async def execute(task, secret, tool_caller):
        nonlocal caller
        caller = asyncio.create_task(
            tool_caller.call_tool("flow.open_pr", {}, call_id="cancel-before-send", vcs_outcome=OUTCOME)
        )
        with pytest.raises(asyncio.CancelledError):
            await caller
        if subsequent_call:
            return await _call_open_pr(task, secret, tool_caller)
        return CodingResult(session_id="session-1", last_message="done", exit_code=0)

    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker-1", executor=StubExecutor(execute, expect_repo="owner/repo"), state=state
    )
    orig_pending = owner.pending_tool_call

    def cancel_after_borrow():
        pending = orig_pending()
        if pending is not None and pending.request.arguments.call_id == "cancel-before-send":
            assert caller is not None
            caller.cancel()
        return pending

    monkeypatch.setattr(owner, "pending_tool_call", cancel_after_borrow)
    client = await worker_runtime(worker_token="test", execution=owner)
    work = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(work)

    def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        for item in message.payload:
            if isinstance(item, FlowToolRequest):
                assert item.arguments.call_id != "cancel-before-send", (
                    "cancelled request reached the socket"
                )

    connection = ScriptedConnection(
        work, auto_accept_tool=DELIVERY if subsequent_call else None, on_send=on_send
    )
    try:
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, connection), 2)
        messages = connection.sent_items()
        assert sum(isinstance(message, FlowToolRequest) for message in messages) == int(subsequent_call)
        assert sum(isinstance(message, ExecuteResult) for message in messages) == 1
        assert state.load().acknowledged
    finally:
        await owner.shutdown()


async def test_tool_cancelled_while_history_holds_driver_is_not_sent(tmp_path):
    # The executor can queue/cancel work while history holds the serial driver.
    # The next event must not send that abandoned call after history finishes.
    write_started, release, call_ready, queued = (asyncio.Event() for _ in range(4))
    caller = None

    async def on_send(_conn: QueueConnection, raw: str) -> None:
        if any(isinstance(item, ConversationResult) for item in parse_worker_message(raw).payload):
            write_started.set()
            await release.wait()

    async def execute(_task, _secret, tool_caller):
        nonlocal caller
        await call_ready.wait()
        caller = asyncio.create_task(
            tool_caller.call_tool("flow.open_pr", {}, call_id="cancel-while-locked", vcs_outcome=OUTCOME)
        )
        await asyncio.sleep(0)  # Let call_tool enqueue its Future before cancellation.
        queued.set()
        with pytest.raises(asyncio.CancelledError):
            await caller
        return CodingResult(session_id="session-1", last_message="done", exit_code=0)

    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker", executor=StubExecutor(execute, expect_repo="owner/repo"), state=state
    )
    work = _assignment()
    owner.receive(work)
    owner.start()
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
        read_history=lambda query: HistoryPage(session_id=query.session_id),
    )
    connection = QueueConnection(on_send=on_send)
    try:
        async with managed_tasks(run_worker(client, connection)):
            await connection.outgoing.get()
            await connection.incoming.put(
                registered(
                    "new",
                ).model_dump_json()
            )
            query = ConversationQuery(
                **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
            )
            await connection.incoming.put(server_message(query, epoch="new").model_dump_json())
            await asyncio.wait_for(write_started.wait(), 1)
            call_ready.set()
            await asyncio.wait_for(queued.wait(), 1)
            assert caller is not None
            caller.cancel()
            await asyncio.gather(caller, return_exceptions=True)
            release.set()
            messages = [await connection.receive_message(), await connection.receive_message()]
            history = messages[0].payload
            assert len(history) == 1 and isinstance(history[0], ConversationResult)
            assert history[0].reply_to == query.message_id
            terminal = messages[1].payload
            assert len(terminal) == 2 and isinstance(terminal[0], ExecuteResult), (
                "cancelled tool must never reach the transport"
            )
            assert isinstance(terminal[1], AcceptResultRequest)
            await connection.incoming.put(accepted_message(terminal[1], "new").model_dump_json())
            async with asyncio.timeout(1):
                while not state.load().acknowledged:
                    await asyncio.sleep(0)
    finally:
        release.set()
        await owner.shutdown()


async def test_mcp_shutdown_consumes_late_tool_response_before_delivering_result(
    tmp_path, monkeypatch
):
    # Codex exits while open_pr waits on control. HTTP shutdown cancels the waiter,
    # but the original socket still needs to consume control's reply and deliver the job result.
    closed = asyncio.Event()

    async def verify(_context):
        return OUTCOME

    monkeypatch.setattr("app.worker.transport.mcp.verify_pushed_outcome", verify)

    async def late_script(conn: ScriptedConnection):
        yield registered("epoch-1")
        yield assignment_message(conn.work, "epoch-1")
        await closed.wait()
        await conn.tool_ready.wait()
        assert len(conn.tool_requests) == 1
        yield conn.tool_response(DELIVERY)
        await conn.result_ready.wait()
        yield conn.accept_result()

    async def execute(_task, _secret, tool_caller):
        context = VcsExecutionContext(tmp_path, "flow/3", "origin", None, None, None, None, None)
        async with httpx.AsyncClient(trust_env=False) as http:
            async with WorkerMCP(tool_caller, context) as mcp:
                request = asyncio.create_task(
                    http.post(
                        mcp.url,
                        headers={"Authorization": f"Bearer {mcp.token.get_secret_value()}"},
                        json={
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "tools/call",
                            "params": {
                                "name": "open_pr",
                                "arguments": {"title": "Implement", "body": "Done"},
                            },
                        },
                    )
                )
                await connection.tool_ready.wait()
            await asyncio.gather(request, return_exceptions=True)
        closed.set()
        return CodingResult(session_id="session-1", last_message="Codex timed out", exit_code=124)

    session = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=session)
    client = await worker_runtime(worker_token="token", execution=owner)
    connection = ScriptedConnection(
        _assignment(workspace=client.workspaces.inventory()[1].workspace), script=late_script
    )
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(run_worker(client, connection), 5)
    messages = connection.sent_items()
    assert sum(isinstance(message, FlowToolRequest) for message in messages) == 1
    terminals = [message for message in messages if isinstance(message, ExecuteResult)]
    assert len(terminals) == 1 and isinstance(terminals[0].result, CodingResult)
    assert terminals[0].result.exit_code == 124
    assert session.load().acknowledged


async def test_live_redelivery_with_refreshed_inputs_reuses_executor(tmp_path):
    # The original Started was lost. A re-signed request must not launch another agent.
    release = asyncio.Event()
    launches = []

    class SlowExecutor(StubExecutor):
        async def execute(self, task, secret=None, *, tool_caller=None):
            launches.append(task)
            await release.wait()
            return await super().execute(task)

    class Reconnect(ScriptedConnection):
        async def send(self, data):
            await super().send(data)
            if isinstance(parse_worker_message(data), Heartbeat):
                release.set()

    owner = WorkerExecution(worker_id="worker-1", executor=SlowExecutor(), state=ExecutionState(tmp_path, 3))
    client = await worker_runtime(execution=owner)
    work = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(work)
    owner.start()
    connection = Reconnect(work.model_copy(update={"model": "new-default"}))
    try:
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, connection), 3)
    finally:
        release.set()
    assert launches == [work.task]
    assert not any(isinstance(item, Started) for item in connection.sent_items())
    assert owner.state.load().acknowledged


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_reconnect_reports_last_receipt_before_same_flow_successor(tmp_path, acknowledged):
    # A committed result frees the DB slot before its ACK reaches the journal.
    # B can follow Registered immediately only when A was acknowledged locally.
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(), state=state)
    client = await worker_runtime(execution=owner)
    workspace = client.workspaces.inventory()[1].workspace
    owner.receive(_assignment(workspace=workspace))
    state.record_started()
    state.complete(CodingResult(session_id="session-1", last_message="done", exit_code=0))

    if acknowledged:
        state.acknowledge(5, JobState.DONE)

    async def script(conn):
        yield registered()
        if not acknowledged:
            await conn.result_ready.wait()
            conn.result_ready.clear()
            assert state.load().job_id == 5
            yield conn.accept_result()
        yield assignment_message(_assignment(job_id=6, workspace=workspace))
        await conn.result_ready.wait()
        yield ConnectionError("successor finished")

    connection = ScriptedConnection(script=script)
    with pytest.raises(ConnectionError, match="successor finished"):
        await asyncio.wait_for(run_worker(client, connection), 3)
    registration = parse_worker_message(connection.sent[0])
    assert isinstance(registration, Register) and not registration.recoveries
    assert [(r.flow_id, r.job_id) for r in registration.receipts] == ([] if acknowledged else [(3, 5)])
    assert [item.arguments.job_id for item in connection.sent_items() if isinstance(item, Started)] == [6]
    assert state.load().job_id == 6
