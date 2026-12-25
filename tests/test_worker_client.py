import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryPage
from app.contracts.protocol import execution
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import Heartbeat, Register, parse_worker_message
from app.contracts.protocol.queries import ConversationQuery, ConversationResult, HistoryArguments
from app.contracts.protocol.tools import FlowToolRequest
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import JobState, VcsKind
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.execution.mcp import FlowToolCaller, WorkerMCP
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.workspace.vcs import VcsExecutionContext, VcsOutcome, VcsVerificationError
from tests import wire
from tests.async_helpers import managed_tasks, wait_signal
from tests.fakes import QueueConnection, ScriptedConnection, StubExecutor
from tests.test_conversation_history import SESSION
from tests.worker_fixtures import run_worker, worker_runtime
from tests.worker_storage import journal_json

DELIVERY = PreparedDelivery(head_sha="abc", delivery_version=1)
OUTCOME = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")


@pytest.fixture
def journal(tmp_path):
    return ExecutionState(tmp_path, 3)


@pytest.fixture
def owner(journal):
    owner = WorkerExecution(worker_id="w", executor=StubExecutor(expect_repo="owner/repo"), state=journal)
    journal.record_received(wire.assignment_args())
    journal.record_started()
    journal.complete(execution.CodingResult(session_id="session", last_message="done", exit_code=0))
    journal.acknowledge(5, JobState.DONE)
    return owner


async def _call_open_pr(
    _task: execution.ExecutionTask, _secret=None, tool_caller: FlowToolCaller | None = None
) -> execution.ExecutionResult:
    assert tool_caller is not None
    result = await tool_caller.call_tool(
        "flow.open_pr", {"title": "Implement", "body": "Done"}, vcs_outcome=OUTCOME
    )
    assert result == DELIVERY
    return execution.CodingResult(session_id="session-1", last_message="done", exit_code=0)


def _tool_executor() -> StubExecutor:
    return StubExecutor(_call_open_pr)


def _broken_heartbeat_connection(assignment: execution.AssignmentArguments) -> ScriptedConnection:
    def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if isinstance(message, Heartbeat):
            raise ConnectionError("connection lost")

    return ScriptedConnection(
        assignment,
        incoming=[wire.registered(interval=0.01), wire.assignment_message(assignment)],
        hold=True,
        on_send=on_send,
    )


async def test_stop_during_dial_skips_registration(owner, monkeypatch):
    # stop() may run while connect.__aenter__ is still waiting for the server.
    dialing, release = asyncio.Event(), asyncio.Event()
    connection = ScriptedConnection()
    recovery = Mock(wraps=owner.recovery)
    result = Mock(wraps=owner.result_for_registration)
    monkeypatch.setattr(owner, "recovery", recovery)
    monkeypatch.setattr(owner, "result_for_registration", result)

    @asynccontextmanager
    async def connect(*args, **kwargs):
        dialing.set()
        await release.wait()
        yield connection

    monkeypatch.setattr("app.worker.runtime.connect", connect)
    client = await worker_runtime(worker_token="test", execution=owner)
    async with managed_tasks(client._run_connections()) as (running,):
        try:
            await wait_signal(dialing, running)
            client.stop()
        finally:
            release.set()
        await asyncio.wait_for(running, 1)
    assert connection.sent == []
    recovery.assert_not_called()
    result.assert_not_called()
    assert owner.state.load().acknowledged


async def test_rejected_connection_preserves_owner_and_readiness(owner, monkeypatch):
    # A rejected second socket must not reset the first connection's readiness.
    recovery = Mock(side_effect=[None, AssertionError("second connection borrowed owner")])
    monkeypatch.setattr(owner, "recovery", recovery)
    client = await worker_runtime(worker_token="test", execution=owner)
    idle = ScriptedConnection(incoming=[wire.registered()], hold=True)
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
    journal, monkeypatch, failure
):
    # A disconnected Started send or failed journal write must not start untracked work.
    executor = StubExecutor(expect_repo="owner/repo")
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=journal)
    client = await worker_runtime(worker_token="test", execution=owner)
    work = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)

    def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if any(isinstance(item, execution.Started) for item in message.payload):
            assert journal.load().state == "received"
            if failure == "send":
                raise ConnectionError("send failed")
            if failure == "cancel":
                raise asyncio.CancelledError

    connection = ScriptedConnection(work, on_send=on_send)
    orig_record_started = journal.record_started

    def record_started():
        assert any(isinstance(item, execution.Started) for item in connection.sent_items())
        if failure == "journal":
            raise OSError("journal unavailable")
        return orig_record_started()

    monkeypatch.setattr(journal, "record_started", record_started)
    owner.receive(work)
    error = asyncio.CancelledError if failure == "cancel" else OSError
    with pytest.raises(error):
        await run_worker(client, connection)
    await owner.shutdown()
    assert journal.load().state == "received"
    assert executor.invocations == 0


@pytest.mark.parametrize("replaced", [False, True])
async def test_delayed_rejection_only_clears_the_reported_assignment(journal, replaced):
    work = wire.assignment_args()
    journal.record_received(work)
    owner = WorkerExecution(worker_id="worker", executor=StubExecutor(), state=journal)
    client = await worker_runtime(execution=owner)
    connection = QueueConnection()
    async with managed_tasks(run_worker(client, connection)) as (running,):
        register = await connection.receive_message()
        assert isinstance(register, Register)
        await connection.incoming.put(wire.registered("new").model_dump_json())
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
            if replaced:
                journal.clear_rejected(work.job_id)
                journal.record_received(work.model_copy(update={"assignment_token": "replacement"}))
            reject = execution.RecoveryRejected(
                **call_header(), method="worker.reject_recovery",
                arguments=execution.RecoveryRejectedArguments(
                    job_id=work.job_id, reason="requeued", register_message_id=register.message_id,
                ),
            )
            await connection.incoming.put(wire.server_message(reject, epoch="new").model_dump_json())
            if replaced:
                with pytest.raises(WorkerProtocolError, match="token does not match"):
                    await running
                assert journal.load().assignment_token == "replacement" and not journal.load().acknowledged
            else:
                while not journal.load().acknowledged:
                    await asyncio.sleep(0)
                assert journal.assignment is None


@pytest.mark.parametrize("journal_unavailable", [False, True])
async def test_completion_between_register_and_ready_is_persisted_without_reexecution(
    journal, monkeypatch, journal_unavailable
):
    # A live task can finish between Register and readiness, even failing its first journal write.
    finish, collected = asyncio.Event(), asyncio.Event()
    blocked = journal_unavailable
    orig_record_terminal = journal.record_terminal

    def record_terminal(terminal, record=None):
        collected.set()
        if blocked:
            raise OSError("journal unavailable")
        return orig_record_terminal(terminal, record)

    monkeypatch.setattr(journal, "record_terminal", record_terminal)

    async def execute(_task, _secret, _tool_caller):
        await finish.wait()
        return execution.CodingResult(session_id="session-1", last_message="push-secret", exit_code=0)

    executor = StubExecutor(execute, expect_repo="owner/repo")
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=journal)
    assignment = wire.assignment_args()
    owner.receive(assignment)
    owner.start()
    assert owner.lease() is assignment
    assert owner.result_for_registration() is None
    recovery = owner.recovery()
    assert recovery is not None and recovery.state == "started" and recovery.executor_active

    async def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
        if isinstance(message, Register) and message.recoveries and not collected.is_set():
            assert len(message.recoveries) == 1
            assert message.recoveries[0].state == "started" and message.recoveries[0].executor_active
            finish.set()
            await collected.wait()
        for item in message.payload:
            if isinstance(item, execution.ExecuteResult):
                terminal = item.terminal()
                assert isinstance(item.result, execution.CodingResult)
                assert item.result.last_message == "[REDACTED]"
                assert journal.load().terminal == terminal
                assert owner.result_for_registration() == terminal
                assert journal.assignment is assignment and owner.lease() is None
                assert not journal.load().acknowledged

    async def script(conn: ScriptedConnection):
        before = journal_json(journal)
        with pytest.raises(ExecutionStateError, match="does not match"):
            owner.resume(execution.RecoveryDecision(action="resume", job_id=5, assignment_token="other"))
        assert journal_json(journal) == before
        yield wire.registered("epoch-2")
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
            assert journal.load().state == "started"
            blocked = False
        with pytest.raises(ConnectionError, match="script complete"):
            await reconnect()
        assert executor.invocations == 1
        assert journal.load().acknowledged and journal.load().terminal is not None
        assert journal.assignment is None and owner.lease() is None
        assert owner.result_for_registration() is None
        assert owner.recovery() is None
        settled = journal.load()
        assert settled.state == "succeeded" and settled.result_digest
        assert "push-secret" not in journal_json(journal)
    finally:
        finish.set()
        blocked = False
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_worker_redacts_echoed_push_capability_before_journal_and_wire(
    journal, monkeypatch, fails
):
    orig_record_terminal = journal.record_terminal

    def record_terminal(terminal, record=None):
        assert "push-secret" not in terminal.model_dump_json()
        assert "rotated-secret" not in terminal.model_dump_json()
        return orig_record_terminal(terminal, record)

    monkeypatch.setattr(journal, "record_terminal", record_terminal)

    async def execute(_task, _secret, _tool_caller):
        journal.push_tokens.add(SecretStr("rotated-secret"))
        message = "command echoed push-secret and rotated-secret"
        if fails:
            raise RuntimeError(message)
        return execution.CodingResult(session_id="session", last_message=message, exit_code=0)

    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=journal)
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    connection = ScriptedConnection(wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace))
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await run_worker(client, connection)
    terminals = [item for item in connection.sent_items() if isinstance(item, execution.ExecuteResult)]
    assert len(terminals) == 1
    terminal = terminals[0]
    assert (terminal.error is not None) == fails
    assert "push-secret" not in terminal.model_dump_json()
    assert "[REDACTED]" in terminal.model_dump_json()


async def test_replacing_connection_preserves_running_executor_and_renews_lease(
    journal, monkeypatch
) -> None:
    # Join Runtime's connection driver, not just one Session; execution outlives either.
    executor = StubExecutor(block_forever=True)
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=executor), state=journal,
    )
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    assignment = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)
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
        async with managed_tasks(client._run_connections()) as (running,):
            await wait_signal(executor.started, running)
            await asyncio.wait_for(disconnected.wait(), 1)
        assert executor.cancelled.is_set() is False
        heartbeat, release = asyncio.Event(), asyncio.Event()

        async def on_send(_conn: ScriptedConnection, _raw: str, message) -> None:
            if isinstance(message, Heartbeat):
                assert message.job_id == assignment.job_id
                assert message.assignment_token == assignment.assignment_token
                assert message.connection_epoch == "epoch-2"
                heartbeat.set()
                await release.wait()

        resumed_conn = ScriptedConnection(
            incoming=[wire.registered("epoch-2", interval=60)],
            hold=True,
            on_send=on_send,
        )
        async with managed_tasks(run_worker(client, resumed_conn)):
            await asyncio.wait_for(heartbeat.wait(), 1)
            assert not client._connected  # Credential requests must not overtake the first heartbeat.
            release.set()
            async with asyncio.timeout(1):
                while not client._connected:
                    await asyncio.sleep(0)
            assert executor.invocations == 1
            assert not executor.cancelled.is_set()
    finally:
        await owner.shutdown()
    assert executor.cancelled.is_set() is True


@pytest.mark.parametrize("disconnect", [False, True])
async def test_renewal_during_sibling_heartbeat_stays_on_same_connection(tmp_path, monkeypatch, disconnect):
    owners = [
        WorkerExecution(worker_id="worker-1", executor=StubExecutor(block_forever=True),
                        state=ExecutionState(tmp_path, flow))
        for flow in (3, 4)
    ]
    client = await worker_runtime(execution=owners[0])
    client.executions[4] = owners[1]
    blocked, release = asyncio.Event(), asyncio.Event()

    async def on_send(_conn, _raw, message):
        if isinstance(message, Heartbeat) and message.job_id == 6:
            blocked.set()
            await release.wait()

    conn = ScriptedConnection(incoming=[wire.registered()], hold=True, on_send=on_send)
    try:
        for index, owner in enumerate(owners):
            owner.receive(wire.assignment_args(
                flow_id=3 + index, job_id=5 + index, assignment_token=f"token-{index}",
                workspace=client.workspaces.inventory()[index].workspace,
            ))
            owner.start()
        assignment = owners[0].lease()
        assert assignment is not None
        request = AsyncMock(return_value=Mock(secret=assignment.secret))
        monkeypatch.setattr(client, "_request_server", request)
        async with asyncio.timeout(2), managed_tasks(run_worker(client, conn)) as tasks:
            await blocked.wait()
            registration = client.gateway.get("server")
            async with managed_tasks(client._renew_push_credential(assignment)) as renewals:
                await asyncio.sleep(0)
                assert not renewals[0].done()
                request.assert_not_awaited()
                if disconnect:
                    tasks[0].cancel()
                    with pytest.raises(VcsVerificationError, match="unavailable"):
                        await renewals[0]
                    request.assert_not_awaited()
                else:
                    release.set()
                    assert await renewals[0] is assignment.secret
                    request.assert_awaited_once()
                    assert request.await_args.kwargs["registration"] is registration
    finally:
        await asyncio.gather(*(owner.shutdown() for owner in owners))


async def test_heartbeat_failure_interrupts_waiting_for_tool_reply(journal) -> None:
    # A stalled control-side tool reply must not prevent a failed heartbeat from reconnecting.
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=_tool_executor()), state=journal
    )
    client = await worker_runtime(worker_token="worker-secret", execution=owner)
    assignment = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(assignment)
    connection = _broken_heartbeat_connection(assignment)
    try:
        with pytest.raises(ConnectionError, match="connection lost"):
            await asyncio.wait_for(run_worker(client, connection), timeout=1)
        assert owner.lease() == assignment
        pending = owner.pending_tool_call()
        assert pending is not None
        assert pending.request.method == "flow.open_pr"
        assert not pending.future.done()
    finally:
        await owner.shutdown()


@pytest.mark.parametrize("finish_before_reconnect", [False, True])
async def test_cancelled_disconnected_tool_does_not_leak_into_resumed_or_next_assignment(
    journal, monkeypatch, finish_before_reconnect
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
                return execution.CodingResult(session_id="session-1", last_message="timed out", exit_code=124)
        return await _call_open_pr(task, secret, tool_caller)

    orig_record_received = journal.record_received

    def record_received(work, previous):
        if work.job_id == 6:
            # Continuous reading may prefetch the next ExecuteRequest; application still waits for ACK.
            assert journal.assignment is None and journal.load().acknowledged
        return orig_record_received(work, previous)

    monkeypatch.setattr(journal, "record_received", record_received)
    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=journal)
    client = await worker_runtime(worker_token="test", execution=owner)
    assignment = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)
    following = assignment.model_copy(update={"job_id": 6, "assignment_token": "next-token"})
    owner.receive(assignment)

    async def disconnect_script(conn: ScriptedConnection):
        yield wire.registered("epoch-1")
        yield wire.assignment_message(assignment, "epoch-1")
        await conn.tool_ready.wait()
        yield ConnectionError("controller stopped")

    def on_reconnect_send(conn: ScriptedConnection, _raw: str, message) -> None:
        # This peer authorizes recovery first; only the subsequent T/A batch is accepted.
        if isinstance(message, Register):
            return
        for item in message.payload:
            if isinstance(item, execution.Started) and item.arguments.job_id == 6:
                assert journal.assignment is not None and journal.assignment.job_id == 6
                assert journal.load().state == "received"
            if isinstance(item, FlowToolRequest):
                assert item.arguments.call_id != "retired"
                assert message.connection_epoch == "epoch-2"
                conn.enqueue(wire.tool_response_message(item, DELIVERY, epoch="epoch-2"))
            elif isinstance(item, execution.AcceptResultRequest):
                conn.enqueue(wire.accepted_message(item, "epoch-2"))
                conn.enqueue(
                    wire.assignment_message(following, "epoch-2")
                    if item.arguments.job_id == 5
                    else ConnectionError("script complete")
                )
                if item.arguments.job_id == 5:
                    # A duplicate old ACK can arrive after the next job replaced this journal.
                    conn.enqueue(wire.accepted_message(item, "epoch-2"))

    try:
        with pytest.raises(ConnectionError, match="controller stopped"):
            await asyncio.wait_for(
                run_worker(client, ScriptedConnection(assignment, script=disconnect_script)), 2
            )
        cancel_tool.set()
        await asyncio.wait_for(cancelled.wait(), 2)
        if finish_before_reconnect:
            async with asyncio.timeout(2):
                while owner.result_for_registration() is None:
                    await asyncio.sleep(0)
        recovered = ScriptedConnection(
            epoch="epoch-2",
            use_queue=True,
            incoming=[
                wire.registered(
                    "epoch-2",
                    recovery=execution.RecoveryDecision(
                        action="replay" if finish_before_reconnect else "resume",
                        job_id=5,
                        assignment_token="assignment-1",
                    ),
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
        assert journal.load().job_id == 6 and journal.load().acknowledged
        assert journal.assignment is None
    finally:
        cancel_tool.set()
        await owner.shutdown()


@pytest.mark.parametrize("sent_before_disconnect", [False, True])
async def test_reconnection_replays_original_tool_call(journal, sent_before_disconnect):
    # Both a ready-but-unsent call and a lost reply retain their caller across connections.
    assignment = wire.assignment_args()
    owner = WorkerExecution(worker_id="worker-1", executor=_tool_executor(), state=journal)
    owner.receive(assignment)
    owner.start()
    client = await worker_runtime(worker_token="test", execution=owner)
    async with asyncio.timeout(1):
        while (pending := owner.pending_tool_call()) is None:
            await asyncio.sleep(0)
    recovery = execution.RecoveryDecision(
        action="resume", job_id=assignment.job_id, assignment_token=assignment.assignment_token
    )

    async def disconnect_script(conn: ScriptedConnection):
        yield wire.registered("epoch-1", recovery=recovery)
        if sent_before_disconnect:
            await conn.tool_ready.wait()
        yield ConnectionError("controller stopped")

    async def recover_script(conn: ScriptedConnection):
        yield wire.registered("epoch-2", recovery=recovery)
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
        assert journal.load().acknowledged
    finally:
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_completed_disconnected_executor_is_journaled_before_recovery(
    journal, monkeypatch, fails
):
    # No communication object exists when execution finishes. Reading the journal must suffice.
    written = asyncio.Event()
    orig_record_terminal = journal.record_terminal

    def record_terminal(terminal, record=None):
        record = orig_record_terminal(terminal, record)
        written.set()
        return record

    monkeypatch.setattr(journal, "record_terminal", record_terminal)
    executor = (
        StubExecutor(error=RuntimeError("push-secret was echoed"))
        if fails
        else StubExecutor(result=execution.CodingResult(session_id="session", last_message="push-secret", exit_code=0))
    )
    owner = WorkerExecution(worker_id="worker-a", executor=executor, state=journal)
    owner.receive(wire.assignment_args())
    owner.start()
    await asyncio.wait_for(written.wait(), 1)
    assert journal.load().terminal is not None
    recovery = owner.recovery()
    assert recovery is not None
    assert recovery.state == ("failed" if fails else "succeeded")
    assert recovery.result_digest == journal.load().result_digest
    assert journal.load().terminal is not None
    assert "push-secret" not in journal_json(journal)
    assert "[REDACTED]" in journal_json(journal)


@pytest.mark.parametrize("subsequent_call", [False, True])
async def test_tool_cancelled_after_borrow_is_not_sent_or_blocking_completion(
    journal, monkeypatch, subsequent_call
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
        return execution.CodingResult(session_id="session-1", last_message="done", exit_code=0)

    owner = WorkerExecution(
        worker_id="worker-1", executor=StubExecutor(execute, expect_repo="owner/repo"), state=journal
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
    work = wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace)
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
        assert sum(isinstance(message, execution.ExecuteResult) for message in messages) == 1
        assert journal.load().acknowledged
    finally:
        await owner.shutdown()


async def test_tool_cancelled_while_history_holds_driver_is_not_sent(journal):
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
        return execution.CodingResult(session_id="session-1", last_message="done", exit_code=0)

    owner = WorkerExecution(
        worker_id="worker", executor=StubExecutor(execute, expect_repo="owner/repo"), state=journal
    )
    work = wire.assignment_args()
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
                wire.registered(
                    "new",
                    recovery=execution.RecoveryDecision(
                        action="resume", job_id=work.job_id, assignment_token=work.assignment_token
                    ),
                ).model_dump_json()
            )
            query = ConversationQuery(
                **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
            )
            await connection.incoming.put(wire.server_message(query, epoch="new").model_dump_json())
            await asyncio.wait_for(write_started.wait(), 1)
            call_ready.set()
            await asyncio.wait_for(queued.wait(), 1)
            assert caller is not None
            caller.cancel()
            await asyncio.gather(caller, return_exceptions=True)
            release.set()
            assert isinstance(await connection.receive_message(), Heartbeat)
            messages = [await connection.receive_message(), await connection.receive_message()]
            history = messages[0].payload
            assert len(history) == 1 and isinstance(history[0], ConversationResult)
            assert history[0].reply_to == query.message_id
            terminal = messages[1].payload
            assert len(terminal) == 2 and isinstance(terminal[0], execution.ExecuteResult), (
                "cancelled tool must never reach the transport"
            )
            assert isinstance(terminal[1], execution.AcceptResultRequest)
            await connection.incoming.put(wire.accepted_message(terminal[1], "new").model_dump_json())
            async with asyncio.timeout(1):
                while not journal.load().acknowledged:
                    await asyncio.sleep(0)
    finally:
        release.set()
        await owner.shutdown()


async def test_mcp_shutdown_consumes_late_tool_response_before_delivering_result(
    tmp_path, journal, monkeypatch
):
    # Codex exits while open_pr waits on control. HTTP shutdown cancels the waiter,
    # but the original socket still needs to consume control's reply and deliver the job result.
    closed = asyncio.Event()

    async def verify(_context):
        return OUTCOME

    monkeypatch.setattr("app.worker.execution.mcp.verify_pushed_outcome", verify)

    async def late_script(conn: ScriptedConnection):
        yield wire.registered("epoch-1")
        yield wire.assignment_message(conn.work, "epoch-1")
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
        return execution.CodingResult(session_id="session-1", last_message="Codex timed out", exit_code=124)

    owner = WorkerExecution(worker_id="worker-1", executor=StubExecutor(execute), state=journal)
    client = await worker_runtime(worker_token="token", execution=owner)
    connection = ScriptedConnection(
        wire.assignment_args(workspace=client.workspaces.inventory()[1].workspace), script=late_script
    )
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(run_worker(client, connection), 5)
    messages = connection.sent_items()
    assert sum(isinstance(message, FlowToolRequest) for message in messages) == 1
    terminals = [message for message in messages if isinstance(message, execution.ExecuteResult)]
    assert len(terminals) == 1 and isinstance(terminals[0].result, execution.CodingResult)
    assert terminals[0].result.exit_code == 124
    assert journal.load().acknowledged


async def test_result_ack_reads_journal_once(journal, monkeypatch):
    # Receiving a result ACK used to decode the same terminal for lookup, validation and retirement.
    from app.worker.state import database
    from app.worker.transport.state import WorkerStateCallbacks

    owner = WorkerExecution(worker_id="w", executor=StubExecutor(), state=journal)
    runtime = await worker_runtime(execution=owner)
    load = Mock(wraps=journal.load)
    monkeypatch.setattr(journal, "load", load)
    runtime.receive(wire.assignment_args(workspace=runtime.workspaces.inventory()[1].workspace))
    load.assert_called_once_with()
    journal.record_started()
    terminal = journal.complete(execution.CodingResult(session_id="s", last_message="done", exit_code=0)).terminal
    session = Mock(epoch="epoch-1", send=AsyncMock())
    callbacks = WorkerStateCallbacks(worker_id="w", session=session, runtime=runtime, on_ready=Mock(),
                                     inference=None, inference_callbacks=Mock())
    callbacks.bind(Mock())
    await callbacks.send_terminal(terminal, None)
    request = session.send.await_args.args[0].payload[-1]
    message = wire.accepted_message(request)
    load.reset_mock()
    decode = Mock(wraps=database.read_execution)
    monkeypatch.setattr(database, "read_execution", decode)
    await callbacks.on_accept_result(message.payload[0], message)
    load.assert_called_once_with()
    decode.assert_called_once()
    assert journal.load().acknowledged and journal.assignment is None


@pytest.mark.parametrize("stopped", [False, True])
async def test_new_flow_checks_stop_in_single_journal_read(journal, monkeypatch, stopped):
    from app.worker.state import execution as journal_module

    owner = WorkerExecution(worker_id="w", executor=StubExecutor(), state=journal)
    runtime = await worker_runtime(execution=owner)
    runtime.executions.clear()
    assignment = wire.assignment_args(workspace=runtime.workspaces.inventory()[1].workspace)
    if stopped:
        previous = journal.record_received(assignment)
        journal.record_stopped(execution.ExecutionStopped(
            request_id="stop", job_id=previous.job_id, flow_id=previous.flow_id,
            assignment_token=previous.assignment_token, execution_nonce=previous.execution_nonce,
        ))
    read = Mock(wraps=journal_module.load_execution)
    monkeypatch.setattr(journal_module, "load_execution", read)
    if stopped:
        with pytest.raises(WorkerProtocolError, match="received a second assignment while busy"):
            runtime.receive(assignment)
        assert not runtime.executions
    else:
        runtime.receive(assignment)
    read.assert_called_once()
