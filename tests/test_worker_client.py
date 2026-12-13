import asyncio
from contextlib import asynccontextmanager
from unittest.mock import Mock

import httpx
import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryPage
from app.contracts.protocol import (
    AcceptResultRequest,
    AcceptResultResponse,
    AssignmentArguments,
    CodingResult,
    CodingTask,
    ConversationQuery,
    ConversationResult,
    ExecuteRequest,
    ExecuteResult,
    ExecutionResult,
    ExecutionTask,
    FlowToolRequest,
    FlowToolResponse,
    Heartbeat,
    HistoryArguments,
    RecoveryDecision,
    Register,
    Registered,
    ResultAcceptance,
    ServerMessage,
    Started,
    WorkerPayload,
    call_header,
    execution_call_id,
    message_header,
    parse_worker_message,
    result_header,
)
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import JobState, VcsKind
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.execution.vcs import VcsExecutionContext, VcsOutcome
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.transport.mcp import FlowToolCaller, WorkerMCP
from tests.test_conversation_history import SESSION
from tests.test_remote_e2e import QueueConnection
from tests.test_worker_session import _assignment
from tests.worker_fixtures import run_worker, worker_runtime
from tests.worker_storage import journal_json


def assignment_message(work: AssignmentArguments, epoch: str = "epoch-1") -> ServerMessage:
    return ServerMessage(
        **message_header(epoch),
        control=None,
        payload=[
            ExecuteRequest(
                **call_header(execution_call_id(work.job_id, work.assignment_token)),
                method="worker.execute",
                arguments=work,
            )
        ],
    )


def registered_message(
    epoch: str = "epoch-1",
    *,
    interval: float = 60,
) -> Registered:
    return Registered(
        **message_header(epoch),
        control="registered",
        payload=[],
        heartbeat_interval=interval,
        recoveries=[],
        ready=True,
    )


def accepted_message(call: AcceptResultRequest, epoch: str = "epoch-1") -> ServerMessage:
    return ServerMessage(
        **message_header(epoch),
        control=None,
        payload=[
            AcceptResultResponse(
                **result_header(call.message_id),
                method="server.accept_result",
                result=ResultAcceptance(
                    job_id=call.arguments.job_id,
                    assignment_token=call.arguments.assignment_token,
                    state="done",
                ),
            )
        ],
    )


def sent_items(raw_messages: list[str]) -> list[WorkerPayload]:
    return [item for raw in raw_messages for item in parse_worker_message(raw).payload]


class RecordingExecutor:
    async def execute(
        self, task: ExecutionTask, secret=None, *, tool_caller=None
    ) -> ExecutionResult:
        assert isinstance(task, CodingTask)
        assert task.repo == "owner/repo"
        return CodingResult(session_id="session-1", last_message="done", exit_code=0)


class ScriptedConnection:
    def __init__(self, work: AssignmentArguments | None = None) -> None:
        self.work = work or _assignment()
        self.result_ready = asyncio.Event()
        self.tool_ready = asyncio.Event()
        self.sent: list[str] = []
        self.result_request: AcceptResultRequest | None = None
        self.accepted = False
        self.epoch = "epoch-1"
        self.messages = [
            registered_message().model_dump_json(),
            assignment_message(self.work).model_dump_json(),
        ]

    async def send(self, data: str) -> None:
        self.sent.append(data)
        message = parse_worker_message(data)
        for item in message.payload:
            if isinstance(item, AcceptResultRequest):
                self.result_request = item
                self.result_ready.set()
            if isinstance(item, FlowToolRequest):
                self.tool_ready.set()

    async def recv(self) -> str:
        if self.messages:
            return self.messages.pop(0)
        if not self.accepted:
            await self.result_ready.wait()
            assert self.result_request is not None
            self.accepted = True
            return accepted_message(self.result_request, self.epoch).model_dump_json()
        raise ConnectionError("script complete")

    async def close(self, code: int = 1000) -> None:
        pass


async def test_live_redelivery_with_refreshed_inputs_reuses_executor(tmp_path):
    # The original Started was lost. A re-signed request must not launch another agent.
    release = asyncio.Event()
    launches = []

    class SlowExecutor(RecordingExecutor):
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
    assert not any(isinstance(item, Started) for item in sent_items(connection.sent))
    assert owner.state.load().acknowledged


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_reconnect_reports_last_receipt_before_same_flow_successor(tmp_path, acknowledged):
    # A committed result frees the DB slot before its ACK reaches the journal.
    # B can follow Registered immediately only when A was acknowledged locally.
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=RecordingExecutor(), state=state)
    client = await worker_runtime(execution=owner)
    workspace = client.workspaces.inventory()[1].workspace
    owner.receive(_assignment(workspace=workspace))
    state.record_started()
    state.complete(CodingResult(session_id="session-1", last_message="done", exit_code=0))

    if acknowledged:
        state.acknowledge(5, JobState.DONE)

    class SuccessorConnection(ScriptedConnection):
        async def recv(self):
            if self.messages:
                return self.messages.pop(0)
            await self.result_ready.wait()
            self.result_ready.clear()
            if self.result_request.arguments.job_id == 5:
                assert state.load().job_id == 5
                self.messages.append(assignment_message(self.work).model_dump_json())
                return accepted_message(self.result_request).model_dump_json()
            raise ConnectionError("successor finished")

    connection = SuccessorConnection(_assignment(job_id=6, workspace=workspace))
    if not acknowledged:
        connection.messages.pop()
    with pytest.raises(ConnectionError, match="successor finished"):
        await asyncio.wait_for(run_worker(client, connection), 3)
    registration = parse_worker_message(connection.sent[0])
    assert isinstance(registration, Register) and not registration.recoveries
    assert [(r.flow_id, r.job_id) for r in registration.receipts] == ([] if acknowledged else [(3, 5)])
    assert [item.arguments.job_id for item in sent_items(connection.sent) if isinstance(item, Started)] == [6]
    assert state.load().job_id == 6


async def test_stop_during_dial_never_registers_or_borrows_execution(tmp_path, monkeypatch):
    # stop() may run while connect.__aenter__ is still waiting for the server.
    dialing, release = asyncio.Event(), asyncio.Event()
    connection = ScriptedConnection()
    owner = WorkerExecution(worker_id="w", executor=RecordingExecutor(), state=ExecutionState(tmp_path, 3))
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
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    running = asyncio.create_task(client._run_connections())
    await dialing.wait()
    client.stop()
    release.set()
    await asyncio.wait_for(running, 1)
    assert connection.sent == []
    recovery.assert_not_called()
    result.assert_not_called()
    assert owner.state.load().acknowledged


async def test_overlapping_connection_cannot_borrow_owner_or_change_online_state(tmp_path, monkeypatch):
    # A rejected second socket must not reset the first connection's readiness.
    class IdleConnection(ScriptedConnection):
        async def recv(self):
            if self.messages:
                first = self.messages[0]
                self.messages.clear()
                return first
            await asyncio.Event().wait()

    owner = WorkerExecution(worker_id="w", executor=RecordingExecutor(), state=ExecutionState(tmp_path, 3))
    owner.state.record_received(_assignment())
    owner.state.record_started()
    owner.state.complete(CodingResult(session_id="session", last_message="done", exit_code=0))
    owner.state.acknowledge(5, JobState.DONE)
    recovery = Mock(side_effect=[None, AssertionError("second connection borrowed owner")])
    monkeypatch.setattr(owner, "recovery", recovery)
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    first = asyncio.create_task(run_worker(client, IdleConnection()))
    try:
        async with asyncio.timeout(1):
            while not client._connected:
                await asyncio.sleep(0)
        second = ScriptedConnection()
        with pytest.raises(RuntimeError, match="peer already registered"):
            await run_worker(client, second)
        assert second.sent == []
        assert client._connected
        recovery.assert_called_once_with()
    finally:
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
    assert owner.state.load().acknowledged


@pytest.mark.parametrize("failure", ["send", "cancel", "journal"])
async def test_assignment_never_launches_before_started_is_sent_and_persisted(tmp_path, failure):
    # A disconnected Started send or failed journal write must not start untracked work.
    class Journal(ExecutionState):
        def record_started(self):
            assert any(isinstance(item, Started) for item in sent_items(connection.sent))
            if failure == "journal":
                raise OSError("journal unavailable")
            return super().record_started()

    class Connection(ScriptedConnection):
        async def send(self, raw):
            if any(isinstance(item, Started) for item in parse_worker_message(raw).payload):
                assert state.load().state == "received"
                if failure == "send":
                    raise ConnectionError("send failed")
                if failure == "cancel":
                    raise asyncio.CancelledError
            await super().send(raw)

    class Executor(RecordingExecutor):
        invocations = 0

        async def execute(self, *args, **kwargs):
            self.invocations += 1
            return await super().execute(*args, **kwargs)

    state, executor = Journal(tmp_path, 3), Executor()
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=state)
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    connection = Connection(_assignment(workspace=client.workspaces.inventory()[1].workspace))
    owner.receive(connection.work)
    error = asyncio.CancelledError if failure == "cancel" else OSError
    with pytest.raises(error):
        await run_worker(client, connection)
    await owner.shutdown()
    assert state.load().state == "received"
    assert executor.invocations == 0

    # The new process has only the received journal, without the in-memory assignment.
    restarted = WorkerExecution(worker_id="worker-1", executor=executor, state=ExecutionState(tmp_path, 3))
    client = await worker_runtime(execution=restarted)
    replay = ScriptedConnection(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(run_worker(client, replay), 3)
    assert executor.invocations == 1 and restarted.state.load().acknowledged



@pytest.mark.parametrize("journal_unavailable", [False, True])
async def test_completion_during_registration_is_persisted_without_reexecution(
    tmp_path, journal_unavailable
):
    # A live task can finish between Register and Registered, even failing its first journal write.
    finish, collected = asyncio.Event(), asyncio.Event()

    class Journal(ExecutionState):
        blocked = journal_unavailable

        def record_terminal(self, terminal):
            collected.set()
            if self.blocked:
                raise OSError("journal unavailable")
            return super().record_terminal(terminal)

    class Executor(RecordingExecutor):
        invocations = 0

        async def execute(self, *args, **kwargs):
            self.invocations += 1
            await finish.wait()
            result = await super().execute(*args, **kwargs)
            assert isinstance(result, CodingResult)
            result.last_message = "push-secret"
            return result

    class Connection(ScriptedConnection):
        async def send(self, raw):
            message = parse_worker_message(raw)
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
            await super().send(raw)

        async def recv(self):
            if self.messages:
                before = journal_json(state)
                with pytest.raises(ExecutionStateError, match="does not match"):
                    owner.apply_recovery(RecoveryDecision(
                        action="resume", job_id=5, assignment_token="other",
                    ))
                assert journal_json(state) == before
            return await super().recv()

    state, executor = Journal(tmp_path, 3), Executor()
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=state)
    assignment = _assignment()
    owner.receive(assignment)
    owner.start()
    assert owner.lease() is assignment
    assert owner.pending_receipt() is None
    assert owner.recovery() is None

    async def reconnect():
        connection = Connection()
        connection.epoch = "epoch-2"
        connection.messages = [
            registered_message("epoch-2").model_dump_json(),
            # The resend crossed the original terminal on the wire.
            assignment_message(assignment, "epoch-2").model_dump_json(),
        ]
        client = await worker_runtime(
            worker_token="test",
            execution=owner,
        )
        try:
            await asyncio.wait_for(run_worker(client, connection), 2)
        except ConnectionError:
            assert sum(isinstance(item, ExecuteResult) for item in sent_items(connection.sent)) == 1
            raise

    try:
        if journal_unavailable:
            with pytest.raises(OSError, match="journal unavailable"):
                await reconnect()
            assert owner.lease() is None
            assert state.load().state == "started"
            state.blocked = False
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
        state.blocked = False
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_worker_redacts_echoed_push_capability_before_journal_and_wire(tmp_path, fails):
    class EchoingExecutor:
        async def execute(self, task, secret=None, *, tool_caller=None):
            state.push_tokens.add(SecretStr("rotated-secret"))
            message = "command echoed push-secret and rotated-secret"
            if fails:
                raise RuntimeError(message)
            return CodingResult(session_id="session", last_message=message, exit_code=0)

    class InspectJournal(ExecutionState):
        def record_terminal(self, terminal):
            assert "push-secret" not in terminal.model_dump_json()
            assert "rotated-secret" not in terminal.model_dump_json()
            return super().record_terminal(terminal)

    state = InspectJournal(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=EchoingExecutor(), state=state)
    client = await worker_runtime(
        worker_token="worker-secret",
        execution=owner,
    )
    connection = ScriptedConnection(_assignment(workspace=client.workspaces.inventory()[1].workspace))
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await run_worker(client, connection)
    terminals = [item for item in sent_items(connection.sent) if isinstance(item, ExecuteResult)]
    assert len(terminals) == 1
    terminal = terminals[0]
    assert (terminal.error is not None) == fails
    assert "push-secret" not in terminal.model_dump_json()
    assert "[REDACTED]" in terminal.model_dump_json()


class ToolCallingExecutor:
    async def execute(
        self, task: ExecutionTask, secret=None, *, tool_caller: FlowToolCaller
    ) -> ExecutionResult:
        result = await tool_caller.call_tool(
            "flow.open_pr",
            {"title": "Implement", "body": "Done"},
            vcs_outcome=VcsOutcome(
                backend=VcsKind.GIT,
                branch="flow/3",
                commit_sha="abc",
                remote_sha="abc",
            ),
        )
        assert result == PreparedDelivery(head_sha="abc", delivery_version=1)
        return CodingResult(session_id="session-1", last_message="done", exit_code=0)


class ToolConnection(ScriptedConnection):
    def __init__(self, work: AssignmentArguments | None = None) -> None:
        super().__init__(work)
        self.step = 0

    async def recv(self) -> str:
        self.step += 1
        if self.step == 1:
            return registered_message(self.epoch).model_dump_json()
        if self.step == 2:
            return assignment_message(self.work, self.epoch).model_dump_json()
        if self.step == 3:
            await self.tool_ready.wait()
            requests = [item for item in sent_items(self.sent) if isinstance(item, FlowToolRequest)]
            assert len(requests) == 1
            request = requests[0]
            return ServerMessage(
                **message_header(self.epoch),
                control=None,
                payload=[
                    FlowToolResponse(
                        **result_header(request.message_id),
                        method=request.method,
                        call_id=request.arguments.call_id,
                        result=PreparedDelivery(head_sha="abc", delivery_version=1),
                    )
                ],
            ).model_dump_json()
        if self.step == 4:
            await self.result_ready.wait()
            assert self.result_request is not None
            return accepted_message(self.result_request, self.epoch).model_dump_json()
        raise ConnectionError("script complete")


class CancellableExecutor:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.invocations = 0

    async def execute(
        self, task: ExecutionTask, secret=None, *, tool_caller=None
    ) -> ExecutionResult:
        self.invocations += 1
        self.started.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.cancelled.set()
        raise AssertionError("unreachable")


class BrokenHeartbeatConnection:
    def __init__(self, assignment: AssignmentArguments) -> None:
        self.messages = iter(
            [
                registered_message(interval=0.01).model_dump_json(),
                assignment_message(assignment).model_dump_json(),
            ]
        )

    async def send(self, data: str) -> None:
        if isinstance(parse_worker_message(data), Heartbeat):
            raise ConnectionError("connection lost")

    async def recv(self) -> str:
        message = next(self.messages, None)
        if message is not None:
            return message
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def close(self, code: int = 1000) -> None:
        pass


@pytest.mark.asyncio
async def test_replacing_connection_preserves_running_executor_and_renews_lease(
    tmp_path, monkeypatch
) -> None:
    # Join Runtime's connection driver, not just one Session; execution outlives either.
    executor = CancellableExecutor()
    session = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=executor), state=session,
    )
    client = await worker_runtime(
        worker_token="worker-secret",
        execution=owner,
    )
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(assignment)

    disconnected = asyncio.Event()

    @asynccontextmanager
    async def connect(*args, **kwargs):
        try:
            yield BrokenHeartbeatConnection(assignment)
        finally:
            disconnected.set()

    monkeypatch.setattr("app.worker.runtime.connect", connect)
    execution = asyncio.create_task(client._run_connections())
    await executor.started.wait()
    try:
        await asyncio.wait_for(disconnected.wait(), 1)
        execution.cancel()
        await asyncio.gather(execution, return_exceptions=True)
        assert executor.cancelled.is_set() is False
        heartbeat = asyncio.Event()

        class ResumedConnection:
            first = True

            async def close(self, code=1000):
                pass

            async def send(self, data):
                message = parse_worker_message(data)
                if isinstance(message, Heartbeat):
                    assert message.job_id == assignment.job_id
                    assert message.assignment_token == assignment.assignment_token
                    assert message.connection_epoch == "epoch-2"
                    heartbeat.set()

            async def recv(self):
                if self.first:
                    self.first = False
                    return registered_message(
                        "epoch-2",
                        interval=0.01,
                    ).model_dump_json()
                await asyncio.Event().wait()

        resumed = asyncio.create_task(run_worker(client, ResumedConnection()))
        try:
            await asyncio.wait_for(heartbeat.wait(), 1)
            assert client._connected  # Recovery succeeded even though the executor is still busy.
            assert executor.invocations == 1
            assert not executor.cancelled.is_set()
        finally:
            resumed.cancel()
            await asyncio.gather(resumed, return_exceptions=True)
    finally:
        await owner.shutdown()
    assert executor.cancelled.is_set() is True


@pytest.mark.asyncio
async def test_heartbeat_failure_interrupts_waiting_for_tool_reply(tmp_path) -> None:
    # A stalled control-side tool reply must not prevent a failed heartbeat from reconnecting.
    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(
        worker_id="worker-1", executor=Mock(spec=WorkerExecutor, wraps=ToolCallingExecutor()),
        state=state,
    )
    client = await worker_runtime(
        worker_token="worker-secret",
        execution=owner,
    )
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(assignment)
    connection = BrokenHeartbeatConnection(assignment)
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
    tmp_path, finish_before_reconnect
):
    # MCP can cancel a requeued tool during a disconnect. The live executor may
    # resume, or its terminal may replay before another assignment uses the socket.
    cancel_tool, cancelled = asyncio.Event(), asyncio.Event()
    invocations = []
    outcome = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")

    class Executor:
        async def execute(self, task, secret=None, *, tool_caller):
            invocations.append(task)
            if len(invocations) == 1:
                call = asyncio.create_task(
                    tool_caller.call_tool(
                        "flow.open_pr",
                        {},
                        call_id="retired",
                        vcs_outcome=outcome,
                    )
                )
                try:
                    await cancel_tool.wait()
                finally:
                    call.cancel()
                    await asyncio.gather(call, return_exceptions=True)
                    cancelled.set()
                if finish_before_reconnect:
                    return CodingResult(
                        session_id="session-1", last_message="timed out", exit_code=124
                    )
            return await ToolCallingExecutor().execute(task, secret, tool_caller=tool_caller)

    class Disconnect(ToolConnection):
        async def recv(self):
            if self.step == 2:
                await self.tool_ready.wait()
                raise ConnectionError("controller stopped")
            return await super().recv()

    class Reconnect:
        def __init__(self):
            self.sent = []
            self.messages = asyncio.Queue()
            self.messages.put_nowait(
                registered_message("epoch-2")
            )

        async def close(self, code=1000):
            pass

        async def send(self, raw):
            message = parse_worker_message(raw)
            self.sent.append(raw)
            if isinstance(message, Register):
                return
            for item in message.payload:
                if isinstance(item, Started) and item.arguments.job_id == 6:
                    assert state.assignment.job_id == 6 and state.load().state == "received"
                if isinstance(item, FlowToolRequest):
                    assert item.arguments.call_id != "retired"
                    assert message.connection_epoch == "epoch-2"
                    self.messages.put_nowait(
                        ServerMessage(
                            **message_header("epoch-2"),
                            control=None,
                            payload=[
                                FlowToolResponse(
                                    **result_header(item.message_id),
                                    method=item.method,
                                    call_id=item.arguments.call_id,
                                    result=PreparedDelivery(head_sha="abc", delivery_version=1),
                                )
                            ],
                        )
                    )
                elif isinstance(item, AcceptResultRequest):
                    self.messages.put_nowait(accepted_message(item, "epoch-2"))
                    self.messages.put_nowait(
                        assignment_message(following, "epoch-2")
                        if item.arguments.job_id == 5
                        else ConnectionError("script complete")
                    )
                    if item.arguments.job_id == 5:
                        # A duplicate old ACK can arrive after the next job replaced this journal.
                        self.messages.put_nowait(accepted_message(item, "epoch-2"))

        async def recv(self):
            message = await self.messages.get()
            if isinstance(message, Exception):
                raise message
            return message.model_dump_json()

    class Journal(ExecutionState):
        def record_received(self, work):
            if work.job_id == 6:
                # Continuous reading may prefetch the next ExecuteRequest; application still waits for ACK.
                assert self.assignment is None and self.load().acknowledged
            return super().record_received(work)

    state = Journal(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=Executor(), state=state)
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    assignment = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    following = assignment.model_copy(update={"job_id": 6, "assignment_token": "next-token"})
    owner.receive(assignment)
    try:
        with pytest.raises(ConnectionError, match="controller stopped"):
            await asyncio.wait_for(run_worker(client, Disconnect(assignment)), 2)
        cancel_tool.set()
        await asyncio.wait_for(cancelled.wait(), 2)
        if finish_before_reconnect:
            await owner.wait_terminal()
        recovered = Reconnect()
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, recovered), 2)
        calls = [item for item in sent_items(recovered.sent) if isinstance(item, FlowToolRequest)]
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
    executor = ToolCallingExecutor()
    owner = WorkerExecution(worker_id="worker-1", executor=executor, state=session)
    owner.receive(assignment)
    owner.start()
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    pending = await asyncio.wait_for(owner.next_tool_call(), 1)

    class ReconnectedTool(ToolConnection):
        def __init__(self, epoch):
            super().__init__()
            self.epoch = epoch

        async def recv(self):
            if self.step == 0:
                self.step = 2
                return registered_message(self.epoch).model_dump_json()
            return await super().recv()

    class Disconnect(ReconnectedTool):
        async def recv(self):
            if self.step == 0:
                return await super().recv()
            if sent_before_disconnect:
                await self.tool_ready.wait()
            raise ConnectionError("controller stopped")

    try:
        with pytest.raises(ConnectionError, match="controller stopped"):
            await asyncio.wait_for(run_worker(client, Disconnect("epoch-1")), 1)
        assert not pending.future.done()
        recovered = ReconnectedTool("epoch-2")
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, recovered), 1)
        requests = [
            item for item in sent_items(recovered.sent) if isinstance(item, FlowToolRequest)
        ]
        assert requests == [pending.request]
        assert all(
            parse_worker_message(raw).connection_epoch == "epoch-2"
            for raw in recovered.sent
            if parse_worker_message(raw).payload
        )
        assert pending.future.result() == PreparedDelivery(head_sha="abc", delivery_version=1)
        assert session.load().acknowledged
    finally:
        await owner.shutdown()


@pytest.mark.parametrize("fails", [False, True])
async def test_completed_disconnected_executor_is_journaled_before_recovery(tmp_path, fails):
    # No communication object exists when execution finishes. Reading the journal must suffice.
    class CompletedExecutor:
        async def execute(self, task, secret=None, *, tool_caller=None):
            if fails:
                raise RuntimeError("push-secret was echoed")
            return CodingResult(session_id="session", last_message="push-secret", exit_code=0)

    written = asyncio.Event()

    class Journal(ExecutionState):
        def record_terminal(self, terminal):
            record = super().record_terminal(terminal)
            written.set()
            return record

    journal = Journal(tmp_path, 3)
    assignment = _assignment()
    executor = CompletedExecutor()
    owner = WorkerExecution(worker_id="worker-a", executor=executor, state=journal)
    owner.receive(assignment)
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
    outcome = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")

    class Executor(RecordingExecutor):
        async def execute(self, task, secret=None, *, tool_caller):
            nonlocal caller
            caller = asyncio.create_task(
                tool_caller.call_tool(
                    "flow.open_pr",
                    {},
                    call_id="cancel-before-send",
                    vcs_outcome=outcome,
                )
            )
            with pytest.raises(asyncio.CancelledError):
                await caller
            if subsequent_call:
                return await ToolCallingExecutor().execute(task, secret, tool_caller=tool_caller)
            return await super().execute(task, secret, tool_caller=tool_caller)

    class CancelAfterBorrow(WorkerExecution):
        def pending_tool_call(self):
            pending = super().pending_tool_call()
            if pending is not None and pending.request.arguments.call_id == "cancel-before-send":
                assert caller is not None
                caller.cancel()
            return pending

    state = ExecutionState(tmp_path, 3)
    owner = CancelAfterBorrow(worker_id="worker-1", executor=Executor(), state=state)
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
    )
    work = _assignment(workspace=client.workspaces.inventory()[1].workspace)
    owner.receive(work)
    connection = ToolConnection(work) if subsequent_call else ScriptedConnection(work)
    original_send = connection.send

    async def send(raw):
        message = parse_worker_message(raw)
        for item in message.payload:
            if isinstance(item, FlowToolRequest):
                assert item.arguments.call_id != "cancel-before-send", (
                    "cancelled request reached the socket"
                )
        await original_send(raw)

    monkeypatch.setattr(connection, "send", send)
    try:
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(run_worker(client, connection), 2)
        messages = sent_items(connection.sent)
        assert sum(isinstance(message, FlowToolRequest) for message in messages) == int(
            subsequent_call
        )
        assert sum(isinstance(message, ExecuteResult) for message in messages) == 1
        assert state.load().acknowledged
    finally:
        await owner.shutdown()


async def test_tool_cancelled_while_history_holds_driver_is_not_sent(tmp_path):
    # The executor can queue/cancel work while history holds the serial driver.
    # The next event must not send that abandoned call after history finishes.
    write_started, release, call_ready, queued = (asyncio.Event() for _ in range(4))
    to_server, to_worker = asyncio.Queue(), asyncio.Queue()
    caller = None

    class Connection(QueueConnection):
        async def send(self, raw):
            if any(
                isinstance(item, ConversationResult) for item in parse_worker_message(raw).payload
            ):
                write_started.set()
                await release.wait()
            await super().send(raw)

    class Executor(RecordingExecutor):
        async def execute(self, task, secret=None, *, tool_caller):
            nonlocal caller
            await call_ready.wait()
            caller = asyncio.create_task(
                tool_caller.call_tool(
                    "flow.open_pr",
                    {},
                    call_id="cancel-while-locked",
                    vcs_outcome=VcsOutcome(
                        backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc"
                    ),
                )
            )
            await asyncio.sleep(0)  # Let call_tool enqueue its Future before cancellation.
            queued.set()
            with pytest.raises(asyncio.CancelledError):
                await caller
            return await super().execute(task, secret, tool_caller=tool_caller)

    state = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker", executor=Executor(), state=state)
    work = _assignment()
    owner.receive(work)
    owner.start()
    client = await worker_runtime(
        worker_token="test",
        execution=owner,
        read_history=lambda query: HistoryPage(session_id=query.session_id),
    )
    running = asyncio.create_task(run_worker(client, Connection(to_server, to_worker)))
    try:
        await to_server.get()
        await to_worker.put(
            registered_message("new").model_dump_json()
        )
        query = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(session_id=SESSION)
        )
        await to_worker.put(
            ServerMessage(**message_header("new"), control=None, payload=[query]).model_dump_json()
        )
        await asyncio.wait_for(write_started.wait(), 1)
        call_ready.set()
        await asyncio.wait_for(queued.wait(), 1)
        assert caller is not None
        caller.cancel()
        await asyncio.gather(caller, return_exceptions=True)
        release.set()
        messages = []
        while len(messages) < 2:
            message = parse_worker_message(await asyncio.wait_for(to_server.get(), 1))
            if message.control is None and message.ack and not message.payload:
                continue
            messages.append(message)
        history = messages[0].payload
        assert len(history) == 1 and isinstance(history[0], ConversationResult)
        assert history[0].reply_to == query.message_id
        terminal = messages[1].payload
        assert len(terminal) == 2 and isinstance(terminal[0], ExecuteResult), (
            "cancelled tool must never reach the transport"
        )
        assert isinstance(terminal[1], AcceptResultRequest)
        await to_worker.put(accepted_message(terminal[1], "new").model_dump_json())
        async with asyncio.timeout(1):
            while not state.load().acknowledged:
                await asyncio.sleep(0)
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        await owner.shutdown()


async def test_mcp_shutdown_consumes_late_tool_response_before_delivering_result(
    tmp_path, monkeypatch
):
    # Codex exits while open_pr waits on control. HTTP shutdown cancels the waiter,
    # but the original socket still needs to consume control's reply and deliver the job result.
    closed = asyncio.Event()
    outcome = VcsOutcome(backend=VcsKind.GIT, branch="flow/3", commit_sha="abc", remote_sha="abc")

    async def verify(context):
        return outcome

    monkeypatch.setattr("app.worker.transport.mcp.verify_pushed_outcome", verify)

    class LateConnection(ToolConnection):
        async def recv(self):
            if self.step == 2:
                await closed.wait()
            return await super().recv()

    class Executor:
        async def execute(self, task, secret=None, *, tool_caller):
            context = VcsExecutionContext(
                tmp_path, "flow/3", "origin", None, None, None, None, None
            )
            async with httpx.AsyncClient(trust_env=False) as http:
                async with WorkerMCP(tool_caller, context) as mcp:
                    request = asyncio.create_task(
                        http.post(
                            mcp.url,
                            headers={
                                "Authorization": f"Bearer {mcp.token.get_secret_value()}",
                            },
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
            return CodingResult(
                session_id="session-1", last_message="Codex timed out", exit_code=124
            )

    session = ExecutionState(tmp_path, 3)
    owner = WorkerExecution(worker_id="worker-1", executor=Executor(), state=session)
    client = await worker_runtime(
        worker_token="token",
        execution=owner,
    )
    connection = LateConnection(_assignment(workspace=client.workspaces.inventory()[1].workspace))
    owner.receive(connection.work)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(run_worker(client, connection), 5)
    messages = sent_items(connection.sent)
    assert sum(isinstance(message, FlowToolRequest) for message in messages) == 1
    terminals = [message for message in messages if isinstance(message, ExecuteResult)]
    assert len(terminals) == 1 and isinstance(terminals[0].result, CodingResult)
    assert terminals[0].result.exit_code == 124
    assert session.load().acknowledged
