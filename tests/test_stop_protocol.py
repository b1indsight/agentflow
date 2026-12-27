import asyncio
import json
import os
import signal
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
import pytest
from psycopg import sql

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.protocol import execution as execution_rpc
from app.contracts.protocol.common import (
    PROTOCOL_VERSION,
    StopArguments,
    call_header,
    result_header,
)
from app.contracts.protocol.messages import Registered, parse_server_message, parse_worker_message
from app.contracts.protocol.tools import FlowToolArguments, FlowToolRequest
from app.contracts.receipts import stop_receipt_digest
from app.contracts.result_models import ResultPending
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import FlowState, JobKind, JobState, VcsKind, WorkspaceBinding
from app.github import GitHubError, GitHubErrorKind
from app.github.models import pull_requests as pr_api
from app.persistence.database import required
from app.worker.agents import process_identity
from app.worker.agents.cli_process import run_cli_process
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from app.worker.state.execution import ExecutionState
from app.worker.transport.framing import WorkerConnectionState
from app.worker.transport.state import WorkerStateCallbacks
from app.worker.transport.workspace import WorkerWorkspaceCallbacks
from app.worker.workspace.vcs_cmd import run_vcs
from tests import fakes, wire, worker_fixtures
from tests.async_helpers import managed_tasks
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_vcs import _git
from tests.test_worker_executor import RecordingAgent
from tests.test_worker_handler import queued_coding as queued_coding  # noqa: PLC0414
from tests.test_worker_workspaces import managed_seed
from tests.test_workspace_inventory import merged_business
from tests.worker_storage import manifest_json, prepare_workspace


@pytest.fixture
def root(tmp_path, fast_server_poll, offline_gh):
    # The cancelled jobs target trunk, while unrelated and replacement claims use main.
    root, _ = managed_seed(tmp_path)
    _git("push", "origin", "main:trunk", cwd=root / "repos/owner/repo")
    return root


def assignment():
    return wire.assignment_args(
        job_id=1, flow_id=1, assignment_token="token", issue_number=1,
        attempt_id=1, task_content="test", branch="flow/1", with_secret=False,
    )


def _ack_connection(request: StopArguments, *, lost: bool = False, epoch: str = "epoch") -> fakes.ScriptedConnection:
    async def script(conn: fakes.ScriptedConnection):
        yield wire.server_message(
            execution_rpc.StopExecution(**call_header(execution_rpc.stop_call_id(request)), method="worker.stop", arguments=request),
            epoch=epoch,
        )
        await conn.stop_ready.wait()
        if lost:
            yield ConnectionError("ack lost")
        call = next(item for item in conn.sent_items() if isinstance(item, execution_rpc.AcceptStop))
        yield wire.server_message(
            execution_rpc.StopAccepted(**result_header(call.message_id), method="server.accept_stop", result=request),
            epoch=epoch,
        )
        yield wire.registered(epoch)

    return fakes.ScriptedConnection(epoch=epoch, script=script)


async def test_stop_kills_owned_process_and_child_then_replays_lost_ack(tmp_path):
    work = assignment()
    journal = ExecutionState(tmp_path, 1)
    ready = tmp_path / "pids"
    script = (
        "import os,subprocess,sys,time; from pathlib import Path; "
        "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
        "Path(sys.argv[1]).write_text(str(os.getpid())+' '+str(child.pid)); time.sleep(60)"
    )

    async def execute(_task, _secret, _tool_caller):
        await run_vcs(sys.executable, "-c", script, str(ready))
        raise AssertionError("process should be cancelled")

    owner = WorkerExecution(worker_id="w", executor=fakes.StubExecutor(execute), state=journal)
    owner.receive(work)
    owner.start()
    try:
        async with asyncio.timeout(5):
            while not ready.exists():
                await asyncio.sleep(0.01)
        client = await worker_fixtures.worker_runtime(worker_token="secret", execution=owner)
        request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
        with pytest.raises(ConnectionError, match="ack lost"):
            await worker_fixtures.run_worker(client, _ack_connection(request, lost=True))
        assert journal.load().stopped is not None
        assert not journal.load().acknowledged
        # Both processes must actually be gone, not just absent from the asyncio task table.
        async with asyncio.timeout(5):
            for pid in map(int, ready.read_text().split()):
                while True:
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        break
                    await asyncio.sleep(0.01)
        restarted_state = ExecutionState(tmp_path, 1)
        restarted = await worker_fixtures.worker_runtime(
            worker_token="secret",
            execution=WorkerExecution(
                worker_id="w", state=restarted_state, executor=SimpleNamespace(),
            ),
        )
        connection = _ack_connection(request, epoch="new")
        with pytest.raises(ConnectionError, match="script complete"):
            await worker_fixtures.run_worker(restarted, connection)
        assert any(isinstance(message, execution_rpc.StopResult) for message in connection.sent_items())
        assert journal.load().acknowledged
    finally:
        await owner.shutdown()


async def test_reconnection_during_stop_joins_executor_and_preserves_original_receipt(tmp_path):
    # Disconnect while executor cancellation is suspended; the new connection joins the same stop.
    cleaning, release = asyncio.Event(), asyncio.Event()

    async def execute(_task, _secret, _tool_caller):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cleaning.set()
            await release.wait()
        # Returning during cancellation cleanup is not a successful job result.
        return execution_rpc.CodingResult(session_id="session", last_message="cancelled", exit_code=0)

    state, executor = ExecutionState(tmp_path, 1), fakes.StubExecutor(execute)
    owner = WorkerExecution(worker_id="w", executor=executor, state=state)
    owner.receive(assignment())
    owner.start()
    request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
    client = await worker_fixtures.worker_runtime(execution=owner)
    try:
        await asyncio.wait_for(executor.started.wait(), 1)
        async with managed_tasks(worker_fixtures.run_worker(client, _ack_connection(request))):
            await asyncio.wait_for(cleaning.wait(), 1)
        assert state.load().terminal is None and not state.load().acknowledged
        for field, wrong in (
            ("job_id", 99),
            ("flow_id", 99),
            ("assignment_token", "wrong"),
            ("request_id", "wrong"),
        ):
            with pytest.raises(WorkerProtocolError):
                await owner.stop(request.model_copy(update={field: wrong}))
        connection = _ack_connection(request, epoch="new")
        async with managed_tasks(worker_fixtures.run_worker(client, connection)) as (second,):
            release.set()
            with pytest.raises(ConnectionError, match="script complete"):
                await asyncio.wait_for(second, 2)
        receipt = next(
            message.result for message in connection.sent_items() if isinstance(message, execution_rpc.StopResult)
        )
        assert all(
            message.connection_epoch == "new"
            for message in connection.messages_sent
            if any(isinstance(item, execution_rpc.StopResult) for item in message.payload)
        )
        assert receipt.execution_nonce == state.load().execution_nonce
        assert receipt.request_id == request.request_id
        assert state.load().acknowledged and state.load().terminal is None
        assert executor.invocations == 1
    finally:
        release.set()
        await owner.shutdown()


@pytest.mark.parametrize("result_first", [True, False])
async def test_stop_and_result_acknowledgements_overlap(tmp_path, result_first):
    # The controller can send a stop while the terminal result is still awaiting its ACK.
    journal = ExecutionState(tmp_path, 1)
    owner = WorkerExecution(worker_id="w", executor=fakes.StubExecutor(), state=journal)
    runtime = await worker_fixtures.worker_runtime(execution=owner)
    owner.receive(assignment())
    journal.record_started()
    journal.complete(execution_rpc.CodingResult(session_id="s", last_message="done", exit_code=0))
    fence = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="cancel")

    async def script(conn):
        yield wire.registered()
        await conn.result_ready.wait()
        yield wire.server_message(execution_rpc.StopExecution(
            **call_header(execution_rpc.stop_call_id(fence)), method="worker.stop", arguments=fence,
        ))
        await conn.stop_ready.wait()
        request = next(i for i in conn.sent_items() if isinstance(i, execution_rpc.AcceptStop))
        stop_ack = wire.server_message(execution_rpc.StopAccepted(
            **result_header(request.message_id), method="server.accept_stop", result=fence,
        ))
        if result_first:
            yield conn.accept_result()
        yield stop_ack
        if not result_first:
            yield conn.accept_result()

    conn = fakes.ScriptedConnection(script=script)
    if result_first:
        with pytest.raises(ConnectionError, match="script complete"):
            await asyncio.wait_for(worker_fixtures.run_worker(runtime, conn), 3)
    else:
        # Accepting the stop retires both routes. An unseen result ACK is now unmatched.
        with pytest.raises(WorkerProtocolError, match="reply has no matching invocation"):
            await asyncio.wait_for(worker_fixtures.run_worker(runtime, conn), 3)
    record = journal.load()
    assert record.acknowledged and record.stopped.request_id == fence.request_id
    assert not owner.stopping and journal.assignment is None


async def test_result_ack_during_another_jobs_stop_send_preserves_both_routes(tmp_path):
    # flush_execution snapshots both stops. The second result ACK arrives while sending the first stop.
    runtime = WorkerRuntime(worker_fixtures.worker_settings(tmp_path))
    runtime.initialize()
    session = Mock(epoch="epoch-1")
    connection = WorkerConnectionState()
    workspace = WorkerWorkspaceCallbacks(
        session=session, workspaces=runtime.workspaces, skills=runtime.skills,
        worker_root=runtime.settings.worker_root, connection=connection,
    )
    callbacks = WorkerStateCallbacks(worker_id=runtime.worker_id, runtime=runtime, session=session,
                                     connection=connection, inference=None,
                                     workspace=workspace)
    routes = Dispatcher()
    callbacks.bind(routes)
    routes.freeze()
    results, stops = {}, {}

    async def send(message):
        request = message.payload[-1]
        job = request.arguments.job_id
        if isinstance(request, execution_rpc.AcceptResultRequest):
            results[job] = request
        else:
            assert isinstance(request, execution_rpc.AcceptStop)
            stops[job] = request
            if job == 1:
                await routes.route(wire.accepted_message(results[2])).run()
        return True

    session.send = send
    fences = {}
    for job in (1, 2):
        owner = runtime._create_execution(job)
        runtime.executions[job] = owner
        owner.receive(wire.assignment_args(job_id=job, flow_id=job, workspace=str(job) * 32))
        owner.state.record_started()
        record = owner.state.complete(execution_rpc.CodingResult(session_id=str(job), last_message="done", exit_code=0))
        await callbacks.send_terminal(record.terminal, None)
        fences[job] = StopArguments(job_id=job, flow_id=job, assignment_token=record.assignment_token,
                                request_id=f"cancel-{job}")
        await routes.route(wire.server_message(execution_rpc.StopExecution(
            **call_header(execution_rpc.stop_call_id(fences[job])), method="worker.stop", arguments=fences[job],
        ))).run()

    observers = [job.stop[1] for job in callbacks._jobs.values()]
    try:
        async with asyncio.timeout(5):
            await asyncio.gather(*observers)
    finally:
        for observer in observers:
            observer.cancel()
        await asyncio.gather(*observers, return_exceptions=True)
    await callbacks.flush_execution()
    assert list(stops) == [1, 2]
    for job in (2, 1):
        await routes.route(wire.server_message(execution_rpc.StopAccepted(
            **result_header(stops[job].message_id), method="server.accept_stop", result=fences[job],
        ))).run()
        assert runtime.executions[job].state.load().acknowledged
        assert not runtime.executions[job].stopping
        if job == 2:
            assert runtime.executions[1].stopping and not runtime.executions[1].state.load().acknowledged


async def test_missing_journal_answers_stop_without_closing_session(tmp_path):
    client = await worker_fixtures.worker_runtime(execution=WorkerExecution(
        worker_id="w", executor=SimpleNamespace(), state=ExecutionState(tmp_path, 1),
    ))
    request = StopArguments(job_id=473, flow_id=69, assignment_token="legacy", request_id="cancel")
    before = set(tmp_path.iterdir())
    # After a lost reply, a restarted worker can answer the same stop without a saved receipt.
    for runtime in (client, WorkerRuntime(client.settings)):
        connection = _ack_connection(request, lost=True)
        with pytest.raises(ConnectionError, match="ack lost"):
            await asyncio.wait_for(worker_fixtures.run_worker(runtime, connection), 3)
        receipt = next(item.result for item in connection.sent_items() if isinstance(item, execution_rpc.StopResult))
        assert receipt.model_dump() == {**request.model_dump(), "outcome": "not_received"}
    assert set(tmp_path.iterdir()) == before
    assert ExecutionState(tmp_path, 69).load() is None


@pytest.mark.parametrize("unreadable", [False, True])
async def test_missing_or_unreadable_process_record_keeps_connection_alive(tmp_path, monkeypatch, unreadable):
    work = assignment()
    journal = ExecutionState(tmp_path, 1)
    journal.record_received(work)
    journal.record_started()
    client = await worker_fixtures.worker_runtime(
        worker_token="secret",
        execution=WorkerExecution(worker_id="w", executor=SimpleNamespace(), state=journal),
    )
    request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
    if unreadable:
        evidence = Mock()
        evidence.get.side_effect = PermissionError
        monkeypatch.setattr(process_identity, "process_key", lambda root, nonce: evidence)
    heartbeat = asyncio.Event()

    def observe(_conn, _data, message):
        if message.control == "heartbeat" and message.job_id == request.job_id:
            heartbeat.set()

    # The server expects traffic even if a pending stop is the only assignment.
    async def script(conn):
        yield wire.server_message(execution_rpc.StopExecution(
            **call_header(execution_rpc.stop_call_id(request)), method="worker.stop", arguments=request,
        ))
        yield wire.registered(interval=0.02)
        await heartbeat.wait()

    conn = fakes.ScriptedConnection(script=script, on_send=observe)
    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(worker_fixtures.run_worker(client, conn), 3)
    assert not conn.stop_ready.is_set()
    assert journal.load().stopped is None
    await asyncio.wait_for(client.executions[1].shutdown(), 1)
    if unreadable:
        evidence.get.assert_called_once()


async def test_stop_probe_failure_retries_while_another_workspace_finishes(tmp_path, monkeypatch):
    # A failed identity read must leave the stop pending without interrupting other Flows.
    journal = ExecutionState(tmp_path, 1)
    journal.record_received(assignment())
    nonce = journal.record_started().execution_nonce
    process_identity.process_key(tmp_path, nonce).set(
        process_identity.AgentProcess(pid=123, pgid=123, started_at="100").model_dump_json()
    )
    owner = WorkerExecution(worker_id="w", executor=SimpleNamespace(), state=journal)
    client = await worker_fixtures.worker_runtime(execution=owner)
    target = next(slot for slot in client.workspaces.inventory() if slot.repository == "owner/repo")
    work = wire.assignment_args(workspace=target.workspace, generation=target.generation, with_secret=False)
    other = ExecutionState(tmp_path, work.flow_id)
    client.executions[work.flow_id] = WorkerExecution(
        worker_id="w", executor=fakes.StubExecutor(), state=other, on_change=client.notify,
    )
    request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
    from app.worker.transport import state

    retrying, resume = asyncio.Event(), asyncio.Event()

    async def pause_retry(delay):
        if delay != 1:
            return await asyncio.sleep(delay)
        retrying.set()
        await resume.wait()

    clock = Mock(wraps=asyncio)
    clock.sleep = pause_retry
    monkeypatch.setattr(state, "asyncio", clock)

    started_at = Mock(side_effect=PermissionError)
    monkeypatch.setattr(process_identity, "_started_at", started_at)
    monkeypatch.setattr(os, "killpg", lambda group, sig: None)

    async def script(conn):
        yield wire.server_message(execution_rpc.StopExecution(
            **call_header(execution_rpc.stop_call_id(request)), method="worker.stop", arguments=request,
        ))
        yield wire.registered(interval=0.02)
        await retrying.wait()
        started_at.assert_called_once_with(123)
        yield wire.assignment_message(work)
        await conn.result_ready.wait()
        assert not conn.stop_ready.is_set() and journal.load().stopped is None
        yield conn.accept_result()
        monkeypatch.setattr(os, "killpg", Mock(side_effect=ProcessLookupError))
        resume.set()
        await conn.stop_ready.wait()
        call = next(item for item in conn.sent_items() if isinstance(item, execution_rpc.AcceptStop))
        yield wire.server_message(execution_rpc.StopAccepted(
            **result_header(call.message_id), method="server.accept_stop", result=request,
        ))

    with pytest.raises(ConnectionError, match="script complete"):
        await asyncio.wait_for(worker_fixtures.run_worker(client, fakes.ScriptedConnection(script=script)), 6)
    assert other.load().acknowledged
    assert journal.load().acknowledged and journal.load().stopped.execution_nonce == nonce


async def test_restarted_worker_confirms_stop_only_after_agent_exit(tmp_path):
    # Simulate losing the owner before it can record a terminal result, then losing the stop ACK.
    started = asyncio.get_running_loop().create_future()
    exited = asyncio.Event()

    async def execute(_task, _secret, _tool_caller):
        await run_cli_process(
            [sys.executable, "-c", "import os,time; print(os.getpid(), flush=True); time.sleep(60)"],
            cwd=tmp_path, env=os.environ.copy(), stream_stdout=lambda data: started.set_result(int(data)),
        )
        exited.set()
        await asyncio.Event().wait()

    original = WorkerExecution(worker_id="w", executor=fakes.StubExecutor(execute), state=ExecutionState(tmp_path, 1))
    original.receive(assignment())
    original.start()
    request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
    try:
        pid = await asyncio.wait_for(started, 5)
        journal = ExecutionState(tmp_path, 1)
        evidence = process_identity.process_key(tmp_path, journal.load().execution_nonce)
        async with asyncio.timeout(5):
            while not evidence.get():
                await asyncio.sleep(0.01)
        saved = json.loads(evidence.get())
        assert set(saved) == {"pid", "pgid", "started_at"}
        assert saved["pid"] == pid
        owner = WorkerExecution(worker_id="w", executor=SimpleNamespace(), state=journal)
        assert await owner.stop(request) is None
        assert journal.load().stopped is None
        os.kill(pid, signal.SIGTERM)
        await asyncio.wait_for(exited.wait(), 5)

        client = await worker_fixtures.worker_runtime(worker_token="secret", execution=owner)
        with pytest.raises(ConnectionError, match="ack lost"):
            await worker_fixtures.run_worker(client, _ack_connection(request, lost=True))
        receipt = journal.load().stopped
        assert receipt.execution_nonce == journal.load().execution_nonce
        assert not journal.load().acknowledged
        restarted = WorkerRuntime(client.settings)
        conn = _ack_connection(request, epoch="new")
        with pytest.raises(ConnectionError, match="script complete"):
            await worker_fixtures.run_worker(restarted, conn)
        assert next(item.result for item in conn.sent_items() if isinstance(item, execution_rpc.StopResult)) == receipt
        assert journal.load().acknowledged
    finally:
        await original.shutdown()


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("probe_error", [ProcessLookupError, PermissionError])
async def test_stop_after_restart_with_missing_or_inaccessible_group(tmp_path, monkeypatch, legacy, probe_error):
    # Older workers also saved a scope. Both formats must use the local process probe.
    journal = ExecutionState(tmp_path, 1)
    journal.record_received(assignment())
    journal.record_started()
    nonce = journal.load().execution_nonce
    record = {"pid": 123, "pgid": 123, "started_at": "100"}
    if legacy:
        record["scope"] = "obsolete"
    process_identity.process_key(tmp_path, nonce).set(json.dumps(record))

    probe = Mock(side_effect=probe_error)
    monkeypatch.setattr(os, "killpg", probe)

    client = await worker_fixtures.worker_runtime(
        worker_token="secret",
        execution=WorkerExecution(worker_id="w", executor=SimpleNamespace(), state=journal),
    )
    request = StopArguments(job_id=1, flow_id=1, assignment_token="token", request_id="stop")
    with pytest.raises(ConnectionError, match="script complete"):
        await worker_fixtures.run_worker(client, _ack_connection(request))
    probe.assert_called_once_with(123, 0)
    assert journal.load().stopped.execution_nonce == nonce
    assert journal.load().acknowledged


@pytest.mark.parametrize("case", ["surviving_child", "reused_pid", "start_time_denied"])
def test_stop_probe_distinguishes_process_group_and_pid_reuse(tmp_path, monkeypatch, case):
    # A surviving child keeps the original PGID even after the leader disappears.
    original = process_identity.AgentProcess(pid=123, pgid=123, started_at="100")
    process_identity.process_key(tmp_path, "execution").set(original.model_dump_json())

    def probe(group, sig):
        assert (group, sig) == (original.pgid, 0)

    def started_at(pid):
        assert pid == original.pid
        if case == "start_time_denied":
            raise PermissionError
        if case == "surviving_child":
            raise ProcessLookupError
        return "200"

    monkeypatch.setattr(os, "killpg", probe)
    monkeypatch.setattr(os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(process_identity, "_started_at", started_at)
    assert process_identity.agent_exited(tmp_path, "execution") is (case == "reused_pid")


async def test_next_agent_launch_invalidates_previous_exit_before_spawn(tmp_path, monkeypatch):
    # A retry can lose the worker just after spawning, before its new PID is saved.
    evidence = process_identity.process_key(tmp_path, "execution")
    previous = process_identity.AgentProcess(pid=123, pgid=123, started_at="100")
    evidence.set(previous.model_dump_json())

    async def interrupted_spawn(*args, **kwargs):
        assert not evidence.get()
        raise OSError("interrupted spawn")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", interrupted_spawn)
    token = process_identity.current_process.set(evidence)
    try:
        with pytest.raises(OSError, match="interrupted spawn"):
            await run_cli_process(["agent"], cwd=tmp_path, env={})
    finally:
        process_identity.current_process.reset(token)
    assert not process_identity.agent_exited(tmp_path, "execution")


@pytest.mark.parametrize("overflow", [False, True])
async def test_gateway_and_worker_cancel_over_duplex_protocol(
    store, service, root, overflow, recording_resources, server_runtime, monkeypatch,
):
    # Two cancellations used to keep both pool positions occupied, blocking the third Flow.
    started = asyncio.Event()

    repo: Path

    def on_send(_conn: fakes.QueueConnection, raw: str) -> None:
        if any(isinstance(item, execution_rpc.StopResult) for item in parse_worker_message(raw).payload):
            # Stop proves writer exit; dirty contents are cleaned only by the next INITIAL.
            assert (repo / "README.md").read_text() == "cancelled tracked edit"
            assert (repo / "untracked").exists()
            assert store.flows.get_flow_execution(flow.id).released_at is None

    class Agent(RecordingAgent):
        async def start(self, task, path, *, output_schema=None, context=None, model=None,
                        effort=None, max_output_bytes=None, timeout_seconds=None):
            nonlocal repo
            repo = path
            assert (path / "README.md").read_text() == "base\n"
            assert not (path / "untracked").exists()
            (path / "README.md").write_text("cancelled staged edit")
            _git("add", "README.md", cwd=path)
            (path / "README.md").write_text("cancelled tracked edit")
            (path / "untracked").write_text("cancelled untracked edit")
            (path / ".venv").mkdir(exist_ok=True)
            (path / ".venv/cache").write_text("cancelled ignored cache")
            started.set()
            await asyncio.Event().wait()

    github = RecordingGitHub()
    github.refs = {}
    handler = server_runtime(github=github, settings={"worker_heartbeat_interval": 0.01})
    monkeypatch.setattr("app.worker.runtime.CodexAgent", lambda **kwargs: Agent())
    client = WorkerRuntime(worker_fixtures.worker_settings(root, worker_repo_workspace_limit=2 if overflow else 1))
    client.initialize()
    pool = client.workspaces
    pool.initialize()
    default = pool.inventory()[0]
    await pool.provision("owner/repo")
    unrelated = None
    if overflow:
        store.workers.worker_connected("worker-1", PROTOCOL_VERSION, "setup",
                                       workspace=default.workspace, repo_workspace_limit=2, execution_limit=10, coding_agent="codex")
        for item in pool.inventory():
            assert store.workers.report_workspace("worker-1", "setup", item)
        other = store.flows.create_flow("owner/repo", 999, 1)
        other_job = enqueue_job(store, other.id, JobKind.INITIAL)
        claimed = JobSchedulingService(store.database).assign_job("worker-1", "unrelated", "setup")
        assert claimed.id == other_job.id
        unrelated = WorkspaceBinding(repository="owner/repo", flow_id=other.id, workspace=claimed.workspace,
                                     generation=claimed.generation)
        other_path = (await prepare_workspace(pool, unrelated)).path
        assert store.assignments.finish_assignment(other_job.id, "worker-1", "unrelated", JobState.DONE, "setup")
    sock, conn = fakes.queue_pair(conn_on_send=on_send)
    allocations = []
    try:
        async with managed_tasks(worker_fixtures.serve_socket(handler, sock), worker_fixtures.run_worker(client, conn)) as (server, worker):
            async with asyncio.timeout(10):
                for issue_number in (1, 2):
                    flow = service.create_flow("owner/repo", issue_number, 1, base_branch="trunk")
                    attempt = store.attempts.get_current_attempt(flow)
                    assert attempt is not None
                    session = ExecutionState(root, flow.id)
                    started.clear()
                    handler.gateway.wake_all()
                    while not started.is_set():
                        if server.done():
                            server.result()
                        if worker.done():
                            worker.result()
                        await asyncio.sleep(0.01)
                    binding = session.load().workspace
                    path = pool.get(binding).path
                    allocations.append((binding, path.stat().st_ino))
                    service.cancel(flow)
                    while not session.load().acknowledged:
                        if server.done():
                            server.result()
                        if worker.done():
                            worker.result()
                        await asyncio.sleep(0.01)
                    assert (path / ".venv/cache").read_text() == "cancelled ignored cache"
                    assert store.stops.pending_for_worker("worker-1") == []
            previous = allocations[-1][0]
            replacement = previous.model_copy(update={"flow_id": flow.id + 1, "generation": previous.generation + 1})
            reused = (await prepare_workspace(pool, replacement)).path
            assert replacement.workspace == allocations[0][0].workspace == allocations[1][0].workspace
            assert replacement.generation > allocations[1][0].generation > allocations[0][0].generation
            assert reused.stat().st_ino == allocations[0][1] == allocations[1][1]
            assert (root / "repos/owner/repo/README.md").read_text() == "base\n"
            if unrelated is not None:
                assert pool.get(unrelated).path == other_path
    finally:
        await asyncio.gather(*(execution.shutdown() for execution in client.executions.values()))


async def test_repeated_stopped_receipt_publishes_one_detail_update(store, prepared_initial, server_runtime):
    # The worker may replay ExecutionStopped before the StopAccepted exchange finishes.
    flow, _, github, _, _ = prepared_initial
    runtime = server_runtime(github=github)
    runtime.service.cancel(flow)
    stop, = store.stops.pending_for_worker("worker-a")
    callbacks = worker_fixtures.server_callbacks(runtime, "worker-a", "epoch")
    entry = callbacks.dispatch.ensure(stop.flow_id, stop.job_id, stop.assignment_token)
    entry.stopping(stop)
    receipt = execution_rpc.ExecutionStopped(**stop.fence().model_dump(), execution_nonce="actual-executor")
    result = execution_rpc.StopResult(
        **result_header(execution_rpc.stop_call_id(stop.fence()), execution_rpc.stop_receipt_id(receipt)), method="worker.stop", result=receipt,
    )
    message = wire.worker_message(result, epoch="epoch")
    with psycopg.connect(store.database_url, autocommit=True) as listener:
        channel, = listener.execute("SELECT 'console_flow_' || md5(current_schema())").fetchone()
        listener.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
        await callbacks.on_stopped(result, message)
        await callbacks.on_stopped(result, message)
        # A round trip on this session receives all notifications from the two committed receipts.
        listener.execute("SELECT 1")
        assert [n.payload for n in listener.notifies(timeout=0)] == [str(flow.id)]
    assert callbacks.dispatch.get(stop.job_id, stop.assignment_token) is entry
    assert entry.receipt == result


@pytest.mark.parametrize("delivery", ["combined", "split", "duplicate_B", "duplicate_RB", "B_only", "effects_pending"])
async def test_stopping_consumes_a_and_requires_real_r_before_b(
    store, service, prepared_initial, monkeypatch, delivery, server_runtime,
):
    # Registration cannot bypass a pending stop. In-flight T/A and Flow calls may arrive
    # before R/B, but only the real stopped receipt can release the stopping phase.
    flow, subject, github, request, initial_result = prepared_initial
    job = required(store.jobs.get_job(request.arguments.job_id))
    terminal = execution_rpc.Failed(job_id=job.id, assignment_token=job.assignment_token, error="cancelled")
    if delivery == "effects_pending":
        create = pr_api.open_pull_request

        async def lost_response(repo, head, base, title, body):
            await create(repo, head, base, title, body)
            raise GitHubError(GitHubErrorKind.TRANSIENT, "open_pull_request")

        monkeypatch.setattr(pr_api, "open_pull_request", lost_response)
        terminal = execution_rpc.Succeeded(job_id=job.id, assignment_token=job.assignment_token, result=initial_result)
        assert store.assignments.record_assignment_result(
            job.id, "worker-a", job.assignment_token, "epoch", terminal,
        ) == "pending"
        with pytest.raises(ResultPending):
            await subject.results.apply(job.id)
        assert github.opened == [request.arguments.branch]
    service.cancel(flow)
    intent, = store.stops.pending_for_worker("worker-a")
    receipt = execution_rpc.ExecutionStopped(**intent.fence().model_dump(), execution_nonce="actual-executor")
    result = execution_rpc.StopResult(
        **result_header(execution_rpc.stop_call_id(intent.fence()), execution_rpc.stop_receipt_id(receipt)),
        method="worker.stop",
        result=receipt,
    )
    accept = execution_rpc.AcceptStop(
        **call_header(execution_rpc.accept_stop_id(result.message_id)),
        method="server.accept_stop",
        arguments=execution_rpc.AcceptStopArguments(**intent.fence().model_dump(), receipt_id=result.message_id),
    )
    terminal_result, terminal_accept = wire.terminal_items(terminal)
    registration = worker_fixtures.recovery_registration(store, job, execution_rpc.RecoveryDescriptor(
        job_id=job.id, assignment_token=job.assignment_token,
        state="succeeded" if delivery == "effects_pending" else "failed",
        result_digest=execution_rpc.terminal_digest(terminal),
    ))

    async def stopping_script(sock: fakes.ScriptedSocket):
        yield registration
        await sock.stop_sent.wait()
        epoch = sock.stop_epoch()
        if delivery == "B_only":
            yield wire.worker_message(accept, epoch=epoch)
            return
        tool = FlowToolRequest(
            **call_header(),
            method="flow.open_pr",
            arguments=FlowToolArguments(
                job_id=job.id, flow_id=flow.id, attempt_id=request.arguments.attempt_id,
                assignment_token=job.assignment_token, call_id="call",
                arguments={"title": "no side effects"}, vcs_backend=VcsKind.GIT,
                branch=request.arguments.branch, commit_sha="head", remote_sha="head",
            ),
        )
        items = [tool, result] if delivery == "effects_pending" else [tool, terminal_result, terminal_accept, result]
        if delivery != "split":
            items.append(accept)
        yield wire.heartbeat_message(epoch, job.id, job.assignment_token, *items)
        if delivery == "split":
            yield wire.worker_message(accept, epoch=epoch)
        elif delivery in {"duplicate_B", "duplicate_RB"}:
            yield wire.worker_message(*([result, accept] if delivery == "duplicate_RB" else [accept]), epoch=epoch)

    socket = fakes.ScriptedSocket(
        worker_id="worker-a", registration=registration, script=stopping_script,
        disconnect_error=ConnectionError("script complete"),
    )
    handler = server_runtime(github=github)
    await worker_fixtures.serve_socket(handler, socket)
    messages = socket.sent_messages()
    stop_index = next(
        i for i, message in enumerate(messages)
        if any(isinstance(item, execution_rpc.StopExecution) for item in message.payload)
    )
    assert not any(isinstance(message, Registered) for message in messages[:stop_index])
    assert not any(isinstance(item, execution_rpc.AcceptResultResponse) for item in socket.sent_items())
    assert store.tool_calls.get("call") is None
    accepted = [item for item in socket.sent_items() if isinstance(item, execution_rpc.StopAccepted)]
    persisted = required(store.stops.receipt_request("worker-a", intent.request_id))
    if delivery in {"combined", "split", "duplicate_B", "duplicate_RB"}:
        assert persisted.state == "confirmed" and persisted.confirmed_at is not None
        assert persisted.receipt_digest == stop_receipt_digest(receipt)
        assert required(store.jobs.get_job(job.id)).result_applied_at is not None
        assert len(accepted) == (2 if delivery.startswith("duplicate") else 1)
        assert accepted[-1] == accepted[0]
        assert accepted[0].reply_to == accept.message_id and accepted[0].result == intent.fence()
    else:
        assert accepted == [] and socket.closed == 1008
        assert persisted.state == ("stopped" if delivery == "effects_pending" else "pending")
        assert persisted.confirmed_at is None
        assert required(store.jobs.get_job(job.id)).result_applied_at is None
        if delivery == "effects_pending":
            assert persisted.receipt_digest == stop_receipt_digest(receipt)
            assert any(effect.dispatched_at is not None and effect.receipt is None
                       for effect in store.results.list_effects(job.id))


@pytest.mark.parametrize("merged", [False, True])
async def test_stop_without_ack_reuses_workspace_and_reconnect_ack_preserves_new_writer(
    store, service, root, recording_resources, merged, server_runtime, monkeypatch,
):
    # Lost stop ACKs retain only the old journal, never occupancy. Replaying that ACK
    # after reconnect must not clean or otherwise modify the new generation's writer.
    flows = []
    for issue in (1, 2):
        flow = service.create_flow("owner/repo", issue, 1, base_branch="trunk")
        flows.append(flow)
    started, successor_dispatched = asyncio.Event(), asyncio.Event()
    executed = []

    class Agent(RecordingAgent):
        async def start(self, task, cwd, *, output_schema=None, context=None, model=None,
                        effort=None, max_output_bytes=None, timeout_seconds=None):
            if context is None or context.github is None:
                assert timeout_seconds is None
                from app.domain.models import CodingExecutionResult
                return CodingExecutionResult("ask-session", '{"title":"Task","branch_slug":"feat/task"}', 0)
            flow_id = next(item.flow_id for item in pool.inventory()
                           if item.repository == "owner/repo" and item.workspace == cwd.name)
            (cwd / "writer").write_text(str(flow_id))
            executed.append(flow_id)
            started.set()
            await asyncio.Event().wait()

    github = RecordingGitHub()
    github.refs = {}
    handler = server_runtime(github=github, settings={"worker_heartbeat_interval": 0.01})
    monkeypatch.setattr("app.worker.runtime.CodexAgent", lambda **kwargs: Agent())
    client = WorkerRuntime(worker_fixtures.worker_settings(root, worker_repo_workspace_limit=1))
    client.initialize()
    pool = client.workspaces
    session = ExecutionState(root, flows[0].id)
    next_state = ExecutionState(root, flows[1].id)

    async def on_socket_send(sock: fakes.QueueSocket, raw: str) -> None:
        message = parse_server_message(raw)
        if any(isinstance(item, execution_rpc.StopAccepted) for item in message.payload):
            await sock.send_raw(raw)  # Replayed ACKs must be journal-only and idempotent.
        if any(
            isinstance(item, execution_rpc.ExecuteRequest) and isinstance(item.arguments, execution_rpc.AssignmentArguments)
            and item.arguments.flow_id == flows[1].id
            for item in message.payload
        ):
            successor_dispatched.set()

    async def after_worker_send(conn: fakes.QueueConnection, raw: str) -> None:
        message = parse_worker_message(raw)
        for item in message.payload:
            if isinstance(item, execution_rpc.StopResult):
                # A periodic heartbeat may already be queued behind the stop receipt.
                assert message.connection_epoch is not None
                await conn.send_raw(
                    wire.heartbeat_message(
                        message.connection_epoch, item.result.job_id, item.result.assignment_token
                    ).model_dump_json()
                )

    def drop_stop_ack(_conn: fakes.QueueConnection, raw: str) -> str | None:
        return (
            None
            if any(isinstance(item, execution_rpc.StopAccepted) for item in parse_server_message(raw).payload)
            else raw
        )

    def connect(*, lose_ack: bool):
        sock, conn = fakes.queue_pair(
            socket_on_send=on_socket_send,
            conn_after_send=after_worker_send if lose_ack else None,
            conn_on_recv=drop_stop_ack if lose_ack else None,
        )
        return managed_tasks(worker_fixtures.serve_socket(handler, sock), worker_fixtures.run_worker(client, conn))

    async with connect(lose_ack=True) as (server, worker):
        async with asyncio.timeout(5):
            await started.wait()
            if merged:
                # The merge business transaction commits before the worker has stopped.
                with store.transaction() as tx:
                    tx.lock_workflow(flows[0].id)
                    tx.stops.request(flows[0].id)
                merged_business(store, flows[0].id)
                handler.gateway.wake_all()
            else:
                service.cancel(flows[0])
            while len(executed) < 2:
                if server.done():
                    server.result()
                if worker.done():
                    worker.result()
                await asyncio.sleep(0.01)
        assert not session.load().acknowledged
        successor_id = next(j.id for j in store.jobs.list_jobs(flows[1].id) if j.kind is JobKind.CODING)
        assert store.jobs.get_job(successor_id).started_at is not None
        assert successor_dispatched.is_set()
        assert store.stops.pending_for_worker("worker-1") == []
        manifest = manifest_json(pool)
        writer = (pool.get(next_state.load().workspace)).path / "writer"
        assert writer.read_text() == str(flows[1].id)
        assert store.flows.get_flow(flows[0].id).state is FlowState.ARCHIVED
    try:
        async with connect(lose_ack=False) as (server, worker):
            async with asyncio.timeout(5):
                while not session.load().acknowledged or not client.connected:
                    if server.done():
                        server.result()
                    if worker.done():
                        worker.result()
                    await asyncio.sleep(0.01)
            successor = store.jobs.get_job(successor_id)
            assert successor.started_at is not None and executed == [f.id for f in flows]
            assert session.load().acknowledged and successor_dispatched.is_set()
            assert next_state.load().workspace.workspace == session.load().workspace.workspace
            assert next_state.load().workspace.generation > session.load().workspace.generation
            assert manifest_json(pool) == manifest
            assert writer.read_text() == str(flows[1].id)
            assert store.flows.get_flow(flows[0].id).state is FlowState.ARCHIVED
    finally:
        await asyncio.gather(*(execution.shutdown() for execution in client.executions.values()))


async def test_stop_wakes_assignment_waiting_for_missing_a(
    store, service, queued_coding, monkeypatch, recording_resources, server_runtime,
):
    flow, job = queued_coding
    waiting = asyncio.Event()

    async def script(sock: fakes.ScriptedSocket):
        yield sock.registration
        await sock.assignment_sent.wait()
        args, epoch = sock.assignment()
        yield wire.worker_message(wire.started_item(args.job_id, args.assignment_token), epoch=epoch)
        result, _ = wire.terminal_items(
            execution_rpc.Failed(
                job_id=args.job_id, assignment_token=args.assignment_token,
                error="terminal without acceptance",
            )
        )
        yield wire.worker_message(result, epoch=epoch)
        await waiting.wait()
        service.cancel(flow)
        await asyncio.wait_for(sock.stop_sent.wait(), 1)
        yield ConnectionError("stop delivered while A was absent")

    socket = fakes.ScriptedSocket(script=script)
    handler = server_runtime()
    receive = Session.next_event

    async def observed(connection, *, until=None):
        if required(store.jobs.get_job(job.id)).result_applied_at is not None:
            waiting.set()
        return await receive(connection, until=until)

    monkeypatch.setattr(Session, "next_event", observed)
    await worker_fixtures.serve_socket(handler, socket)
    assert socket.stop_sent.is_set()
    intent, = store.stops.pending_for_worker("worker-1")
    assert intent.job_id == job.id and intent.state == "pending"
    assert required(store.jobs.get_job(job.id)).result_applied_at is not None
    assert not any(isinstance(item, execution_rpc.AcceptResultResponse) for item in socket.sent_items())
