import asyncio
import logging
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.conversation import HistoryPage, HistoryQuery
from app.contracts.protocol import tools
from app.contracts.protocol.common import (
    ExecutionIdentity,
    StopArguments,
    result_header,
)
from app.contracts.protocol.execution import (
    AskTask,
    AssignmentArguments,
    ExecuteResult,
    Failed,
    execution_call_id,
)
from app.contracts.protocol.messages import Register, parse_worker_message
from app.domain.ask import AskError, AskMessage, StandaloneAskInput
from app.persistence.attempt_archives import AttemptArchiveStore
from app.worker.agent_models import CodingExecutionResult
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.config import WorkerSettings
from app.worker.execution.lifecycle import WorkerProtocolError
from app.worker.permissions import FULL_ACCESS
from app.worker.runtime import WorkerRootLock, WorkerRuntime
from app.worker.sandbox import UnrestrictedPlatform
from app.worker.state.database import KeyValue
from app.worker.workspace.credentials import environment_scope
from app.worker.workspace.vcs_cmd import run_vcs
from tests.async_helpers import managed_tasks
from tests.fakes import QueueConnection, QueueSocket, ScriptedConnection, StubExecutor
from tests.test_remote_e2e import remote_connection
from tests.test_workspace_dispatch import wait_until
from tests.wire import assignment_args, assignment_message, registered, server_message
from tests.worker_fixtures import run_worker, worker_settings
from tests.worker_storage import kv_text


async def _next_payload(conn: QueueConnection, item_type):
    async with asyncio.timeout(2):
        while True:
            frame = parse_worker_message(await conn.outgoing.get())
            if (match := next((i for i in frame.payload if isinstance(i, item_type)), None)) is not None:
                return frame, match


@pytest.mark.parametrize("cleanup_ok", [True, False, "exception", "timeout"])
async def test_attempt_archive_jobs_settle_without_a_workspace(
    store, issue_flow, server_runtime, tmp_path, monkeypatch, cleanup_ok,
):
    # A late session can arrive after the original Attempt released its workspace.
    thread = "T-01a15d70-eb3d-722c-9f6d-563dd65eb0a8"
    archives = AttemptArchiveStore(store.database)
    archives.enqueue("worker", issue_flow, 1)
    archives.enqueue("worker", issue_flow, 2)
    other, amp = archives.pending("worker")
    calls = []

    async def archive(thread_id):
        calls.append(thread_id)
        if cleanup_ok == "exception":
            raise RuntimeError("backend failed")
        if cleanup_ok == "timeout":
            await asyncio.Event().wait()
        return cleanup_ok

    monkeypatch.setattr(AmpCodingAgent, "archive_thread", archive)
    worker = WorkerRuntime(worker_settings(tmp_path, worker_id="worker"))
    from app.worker.state.sessions import bind_session
    bind_session(worker.settings.worker_root, 2, thread)
    server = server_runtime()
    async with remote_connection(server, worker):
        if cleanup_ok == "timeout":
            await wait_until(lambda: bool(calls))
            callbacks = next(iter(server.worker_sessions))
            callbacks.attempt_archives.reply_deadline = asyncio.get_running_loop().time()
            callbacks.session.wake()
        await wait_until(lambda: store.jobs.get_job(amp.id).result_applied_at is not None)
    assert store.jobs.get_job(other.id).state == "done"
    assert store.jobs.get_job(amp.id).state == ("done" if cleanup_ok is True else "failed")
    assert calls == [thread]


async def test_embedded_worker_leaves_process_setup_to_the_host(tmp_path, caplog):
    # A host may run the worker loop off the main thread, where signals cannot be installed.
    async def serve():
        runtime = WorkerRuntime(worker_settings(tmp_path, worker_id="embedded", worker_token="secret"))
        asyncio.get_running_loop().call_soon(runtime.stop)
        await runtime.run(QueueSocket())

    await asyncio.to_thread(lambda: asyncio.run(serve()))
    assert kv_text(KeyValue(tmp_path, "worker/id")).strip() == "embedded"
    logging.getLogger("host").warning("worker stopped")
    assert "worker stopped" in caplog.messages


def test_worker_root_lock_and_identity_are_scoped_to_one_directory(tmp_path: Path) -> None:
    root = tmp_path / "worker-a"
    other = tmp_path / "worker-b"
    first, second = WorkerRootLock(root, "worker-a"), WorkerRootLock(other, "worker-b")
    first.acquire()
    second.acquire()
    try:
        assert kv_text(KeyValue(root, "worker/id")) == "worker-a"
        assert kv_text(KeyValue(other, "worker/id")) == "worker-b"
        with pytest.raises(RuntimeError, match="already in use"):
            WorkerRootLock(root, "worker-a").acquire()
    finally:
        first.release()
        second.release()

    with pytest.raises(RuntimeError, match="belongs to worker-a"):
        WorkerRootLock(root, "worker-b").acquire()
    successor = WorkerRootLock(root, "worker-a")
    successor.acquire()
    successor.release()


@pytest.mark.parametrize("backend,expected,timeout", [(None, CodexAgent, 23), ("amp", AmpCodingAgent, 47)])
@pytest.mark.parametrize("trusted_host", [False, True])
async def test_runtime_shares_configured_agent_for_coding_and_history(
    tmp_path, monkeypatch, backend, expected, timeout, trusted_host,
):
    # Sharing must include history requests and multiple Flows, without changing coding authorization.
    monkeypatch.setenv("AGENTFLOW_CODING_AGENT", "agy")  # Removed setting must not affect startup.
    if backend is None:
        monkeypatch.delenv("AGENTFLOW_ALLOWED_CODING_AGENTS", raising=False)
    else:
        monkeypatch.setenv("AGENTFLOW_ALLOWED_CODING_AGENTS", '["amp", "codex"]')
    settings = worker_settings(
        tmp_path, worker_id="worker", worker_token="secret",
        serve_ws_url="wss://control.example/connect", codex_run_timeout_seconds=23,
        amp_run_timeout_seconds=47, trusted_host_execution=trusted_host,
    )
    runtime = WorkerRuntime(settings)
    execution = runtime._create_execution(3)
    other = runtime._create_execution(4)
    agent = execution.executor.code_agent
    assert runtime.executions == {}
    assert execution.state.flow_id == 3
    assert execution.executor.workspaces is runtime.workspaces
    assert isinstance(agent, expected)
    assert agent.timeout == timeout
    assert agent.trusted_host is trusted_host
    if trusted_host:
        prepare = Mock(wraps=UnrestrictedPlatform().prepare)
        monkeypatch.setattr(UnrestrictedPlatform, "prepare", prepare)
        monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(side_effect=OSError))
        await agent.start("task", tmp_path)
        prepare.assert_called_once()
        assert prepare.call_args.kwargs["permissions"] is FULL_ACCESS
    assert agent.max_output_bytes == 8 * 1024 * 1024

    session_id = ("T-" if backend == "amp" else "") + "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    from app.worker.native_history import HistoryPage as NativePage
    from app.worker.state.sessions import bind_session
    bind_session(runtime.settings.worker_root, 1, session_id)
    page = NativePage(session_id=session_id, status="unsupported")
    monkeypatch.setattr(expected, "read_history", lambda self, query: NativePage(
        session_id=query.session_id, status="not_found",
    ))
    monkeypatch.setattr(agent, "read_history", lambda query: page)
    assert await runtime.read_history(HistoryQuery(attempt_id=1)) == HistoryPage(attempt_id=1, status="unsupported")
    assert other.executor is execution.executor


async def test_unauthorized_coding_agent_is_rejected_before_claiming_workspace(tmp_path):
    runtime = WorkerRuntime(WorkerSettings(worker_id="worker", worker_root=tmp_path, serve_ws_url=None))
    await runtime.workspaces.provision("owner/repo")
    target = runtime.workspaces.inventory()[1]
    assignment = assignment_args(workspace=target.workspace, generation=target.generation)
    assignment.task.coding_agent = "amp"
    owner, _ = runtime.receive(assignment)
    owner.start()
    await wait_until(lambda: owner.result_for_registration() is not None)
    terminal = owner.result_for_registration()
    assert isinstance(terminal, Failed) and "amp is not authorized" in terminal.error
    assert not owner.state.load().workspace_bound
    assert runtime.settings.allowed_coding_agents == ("codex",)

    # After restart only the journal remains; a duplicate cannot switch a failed call to Codex.
    restarted = WorkerRuntime(runtime.settings)
    restarted.initialize()
    assert restarted.receive(assignment)[0].result_for_registration() == terminal
    assignment.task.coding_agent = "codex"
    with pytest.raises(WorkerProtocolError, match="changed its execution target"):
        restarted.receive(assignment)


@asynccontextmanager
async def _live_flow_worker(tmp_path, *, revision=False):
    runtime = WorkerRuntime(worker_settings(tmp_path, worker_id="w", worker_token="secret"))
    runtime.initialize()
    await runtime.workspaces.provision("owner/repo")
    slots = runtime.workspaces.inventory()
    assignment = assignment_args(workspace=next(s.workspace for s in slots if s.repository))
    if revision:
        assignment.task.pr_number = 17
    execution, _ = runtime.receive(assignment)
    executor = StubExecutor(block_forever=True)
    execution.executor = executor
    with pytest.raises(WorkerProtocolError, match="active"):
        await execution.live_call(tools.FlowSearchQuery(q=""))

    conn = QueueConnection()
    try:
        async with managed_tasks(run_worker(runtime, conn)) as (serving,):
            async with asyncio.timeout(3):
                await conn.incoming.put(registered().model_dump_json())
                await conn.incoming.put(assignment_message(assignment).model_dump_json())
                await executor.started.wait()
                identity = ExecutionIdentity(job_id=assignment.job_id,
                                             assignment_token=assignment.assignment_token)
                yield execution, conn, identity, serving
    finally:
        await execution.shutdown()


async def test_revision_can_send_flow_commands_but_not_search(tmp_path):
    async with _live_flow_worker(tmp_path, revision=True) as (execution, conn, identity, _):
        with pytest.raises(WorkerProtocolError, match="initial"):
            await execution.live_call(tools.FlowSearchQuery(q=""))
        for command, model in [
            (tools.CreateFlow(task_content="Backport", base_branch="release/1.x"), tools.CreateFlowCall),
            (tools.SendCodingCommand(flow_id=42, instruction="Add tests"), tools.SendCodingCommandCall),
        ]:
            pending = asyncio.create_task(execution.live_call(command))
            _, sent = await _next_payload(conn, model)
            assert sent.arguments == identity and sent.command == command
            accepted = tools.FlowCommandResult(**result_header(sent.message_id), method=sent.method, flow_id=42)
            await conn.incoming.put(server_message(accepted).model_dump_json())
            assert await pending == 42 and execution.pending_tool_call() is None


@pytest.mark.parametrize("outcome", ["page", "disconnect", "stop", "replaced"])
async def test_search_belongs_to_one_live_assignment_and_connection(tmp_path, outcome):
    # Unlike delivery, a disconnected read must fail, and a reply after stop grants no data.
    query = tools.FlowSearchQuery(q="status:blocked", limit=2, cursor=None)
    async with _live_flow_worker(tmp_path) as (execution, conn, identity, serving):
        assignment = execution.lease()
        assert assignment is not None
        search = asyncio.create_task(execution.live_call(query))
        frame, call = await _next_payload(conn, tools.FlowSearchCall)
        assert call.arguments == identity and call.query == query
        assert frame.connection_epoch == "epoch-1" and execution.pending_tool_call() is None
        if outcome == "disconnect":
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)
            with pytest.raises(WorkerProtocolError, match="unavailable"):
                await search
            assert execution.lease() == assignment
            with pytest.raises(WorkerProtocolError, match="unavailable"):
                await execution.live_call(query)
            return

        if outcome == "stop":
            await execution.stop(StopArguments(request_id="stop", flow_id=assignment.flow_id,
                                           **identity.model_dump()))
        if outcome == "replaced":
            # An equal replacement assignment must not inherit a pending read.
            execution.state.assignment = assignment.model_copy()
        page = tools.FlowSearchPage(items=[], counts={}, next_cursor=None, has_more=False)
        reply = tools.FlowSearchResult(**result_header(call.message_id), method=call.method,
                                 page=page, error=None)
        await conn.incoming.put(server_message(reply).model_dump_json())
        if outcome in ("stop", "replaced"):
            with pytest.raises(WorkerProtocolError, match="assignment"):
                await search
        else:
            assert await search == page


@pytest.fixture
def isolated_worker_environment(monkeypatch):
    for key in list(os.environ):
        if environment_scope(key) == "control":
            monkeypatch.delenv(key)


def inference_runtime(root, allowed, *, execute=True):
    runtime = WorkerRuntime(worker_settings(
        root, worker_id="worker", worker_token="secret", execute=execute,
        serve_ws_url="wss://control.example/connect", allowed_coding_agents=allowed,
    ))
    runtime.initialize()
    return runtime


@pytest.mark.parametrize("backend,expected,model_id", [
    ("codex", CodexAgent, "gpt-6-fast"),
    ("amp", AmpCodingAgent, "openai/gpt-6-fast"),
    ("agy", AgyAgent, "gemini-flash"),
])
async def test_runtime_inference_uses_shared_agent_with_call_local_configuration(
    tmp_path, monkeypatch, backend, expected, model_id, isolated_worker_environment,
):
    # Inference and coding can overlap: inference must never reconfigure their shared agent.
    allowed = tuple(name for name in ("codex", "amp", "agy") if name >= backend)
    runtime = inference_runtime(tmp_path, allowed)
    agent = runtime._agents[backend]
    original_fields = vars(agent).copy()
    assert runtime._create_execution(3).executor.code_agent is agent
    messages = [
        {"role": "system", "content": "Summarize only the supplied facts"},
        {"role": "user", "content": 'Facts with quotes: "hello" and 中文'},
    ]
    calls = []
    release = asyncio.Event()

    async def start(self, prompt, cwd, *, output_schema=None, context=None, model=None,
                    effort=None, max_output_bytes=None, timeout_seconds=None):
        assert self is agent and cwd == runtime.workspaces.inference_path and cwd.is_dir()
        assert context is None
        assert [message.model_dump() for message in prompt] == messages
        calls.append((model, effort, output_schema, max_output_bytes, timeout_seconds))
        await release.wait()
        return CodingExecutionResult("answer-session", '"Answer"', 0, model=model or "observed-model")

    monkeypatch.setattr(expected, "start", start)
    conn = QueueConnection()
    async with managed_tasks(run_worker(runtime, conn)):
        registration = parse_worker_message(await asyncio.wait_for(conn.outgoing.get(), 2))
        assert isinstance(registration, Register)
        assert registration.coding_agent == backend
        assert registration.allowed_coding_agents == list(reversed(allowed))
        assert registration.inference.adapter_version == f"{backend}/v1"
        await conn.incoming.put(registered().model_dump_json())
        # Alternate a utility override with the default to detect leaked call settings.
        for job_id, model, effort in [(1, model_id, "low"), (2, None, None)]:
            task = StandaloneAskInput(request_id=execution_call_id(job_id, "token"),
                                 messages=[AskMessage(**m) for m in messages], output_schema={"type": "string"},
                                 max_output_bytes=64, timeout_seconds=5)
            arguments = AssignmentArguments(
                trace_id="1" * 32,
                job_id=job_id, assignment_token="token", task=AskTask(input=task), model=model, effort=effort,
            )
            await conn.incoming.put(assignment_message(arguments).model_dump_json())
            if job_id == 1:
                async with asyncio.timeout(2):
                    while not calls:
                        await asyncio.sleep(.01)
                # A trace correction on a live claim must not generate a competing busy result.
                replay = arguments.model_copy(update={"trace_id": "2" * 32, "trace_attempt_id": 7})
                await conn.incoming.put(assignment_message(replay).model_dump_json())
                # A distinct claim is refused while the first is still running.
                busy_id = execution_call_id(99, "other")
                other = AssignmentArguments(
                    trace_id="1" * 32,
                    job_id=99, assignment_token="other",
                    task=AskTask(input=task.model_copy(update={"request_id": busy_id})),
                )
                await conn.incoming.put(assignment_message(other).model_dump_json())
                _, busy = await _next_payload(conn, ExecuteResult)
                assert busy.reply_to == busy_id and busy.error.code == "busy"
                release.set()
            _, reply = await _next_payload(conn, ExecuteResult)
            assert reply.reply_to == task.request_id and reply.assignment_token == "token"
            assert reply.result.kind == "ask"
            output = reply.result.output
            assert output.adapter_version == f"{backend}/v1"
            assert output.model == (model or "observed-model")
            output.validate_for(task)
            assert reply.terminal().result.output.model_dump() == output.model_dump()
            assert vars(agent) == original_fields
        assert calls == [(model_id, "low", {"type": "string"}, 64, 5), (None, None, {"type": "string"}, 64, 5)]


@pytest.mark.parametrize("execute", [True, False])
async def test_runtime_inference_routes_requested_backend_and_rejects_unauthorized(
    tmp_path, monkeypatch, execute, isolated_worker_environment,
):
    runtime = inference_runtime(tmp_path, ("agy", "codex"), execute=execute)
    seen: list[tuple[str, str | None, str | None]] = []

    async def start(self, prompt, cwd, *, output_schema=None, context=None, model=None,
                    effort=None, max_output_bytes=None, timeout_seconds=None):
        seen.append((self.backend, model, effort))
        return CodingExecutionResult(None, "routed answer", 0, model=model)

    monkeypatch.setattr(CodexAgent, "start", start)
    monkeypatch.setattr(AgyAgent, "start", start)
    conn = QueueConnection()
    async with managed_tasks(run_worker(runtime, conn)):
        registration = parse_worker_message(await asyncio.wait_for(conn.outgoing.get(), 2))
        assert isinstance(registration, Register)
        assert (registration.execute is execute and registration.coding_agent == "agy"
                and registration.allowed_coding_agents == ["agy", "codex"])
        await conn.incoming.put(registered().model_dump_json())
        task = StandaloneAskInput(request_id=execution_call_id(2, "token-2"),
                             messages=[AskMessage(role="user", content="Name this task")])
        arguments = AssignmentArguments(
            trace_id="1" * 32,
            job_id=2, assignment_token="token-2", task=AskTask(input=task, coding_agent="codex"),
            model="gpt-6-luna", effort="low",
        )
        await conn.incoming.put(assignment_message(arguments).model_dump_json())
        _, reply = await _next_payload(conn, ExecuteResult)
        assert reply.result is not None
        output = reply.result.output
        assert output.adapter_version == "codex/v1" and output.model == "gpt-6-luna"
        assert seen == [("codex", "gpt-6-luna", "low")]

        unauthorized_task = StandaloneAskInput(request_id=execution_call_id(3, "token-3"),
                                          messages=[AskMessage(role="user", content="Denied")])
        denied = AssignmentArguments(
            trace_id="1" * 32,
            job_id=3, assignment_token="token-3", task=AskTask(input=unauthorized_task, coding_agent="amp"),
        )
        await conn.incoming.put(assignment_message(denied).model_dump_json())
        _, result = await _next_payload(conn, ExecuteResult)
        assert result.error is not None and result.error.code == "configuration"
        assert seen == [("codex", "gpt-6-luna", "low")]


async def test_disabled_execution_blocks_inference_even_with_legacy_isolation(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTFLOW_TRUSTED_HOST_EXECUTION", "false")
    monkeypatch.setenv("AGENTFLOW_EXECUTION_ISOLATION", "container")
    runtime = WorkerRuntime(worker_settings(tmp_path, worker_id="worker", worker_token="secret"))
    assert not hasattr(runtime.settings, "execution_isolation")
    assert runtime.inference_capability() is None
    with pytest.raises(AskError) as rejected:
        await runtime.asks.ask(StandaloneAskInput(messages=[AskMessage(role="user", content="Answer")]))
    assert rejected.value.failure.code == "configuration"


@pytest.mark.parametrize("kind,exit_code,expected", [
    ("timeout", 124, "execution_timeout"),  # The only renamed code.
    ("invalid_response", 1, "invalid_response"),  # Other agent failures keep their code.
    (None, 7, "backend_error"),  # An untyped nonzero exit is still a failure.
])
async def test_runtime_translates_agent_failures_to_external_inference_errors(
    tmp_path, monkeypatch, kind, exit_code, expected, isolated_worker_environment,
):
    runtime = WorkerRuntime(worker_settings(
        tmp_path, worker_id="worker", worker_token="secret",
    ))
    runtime.initialize()

    async def run(*args, **kwargs):
        return CodingExecutionResult(None, "", exit_code, failure_kind=kind,
                                     failure_detail="private backend diagnostics")

    monkeypatch.setattr(runtime._agents["codex"], "_run", run)
    with pytest.raises(AskError) as failed:
        await runtime.asks.ask(StandaloneAskInput(messages=[AskMessage(role="user", content="Answer")]))
    assert failed.value.failure.code == expected
    assert failed.value.backend == "codex/v1"
    assert "private" not in str(failed.value)


@pytest.mark.parametrize("shutdown", ["stop", "cancel"])
async def test_runtime_keeps_root_locked_until_owned_process_cleanup_finishes(tmp_path, monkeypatch, shutdown):
    # Process shutdown must survive repeated caller cancellation, without inventing a stop receipt.
    cleaning, release = asyncio.Event(), asyncio.Event()
    ready = tmp_path / "pids"
    script = ("import os,subprocess,sys,time; from pathlib import Path; "
              "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
              "Path(sys.argv[1]).write_text(str(os.getpid())+' '+str(child.pid)); time.sleep(60)")

    async def execute(_task, _secret, _tool_caller):
        process = asyncio.create_task(run_vcs(sys.executable, "-c", script, str(ready)))
        try:
            await asyncio.shield(process)
        finally:
            cleaning.set()
            await release.wait()
            process.cancel()
            await asyncio.gather(process, return_exceptions=True)

    @asynccontextmanager
    async def connect(*args, **kwargs):
        await runtime.workspaces.provision("owner/repo")
        inventory = runtime.workspaces.inventory()
        slot = next(item for item in inventory if item.repository == "owner/repo")
        yield ScriptedConnection(assignment_args(workspace=slot.workspace, generation=slot.generation), worker_id="worker")

    monkeypatch.setattr("app.worker.transport.client.connect", connect)
    runtime = WorkerRuntime(worker_settings(
        tmp_path, worker_id="worker", worker_token="secret",
        serve_ws_url="wss://control.example/connect",
    ))
    create_execution = runtime._create_execution

    def owned_execution(flow_id):
        execution = create_execution(flow_id)
        execution.executor = StubExecutor(execute)
        return execution

    monkeypatch.setattr(runtime, "_create_execution", owned_execution)
    running = asyncio.create_task(runtime.run())
    second = WorkerRootLock(tmp_path)
    try:
        async with asyncio.timeout(5):
            while not ready.exists():
                await asyncio.sleep(0.01)
        pids = list(map(int, ready.read_text().split()))
        if shutdown == "stop":
            runtime.stop()
        else:
            running.cancel()
        await asyncio.wait_for(cleaning.wait(), 2)
        for _ in range(2):
            running.cancel()
            await asyncio.sleep(0)
        assert not running.done()
        with pytest.raises(RuntimeError, match="already in use"):
            second.acquire()
        for pid in pids:
            os.kill(pid, 0)
        release.set()
        if shutdown == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(running, 5)
        else:
            await asyncio.wait_for(running, 5)
        async with asyncio.timeout(5):
            for pid in pids:
                while True:
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        break
                    await asyncio.sleep(0.01)
        assert set(runtime.executions) == {3}
        record = runtime.executions[3].state.load()
        assert record.state == "started" and record.stopped is None and record.terminal is None
        assert not record.acknowledged
        second.acquire()
    finally:
        second.release()
        release.set()
        runtime.stop()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.parametrize("execute", [True, False])
async def test_standalone_restart_checks_authenticated_id_before_registration(tmp_path, monkeypatch, execute):
    # The controller authenticates the token before a new root can be bound.
    root = tmp_path / "named-root"
    monkeypatch.setenv("AGENTFLOW_WORKER_ROOT", str(root))
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKEN", "example")
    monkeypatch.setenv("AGENTFLOW_SERVE_WS_URL", "wss://control.example/connect")
    monkeypatch.setenv("AGENTFLOW_EXECUTE", str(execute))
    monkeypatch.delenv("AGENTFLOW_WORKER_ID", raising=False)

    @asynccontextmanager
    async def connect(url, *, additional_headers, **kwargs):
        assert additional_headers == {"Authorization": "Bearer example"}
        yield connection

    monkeypatch.setattr("app.worker.transport.client.connect", connect)
    # An old controller or a proxy dropping the header cannot authenticate the root.
    connection = ScriptedConnection()
    del connection.response.headers["X-FlowTool-Worker-ID"]
    with pytest.raises(RuntimeError, match="missing or ambiguous"):
        await WorkerRuntime(WorkerSettings(worker_id="explicit")).run()
    assert KeyValue(root, "worker/id").get() is None
    for _ in range(2):
        worker = WorkerRuntime(WorkerSettings())
        connection = ScriptedConnection(incoming=[registered()], hold=True, worker_id="stored-worker")
        async with asyncio.timeout(3):
            running = asyncio.create_task(worker.run())
            try:
                while not connection.sent:
                    await asyncio.sleep(0.01)
                assert Register.model_validate_json(connection.sent[0]).worker_id == "stored-worker"
            finally:
                worker.stop()
                await running
    connection = ScriptedConnection(worker_id="other-worker")
    with pytest.raises(RuntimeError, match="belongs to stored-worker"):
        await WorkerRuntime(WorkerSettings()).run()
    assert not connection.sent
    assert KeyValue(root, "worker/id").get() == "stored-worker"


async def test_empty_root_needs_bootstrap_identity_and_unlocks_on_failure(tmp_path, monkeypatch):
    monkeypatch.delenv("AGENTFLOW_WORKER_ID", raising=False)
    worker = WorkerRuntime(WorkerSettings(worker_root=tmp_path, serve_ws_url=None))
    with pytest.raises(RuntimeError, match="AGENTFLOW_WORKER_ID on first startup"):
        await worker.run()
    lock = WorkerRootLock(tmp_path, "new-worker")
    lock.acquire()
    lock.release()


def test_legacy_codex_app_server_config_and_record_normalize_to_codex(tmp_path, monkeypatch):
    from pydantic import ValidationError

    from app.worker.state.record import ExecutionRecord

    for raw in ('["codex","codex-app-server"]', '["codex-app-server"]'):
        monkeypatch.setenv("AGENTFLOW_ALLOWED_CODING_AGENTS", raw)
        settings = WorkerSettings(
            worker_root=tmp_path, worker_id="worker", worker_token="secret",
            serve_ws_url="wss://control.example/connect",
        )
        assert settings.allowed_coding_agents == ("codex",)
        assert settings.coding_agent == "codex"
        runtime = WorkerRuntime(settings)
        executor = runtime._create_execution(1).executor
        assert executor.code_agent.backend == "codex"
        assert list(executor.allowed_agents) == ["codex"]

    with pytest.raises(ValidationError, match="duplicate allowed coding agent"):
        WorkerSettings(
            worker_root=tmp_path, worker_id="worker", worker_token="secret",
            serve_ws_url="wss://control.example/connect",
            allowed_coding_agents=("codex", "codex"),
        )

    record = ExecutionRecord.model_validate({
        "flow_id": 1, "job_id": 2, "assignment_token": "tok", "state": "started",
        "version": 5, "root_identity": ("owner/repo", 1, 2), "coding_agent": "codex-app-server",
    })
    assert record.coding_agent == "codex"


async def test_run_enforces_root_lock_and_environment_checks(tmp_path, monkeypatch):
    # Direct connection entry must not bypass root-lock ownership or control-secret isolation.
    from app.worker.transport.client import WebSocketTransport

    runtime = WorkerRuntime(worker_settings(tmp_path, worker_id="worker"))
    other = WorkerRootLock(tmp_path, "worker")
    other.acquire()
    try:
        with pytest.raises(RuntimeError, match="already in use"):
            await runtime.run(WebSocketTransport(ScriptedConnection()))
    finally:
        other.release()

    monkeypatch.setenv("GH_TOKEN", "leaked-control-secret")
    with pytest.raises(RuntimeError, match="control-plane secrets"):
        await runtime.run(WebSocketTransport(ScriptedConnection()))


async def test_shield_join_handles_prior_pending_and_inflight_cancellations():
    # Event-based shield_join must:
    # 1. ignore a previously caught cancellation when a child cancels itself,
    # 2. propagate a cancellation already pending when shield_join is entered, and
    # 3. preserve a cancellation delivered while waiting for cleanup to finish.
    from app.worker.async_utils import shield_join

    async def probe_prior_and_inflight() -> tuple[tuple[object, bool], tuple[object, bool]]:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            pass
        current = asyncio.current_task()
        assert current is not None and current.cancelling() == 1

        child = asyncio.create_task(asyncio.sleep(10))
        await asyncio.sleep(0)
        child.cancel()
        first = await shield_join(child)

        entered, finish = asyncio.Event(), asyncio.Event()

        async def slow_cleanup() -> str:
            entered.set()
            await finish.wait()
            return "cleaned"

        cleanup = asyncio.create_task(slow_cleanup())
        await entered.wait()
        loop = asyncio.get_running_loop()
        loop.call_soon(current.cancel)
        loop.call_later(0.01, finish.set)
        second = await shield_join(cleanup)
        return first, second

    task = asyncio.create_task(probe_prior_and_inflight())
    await asyncio.sleep(0)
    task.cancel()
    first, second = await asyncio.wait_for(task, 5)
    assert first == (None, False)
    assert second == ("cleaned", True)

    async def probe_pending_before_entry() -> tuple[object, bool]:
        finish = asyncio.Event()

        async def normal_cleanup() -> str:
            await finish.wait()
            return "done"

        cleanup = asyncio.create_task(normal_cleanup())
        current = asyncio.current_task()
        assert current is not None
        current.cancel()  # Pending before shield_join is entered.
        asyncio.get_running_loop().call_later(0.01, finish.set)
        return await shield_join(cleanup)

    assert await asyncio.wait_for(asyncio.create_task(probe_pending_before_entry()), 5) == ("done", True)
