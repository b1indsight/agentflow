"""Unified job delivery keeps inference cancellation independent from coding."""

import asyncio
import json
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from app.communication.inprocess import in_process_transport_pair
from app.contracts.protocol import common, messages
from app.contracts.protocol.execution import (
    AskResult,
    AskTask,
    ExecuteRequest,
    ExecuteResult,
    execution_call_id,
    terminal_id,
)
from app.controler.workers.dispatch_queue import DispatchQueue, Resource
from app.controler.workers.transport import serve_worker
from app.controler.workflow.ask import AskJobs, JobPending
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.preparation import ExecutionInputs
from app.domain import ask
from app.domain.models import CodingExecutionResult, Job, JobKind, JobState
from app.github import Batch, GitHubError, GitHubErrorKind
from app.github import repositories as repo_api
from app.persistence.console import ConsoleStore
from app.persistence.database import required
from app.worker.agents.bub import BubCodingAgent
from app.worker.agents.codex import CodexAgent
from app.worker.config import WorkerSettings
from app.worker.execution.lifecycle import WorkerExecution, WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from tests import wire, worker_fixtures
from tests.async_helpers import managed_tasks, wait_signal
from tests.fakes import queue_pair
from tests.flow_fixtures import enqueue_job, sql_exec
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import stub_standalone_ask

pytestmark = pytest.mark.usefixtures("recording_resources")


def _patch_standalone_ask(monkeypatch, worker, fn=None, *, text="Stub answer"):
    stub = worker_fixtures.StubStandaloneAsk(text=text, fn=fn)
    stub_standalone_ask(monkeypatch, worker, stub.ask)
    monkeypatch.setattr(worker, "inference_capability", stub.inference_capability)


def request():
    return ask.StandaloneAskInput(messages=[ask.AskMessage(role="user", content="Summarize supplied facts")],
                                  timeout_seconds=10)


def test_historical_ask_keeps_its_recorded_invocation_during_recovery():
    frozen = request()
    historical = frozen.model_copy(update={"request_id": "c" * 32, "timeout_seconds": 4.0})
    job = Job.model_validate({
        "id": 7, "flow_id": None, "attempt_id": None, "kind": "ask", "state": "done",
        "payload": {"ask": AskTask(input=frozen).model_dump(mode="json")},
        "assignment_token": "old-token",
        "budget": {"logical_call_id": frozen.request_id, "current_task": historical.model_dump(mode="json")},
    })
    assert AskTask.invocation_id(job) == historical.request_id
    assert AskTask.from_job(job).invocation_input(job).digest == historical.digest


def test_enqueuing_ask_enforces_capacity_before_mutating_queue(store):
    queue = DispatchQueue()
    first, second = (
        store.jobs.enqueue_ask(AskTask(input=request())).model_copy(update={"assignment_token": token})
        for token in ("one", "two")
    )
    inputs = ExecutionInputs(AskTask.from_job(first), None, None, None)
    queue.enqueue_job(first, inputs)
    entry = required(queue.reserved(Resource.DEFAULT))
    entry.dispatched()
    with pytest.raises(ValueError, match="duplicate execution"):
        queue.enqueue_job(second, inputs)
    assert queue.entries(None) == (entry,)
    assert queue.active(first.id, "one") is entry
    assert queue.remove(None, entry)
    queue.enqueue_job(second, inputs)
    assert required(queue.reserved(Resource.DEFAULT)).job_id == second.id


def test_standalone_ask_retains_console_dispatch_counter(store):
    flow = store.flows.create_flow("owner/repo", 8, 42)
    job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    summary = next(item for item in ConsoleStore(store.database).jobs(flow.id).items if item.id == job.id)
    assert job.kind is JobKind.ASK and summary.kind == "inference" and summary.attempt == 0


@pytest.mark.isolated_schema
def test_upgrade_standalone_ask_preserves_identity_and_deduplication(store):
    from app.persistence.console_schema import CONSOLE_FACTS_VIEW

    task = request()
    job = store.jobs.enqueue_ask(AskTask(input=task))
    with store.connection() as connection:
        connection.execute("ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields")
        connection.execute("DROP INDEX ux_jobs_ask_request")
        connection.execute(
            "CREATE UNIQUE INDEX ux_jobs_inference_request ON jobs ((inference->'task'->>'request_id'))"
            " WHERE kind='inference'"
        )
        connection.execute(
            "UPDATE jobs SET kind='inference',inference=(budget-'logical_call_id')"
            " || jsonb_build_object('task',payload->'ask'->'input','deadline_at',now(),"
            " 'avoid_workers',ARRAY['w1'],'excluded_workers',ARRAY['w2'],'next_attempt_at',now()),"
            " payload=NULL WHERE id=%s", (job.id,),
        )
        connection.execute("DROP VIEW console_facts")
        connection.execute("ALTER TABLE jobs DROP COLUMN budget, DROP COLUMN failure_consumed")
        connection.execute(CONSOLE_FACTS_VIEW.replace("budget IS NULL", "kind<>'inference'"))
    store.database.init_db()
    store.database.init_db()
    restored = required(store.jobs.get_job(job.id))
    assert restored == job and restored.kind is JobKind.ASK and not restored.uses_workspace
    assert store.jobs.enqueue_ask(AskTask(input=task)).id == job.id


async def settled(store, job, state):
    async with asyncio.timeout(3):
        while store.jobs.get_job(job.id).state != state:
            await asyncio.sleep(.01)


@asynccontextmanager
async def connected(server, worker, *, shutdown: bool = True):
    sock, conn = queue_pair(worker.settings.worker_id)
    try:
        async with managed_tasks(worker_fixtures.serve_socket(server, sock), worker_fixtures.run_worker(worker, conn)) as (serving, working):
            yield working, serving
    finally:
        if shutdown:
            await asyncio.gather(*(execution.shutdown() for execution in worker.executions.values()))


@asynccontextmanager
async def raw_ask_worker(server):
    sock, conn = queue_pair()
    async with managed_tasks(worker_fixtures.serve_socket(server, sock)) as (serving,):
        reg = wire.register_message(inference=ask.InferenceCapability(adapter_version="codex/v1"))
        await conn.outgoing.put(reg.model_dump_json())
        async with asyncio.timeout(3):
            while not isinstance(ack := messages.parse_server_message(await conn.incoming.get()), messages.Registered):
                pass
        yield conn.outgoing, conn.incoming, ack.connection_epoch, serving


async def test_pending_ask_result_honors_retry_after_and_resumes_coding(store, remote_flow, monkeypatch):
    flow, server, _github, worker, _agent = remote_flow
    fetch_ref = repo_api.fetch_ref
    limited = AsyncMock(side_effect=GitHubError(
        GitHubErrorKind.RATE_LIMITED, "get_ref", status_code=429, retry_after="600",
    ))
    monkeypatch.setattr(repo_api, "fetch_ref", limited)
    async with connected(server, worker, shutdown=False):
        await wait_until(lambda: any(job.kind is JobKind.ASK and job.verify_next_at is not None
                                     for job in store.jobs.list_jobs(flow.id)))
    naming = required(store.jobs.get_job(store.flows.get_flow(flow.id).title_job_id))
    assert naming.result_applied_at is None
    assert naming.verify_next_at >= naming.result_received_at + timedelta(seconds=600)
    await server.results.recover_pending_results()
    limited.assert_awaited_once()
    monkeypatch.setattr(server.database, "_clock", lambda: naming.verify_next_at)
    monkeypatch.setattr(repo_api, "fetch_ref", fetch_ref)
    await server.results.recover_pending_results()
    assert required(store.jobs.get_job(naming.id)).state is JobState.DONE
    async with connected(server, worker) as (working, serving):
        await wait_until(lambda: any(job.kind is JobKind.CODING and job.started_at is not None
                                     for job in store.jobs.list_jobs(flow.id)))
        assert not working.done() and not serving.done()


async def test_job_listener_rechecks_missed_commits_and_receives_live_completions(store, monkeypatch):
    # A completion can commit while the shared listener is disconnected.
    flow = store.flows.create_flow("owner/repo", 9, 42)
    job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    other_flow = store.flows.create_flow("owner/repo", 10, 42)
    other = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=other_flow.id)
    listener = store.database.listener
    subscribe = listener.job_finished
    parked = {job.id: asyncio.Event(), other.id: asyncio.Event()}

    @contextmanager
    def observe_wait(job_id):
        with subscribe(job_id) as changed:
            wait = changed.wait

            async def observed():
                # The database read has completed and the job is still pending.
                parked[job_id].set()
                return await wait()

            monkeypatch.setattr(changed, "wait", observed)
            yield changed

    monkeypatch.setattr(listener, "job_finished", observe_wait)
    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        waiting = group.create_task(store.jobs.wait_for_job(job))
        unrelated = group.create_task(store.jobs.wait_for_job(other))
        for signal in parked.values():
            await signal.wait()
        store.jobs.cancel_standalone_asks(flow.id)
        assert not waiting.done() and not unrelated.done()
        parked[other.id].clear()
        task = group.create_task(listener.run(lambda _: None, lambda: None, lambda: None))
        assert (await waiting).state is JobState.FAILED
        await parked[other.id].wait()
        assert not unrelated.done()
        store.jobs.cancel_standalone_asks(other_flow.id)
        assert (await unrelated).state is JobState.FAILED
        task.cancel()
    assert not listener._job_waiters
    assert (await store.jobs.wait_for_job(job)).state is JobState.FAILED


async def test_pending_standalone_ask_result_keeps_worker_connected(store, remote_flow, monkeypatch):
    from app.contracts.result_models import ResultPending

    flow, server, _github, worker, _agent = remote_flow
    infer_job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    apply_result = server.results.apply
    deferred = asyncio.Event()

    async def defer_once(job_id: int):
        if job_id == infer_job.id and not deferred.is_set():
            deferred.set()
            raise ResultPending("deferred inference verification")
        return await apply_result(job_id)

    monkeypatch.setattr(server.results, "apply", defer_once)
    async with connected(server, worker) as (working, serving):
        await wait_signal(deferred, working, serving)
        pending = required(store.jobs.get_job(infer_job.id))
        assert pending.result_received_at is not None and pending.result_applied_at is None
        # An application prepared for another receipt must not settle this claim.
        with monkeypatch.context() as patch:
            stale = pending.model_copy(update={"result_digest": "0" * 64})
            patch.setattr(server.results.jobs, "get_job", lambda _: stale)
            with pytest.raises(ResultPending, match="changed before commit"):
                await apply_result(infer_job.id)
        assert store.jobs.get_job(infer_job.id) == pending
        assert not working.done() and not serving.done()
        await server.results.recover_pending_results()
        assert store.jobs.get_job(infer_job.id).state is JobState.DONE
        assert not working.done() and not serving.done()


@pytest.mark.parametrize("reason", ["cancelled", "execution_timeout"])
async def test_standalone_ask_cleanup_keeps_its_slot_without_blocking_coding(store, remote_flow, monkeypatch, reason):
    accepted = asyncio.Event()
    original = WorkerExecution.on_stop_accepted

    def observe_acceptance(self, fence, record=None):
        original(self, fence, record)
        if fence.flow_id is None:
            assert infer_closed.is_set() and record.stopped.execution_nonce == record.execution_nonce
            accepted.set()

    monkeypatch.setattr(WorkerExecution, "on_stop_accepted", observe_acceptance)
    coding_entered, coding_release = asyncio.Event(), asyncio.Event()
    infer_entered, infer_release, infer_closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    infer_cleaning, cleanup_release = asyncio.Event(), asyncio.Event()

    flow, server, _github, worker, agent = remote_flow
    start = agent.start

    async def delayed_coding(*args, **kwargs):
        context = kwargs.get("context")
        if context is not None and context.github is not None:
            coding_entered.set()
            await coding_release.wait()
        return await start(*args, **kwargs)

    monkeypatch.setattr(agent, "start", delayed_coding)

    async def infer(task, **_):
        infer_entered.set()
        try:
            await infer_release.wait()
            return ask.StandaloneAskOutput(request_id=task.request_id, request_digest=task.digest,
                                   text="Summary", adapter_version="codex/v1")
        finally:
            infer_cleaning.set()
            await cleanup_release.wait()
            infer_closed.set()

    _patch_standalone_ask(monkeypatch, worker, infer)
    async with connected(server, worker) as (working, serving):
        try:
            await asyncio.wait_for(coding_entered.wait(), 3)
            coding, = [j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.CODING]
            source = store.flows.create_flow("owner/repo", 887, 42) if reason == "cancelled" else None
            inference = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=source.id if source else None)
            server.gateway.wake_all()
            await asyncio.wait_for(infer_entered.wait(), 3)
            await wait_until(lambda: store.jobs.get_job(inference.id).started_at is not None)
            if source is not None:
                store.jobs.cancel_standalone_asks(source.id)
            else:
                sql_exec(store, "UPDATE jobs SET lease_expires_at=%s WHERE id=%s", (store.now(), inference.id))
                running = store.jobs.get_job(inference.id)
                assert store.jobs.poll_claim(inference.id, running.assignment_token,
                                             running.assigned_worker_id, running.budget.assignment_epoch) == "stop"
            server.gateway.wake_all()
            await asyncio.wait_for(infer_cleaning.wait(), 3)
            # Slow provider cleanup must not block coding results on the same session.
            coding_release.set()
            await wait_until(lambda: store.jobs.get_job(coding.id).state is JobState.DONE)
            assert store.jobs.get_job(inference.id).state is JobState.RUNNING
            assert store.workers.list_workers()[0].current_job_id == inference.id
            assert not infer_closed.is_set()
            cleanup_release.set()
            await settled(store, inference, JobState.FAILED)
            await asyncio.wait_for(accepted.wait(), 3)
            assert store.jobs.get_job(inference.id).last_error == reason
            assert infer_closed.is_set()
            assert store.workers.list_workers()[0].current_job_id != inference.id
            assert not working.done() and not serving.done()
        finally:
            cleanup_release.set()
            coding_release.set()


@pytest.mark.parametrize("flow_bound", [False, True])
async def test_local_mini_and_repo_free_worker_share_dispatch_and_results(
    store, tmp_path, server_runtime, flow_bound, monkeypatch,
):
    entered, release = asyncio.Event(), asyncio.Event()

    async def local_completion(self, prompt, cwd, **kwargs):
        entered.set()
        await release.wait()
        return CodingExecutionResult(None, "Local answer", 0, model=self.model)

    server = server_runtime(settings={"judge_model": "openai:test", "judge_api_key": "fake"})
    monkeypatch.setattr(BubCodingAgent, "_run", local_completion)
    monkeypatch.setattr(type(server.github), "fetch_installations", AsyncMock(return_value=Batch()))
    worker = WorkerRuntime(worker_fixtures.worker_settings(tmp_path / "worker", execute=False))
    _patch_standalone_ask(monkeypatch, worker, text="Remote answer")
    server.startup()
    flow = store.flows.create_flow("owner/repo", 7, 42) if flow_bound else None
    flow_id = flow.id if flow is not None else None
    caller = AskJobs(store.database, flow_id=flow_id)
    local_task, remote_task = request(), request()
    try:
        async with connected(server, worker):
            async with asyncio.timeout(3):
                while len([w for w in store.workers.list_workers() if w.inference is not None]) != 2:
                    await asyncio.sleep(.01)
            # Embedded Bub shares the control process and must work with its database configured.
            monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
            with pytest.raises(JobPending) as pending:
                await caller.ask(local_task)
            local = store.jobs.get_job(pending.value.job_id)
            await asyncio.wait_for(entered.wait(), 3)
            assert store.jobs.get_job(local.id).assigned_worker_id == ask.LOCAL_BUB_WORKER_ID
            if flow is not None:
                # A text call referenced as the title job must still have no naming side effect.
                sql_exec(store, "UPDATE flows SET title_job_id=%s WHERE id=%s", (local.id, flow.id))
            with pytest.raises(JobPending) as pending:
                await caller.ask(remote_task)
            remote = store.jobs.get_job(pending.value.job_id)
            await settled(store, remote, JobState.DONE)
            assert store.jobs.get_job(remote.id).assigned_worker_id == "worker-1"
            release.set()
            await settled(store, local, JobState.DONE)
            assert local.flow_id == remote.flow_id == flow_id
            with store.database.connection() as connection:
                assert connection.execute("SELECT count(*) AS n FROM flow_executions").fetchone()["n"] == 0
            assert {w.worker_id: w.execute for w in store.workers.list_workers()} == {
                ask.LOCAL_BUB_WORKER_ID: False, "worker-1": False,
            }
            assert not worker.settings.worker_root.exists()
    finally:
        await server.shutdown()
    # A recreated caller reads saved answers with both workers gone, without a new attempt.
    recovered = AskJobs(store.database, flow_id=flow_id)
    answer = await recovered.ask(local_task)
    assert (answer.text, answer.model, answer.adapter_version) == ("Local answer", "openai:test", "bub-0.4.1/v1")
    assert (await recovered.ask(remote_task)).text == "Remote answer"
    assert store.jobs.get_job(local.id).attempt == store.jobs.get_job(remote.id).attempt == 1
    if flow is not None:
        assert store.flows.get_flow(flow.id).title is None


async def test_infer_only_worker_advertises_its_agent_and_refuses_coding(tmp_path):
    # A misrouted coding assignment must still be refused after a successful handshake.
    host, peer = in_process_transport_pair()
    agent = BubCodingAgent()
    settings = WorkerSettings(worker_id="inference-2", execute=False, worker_root=tmp_path, serve_ws_url=None)
    worker = WorkerRuntime(settings, agent=agent)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        async def serve():
            with pytest.raises(WorkerProtocolError, match="no authorized execution identity"):
                await worker.run(peer)

        tasks.create_task(serve())
        register = messages.Register.model_validate_json(await host.receive_text())
        assert register.worker_id == "inference-2" and register.inference.adapter_version == agent.adapter_version
        assert not register.execute and register.coding_agent is None
        await host.send_text(wire.registered().model_dump_json())
        await host.send_text(wire.assignment_message(wire.assignment_args()).model_dump_json())
    assert not list(tmp_path.iterdir())


async def test_inference_only_does_not_grant_full_host_access(monkeypatch):
    # Injecting a CLI into an embedded worker must not bypass its normal startup guards.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", "postgresql://private")
    monkeypatch.setenv("AGENTFLOW_TRUSTED_HOST_EXECUTION", "true")
    settings = WorkerSettings(worker_id="local", serve_ws_url=None, execute=False, trusted_host_execution=False)
    agent = CodexAgent(trusted_host=True)
    with pytest.raises(ValueError, match="requires trusted-host"):
        WorkerRuntime(settings, agent=agent)
    worker = WorkerRuntime(WorkerSettings(worker_id="local", serve_ws_url=None, execute=False,
                                          trusted_host_execution=True), agent=agent)
    with pytest.raises(RuntimeError, match="control-plane secrets"):
        await worker.asks.ask(request())


@pytest.mark.parametrize("reason", ["cancelled", "execution_timeout"])
async def test_retire_before_standalone_ask_dispatch_releases_job_without_worker_cleanup(store, server_runtime, reason):
    from app.communication.dispatch import Dispatcher

    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker-a", "epoch")
    callbacks.register.inference = ask.InferenceCapability(adapter_version="codex/v1")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks._send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()

    flow = store.flows.create_flow("owner/repo", 8, 42)
    queued = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    await callbacks.routes.prepare()
    entry, = callbacks.dispatch.entries(flow.id)
    assert entry.job.id == queued.id and not entry.sent
    assert entry.job.dispatch_authorized_at is None and entry.job.attempt == 1
    assert store.jobs.get_job(queued.id).state is JobState.RUNNING
    callbacks._send.assert_not_awaited()

    if reason == "cancelled":
        store.jobs.cancel_standalone_asks(flow.id)
    else:
        sql_exec(
            store, "UPDATE jobs SET lease_expires_at=%s WHERE id=%s",
            (store.now().isoformat(), queued.id),
        )
    await callbacks.poll()
    callbacks._send.assert_not_awaited()
    assert not callbacks.dispatch.entries(flow.id)
    retired = required(store.jobs.get_job(queued.id))
    assert retired.state is JobState.FAILED and retired.last_error == reason and retired.attempt == 1

    following = store.jobs.enqueue_ask(AskTask(input=request()))
    await callbacks.routes.prepare()
    await callbacks.poll()
    sent = callbacks._send.await_args.args[0]
    assert sent.arguments.job_id == following.id
    stored = required(store.jobs.get_job(following.id))
    assert stored.dispatch_authorized_at is not None and stored.attempt == 1
    frozen = AskTask.from_job(stored).input
    assert sent.arguments.task.input == frozen.model_copy(update={
        "request_id": execution_call_id(stored.id, stored.assignment_token),
    })
    assert "current_task" not in stored.budget.model_dump(mode="json")
    assert sent.arguments.task.input.timeout_seconds == request().timeout_seconds


async def test_standalone_ask_heartbeat_and_receipt_share_active_assignment_without_workspace_access(store, server_runtime):
    from app.communication.dispatch import Dispatcher
    from app.communication.server_protocol import ProtocolViolation

    callbacks = worker_fixtures.server_callbacks(server_runtime(), "worker-a", "epoch")
    callbacks.register.inference = ask.InferenceCapability(adapter_version="codex/v1")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks._send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()
    job = store.jobs.enqueue_ask(AskTask(input=request()))
    await callbacks.routes.prepare()
    entry = callbacks.dispatch.reserved(Resource.DEFAULT)
    beat = wire.heartbeat_message("epoch", job.id, entry.token)
    assert not store.assignments.heartbeat_assignment(job.id, "worker-a", entry.token, "epoch")
    with pytest.raises(ProtocolViolation, match="active assignment"):
        callbacks._validate_control(beat)

    await callbacks.poll()
    assert not callbacks.matches_current(job.id, entry.token)
    with pytest.raises(ProtocolViolation, match="active assignment"):
        callbacks.validate_active(job.id, entry.token)
    with pytest.raises(ProtocolViolation, match="Started"):
        callbacks._validate_control(beat)
    assert not store.assignments.start_assignment(job.id, None, "worker-a", entry.token, "stale")
    assert not store.assignments.heartbeat_assignment(job.id, "worker-a", entry.token, "epoch")
    await callbacks.on_started(wire.started_item(job.id, entry.token), beat)
    assert not store.assignments.start_assignment(job.id, None, "worker-a", entry.token, "epoch")
    assert not store.assignments.reject_assignment(job.id, "worker-a", entry.token, "epoch")
    started = store.jobs.get_job(job.id)
    assert started.started_at is not None and started.attempt == 1
    store.database._clock = lambda: started.started_at + timedelta(seconds=1)
    async with callbacks.message_scope(beat) as refresh:
        assert refresh
    assert store.jobs.get_job(job.id).lease_expires_at > started.lease_expires_at

    call = callbacks._send.await_args.args[0]
    assert call.message_id == entry.call_id == execution_call_id(job.id, entry.token)
    assert store.jobs.poll_claim(job.id, "stale", "worker-a", "epoch") == "retired"
    assert store.jobs.poll_claim(job.id, entry.token, "worker-a", "epoch") == "keep"
    reply = ExecuteResult(
        **common.result_header(call.message_id), method="worker.execute", job_id=job.id,
        assignment_token=entry.token, error=ask.AskFailure(code="invalid_response"),
    )
    reply.message_id = terminal_id(reply.terminal())
    for stale in (reply.model_copy(update={"assignment_token": "old"}), reply.model_copy(update={"reply_to": "old"})):
        assert not callbacks.should_refresh_deadline(wire.worker_message(stale, epoch="epoch"))
        await callbacks.on_result(stale)
        assert callbacks.dispatch.reserved(Resource.DEFAULT) is entry
        assert store.jobs.get_job(job.id).result_received_at is None

    await callbacks.on_result(reply)
    assert callbacks.dispatch.reserved(Resource.DEFAULT) is None
    stored = required(store.jobs.get_job(job.id))
    assert stored.result_received_at is not None and stored.result_applied_at is not None
    assert stored.result_payload == {
        "version": 1, "source": "worker", "terminal": reply.terminal().model_dump(mode="json"),
    }
    assert store.jobs.poll_claim(job.id, entry.token, "worker-a", "epoch") == "retired"
    await callbacks.on_result(reply)
    assert store.jobs.get_job(job.id) == stored


async def test_blocked_flow_keeps_inference_queued_and_leaves_slot_available(store, server_runtime):
    from app.communication.dispatch import Dispatcher
    from tests.worker_fixtures import bind_recovered_job, server_callbacks

    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-a", "epoch")
    callbacks.register.inference = ask.InferenceCapability(adapter_version="codex/v1")
    callbacks._send = AsyncMock(return_value=True)
    callbacks.session.send = AsyncMock(return_value=True)
    routes = Dispatcher()
    callbacks.bind(routes)
    routes.freeze()
    callbacks.on_published()
    await callbacks.on_opened()

    flow = store.flows.create_flow("owner/repo", 8, 42)
    coding = enqueue_job(store, flow.id, JobKind.CODING)
    # A recovered execution occupies the Flow while inference waits for final acceptance.
    bind_recovered_job(callbacks, coding.model_copy(update={"assignment_token": "coding-token"}))
    queued = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.dispatch.reserved(Resource.DEFAULT) is None
    assert store.jobs.get_job(queued.id).state is JobState.QUEUED
    assert not callbacks._send.await_args_list

    # The blocked call can use another connected worker, even if A ranks first.
    peer = server_callbacks(runtime, "worker-b", "peer")
    peer.register.inference = callbacks.register.inference
    peer._send = AsyncMock(return_value=True)
    peer.session.send = AsyncMock(return_value=True)
    peer.blocked_ask_flows = runtime.blocked_ask_flows
    runtime.worker_sessions.update(dict.fromkeys((callbacks, peer)))
    peer.bind(Dispatcher())
    peer.on_published()
    await peer.on_opened()
    peer.routes.freeze()
    await peer.routes.prepare()
    await peer.poll()
    assert peer.dispatch.reserved(Resource.DEFAULT).job_id == queued.id

    queued = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)
    other = store.jobs.enqueue_ask(AskTask(input=request()))
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.dispatch.reserved(Resource.DEFAULT).job_id == other.id
    assert callbacks._send.await_args.args[0].arguments.job_id == other.id

    store.jobs.cancel_standalone_asks(flow.id)
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.dispatch.reserved(Resource.DEFAULT).job_id == other.id
    assert store.jobs.get_job(queued.id).state is JobState.FAILED
    assert callbacks._send.await_count == 1
    assert len(callbacks.dispatch.entries(flow.id)) == 1



async def test_stopping_inference_only_worker_does_not_cancel_its_host():
    # An embedding application can await run() inline and keep serving after worker.stop().
    host, peer = in_process_transport_pair()
    settings = WorkerSettings(worker_id="inference-2", execute=False, serve_ws_url=None)
    worker = WorkerRuntime(settings, agent=BubCodingAgent())

    async def stop_after_registration():
        await host.receive_text()
        worker.stop()

    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        tasks.create_task(stop_after_registration())
        await worker.run(peer)
        assert asyncio.current_task().cancelling() == 0


async def test_network_worker_cannot_claim_local_priority_even_with_a_configured_token():
    socket = Mock(headers={"x-flowtool-worker-id": ask.LOCAL_BUB_WORKER_ID,
                           "authorization": "Bearer secret"}, close=AsyncMock(), accept=AsyncMock())
    serve = AsyncMock()
    await serve_worker(socket, authenticate={"secret": ask.LOCAL_BUB_WORKER_ID}.get, serve=serve)
    socket.close.assert_awaited_once_with(code=1008)
    assert not socket.accept.called and not serve.called


@pytest.mark.parametrize("wrong_token", [False, True])
async def test_completed_standalone_ask_heartbeat_skips_renewal_but_dispatches_payload(
    store, wrong_token, server_runtime,
):
    # A queued heartbeat can follow its result, even after another slot starts work.
    flow = store.flows.create_flow("owner/repo", 8, 42)
    from tests.github import RecordingGitHub

    github = RecordingGitHub()
    github.refs = {}
    server = server_runtime(github=github)

    def answer(call):
        task = call.arguments.task.input
        output = ask.StandaloneAskOutput(
            request_id=task.request_id, request_digest=task.digest, adapter_version="codex/v1",
            text='{"title":"Implement task","branch_slug":"feat/implement-task"}'
                if task.output_schema is not None else "Answer",
        )
        response = ExecuteResult(
            **common.result_header(call.message_id), method="worker.execute",
            job_id=call.arguments.job_id, assignment_token=call.arguments.assignment_token, result=AskResult(output=output),
        )
        response.message_id = terminal_id(response.terminal())
        return response

    async with raw_ask_worker(server) as (outgoing, incoming, epoch, serving):
        async def next_call(model):
            async with asyncio.timeout(3):
                while True:
                    message = messages.parse_server_message(await incoming.get())
                    assert not isinstance(message, messages.ProtocolError)
                    for item in message.payload:
                        if isinstance(item, model):
                            return item

        first = store.jobs.enqueue_ask(AskTask(input=request()))
        server.gateway.wake_all()
        first_call = await next_call(ExecuteRequest)
        await outgoing.put(wire.worker_message(wire.started_item(first.id, first_call.arguments.assignment_token), answer(first_call), epoch=epoch).model_dump_json())
        await settled(store, first, JobState.DONE)

        coding = enqueue_job(store, flow.id, JobKind.INITIAL)
        server.gateway.wake_all()
        call = await next_call(ExecuteRequest)
        await outgoing.put(wire.worker_message(
            wire.started_item(coding.id, call.arguments.assignment_token), epoch=epoch,
        ).model_dump_json())
        await wait_until(lambda: store.jobs.get_job(coding.id).started_at is not None)

        second = store.jobs.enqueue_ask(AskTask(input=request()))
        server.gateway.wake_all()
        second_call = await next_call(ExecuteRequest)
        await outgoing.put(wire.worker_message(
            wire.started_item(second.id, second_call.arguments.assignment_token), epoch=epoch,
        ).model_dump_json())
        await wait_until(lambda: store.jobs.get_job(second.id).started_at is not None)
        saved_first = store.jobs.get_job(first.id)
        saved_coding = store.jobs.get_job(coding.id)
        session = server.gateway.get("worker-1").session
        deadline = session.receive_deadline
        saved_inference = store.jobs.get_job(second.id)
        await outgoing.put(wire.heartbeat_message(epoch, second.id, second_call.arguments.assignment_token).model_dump_json())
        await wait_until(lambda: session.receive_deadline != deadline)
        assert session.receive_deadline > deadline
        assert store.jobs.get_job(second.id).heartbeat_at > saved_inference.heartbeat_at
        assert store.jobs.get_job(coding.id) == saved_coding

        heartbeat = wire.heartbeat_message(
            epoch, first.id, "wrong-token" if wrong_token else first_call.arguments.assignment_token,
            answer(second_call),
        )
        await outgoing.put(heartbeat.model_dump_json())
        if wrong_token:
            await asyncio.wait_for(asyncio.shield(serving), 3)
            assert store.jobs.get_job(second.id).state is JobState.FAILED
            assert store.workers.list_workers()[0].last_disconnect_reason is not None
        else:
            await settled(store, second, JobState.DONE)
            assert not serving.done()
            assert store.jobs.get_job(first.id) == saved_first
            assert store.jobs.get_job(coding.id) == saved_coding


@pytest.mark.parametrize("defect", ["malformed_reply", "rejected_request"])
async def test_invalid_standalone_ask_exchange_fails_its_slot_and_keeps_the_connection(
    store, defect, server_runtime,
):
    # The ExecuteRequest's own reply receiver records the failure; without it a malformed
    # answer or a worker rejection would wait for the provider deadline instead.
    server = server_runtime()
    async with raw_ask_worker(server) as (outgoing, incoming, epoch, serving):
        async with asyncio.timeout(3):
            job = store.jobs.enqueue_ask(AskTask(input=request()))
            server.gateway.wake_all()
            while not isinstance(
                call := next(iter(messages.parse_server_message(await incoming.get()).payload), None),
                ExecuteRequest,
            ):
                pass
        output = ask.StandaloneAskOutput(
            request_id=call.arguments.task.input.request_id, request_digest=call.arguments.task.input.digest,
            text="Answer", adapter_version="codex/v1",
        )
        item = ExecuteResult(
            **common.result_header(call.message_id), method="worker.execute",
            job_id=call.arguments.job_id, assignment_token=call.arguments.assignment_token, result=AskResult(output=output),
        ).model_dump(mode="json")
        if defect == "malformed_reply":
            item["result"] = {"text": "missing identity"}
        else:
            item = common.ValidationErrorResult(**common.result_header(call.message_id), method=call.method,
                error=common.PayloadValidationError(code="validation_error",
                                             message="message payload failed validation"),
            ).model_dump(mode="json")
        await outgoing.put(json.dumps(
            {**common.message_header(epoch), "control": None, "payload": [item]}
        ))
        async with asyncio.timeout(3):
            while not (failures := required(store.jobs.get_job(job.id)).budget.failures):
                await asyncio.sleep(.01)
        assert [failure.code for failure in failures] == ["invalid_response"]
        assert required(store.jobs.get_job(job.id)).result_payload["source"] == "control"
        assert not serving.done()


async def test_slow_coding_dispatch_keeps_inference_live(store, remote_flow, monkeypatch):
    # Signing a coding assignment must leave inference and heartbeats live.
    preparing, prepare_release = asyncio.Event(), asyncio.Event()
    inferring, infer_release = asyncio.Event(), asyncio.Event()
    flow, server, _github, worker, _agent = remote_flow
    server.settings.worker_heartbeat_interval = .02
    prepare = AsyncMock(wraps=server.coordinator.reads.task_content)
    monkeypatch.setattr(server.coordinator.reads, "task_content", prepare)
    sign = server.coordinator._assignment_secret

    async def delayed_sign(*args, **kwargs):
        if args[0].kind is JobKind.CODING:
            preparing.set()
            await prepare_release.wait()
        return await sign(*args, **kwargs)

    monkeypatch.setattr(server.coordinator, "_assignment_secret", delayed_sign)

    async def infer(task, **_):
        inferring.set()
        await infer_release.wait()
        return ask.StandaloneAskOutput(request_id=task.request_id, request_digest=task.digest,
                               text="Answer during preparation", adapter_version="codex/v1")

    _patch_standalone_ask(monkeypatch, worker, infer)
    async with connected(server, worker) as (working, serving):
        await asyncio.wait_for(preparing.wait(), 3)
        coding, = [j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.CODING]
        first_coding_heartbeat = store.jobs.get_job(coding.id).heartbeat_at
        inference = store.jobs.enqueue_ask(AskTask(input=request()))
        server.gateway.wake_all()
        await asyncio.wait_for(inferring.wait(), 3)
        first_inference_heartbeat = store.jobs.get_job(inference.id).heartbeat_at
        async with asyncio.timeout(3):
            while (store.jobs.get_job(coding.id).heartbeat_at <= first_coding_heartbeat
                   or store.jobs.get_job(inference.id).heartbeat_at <= first_inference_heartbeat):
                await asyncio.sleep(.01)
        infer_release.set()
        await settled(store, inference, JobState.DONE)
        assert not prepare_release.is_set()
        assert store.jobs.get_job(coding.id).dispatch_authorized_at is None
        assert store.jobs.get_job(coding.id).started_at is None
        prepared_count = prepare.await_count
        assert not working.done() and not serving.done()

        prepare_release.set()
        await wait_until(lambda: store.jobs.get_job(coding.id).state is JobState.DONE)
        assert prepare.await_count == prepared_count


async def test_utility_model_settings_apply_to_worker_inference_independently_of_coding_models(
    store, tmp_path, server_runtime, monkeypatch,
):
    from app.domain.models import AgentModelSettings, CodingBackend
    from app.persistence.workers import SettingsStore

    SettingsStore(store.database).update(
        {
            "agy": AgentModelSettings(
                model="gemini-4-neon", effort="high",
                utility_model="gemini-flash", utility_effort=None,
            ),
            "codex": AgentModelSettings(
                model="gpt-6.1-sol", effort="high",
                utility_model="gpt-6-luna", utility_effort="low",
            ),
        },
        expected_revision=0,
    )
    server = server_runtime()
    codex_flow = store.flows.create_flow("owner/repo", 1, 42, coding_agent="codex")
    unpinned_flow = store.flows.create_flow("owner/repo", 2, 42)
    seen: list[tuple[str, str | None, str | None, str | None]] = []

    def make_worker(worker_id: str, allowed: tuple[CodingBackend, ...], *, execute: bool = True) -> WorkerRuntime:
        runtime = WorkerRuntime(worker_fixtures.worker_settings(
            tmp_path / worker_id, worker_id=worker_id, execute=execute,
            allowed_coding_agents=allowed,
        ))
        runtime.initialize()

        async def capture_infer(task, *, coding_agent=None, model=None, effort=None):
            seen.append((worker_id, coding_agent, model, effort))
            backend = coding_agent or runtime.coding_agent.backend
            return ask.StandaloneAskOutput(
                request_id=task.request_id, request_digest=task.digest,
                text="Utility answer", adapter_version=f"{backend}/v1", model=model,
            )

        stub_standalone_ask(monkeypatch, runtime, capture_infer)
        return runtime

    # Multi-agent execute worker (rank-1: agy) follows Flow's codex and falls back to agy when absent.
    multi = make_worker("worker-1", ("agy", "codex"))
    async with connected(server, multi):
        codex_job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=codex_flow.id)
        server.gateway.wake_all()
        await settled(store, codex_job, JobState.DONE)
        unpinned_job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=unpinned_flow.id)
        server.gateway.wake_all()
        await settled(store, unpinned_job, JobState.DONE)
        standalone_job = store.jobs.enqueue_ask(AskTask(input=request()))
        server.gateway.wake_all()
        await settled(store, standalone_job, JobState.DONE)

    assert seen == [
        ("worker-1", "codex", "gpt-6-luna", "low"),
        ("worker-1", "agy", "gemini-flash", None),
        ("worker-1", "agy", "gemini-flash", None),
    ]
    stored_codex = store.jobs.get_job(codex_job.id)
    assert stored_codex is not None
    assert stored_codex.budget.coding_agent == "codex" and stored_codex.budget.backend == "codex/v1"
    assert stored_codex.result_payload["terminal"]["result"]["output"]["model"] == "gpt-6-luna"

    # With both fresh workers ready (worker-a sorts before worker-b by worker_id), codex Flow prefers worker-b.
    seen.clear()
    fallback_only = make_worker("worker-a", ("agy", "amp"))
    infer_only = make_worker("worker-b", ("agy", "codex"), execute=False)
    async with connected(server, fallback_only), connected(server, infer_only):
        await wait_until(lambda: len([w for w in store.workers.list_workers() if w.inference is not None]) == 2)
        preferred_job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=codex_flow.id)
        server.gateway.wake_all()
        await settled(store, preferred_job, JobState.DONE)
    assert seen == [("worker-b", "codex", "gpt-6-luna", "low")]
    workers_by_id = {w.worker_id: w for w in store.workers.list_workers()}
    assert (not workers_by_id["worker-b"].execute
            and workers_by_id["worker-b"].coding_agent == "agy"
            and workers_by_id["worker-b"].allowed_coding_agents == ["agy", "codex"])

    # When only worker-a (lacking codex) is ready, it falls back to its rank-1 backend (agy).
    seen.clear()
    async with connected(server, fallback_only):
        await wait_until(lambda: [w.worker_id for w in store.workers.list_workers() if w.inference is not None] == ["worker-a"])
        fallback_job = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=codex_flow.id)
        server.gateway.wake_all()
        await settled(store, fallback_job, JobState.DONE)
    assert seen == [("worker-a", "agy", "gemini-flash", None)]


@pytest.mark.parametrize("with_flow", [True, False])
def test_only_current_assignment_can_authorize_standalone_ask_once(store, with_flow):
    from tests.workspace_fixtures import register_worker

    register_worker(store, "worker-a", epoch="epoch")
    assert store.workers.worker_ready(
        "worker-a", "epoch", ask.InferenceCapability(adapter_version="codex/v1"),
    )
    flow_id = store.flows.create_flow("owner/repo", 77, 42).id if with_flow else None
    queued = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow_id)
    claimed = required(JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch", execute=False, blocked_flows=frozenset()))
    authorize = store.assignments.authorize_dispatch
    assert authorize(queued.id, "worker-b", "token", "epoch") is None
    assert authorize(queued.id, "worker-a", "other", "epoch") is None
    assert authorize(queued.id, "worker-a", "token", "old") is None
    assert store.jobs.get_job(queued.id) == claimed

    authorized = required(authorize(queued.id, "worker-a", "token", "epoch"))
    assert authorized.attempt == 1 and authorized.dispatch_authorized_at is not None
    assert authorized.lease_expires_at >= claimed.lease_expires_at
    assert authorize(queued.id, "worker-a", "token", "epoch") is None
    assert store.jobs.get_job(queued.id) == authorized


def test_disconnect_before_dispatch_preserves_inference_budget_and_worker_eligibility(store):
    from tests.workspace_fixtures import register_worker

    register_worker(store, "worker-a", epoch="epoch")
    assert store.workers.worker_ready(
        "worker-a", "epoch", ask.InferenceCapability(adapter_version="codex/v1"),
    )
    queued = store.jobs.enqueue_ask(AskTask(input=request()))
    claimed = required(JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch", execute=False, blocked_flows=frozenset()))
    store.workers.worker_disconnected("worker-a", connection_epoch="epoch")
    assert store.assignments.authorize_dispatch(claimed.id, "worker-a", "token", "epoch") is None
    restored = required(store.jobs.get_job(queued.id))
    assert restored.state is JobState.QUEUED and restored.attempt == 1
    assert not restored.budget.failures


def test_assign_standalone_ask_locks_once_and_skips_cancelled_candidate(store, monkeypatch):
    from app.persistence.database import Database
    from app.persistence.jobs import JobStore
    from tests.workspace_fixtures import register_worker

    register_worker(store, "worker-a", epoch="epoch")
    assert store.workers.worker_ready(
        "worker-a", "epoch", ask.InferenceCapability(adapter_version="codex/v1"),
    )
    flow = store.flows.create_flow("owner/repo", 77, 42)
    infer = store.jobs.enqueue_ask(AskTask(input=request()), flow_id=flow.id)

    counts = {"lock_workflow": 0, "lock_job": 0, "get_job": 0, "worker_owner_reads": 0}
    for cls, name in ((Database, "lock_workflow"), (Database, "lock_job"), (JobStore, "get_job")):
        original = getattr(cls, name)

        def counted(self, *args, _orig=original, _key=name, **kwargs):
            counts[_key] += 1
            return _orig(self, *args, **kwargs)

        monkeypatch.setattr(cls, name, counted)

    original_one = Database.one

    def counted_one(self, query, *args, **kwargs):
        if isinstance(query, str) and "FROM flows WHERE id=%s FOR NO KEY UPDATE" in query:
            counts["lock_workflow"] += 1
        if isinstance(query, str) and "FROM workers WHERE worker_id=%s AND repository IS NULL" in query:
            counts["worker_owner_reads"] += 1
        return original_one(self, query, *args, **kwargs)

    monkeypatch.setattr(Database, "one", counted_one)

    claimed = JobSchedulingService(store.database).assign_job("worker-a", "token-infer", "epoch", execute=False, blocked_flows=frozenset())
    assert claimed is not None and claimed.id == infer.id and claimed.state is JobState.RUNNING
    assert counts == {"lock_workflow": 1, "lock_job": 1, "get_job": 0, "worker_owner_reads": 0}


@pytest.mark.parametrize("late_us", [0, 1])
def test_queue_delay_does_not_reduce_execution_timeout(store, monkeypatch, late_us):
    from app.persistence.assignments import AssignmentStore
    from tests.workspace_fixtures import register_worker

    register_worker(store, "worker-a", epoch="epoch")
    assert store.workers.worker_ready(
        "worker-a", "epoch", ask.InferenceCapability(adapter_version="codex/v1"),
    )
    job = store.jobs.enqueue_ask(AskTask(input=request()))
    deadline = store.now() + timedelta(seconds=request().timeout_seconds)
    now = store.now()
    monkeypatch.setattr(store.database, "_clock", lambda: now)
    original = AssignmentStore.claim_job

    def delayed_claim(self, *args, **kwargs):
        nonlocal now
        now = deadline + timedelta(microseconds=late_us)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(AssignmentStore, "claim_job", delayed_claim)
    scheduler = JobSchedulingService(store.database)
    claimed = required(scheduler.assign_job("worker-a", "late", "epoch", execute=False, blocked_flows=frozenset()))
    assert claimed.attempt == 1 and claimed.lease_expires_at == now + store.database.lease_duration
    sent = required(store.assignments.authorize_dispatch(job.id, "worker-a", "late", "epoch"))
    assert sent.attempt == claimed.attempt
    assert AskTask.from_job(sent).invocation_input(sent).timeout_seconds == request().timeout_seconds
