"""Unified job delivery keeps inference cancellation independent from coding."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from app.communication.inprocess import in_process_transport_pair
from app.contracts.protocol import (
    ExecuteRequest,
    ExecutionIdentity,
    Heartbeat,
    InferenceRequest,
    InferenceResult,
    PayloadValidationError,
    ProtocolError,
    Register,
    Registered,
    Started,
    ValidationErrorResult,
    WorkerMessage,
    call_header,
    message_header,
    parse_server_message,
    result_header,
)
from app.controler.workers.transport import serve_worker
from app.controler.workflow.inference import InferencePending, JobInference
from app.domain.inference_models import (
    LOCAL_BUB_WORKER_ID,
    InferenceCapability,
    InferenceMessage,
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import CodingExecutionResult, JobKind, JobState, utcnow
from app.github import Batch, GitHubError, GitHubErrorKind
from app.github import repositories as repo_api
from app.persistence.records import required
from app.worker.bub import BubCodingAgent
from app.worker.codex import CodexAgent
from app.worker.config import WorkerSettings
from app.worker.execution.lifecycle import WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from tests.flow_fixtures import enqueue_job
from tests.test_remote_e2e import QueueConnection, QueueSocket
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_worker_client import assignment_message, registered_message
from tests.test_worker_session import _assignment
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import NamingInference, inventory, run_worker

pytestmark = pytest.mark.usefixtures("recording_resources")


def request():
    return InferenceTask(messages=[InferenceMessage(role="user", content="Summarize supplied facts")],
                         timeout_seconds=10)


async def settled(store, job, state):
    async with asyncio.timeout(3):
        while store.jobs.get_job(job.id).state != state:
            await asyncio.sleep(.01)


@asynccontextmanager
async def connected(server, worker):
    outgoing, incoming = asyncio.Queue(), asyncio.Queue()
    worker_id = worker.settings.worker_id
    serving = asyncio.create_task(serve_worker(QueueSocket(outgoing, incoming, worker_id),
        worker_tokens={worker_id: "worker-secret"}, serve=server.serve_worker_session))
    working = asyncio.create_task(run_worker(worker, QueueConnection(outgoing, incoming)))
    try:
        yield working, serving
    finally:
        working.cancel()
        serving.cancel()
        await asyncio.gather(working, serving, return_exceptions=True)
        await asyncio.gather(*(execution.shutdown() for execution in worker.executions.values()))


async def test_pending_ask_result_honors_retry_after_and_resumes_coding(store, remote_flow, monkeypatch):
    flow, server, _github, worker, _agent = remote_flow
    fetch_ref = repo_api.fetch_ref
    limited = AsyncMock(side_effect=GitHubError(
        GitHubErrorKind.RATE_LIMITED, "get_ref", status_code=429, retry_after="600",
    ))
    monkeypatch.setattr(repo_api, "fetch_ref", limited)
    outgoing, incoming = asyncio.Queue(), asyncio.Queue()
    worker_id = worker.settings.worker_id
    serving = asyncio.create_task(serve_worker(QueueSocket(outgoing, incoming, worker_id),
        worker_tokens={worker_id: "worker-secret"}, serve=server.serve_worker_session))
    working = asyncio.create_task(run_worker(worker, QueueConnection(outgoing, incoming)))
    try:
        await wait_until(lambda: any(job.kind is JobKind.ASK and job.verify_next_at is not None
                                     for job in store.jobs.list_jobs(flow.id)))
    finally:
        working.cancel()
        serving.cancel()
        await asyncio.gather(working, serving, return_exceptions=True)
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


async def test_pending_inference_result_keeps_worker_connected(store, remote_flow, monkeypatch):
    from app.contracts.result_models import ResultPending

    flow, server, _github, worker, _agent = remote_flow
    infer_job = store.inference.enqueue_inference(request(), flow_id=flow.id)
    apply_result = server.results.apply
    deferred = False

    async def defer_once(job_id: int):
        nonlocal deferred
        if job_id == infer_job.id and not deferred:
            deferred = True
            raise ResultPending("deferred inference verification")
        return await apply_result(job_id)

    monkeypatch.setattr(server.results, "apply", defer_once)
    async with connected(server, worker) as (working, serving):
        await wait_until(lambda: deferred and store.jobs.get_job(infer_job.id).result_received_at is not None)
        assert store.jobs.get_job(infer_job.id).result_applied_at is None
        assert not working.done() and not serving.done()
        await server.results.recover_pending_results()
        assert store.jobs.get_job(infer_job.id).state is JobState.DONE
        assert not working.done() and not serving.done()


async def test_inference_cleanup_keeps_its_slot_without_blocking_coding(store, remote_flow, monkeypatch):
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

    class Inference:
        def inference_capability(self):
            return InferenceCapability(adapter_version="codex/v1")

        async def infer(self, task, *, coding_agent=None, model=None, effort=None):
            if task.output_schema is not None:
                return await NamingInference().infer(task, coding_agent=coding_agent)
            infer_entered.set()
            try:
                await infer_release.wait()
                return InferenceOutput(request_id=task.request_id, request_digest=task.digest,
                                       text="Summary", adapter_version="codex/v1")
            finally:
                infer_cleaning.set()
                await cleanup_release.wait()
                infer_closed.set()

    inference = Inference()
    monkeypatch.setattr(worker, "infer", inference.infer)
    monkeypatch.setattr(worker, "inference_capability", inference.inference_capability)
    async with connected(server, worker) as (working, serving):
        try:
            await asyncio.wait_for(coding_entered.wait(), 3)
            coding, = [j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.CODING]
            inference = store.inference.enqueue_inference(request())
            server.gateway.wake_all()
            await asyncio.wait_for(infer_entered.wait(), 3)
            clock = utcnow() + timedelta(seconds=20)
            store.database._clock = lambda: clock
            monkeypatch.setattr(server.database, "_clock", lambda: clock)
            server.gateway.wake_all()
            await asyncio.wait_for(infer_cleaning.wait(), 3)
            # Slow provider cleanup must not block coding results on the same session.
            coding_release.set()
            await wait_until(lambda: store.jobs.get_job(coding.id).state is JobState.DONE)
            assert store.jobs.get_job(inference.id).state is JobState.RUNNING
            assert store.workers.list_workers()[0].current_inference_job_id == inference.id
            assert not infer_closed.is_set()
            cleanup_release.set()
            await settled(store, inference, JobState.FAILED)
            assert infer_closed.is_set()
            assert store.workers.list_workers()[0].current_inference_job_id != inference.id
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

    class Remote:
        def inference_capability(self):
            return InferenceCapability(adapter_version="codex/v1")

        async def infer(self, task, *, coding_agent=None, model=None, effort=None):
            return InferenceOutput(request_id=task.request_id, request_digest=task.digest,
                                   text="Remote answer", adapter_version="codex/v1")

    server = server_runtime(settings={"judge_model": "openai:test", "judge_api_key": "fake"})
    monkeypatch.setattr(BubCodingAgent, "_run", local_completion)
    monkeypatch.setattr(type(server.github), "fetch_installations", AsyncMock(return_value=Batch()))
    worker = WorkerRuntime(WorkerSettings(
        worker_id="worker-1", worker_token="worker-secret", serve_ws_url="wss://unused",
        worker_root=tmp_path / "worker", execute=False,
    ))
    inference = Remote()
    monkeypatch.setattr(worker, "infer", inference.infer)
    monkeypatch.setattr(worker, "inference_capability", inference.inference_capability)
    server.startup()
    flow = store.flows.create_flow("owner/repo", 7, 42) if flow_bound else None
    flow_id = flow.id if flow is not None else None
    caller = JobInference(store.database, flow_id=flow_id)
    local_task, remote_task = request(), request()
    try:
        async with connected(server, worker):
            async with asyncio.timeout(3):
                while len([w for w in store.workers.list_workers() if w.inference is not None]) != 2:
                    await asyncio.sleep(.01)
            with pytest.raises(InferencePending) as pending:
                await caller.infer(local_task)
            local = store.jobs.get_job(pending.value.job_id)
            await asyncio.wait_for(entered.wait(), 3)
            assert store.jobs.get_job(local.id).assigned_worker_id == LOCAL_BUB_WORKER_ID
            if flow is not None:
                # A text call referenced as the title job must still have no naming side effect.
                with store.connection() as connection:
                    connection.execute("UPDATE flows SET title_job_id=%s WHERE id=%s", (local.id, flow.id))
            with pytest.raises(InferencePending) as pending:
                await caller.infer(remote_task)
            remote = store.jobs.get_job(pending.value.job_id)
            await settled(store, remote, JobState.DONE)
            assert store.jobs.get_job(remote.id).assigned_worker_id == "worker-1"
            release.set()
            await settled(store, local, JobState.DONE)
            assert local.flow_id == remote.flow_id == flow_id
            with store.database.connection() as connection:
                assert connection.execute("SELECT count(*) AS n FROM flow_executions").fetchone()["n"] == 0
            assert {w.worker_id: w.execute for w in store.workers.list_workers()} == {
                LOCAL_BUB_WORKER_ID: False, "worker-1": False,
            }
            assert not worker.settings.worker_root.exists()
    finally:
        await server.shutdown()
    # A recreated caller reads saved answers with both workers gone, without a new attempt.
    recovered = JobInference(store.database, flow_id=flow_id)
    answer = await recovered.infer(local_task)
    assert (answer.text, answer.model, answer.adapter_version) == ("Local answer", "openai:test", "bub-0.4.1/v1")
    assert (await recovered.infer(remote_task)).text == "Remote answer"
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
            with pytest.raises(WorkerProtocolError, match="unregistered message route"):
                await worker.run(peer)

        tasks.create_task(serve())
        register = Register.model_validate_json(await host.receive_text())
        assert register.worker_id == "inference-2" and register.inference.adapter_version == agent.adapter_version
        assert not register.execute and register.coding_agent is None
        await host.send_text(registered_message().model_dump_json())
        await host.send_text(assignment_message(_assignment()).model_dump_json())
    assert not list(tmp_path.iterdir())


async def test_inference_only_does_not_grant_full_host_access(monkeypatch):
    # Injecting a CLI into an embedded worker must not bypass its normal startup guards.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", "postgresql://private")
    monkeypatch.setenv("AGENTFLOW_TRUSTED_HOST_EXECUTION", "true")
    settings = WorkerSettings(worker_id="local", serve_ws_url=None, execute=False)
    agent = CodexAgent(trusted_host=True)
    with pytest.raises(ValueError, match="requires trusted-host"):
        WorkerRuntime(settings, agent=agent)
    worker = WorkerRuntime(WorkerSettings(worker_id="local", serve_ws_url=None, execute=False,
                                          trusted_host_execution=True, execution_isolation="container"), agent=agent)
    with pytest.raises(RuntimeError, match="control-plane secrets"):
        await worker.infer(request())


async def test_blocked_flow_keeps_inference_queued_and_leaves_slot_available(store, server_runtime):
    from app.communication.dispatch import Dispatcher
    from tests.worker_fixtures import server_callbacks

    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-a", "epoch")
    callbacks.register.inference = InferenceCapability(adapter_version="codex/v1")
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
    callbacks.dispatch.add(coding.model_copy(update={"assignment_token": "coding-token"}))
    queued = store.inference.enqueue_inference(request(), flow_id=flow.id)
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.inference_slot.current is None
    assert store.jobs.get_job(queued.id).state is JobState.QUEUED
    assert not callbacks._send.await_args_list

    # The blocked call can use another connected worker, even if A ranks first.
    peer = server_callbacks(runtime, "worker-b", "peer")
    peer.register.inference = callbacks.register.inference
    peer._send = AsyncMock(return_value=True)
    peer.session.send = AsyncMock(return_value=True)
    peer.blocked_inference_flows = runtime.blocked_inference_flows
    runtime.worker_sessions.update(dict.fromkeys((callbacks, peer)))
    peer.bind(Dispatcher())
    peer.on_published()
    await peer.on_opened()
    await peer.poll()
    assert peer.inference_slot.current.id == queued.id

    queued = store.inference.enqueue_inference(request(), flow_id=flow.id)
    other = store.inference.enqueue_inference(request())
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.inference_slot.current.id == other.id
    assert callbacks._send.await_args.args[0].job_id == other.id

    store.inference.cancel_flow_inference(flow.id)
    await routes.prepare()
    await callbacks.poll()
    assert callbacks.inference_slot.current.id == other.id
    assert store.jobs.get_job(queued.id).state is JobState.FAILED
    assert callbacks._send.await_count == 1
    assert len(callbacks.dispatch.flows[flow.id]) == 1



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
    socket = Mock(headers={"x-flowtool-worker-id": LOCAL_BUB_WORKER_ID,
                           "authorization": "Bearer secret"}, close=AsyncMock(), accept=AsyncMock())
    serve = AsyncMock()
    await serve_worker(socket, worker_tokens={LOCAL_BUB_WORKER_ID: "secret"}, serve=serve)
    socket.close.assert_awaited_once_with(code=1008)
    assert not socket.accept.called and not serve.called


@pytest.mark.parametrize("wrong_token", [False, True])
async def test_completed_inference_heartbeat_skips_renewal_but_dispatches_payload(
    store, wrong_token, server_runtime,
):
    # A queued heartbeat can follow its result, even after another slot starts work.
    outgoing, incoming = asyncio.Queue(), asyncio.Queue()
    flow = store.flows.create_flow("owner/repo", 8, 42)
    from tests.github import RecordingGitHub

    github = RecordingGitHub()
    github.refs = {}
    server = server_runtime(github=github)
    serving = asyncio.create_task(serve_worker(QueueSocket(outgoing, incoming),
        worker_tokens={"worker-1": "worker-secret"}, serve=server.serve_worker_session))

    async def next_call(model):
        async with asyncio.timeout(3):
            while True:
                message = parse_server_message(await incoming.get())
                assert not isinstance(message, ProtocolError)
                for item in message.payload:
                    if isinstance(item, model):
                        return item

    def answer(call):
        return InferenceResult(**result_header(call.message_id), method="worker.infer",
            job_id=call.job_id, assignment_token=call.assignment_token,
            output=InferenceOutput(request_id=call.arguments.request_id,
                request_digest=call.arguments.digest,
                text='{"title":"Implement task","branch_slug":"feat/implement-task"}'
                    if call.arguments.output_schema is not None else "Answer",
                adapter_version="codex/v1"))

    await outgoing.put(Register(**message_header(None), control="register", payload=[],
        worker_id="worker-1", coding_agent="codex", recoveries=[], workspace="b" * 32, repo_workspace_limit=2,
        inventory=inventory(), inventory_complete=True,
        inference=InferenceCapability(adapter_version="codex/v1")).model_dump_json())
    try:
        async with asyncio.timeout(3):
            while not isinstance(registered := parse_server_message(await incoming.get()), Registered):
                pass
        epoch = registered.connection_epoch
        first = store.inference.enqueue_inference(request())
        server.gateway.wake_all()
        first_call = await next_call(InferenceRequest)
        await outgoing.put(WorkerMessage(**message_header(epoch), control=None,
                                         payload=[answer(first_call)]).model_dump_json())
        await settled(store, first, JobState.DONE)

        coding = enqueue_job(store, flow.id, JobKind.INITIAL)
        server.gateway.wake_all()
        call = await next_call(ExecuteRequest)
        await outgoing.put(WorkerMessage(**message_header(epoch), control=None, payload=[
            Started(**call_header(), method="server.execution_started",
                    arguments=ExecutionIdentity(job_id=coding.id,
                        assignment_token=call.arguments.assignment_token)),
        ]).model_dump_json())
        await wait_until(lambda: store.jobs.get_job(coding.id).started_at is not None)

        second = store.inference.enqueue_inference(request())
        server.gateway.wake_all()
        second_call = await next_call(InferenceRequest)
        saved_first = store.jobs.get_job(first.id)
        saved_coding = store.jobs.get_job(coding.id)
        session = server.gateway.get("worker-1").session
        deadline = session.receive_deadline
        saved_inference = store.jobs.get_job(second.id)
        await outgoing.put(Heartbeat(**message_header(epoch), control="heartbeat", payload=[],
            job_id=second.id, assignment_token=second_call.assignment_token).model_dump_json())
        await wait_until(lambda: session.receive_deadline != deadline)
        assert session.receive_deadline > deadline
        assert store.jobs.get_job(second.id).heartbeat_at > saved_inference.heartbeat_at
        assert store.jobs.get_job(coding.id) == saved_coding

        heartbeat = Heartbeat(**message_header(epoch),
            control="heartbeat", job_id=first.id,
            assignment_token="wrong-token" if wrong_token else first_call.assignment_token,
            payload=[answer(second_call)])
        await outgoing.put(heartbeat.model_dump_json())
        if wrong_token:
            await asyncio.wait_for(asyncio.shield(serving), 3)
            assert store.jobs.get_job(second.id).state is JobState.QUEUED
            assert store.workers.list_workers()[0].last_disconnect_reason is not None
        else:
            await settled(store, second, JobState.DONE)
            assert not serving.done()
            assert store.jobs.get_job(first.id) == saved_first
            assert store.jobs.get_job(coding.id) == saved_coding
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)


@pytest.mark.parametrize("defect", ["malformed_reply", "rejected_request"])
async def test_invalid_inference_exchange_fails_its_slot_and_keeps_the_connection(
    store, defect, server_runtime,
):
    # The InferenceRequest's own reply receiver records the failure; without it a malformed
    # answer or a worker rejection would wait for the provider deadline instead.
    outgoing, incoming = asyncio.Queue(), asyncio.Queue()
    server = server_runtime()
    serving = asyncio.create_task(serve_worker(QueueSocket(outgoing, incoming),
        worker_tokens={"worker-1": "worker-secret"}, serve=server.serve_worker_session))
    await outgoing.put(Register(**message_header(None), control="register", payload=[],
        worker_id="worker-1", coding_agent="codex", recoveries=[], workspace="b" * 32, repo_workspace_limit=2,
        inventory=inventory(), inventory_complete=True,
        inference=InferenceCapability(adapter_version="codex/v1")).model_dump_json())
    try:
        async with asyncio.timeout(3):
            while not isinstance(registered := parse_server_message(await incoming.get()), Registered):
                pass
            job = store.inference.enqueue_inference(request())
            server.gateway.wake_all()
            while not isinstance(
                call := next(iter(parse_server_message(await incoming.get()).payload), None),
                InferenceRequest,
            ):
                pass
        item = InferenceResult(**result_header(call.message_id), method="worker.infer",
            job_id=call.job_id, assignment_token=call.assignment_token,
            output=InferenceOutput(request_id=call.arguments.request_id,
                request_digest=call.arguments.digest, text="Answer", adapter_version="codex/v1"),
        ).model_dump(mode="json")
        if defect == "malformed_reply":
            item["output"] = {"text": "missing identity"}
        else:
            item = ValidationErrorResult(**result_header(call.message_id), method=call.method,
                error=PayloadValidationError(code="validation_error",
                                             message="message payload failed validation"),
            ).model_dump(mode="json")
        await outgoing.put(json.dumps(
            {**message_header(registered.connection_epoch), "control": None, "payload": [item]}
        ))
        async with asyncio.timeout(3):
            while not (failures := required(store.jobs.get_job(job.id)).inference.failures):
                await asyncio.sleep(.01)
        assert [failure.code for failure in failures] == ["invalid_response"]
        assert not serving.done()
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)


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

    class Inference:
        def inference_capability(self):
            return InferenceCapability(adapter_version="codex/v1")

        async def infer(self, task, *, coding_agent=None, model=None, effort=None):
            if task.output_schema is not None:
                return await NamingInference().infer(task, coding_agent=coding_agent)
            inferring.set()
            await infer_release.wait()
            return InferenceOutput(request_id=task.request_id, request_digest=task.digest,
                                   text="Answer during preparation", adapter_version="codex/v1")

    inference = Inference()
    monkeypatch.setattr(worker, "infer", inference.infer)
    monkeypatch.setattr(worker, "inference_capability", inference.inference_capability)
    async with connected(server, worker) as (working, serving):
        await asyncio.wait_for(preparing.wait(), 3)
        coding, = [j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.CODING]
        first_coding_heartbeat = store.jobs.get_job(coding.id).heartbeat_at
        inference = store.inference.enqueue_inference(request())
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
    from pydantic import SecretStr

    from app.domain.models import AgentModelSettings, CodingBackend
    from app.persistence.settings import SettingsStore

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
        runtime = WorkerRuntime(WorkerSettings(
            worker_id=worker_id, worker_token=SecretStr("worker-secret"), serve_ws_url="wss://unused",
            worker_root=tmp_path / worker_id, execute=execute, allowed_coding_agents=allowed,
            trusted_host_execution=True, execution_isolation="container",
        ))
        runtime.initialize()

        async def capture_infer(task, *, coding_agent=None, model=None, effort=None):
            seen.append((worker_id, coding_agent, model, effort))
            backend = coding_agent or runtime.coding_agent.backend
            return InferenceOutput(
                request_id=task.request_id, request_digest=task.digest,
                text="Utility answer", adapter_version=f"{backend}/v1", model=model,
            )

        monkeypatch.setattr(runtime, "infer", capture_infer)
        return runtime

    # Multi-agent execute worker (rank-1: agy) follows Flow's codex and falls back to agy when absent.
    multi = make_worker("worker-1", ("agy", "codex"))
    async with connected(server, multi):
        codex_job = store.inference.enqueue_inference(request(), flow_id=codex_flow.id)
        server.gateway.wake_all()
        await settled(store, codex_job, JobState.DONE)
        unpinned_job = store.inference.enqueue_inference(request(), flow_id=unpinned_flow.id)
        server.gateway.wake_all()
        await settled(store, unpinned_job, JobState.DONE)
        standalone_job = store.inference.enqueue_inference(request())
        server.gateway.wake_all()
        await settled(store, standalone_job, JobState.DONE)

    assert seen == [
        ("worker-1", "codex", "gpt-6-luna", "low"),
        ("worker-1", "agy", "gemini-flash", None),
        ("worker-1", "agy", "gemini-flash", None),
    ]
    stored_codex = store.jobs.get_job(codex_job.id)
    assert stored_codex is not None
    assert stored_codex.inference.coding_agent == "codex" and stored_codex.inference.backend == "codex/v1"
    assert stored_codex.result_payload["output"]["model"] == "gpt-6-luna"

    # With both fresh workers ready (worker-a sorts before worker-b by worker_id), codex Flow prefers worker-b.
    seen.clear()
    fallback_only = make_worker("worker-a", ("agy", "amp"))
    infer_only = make_worker("worker-b", ("agy", "codex"), execute=False)
    async with connected(server, fallback_only), connected(server, infer_only):
        await wait_until(lambda: len([w for w in store.workers.list_workers() if w.inference is not None]) == 2)
        preferred_job = store.inference.enqueue_inference(request(), flow_id=codex_flow.id)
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
        fallback_job = store.inference.enqueue_inference(request(), flow_id=codex_flow.id)
        server.gateway.wake_all()
        await settled(store, fallback_job, JobState.DONE)
    assert seen == [("worker-a", "agy", "gemini-flash", None)]
