"""Exercise live history through the coding MCP and the original worker's native rollout."""

import asyncio
import json
import sys
from contextlib import AsyncExitStack

import httpx
import pytest

from app.contracts.conversation import ConversationFailure
from app.controler.workflow.service import ControlService
from app.domain.models import JobState
from app.worker.agents.codex import CodexAgent
from app.worker.runtime import WorkerRuntime
from tests.async_helpers import managed_tasks
from tests.fakes import queue_pair
from tests.flow_fixtures import publish_history_page
from tests.test_conversation_history import SESSION, import_attempt, message, response_item, rollout
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import call_mcp, run_worker, serve_socket, worker_settings


@pytest.mark.parametrize("separate", [True, False], ids=["two-workers", "same-worker"])
async def test_first_turn_requires_published_history(store, remote_flow, tmp_path, coding_seed, monkeypatch, separate):
    target, server, _, worker, agent = remote_flow
    cli = tmp_path / "test-codex"
    cli.write_text(f"""#!{sys.executable}
import json, sys, time
from pathlib import Path
root = Path(__file__).parent
def wait(name):
    while not (root / name).exists():
        time.sleep(0.01)
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
def send(**msg):
    print(json.dumps(msg), flush=True)
read("initialize"); send(id=1, result={{}})
read("initialized")
read("thread/start")
print('{{"id":2,"result":{{"thread":{{"id":"', end='', flush=True)
(root / 'running').touch()
wait('announce')
print('{SESSION}"}}}}}}', flush=True)
read("turn/start"); send(id=3, result={{"turn": {{"id": "t"}}}})
wait('release')
answer = json.dumps(dict(summary='done', addressed=[], deferred=[], finish=dict(message='Ready', notify=[(root / 'release').read_text()])))
send(method="item/completed", params={{"threadId": "{SESSION}", "turnId": "t",
     "item": {{"type": "agentMessage", "text": answer, "phase": "final_answer"}}}})
send(method="turn/completed", params={{"threadId": "{SESSION}", "turn": {{"id": "t", "status": "completed"}}}})
assert not sys.stdin.read()
""")
    cli.chmod(0o700)
    monkeypatch.setattr("app.worker.agents.codex.CODEX_BIN", str(cli))
    driver = CodexAgent(trusted_host=True)
    start = agent.start
    contexts = asyncio.Queue()

    async def run(task, cwd, *, context, **kwargs):
        if not context or not context.github:
            return await start(task, cwd, context=context, **kwargs)
        await contexts.put(context)
        if not (tmp_path / "running").exists():
            return await driver.start(task, cwd, context=context, **kwargs)
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", run)
    async with AsyncExitStack() as stack:
        if separate:
            socket, conn = queue_pair(worker.worker_id)
            link = AsyncExitStack()
            await stack.enter_async_context(link)
            await link.enter_async_context(managed_tasks(serve_socket(server, socket), run_worker(worker, conn)))
        else:
            await stack.enter_async_context(remote_connection(server, worker))
        original = await asyncio.wait_for(contexts.get(), 10)
        await wait_until((tmp_path / "running").exists)
        job = store.jobs.lifecycle_job(target.id)
        assert job.started_at and not job.observed_session_id
        if separate:
            store.workers.drain(worker.worker_id, True)
            root = tmp_path / "caller"
            coding_seed(tmp_path / "second", root, "remote")
            monkeypatch.setenv("CODEX_HOME", str(tmp_path / "other-home"))
            caller = WorkerRuntime(worker_settings(root, worker_id="worker-2"))
            caller.root_lock.acquire()
            stack.callback(caller.root_lock.release)
            caller.initialize()
            monkeypatch.setattr(caller._agents["codex"], "start", run)
            await stack.enter_async_context(remote_connection(server, caller))
        other = ControlService(database=store.database).flow_service.create_flow(
            "owner/repo", 9, 42, base_branch="trunk", priority=target.priority,
        )
        context = await asyncio.wait_for(contexts.get(), 10)
        assert (store.flows.get_flow_execution(other.id).worker_id != worker.worker_id) == separate
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False))
        echoed = original.mcp_token.get_secret_value()

        async def read(**kwargs):
            return await call_mcp(
                client, context, "read_flow_history", flow_id=target.id, hidden=(echoed, "secret", SESSION), **kwargs,
            )

        def activity():
            return (
                store.database.all("SELECT id,kind,assignment_token FROM jobs ORDER BY id"),
                store.database.scalar("SELECT count(*) FROM flows"),
                store.database.scalar("SELECT count(*) FROM console_activity WHERE source='agent_task'"),
            )

        before = activity()
        assert (await read())["status"] == "no_session"
        if separate:
            # Discover the session while disconnected. Only authorization on the new
            # connection may make it visible, and the agent must not start twice.
            await link.aclose()
        (tmp_path / "announce").touch()
        if separate:
            await wait_until(lambda: worker.executions[target.id].context.observed_session_id == SESSION)
            assert store.jobs.get_job(job.id).observed_session_id is None
            await stack.enter_async_context(remote_connection(server, worker))
        await wait_until(lambda: store.jobs.get_job(job.id).observed_session_id == SESSION)
        assert (await read())["status"] == "history_unavailable"
        escaped = f"\\u{ord(echoed[0]):04x}{echoed[1:]}"
        path = rollout(tmp_path / "codex", [
            message("user", f'Check export "{escaped}"'), message("developer", "secret"), message("system", "secret"),
            message("assistant", f"正在检查令牌{echoed}的请求头"),
            response_item("function_call", name="secret", arguments="secret", call_id="secret"),
        ])
        await import_attempt(worker, path, target.required_attempt_id, flow_id=target.id)
        assert (await read(limit=2))["status"] == "history_unavailable"
        with pytest.raises(ConversationFailure, match="no_session"):
            await anext(server.conversations.iter_items(target.required_attempt_id))
        assert activity() == before
        assert store.attempts.get_current_attempt(target).codex_session_id is None
        assert store.jobs.get_job(job.id).state == JobState.RUNNING
        (tmp_path / "release").write_text(f"flow:{other.id}")
        await wait_until(lambda: store.jobs.get_job(job.id).result_applied_at is not None)
        assert store.jobs.get_job(job.id).state == JobState.DONE
        assert store.attempts.get_current_attempt(target).codex_session_id == SESSION
        assert (await read())["status"] == "history_unavailable"
        await publish_history_page(store, server, target.id)
        first = await read(limit=2)
        text, tool = first["items"]
        assert text == {
            "kind": "message", "role": "assistant", "text": "正在检查令牌[REDACTED]的请求头", "truncated": False,
        }
        assert tool["status"] == "not_complete"
        if separate:
            assert (await read(cursor=first["older_cursor"]))["items"][0]["text"] == 'Check export "[REDACTED]"'
            cursor = first["next_cursor"]
            with path.open("a") as file:
                file.write(json.dumps(response_item("function_call_output", call_id="secret", output="secret")))
                file.flush()
                idle = await read(cursor=cursor)
                assert idle["status"] == "no_updates" and not idle["items"] and idle["next_cursor"] == cursor
                file.write("\n" + json.dumps(message("assistant", "Checked")) + "\n")
            await import_attempt(worker, path, target.required_attempt_id, flow_id=target.id)
            assert (await read(cursor=cursor))["status"] == "no_updates"
            await publish_history_page(store, server, target.id)
            delta = await read(cursor=cursor, limit=1)
            assert delta["items"] == [{**tool, "status": "completed"}] and delta["has_more"]
        # Reread after the target has discarded all per-execution credentials.
        assert text in (await read())["items"]
        if echoed not in path.read_text():
            pytest.fail("The original rollout was modified")
        assert contexts.empty()
        # Explicit delivery to the live reader must queue without interrupting its MCP session.
        server.notifications.sweep()
        server.notifications.sweep()
        reply, = [j for j in store.jobs.list_jobs(other.id) if (j.payload or {}).get("awaiting_turn")]
        assert reply.payload["notification_members"][0]["turn"]["source"] == f"flow:{target.id}"
        assert "Ready" in reply.payload["instruction"]
        if separate:
            assert (await read(cursor=delta["next_cursor"]))["items"][0]["text"] == "Checked"
            path.unlink()
            assert (await read(cursor=delta["next_cursor"]))["items"][0]["text"] == "Checked"
            shortened = rollout(tmp_path / "codex", [message("assistant", "shorter")])
            await import_attempt(worker, shortened, target.required_attempt_id, flow_id=target.id)
            # Changing the Worker file alone cannot invalidate the committed archive.
            assert (await read(cursor=delta["next_cursor"]))["items"][0]["text"] == "Checked"


def test_session_observation_is_fenced_and_idempotent(store, prepared_initial):
    from tests.test_conversation_e2e import OTHER_SESSION

    _, _, _, request, _ = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    observe = store.assignments.observe_session
    for identity in [("other", "token", "epoch"), ("worker-a", "expired", "epoch"), ("worker-a", "token", "old")]:
        observe(job.id, *identity, OTHER_SESSION)
    assert store.jobs.get_job(job.id) == job
    for sid in (SESSION, SESSION, OTHER_SESSION):
        observe(job.id, "worker-a", "token", "epoch", sid)
    assert store.jobs.get_job(job.id) == job.model_copy(update={"observed_session_id": SESSION})


@pytest.mark.parametrize("outcome", ["late", "conflict", "missing", "failure"])
async def test_session_confirmation_and_terminal_replay(store, prepared_initial, outcome):
    from tests.test_conversation_e2e import OTHER_SESSION
    from tests.test_coordinator import accept_result

    flow, subject, github, request, result = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    observe = store.assignments.observe_session
    if outcome != "late":
        observe(job.id, "worker-a", "token", "epoch", SESSION)
    result.session_id = {"conflict": OTHER_SESSION, "missing": None}.get(outcome, SESSION)
    if outcome == "failure":
        result.exit_code = 1
    assert accept_result(subject, job, result) == "pending"
    if outcome == "late":
        observe(job.id, "worker-a", "token", "epoch", OTHER_SESSION)
        assert store.jobs.get_job(job.id).observed_session_id is None
    state = await subject.results.apply(job.id)
    assert state == (JobState.DONE if outcome == "late" else JobState.FAILED)
    assert accept_result(subject, job, result) == "applied"
    assert bool(github.opened) == (outcome == "late")
    expected = SESSION if outcome in ("failure", "late") else None
    assert store.attempts.get_current_attempt(flow).codex_session_id == expected


@pytest.mark.parametrize("race", ["stop", "removed", "error"])
async def test_history_revoked_while_waiting_to_send(store, prepared_initial, server_runtime, monkeypatch, race):
    from app.contracts.protocol.common import ExecutionIdentity, call_header
    from app.contracts.protocol.messages import parse_server_message
    from app.contracts.protocol.tools import FlowHistoryCall, FlowHistoryPage, FlowHistoryQuery
    from tests.wire import worker_message
    from tests.worker_fixtures import bind_recovered_job, server_callbacks

    flow, _, _, request, _ = prepared_initial
    runtime = server_runtime()
    worker = server_callbacks(runtime, "worker-a", "epoch")
    job = store.jobs.get_job(request.arguments.job_id)
    entry = bind_recovered_job(worker, job)
    routes = runtime.create_flow_callbacks(worker)
    call = FlowHistoryCall(
        **call_header(), method="flow.read_flow_history",
        arguments=ExecutionIdentity(job_id=job.id, assignment_token=job.assignment_token),
        query=FlowHistoryQuery(flow_id=flow.id),
    )
    ready = asyncio.Event()

    async def read(*args):
        ready.set()
        if race == "error":
            raise ConversationFailure("cursor_invalid")
        return FlowHistoryPage(status="ok", attempt_id=job.attempt_id)

    monkeypatch.setattr(runtime.tools, "read_flow_history", read)
    # Another write holds the session lock after the read has authorized its page.
    async with managed_tasks() as tasks, asyncio.timeout(3):
        async with worker.session._send_lock:
            reply = tasks.spawn(routes.on_history(call, worker_message(call, epoch="epoch")))
            await ready.wait()
            if race == "removed":
                worker.dispatch.remove(entry.flow_id, entry)
            else:
                with store.transaction() as tx:
                    tx.lock_workflow(flow.id)
                    tx.stops.request(flow.id)
        await reply
    sent = worker.session._transport.sent
    result, = parse_server_message(sent.get_nowait()).payload
    assert result.reply_to == call.message_id and result.page is None and sent.empty()
    assert result.error == ("cursor_invalid" if race == "error" else "inactive coding assignment")


async def test_explicit_history_grant_does_not_grant_fork(store, prepared_initial, server_runtime, monkeypatch):
    from unittest.mock import Mock

    from app.contracts.conversation import HistoryItem, HistoryPage
    from app.contracts.protocol.common import ExecutionIdentity
    from app.contracts.protocol.tools import FlowHistoryQuery, ForkFlow
    from app.controler.workers.flow.service import FlowToolRejected
    from app.controler.workflow.job_scheduling import JobSchedulingService
    from app.domain.models import JobKind
    from tests.flow_fixtures import enqueue_job
    from tests.test_flow_search import flow_route
    from tests.workspace_fixtures import register_worker

    caller, _, _, request, _ = prepared_initial
    identity = ExecutionIdentity(job_id=request.arguments.job_id, assignment_token="token")
    target = store.flows.create_flow("other/repo", 9, 42)
    register_worker(store, "worker-b", repo=target.repo, epoch="epoch")
    enqueue_job(store, target.id, JobKind.INITIAL)
    job = JobSchedulingService(store.database).assign_job("worker-b", "other", "epoch")
    assert job.flow_id == target.id
    attempt = store.attempts.get_current_attempt(target)
    attempt.codex_session_id = SESSION
    store.attempts.update_attempt(attempt)
    archive = Mock(version=1, attempt_id=attempt.id)
    archive.page.return_value = HistoryPage(session_id=SESSION, next_cursor="1", items=[
        HistoryItem(id=f"{SESSION}:1", role="user", kind="message", content={"text": "published"}),
    ])

    async def read(runtime, cursor=None):
        query = FlowHistoryQuery(flow_id=target.id, cursor=cursor)
        return await runtime.tools.read_flow_history(query.to_call(identity), runtime.conversations, "worker-a", "epoch")

    private = server_runtime()
    with pytest.raises(FlowToolRejected, match="source_unavailable"):
        await read(private)
    monkeypatch.setenv("AGENTFLOW_FLOW_READ_RULES",
                       f'[{{"caller_flow_id":{caller.id},"target_flow_ids":[{target.id}]}}]')
    shared = server_runtime()
    monkeypatch.setattr(shared.conversations.activity, "archived_history", Mock(return_value=archive))
    page = await read(shared)
    assert page.next_cursor and page.items[0].text == "published"
    call = flow_route(store, shared, identity.job_id)
    assert (await call(command=ForkFlow(flow_id=target.id))).error == "fork_source_unavailable"
    # A saved cursor cannot reopen the target after the controller drops the grant.
    with pytest.raises(FlowToolRejected, match="source_unavailable"):
        await read(private, page.next_cursor)


async def test_history_requires_live_caller_and_pinned_target(store, prepared_initial, server_runtime, monkeypatch):
    from unittest.mock import AsyncMock, Mock

    from app.contracts.conversation import HistoryPage
    from app.contracts.protocol.common import ExecutionIdentity, call_header
    from app.contracts.protocol.tools import FlowHistoryCall, FlowHistoryQuery
    from app.controler.workers.flow.service import FlowToolRejected

    flow, _, _, request, _ = prepared_initial
    runtime = server_runtime()
    service = runtime.conversations

    async def read(target, *, token="token", cursor=None):
        call = FlowHistoryCall(
            **call_header(), method="flow.read_flow_history",
            arguments=ExecutionIdentity(job_id=request.arguments.job_id, assignment_token=token),
            query=FlowHistoryQuery(flow_id=target, cursor=cursor),
        )
        return await runtime.tools.read_flow_history(call, service, "worker-a", "epoch")

    attempt = store.attempts.get_current_attempt(flow)
    attempt.codex_session_id = SESSION
    store.attempts.update_attempt(attempt)
    broker = AsyncMock(side_effect=AssertionError("unexpected Worker query"))
    monkeypatch.setattr(service.broker, "query", broker)
    assert (await read(flow.id)).status == "history_unavailable"
    page = HistoryPage(session_id=SESSION, next_cursor="1")
    archive = Mock(version=1, attempt_id=attempt.id)
    archive.page.return_value = page
    monkeypatch.setattr(service.activity, "archived_history", Mock(return_value=archive))
    for target in [store.flows.create_flow("other/repo", 9, 42), store.flows.create_flow(flow.repo, 10, 99)]:
        with pytest.raises(FlowToolRejected, match="source_unavailable"):
            await read(target.id)
    with pytest.raises(FlowToolRejected, match="inactive"):
        await read(flow.id, token="old")
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        await read(flow.id, cursor="forged")
    broker.assert_not_awaited()
    cursor = (await read(flow.id)).next_cursor
    attempt.session_generation += 1
    store.attempts.update_attempt(attempt)
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        await read(flow.id, cursor=cursor)
    archive.page.assert_called_once()
    broker.assert_not_awaited()

    # A changed source invalidates both an in-flight page and a failed archive read.
    for offline in (False, True):
        def change_source(*_, offline=offline):
            attempt.session_generation += 1
            store.attempts.update_attempt(attempt)
            if offline:
                raise ConversationFailure("history_unavailable")
            return page

        archive.page.side_effect = change_source
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            await read(flow.id)

    def stop_during_read(*_):
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            tx.stops.request(flow.id)
        return page

    archive.page.side_effect = stop_during_read
    with pytest.raises(FlowToolRejected, match="inactive"):
        await read(flow.id)
