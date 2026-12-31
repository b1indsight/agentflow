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
from tests.async_helpers import managed_tasks
from tests.fakes import CODEX_HANDSHAKE
from tests.flow_fixtures import publish_history_page, request_stop
from tests.test_conversation_history import SESSION, import_attempt, message, response_item, rollout
from tests.test_remote_e2e import prepare_caller, remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import call_mcp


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
{CODEX_HANDSHAKE}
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
            link = await stack.enter_async_context(AsyncExitStack())
            await link.enter_async_context(remote_connection(server, worker, shutdown=False))
        else:
            await stack.enter_async_context(remote_connection(server, worker))
        original = await asyncio.wait_for(contexts.get(), 10)
        await wait_until((tmp_path / "running").exists)
        job = store.jobs.lifecycle_job(target.id)
        assert job.started_at and "observed_session_id" not in job.model_dump()
        if separate:
            store.workers.drain(worker.worker_id, True)
            root = tmp_path / "caller"
            coding_seed(tmp_path / "second", root, "remote")
            monkeypatch.setenv("CODEX_HOME", str(tmp_path / "other-home"))
            caller = prepare_caller(stack, root, monkeypatch, run)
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
        assert (await read())["status"] == "history_unavailable"
        if separate:
            # Discover the session while disconnected. Only authorization on the new
            # connection may make it visible, and the agent must not start twice.
            await link.aclose()
        from app.worker.state.sessions import attempt_session
        (tmp_path / "announce").touch()
        if separate:
            await wait_until(lambda: attempt_session(worker.settings.worker_root, target.required_attempt_id) == SESSION)
            await stack.enter_async_context(remote_connection(server, worker))
        assert (await read())["status"] == "history_unavailable"
        escaped = f"\\u{ord(echoed[0]):04x}{echoed[1:]}"
        path = rollout(tmp_path / "codex", [
            message("user", f'Check export "{escaped}"'), message("developer", "secret"), message("system", "secret"),
            message("assistant", f"正在检查令牌{echoed}的请求头"),
            response_item("function_call", name="secret", arguments="secret", call_id="secret"),
        ])
        await import_attempt(worker, path, target.required_attempt_id, flow_id=target.id)
        assert (await read(limit=2))["status"] == "history_unavailable"
        with pytest.raises(ConversationFailure, match="history_unavailable"):
            await anext(server.conversations.iter_items(target.required_attempt_id))
        assert activity() == before
        assert store.jobs.get_job(job.id).state == JobState.RUNNING
        (tmp_path / "release").write_text(f"flow:{other.id}")
        await wait_until(lambda: store.jobs.get_job(job.id).result_applied_at is not None)
        assert store.jobs.get_job(job.id).state == JobState.DONE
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


def test_worker_pins_attempt_across_restart(tmp_path):
    from app.worker.state.database import ExecutionStateError
    from app.worker.state.sessions import attempt_session, bind_session

    bind_session(tmp_path, 1, SESSION)
    bind_session(tmp_path, 1, SESSION)
    with pytest.raises(ExecutionStateError):
        bind_session(tmp_path, 1, "different")
    assert attempt_session(tmp_path, 1) == SESSION
    assert attempt_session(tmp_path, 2) is None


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
                request_stop(store, flow.id)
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
    archive = Mock(version=1, attempt_id=attempt.id)
    archive.page.return_value = HistoryPage(attempt_id=attempt.id, next_cursor="1", items=[
        HistoryItem(id=f"{attempt.id}:1", role="user", kind="message", content={"text": "published"}),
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
    store.attempts.update_attempt(attempt)
    broker = AsyncMock(side_effect=AssertionError("unexpected Worker query"))
    monkeypatch.setattr(service.broker, "query", broker)
    assert (await read(flow.id)).status == "history_unavailable"
    page = HistoryPage(attempt_id=attempt.id, next_cursor="1")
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
    generation = store.flows.get_flow_execution(flow.id).generation
    cursor = (await read(flow.id)).next_cursor
    store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (flow.id,))
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        await read(flow.id, cursor=cursor)
    archive.page.assert_called_once()
    broker.assert_not_awaited()

    # A changed source invalidates both an in-flight page and a failed archive read.
    for offline in (False, True):
        def change_source(*_, offline=offline):
            store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (flow.id,))
            if offline:
                raise ConversationFailure("history_unavailable")
            return page

        archive.page.side_effect = change_source
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            await read(flow.id)

    store.database.exec("UPDATE flow_executions SET generation=%s WHERE flow_id=%s", (generation, flow.id))

    def stop_during_read(*_):
        request_stop(store, flow.id)
        return page

    archive.page.side_effect = stop_during_read
    with pytest.raises(FlowToolRejected, match="inactive"):
        await read(flow.id)
