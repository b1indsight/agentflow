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
from tests.fakes import queue_pair
from tests.test_conversation_history import SESSION, message, response_item, rollout
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import managed_tasks, run_worker, serve_socket, worker_settings


@pytest.mark.parametrize("separate", [True, False], ids=["two-workers", "same-worker"])
async def test_read_first_turn_before_exit(store, remote_flow, tmp_path, coding_seed, monkeypatch, separate):
    target, server, _, worker, agent = remote_flow
    cli = tmp_path / "test-codex"
    cli.write_text(f"""#!{sys.executable}
import json, sys, time
from pathlib import Path
root = Path(__file__).parent
def wait(name):
    while not (root / name).exists():
        time.sleep(0.01)
print('noise')
print('{{"type":"thread.st', end='', flush=True)
(root / 'running').touch()
wait('announce')
print('arted","thread_id":"{SESSION}"}}', flush=True)
wait('release')
Path(sys.argv[sys.argv.index('-o') + 1]).write_text(json.dumps(dict(summary='done', addressed=[], deferred=[])))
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
        other = ControlService(database=store.database).create_flow("owner/repo", 9, 42, base_branch="trunk")
        context = await asyncio.wait_for(contexts.get(), 10)
        assert (store.flows.get_flow_execution(other.id).worker_id != worker.worker_id) == separate
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False))
        echoed = original.mcp_token.get_secret_value()

        async def call(ctx, name, **arguments):
            response = await client.post(ctx.mcp_url, headers={
                "Authorization": f"Bearer {ctx.mcp_token.get_secret_value()}",
            }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                "name": name, "arguments": arguments,
            }})
            if echoed in response.text:
                pytest.fail("The target's temporary MCP credential reached the caller")
            assert "secret" not in response.text and SESSION not in response.text
            return response.json()["result"]

        async def read(**kwargs):
            reply = await call(context, "read_flow_history", flow_id=target.id, **kwargs)
            assert not reply.get("isError"), reply
            return reply["structuredContent"]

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
            await wait_until(lambda: worker.executions[target.id].state.observed_session_id == SESSION)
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
        first = await read(limit=2)
        # Only the authorized live read may use an unconfirmed observation.
        assert (await server.conversations.read(target.id, None, 1)).unavailable_reason == "no_session"
        with pytest.raises(ConversationFailure, match="no_session"):
            await anext(server.conversations.iter_items(target.required_attempt_id))
        text, tool = first["items"]
        assert text == {
            "kind": "message", "role": "assistant", "text": "正在检查令牌[REDACTED]的请求头", "truncated": False,
        }
        assert tool["status"] == "not_complete"
        assert (await read(cursor=first["older_cursor"]))["items"][0]["text"] == 'Check export "[REDACTED]"'
        cursor = first["next_cursor"]
        with path.open("a") as file:
            file.write(json.dumps(response_item("function_call_output", call_id="secret", output="secret")))
            file.flush()
            idle = await read(cursor=cursor)
            assert idle["status"] == "no_updates" and not idle["items"] and idle["next_cursor"] == cursor
            file.write("\n" + json.dumps(message("assistant", "Checked")) + "\n")
        delta = await read(cursor=cursor, limit=1)
        assert delta["items"] == [{**tool, "status": "completed"}] and delta["has_more"]
        assert activity() == before
        assert store.attempts.get_current_attempt(target).codex_session_id is None
        assert store.jobs.get_job(job.id).state == JobState.RUNNING
        await call(original, "request_user_input", message="Ready")
        (tmp_path / "release").touch()
        await wait_until(lambda: store.jobs.get_job(job.id).result_applied_at is not None)
        assert store.jobs.get_job(job.id).state == JobState.DONE
        assert store.attempts.get_current_attempt(target).codex_session_id == SESSION
        assert (await read(cursor=delta["next_cursor"]))["items"][0]["text"] == "Checked"
        # Reread after the target has discarded all per-execution credentials.
        assert text in (await read())["items"]
        if echoed not in path.read_text():
            pytest.fail("The original rollout was modified")
        assert contexts.empty()
        path.write_text("")
        invalid = await call(context, "read_flow_history", flow_id=target.id, cursor=cursor)
        assert invalid["isError"] and invalid["content"][0]["text"] == "cursor_invalid"


@pytest.mark.parametrize("outcome", ["late", "conflict", "missing", "failure"])
async def test_fenced_observation_and_terminal_replay(store, prepared_initial, outcome):
    from tests.test_conversation_e2e import OTHER_SESSION
    from tests.test_coordinator import accept_result

    flow, subject, github, request, result = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    observe = store.assignments.observe_session
    for identity in [("other", "token", "epoch"), ("worker-a", "expired", "epoch"), ("worker-a", "token", "old")]:
        observe(job.id, *identity, OTHER_SESSION)
    assert store.jobs.get_job(job.id) == job
    if outcome != "late":
        for sid in (SESSION, SESSION, OTHER_SESSION):
            observe(job.id, "worker-a", "token", "epoch", sid)
        assert store.jobs.get_job(job.id) == job.model_copy(update={"observed_session_id": SESSION})
    result.session_id = {"conflict": OTHER_SESSION, "missing": None}.get(outcome, SESSION)
    if outcome == "failure":
        result.exit_code = 1
    assert accept_result(subject, job, result) == "pending"
    observe(job.id, "worker-a", "token", "epoch", OTHER_SESSION)
    assert store.jobs.get_job(job.id).observed_session_id == (None if outcome == "late" else SESSION)
    state = await subject.results.apply(job.id)
    assert state == (JobState.DONE if outcome == "late" else JobState.FAILED)
    assert accept_result(subject, job, result) == "applied"
    assert bool(github.opened) == (outcome == "late")
    expected = SESSION if outcome in ("failure", "late") else None
    assert store.attempts.get_current_attempt(flow).codex_session_id == expected


async def test_history_requires_live_caller_and_pinned_target(store, prepared_initial, server_runtime, monkeypatch):
    from unittest.mock import AsyncMock

    from app.contracts.conversation import HistoryPage, HistoryQuery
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
    assert (await read(flow.id)).status == "worker_unavailable"
    query = HistoryQuery(session_id=SESSION, read_only=True)
    page = HistoryPage(session_id=SESSION, next_cursor=query.cursor_at(1, "key"))
    broker = AsyncMock(return_value=page)
    monkeypatch.setattr(service.broker, "query", broker)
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
    broker.assert_awaited_once()

    # A changed source invalidates both an in-flight page and an offline reply.
    for offline in (False, True):
        async def change_source(*_, offline=offline):
            attempt.session_generation += 1
            store.attempts.update_attempt(attempt)
            if offline:
                raise ConversationFailure("worker_unavailable")
            return page

        broker.side_effect = change_source
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            await read(flow.id)

    async def stop_during_read(*_):
        with store.transaction() as tx:
            tx.lock_workflow(flow.id)
            tx.stops.request(flow.id)
        return page

    broker.side_effect = stop_during_read
    with pytest.raises(FlowToolRejected, match="inactive"):
        await read(flow.id)
