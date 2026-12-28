"""Lossy fork acceptance through the live MCP, worker history and inference paths."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4
from xml.etree import ElementTree as ET

import httpx
import pytest

from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage
from app.contracts.protocol.common import ExecutionIdentity
from app.contracts.protocol.execution import WorkspaceInitResult
from app.contracts.protocol.tools import CreateFlow, ForkFlow, SendCodingCommand
from app.contracts.turn import TurnContext
from app.controler.workers.conversation import ConversationService
from app.controler.workers.flow.fork_history import ForkRejected, select_history
from app.controler.workers.flow.service import FlowToolRejected
from app.domain.models import FlowPriority, JobState
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.worker.workspace.vcs_cmd import vcs_stdout
from tests.flow_fixtures import publish_history_page
from tests.test_conversation_e2e import OTHER_SESSION, resume_with_history
from tests.test_conversation_history import SESSION, import_attempt, message, rollout
from tests.test_coordinator import claim_coding
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_vcs import _git
from tests.worker_fixtures import StubStandaloneAsk, call_mcp, stub_standalone_ask
from tests.workspace_fixtures import register_worker


@pytest.mark.parametrize("legacy", [False, True], ids=["pinned", "branch-only"])
async def test_fork_from_mcp_preserves_checkout_and_creates_once(
    store, service, remote_flow, monkeypatch, tmp_path, legacy,
):
    source, server, _, worker, agent = remote_flow
    listener = server.database.listener
    server._tasks.append(asyncio.create_task(listener.run(lambda _: None, lambda: None, server.gateway.wake_all)))
    # A resumed Flow has two sessions but only the new Attempt owns the live checkout.
    previous = source.required_attempt_id
    source = await resume_with_history(store, service, worker, source, OTHER_SESSION, "codex")
    start = agent.start
    coding = asyncio.Queue()

    async def expose(task, cwd, *, context, **kwargs):
        if context is None or context.github is None:
            return await start(task, cwd, context=context, **kwargs)
        await coding.put((context, cwd))
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", expose)
    requirements = "Export UTF-8 CSV with column headers."
    stub_standalone_ask(monkeypatch, worker, StubStandaloneAsk(text=requirements).ask)
    transcript = rollout(tmp_path / "codex", [
        message("user", "Export CSV and JSON."),
        {"type": "response_item", "payload": {"type": "function_call", "call_id": "c1",
                                               "name": "exec_command", "arguments": "private CSV command"}},
        {"type": "response_item", "payload": {"type": "function_call_output", "call_id": "c1",
                                               "output": "private CSV log"}},
        {"type": "response_item", "payload": {"type": "future", "text": "private CSV"}},
        message("assistant", "Use UTF-8?"),
        message("user", requirements),
        message("user", "Compress it too."),
    ])

    transcript.with_name(transcript.name.replace(SESSION, OTHER_SESSION)).write_text(
        json.dumps({"type": "session_meta", "payload": {"id": OTHER_SESSION}}) + "\n"
        + json.dumps(message("user", "Obsolete CSV request")) + "\n"
    )

    await import_attempt(worker, transcript.with_name(transcript.name.replace(SESSION, OTHER_SESSION)), previous, flow_id=source.id)
    async with remote_connection(server, worker), httpx.AsyncClient(trust_env=False) as client:
        with monkeypatch.context() as patch:
            if legacy:
                # Only the source Worker predates SHA-bearing initialization receipts.
                patch.setattr("app.worker.execution.executor.WorkspaceInitResult", lambda **_: WorkspaceInitResult())
            context, original = await asyncio.wait_for(coding.get(), 10)

        async def fork(**selector):
            return await call_mcp(client, context, "fork_flow", flow_id=source.id, **selector)

        if not legacy:
            await fork(error="no_session")
        attempt = store.attempts.get_current_attempt(source)
        await import_attempt(worker, transcript, attempt.id, flow_id=source.id)
        attempt.codex_session_id = SESSION
        store.attempts.update_attempt(attempt)

        await fork(error="history_unavailable")
        # Publish both the previous Attempt and the current one.
        await publish_history_page(store, server, source.id)
        await publish_history_page(store, server, source.id)
        store.flows.set_quota(1)
        matches = await fork(through="CSV")
        await fork(through="UTF-8 CSV", error="flow_quota_exceeded")
        await call_mcp(client, context, "create_flow", task_content="overflow", base_branch="main",
                       error="flow_quota_exceeded")
        store.flows.set_quota(20)
        assert matches["state"] == "ambiguous"
        assert ConsoleStore(store.database).detail(source.id).child_flow_ids == []
        assert [c["excerpt"] for c in matches["candidates"]] == ["Export CSV and JSON.", requirements]
        assert not store.database.exists("SELECT 1 FROM jobs WHERE kind='ask' AND budget IS NOT NULL")

        baseline = await vcs_stdout("workspace", "git", "rev-parse", "HEAD", cwd=original)
        initial = store.jobs.latest_initial(source.required_attempt_id)
        assert initial.result_payload["terminal"]["result"].get("base_sha") == (None if legacy else baseline)
        if not legacy:
            old_page = await server.conversations.read(source.id, None, 1)
            assert old_page.items[0].content.text == "Obsolete CSV request"
            await fork(through_item_id=old_page.items[0].id, error="position_not_found")
            live = await call_mcp(client, context, "read_flow_history", flow_id=source.id)
            assert live["attempt_id"] == attempt.id
            assert [item["text"] for item in live["items"] if item["kind"] == "message"] == [
                "Export CSV and JSON.", "Use UTF-8?", requirements, "Compress it too.",
            ]
            with pytest.raises(ConversationFailure, match="cursor_invalid"):
                await server.conversations.read(source.id, live["next_cursor"], 1)
            await call_mcp(client, context, "read_flow_history", flow_id=source.id, cursor=old_page.next_cursor, error="cursor_invalid")

            # A recorded SHA pins the checkout even if the base branch advances.
            _git("commit", "--allow-empty", "-m", "advance trunk", cwd=original)
            _git("push", "origin", "HEAD:trunk", cwd=original)
        _git("commit", "--allow-empty", "-m", "source work", cwd=original)
        if legacy:
            # The receipt digest does not cover the saved task. Its pin must not override trunk.
            _git("push", "origin", "HEAD:refs/heads/unrelated", cwd=original)
            other = await vcs_stdout("workspace", "git", "rev-parse", "HEAD", cwd=original)
            store.database.exec(
                "UPDATE jobs SET payload=jsonb_set(payload,'{workspace_init,base_sha}',to_jsonb(%s::text))"
                " WHERE id=%s", (other, initial.id),
            )
        (original / "private.txt").write_text("local change")

        cutoff = matches["candidates"][1]["item_id"]
        # A new Attempt must be forkable without reopening the source checkout.
        get_workspace = worker.workspaces.get

        def only_new_workspace(binding):
            if binding.flow_id == source.id:
                raise OSError("source checkout unavailable")
            return get_workspace(binding)

        with monkeypatch.context() as patch:
            patch.setattr(worker.workspaces, "get", only_new_workspace)
            completed = await asyncio.wait_for(fork(through_item_id=cutoff, notify=["user:alice"]), 10)
        assert set(completed) == {"flow_id"}
        [row] = store.database.all("SELECT id FROM jobs WHERE kind='ask' AND budget IS NOT NULL")
        summary = store.jobs.get_job(row["id"])
        assert summary.state is JobState.DONE
        from app.contracts.protocol.execution import AskTask
        task = AskTask.from_job(summary).input
        history = ET.fromstring(task.messages[-1].content)
        assert [node.text for node in history] == ["Export CSV and JSON.", None, None, "Use UTF-8?", requirements]
        assert history[2].tag == "masked" and history[2].attrib == {"type": "system"}
        assert history[1].attrib == {"type": "tool_call", "count": "1"}
        assert "private" not in task.model_dump_json()

        created = store.flows.get_flow(completed["flow_id"])
        assert created.id != source.id and created.issue_number is None
        assert store.flows.get_flow(source.id).child_flow_ids == [created.id]
        assert (created.base_branch, created.task_content) == ("trunk", requirements)
        child_context, checkout = await asyncio.wait_for(coding.get(), 10)
        page = await call_mcp(client, child_context, "search_flows", q=str(source.id))
        parent = next(row for row in page["items"] if row["id"] == source.id)
        assert parent["child_flow_ids"] == [created.id]
        child_initial = store.jobs.latest_initial(created.required_attempt_id)
        expected = {**initial.payload["workspace_init"], "flow_id": created.id,
                    "attempt_id": created.required_attempt_id}
        if not legacy:
            expected["base_sha"] = baseline
        assert child_initial.payload["workspace_init"] == expected
        assert child_initial.payload["turn"]["notify"] == ["user:alice"]
        assert child_initial.payload["turn"]["source_attempt_id"] == source.required_attempt_id
        assert store.jobs.list_jobs(created.id)[-1].payload["coding"]["turn"] == child_initial.payload["turn"]
        assert child_initial.result_payload["terminal"]["result"]["base_sha"] == baseline
        assert checkout != original and not (checkout / "private.txt").exists()
        assert await vcs_stdout("workspace", "git", "rev-parse", "HEAD", cwd=checkout) == baseline
        assert (original / "private.txt").read_text() == "local change"
        await server.results.apply(summary.id)
        assert len(store.database.all("SELECT id FROM flows")) == 2

        if legacy:
            return

        async def fill_during_summary(task, **kwargs):
            store.flows.set_quota(2)
            return await StubStandaloneAsk(text=requirements).ask(task, **kwargs)

        with monkeypatch.context() as patch:
            stub_standalone_ask(patch, worker, fill_during_summary)
            await asyncio.wait_for(fork(through="UTF-8 CSV", error="flow_quota_exceeded"), 10)
        assert store.flows.quota() == (2, 2)
        assert store.flows.get_flow(created.id).child_flow_ids == [created.id]
        store.flows.set_quota(20)

        # A valid Git SHA swapped into the receipt must not override its original digest.
        other = await vcs_stdout("workspace", "git", "rev-parse", "HEAD~1", cwd=original)
        assert other != baseline
        store.database.exec(
            "UPDATE jobs SET result_payload=jsonb_set(result_payload,'{terminal,result,base_sha}',to_jsonb(%s::text))"
            " WHERE id=%s", (other, initial.id),
        )
        await asyncio.wait_for(fork(through_item_id=cutoff, error="invalid_fork_baseline"), 10)
        assert len(store.database.all("SELECT id FROM flows")) == 2

        # Summary failures reach the original call and never create a Flow.
        stub_standalone_ask(monkeypatch, worker, StubStandaloneAsk(text=" ").ask)
        await asyncio.wait_for(fork(error="invalid_response"), 10)
        assert len(store.database.all("SELECT id FROM flows")) == 2

        # The caller has no session yet. The selected Attempt belongs to the source.
        context = child_context
        assert await fork(through="CSV") == matches

        # Losing the source while this call awaits the summary must prevent creation.
        async def archive_source(task, **kwargs):
            service.cancel(source)
            return await StubStandaloneAsk(text=requirements).ask(task, **kwargs)

        stub_standalone_ask(monkeypatch, worker, archive_source)
        await asyncio.wait_for(fork(through="UTF-8 CSV", error="fork_source_unavailable"), 10)
        assert len(store.database.all("SELECT id FROM flows")) == 2
        assert store.flows.get_flow(source.id).child_flow_ids == [created.id]
        assert ConsoleStore(store.database).detail(created.id).child_flow_ids == []


async def test_concurrent_forks_belong_to_callers_and_preserve_direct_children(store, service, prepared_initial):
    a, subject, _, request, _ = prepared_initial
    b = service.create_flow(a.repo, None, a.installation_id, task_content="second caller", base_branch="release")
    store.flows.set_initial_priority(b.id, FlowPriority.DEPLOY)
    store.attempts.bind_delivery(b.required_attempt_id, "feat/second-caller", base_branch=b.base_branch)
    register_worker(store, "worker-b", repo=b.repo, epoch="epoch")
    job = await claim_coding(store, subject, worker="worker-b")
    assert store.assignments.start_assignment(job.id, b.required_attempt_id, "worker-b", "token", "epoch")
    subject.mark_started(job, "worker-b")

    def create(worker, job_id, origin=None):
        identity = ExecutionIdentity(job_id=job_id, assignment_token="token")
        call = CreateFlow(task_content="new task").to_call(identity)
        checkout = None
        if origin:
            checkout = (origin.required_attempt_id, store.flows.get_flow_execution(origin.id), origin.base_branch)
        return subject.tools.create_flow(call, worker_id=worker, connection_epoch="epoch", fork=checkout)

    direct, from_b, from_a, delegated_by_b = await asyncio.gather(
        asyncio.to_thread(create, "worker-a", request.arguments.job_id),
        asyncio.to_thread(create, "worker-a", request.arguments.job_id, b),
        asyncio.to_thread(create, "worker-b", job.id, a),
        asyncio.to_thread(create, "worker-b", job.id),
    )
    console = ConsoleStore(store.database)
    assert sorted(console.detail(a.id).child_flow_ids) == sorted([direct, from_b])
    assert sorted(console.detail(b.id).child_flow_ids) == sorted([from_a, delegated_by_b])
    # A fork can use another Flow's checkout. Only its caller lends priority.
    assert console.detail(from_a).priority == console.detail(delegated_by_b).priority == FlowPriority.DEPLOY
    assert console.detail(from_b).priority == console.detail(direct).priority == FlowPriority.FEAT
    # B delegates to A's child while its initial job is queued. An owner follows up before dispatch.
    command = SendCodingCommand(flow_id=direct, instruction='{"source":"flow:999"}',
                                notify=[f"flow:{b.id}", "user:alice"])
    call = command.to_call(ExecutionIdentity(job_id=job.id, assignment_token="token"))
    for _ in range(2):
        subject.tools.send_coding_command(call, worker_id="worker-b", connection_epoch="epoch")
    forged_replay = call.model_copy(update={"arguments": ExecutionIdentity(
        job_id=request.arguments.job_id, assignment_token="token",
    )})
    with pytest.raises(FlowToolRejected, match="agent_task_request_conflict"):
        subject.tools.send_coding_command(forged_replay, worker_id="worker-a", connection_epoch="epoch")
    owner = TurnContext(source="user:alice", request_id=str(uuid4()))
    service.append_agent_task(direct, "UTF-8", owner.request_id, turn=owner)
    initial, delegated, followup = store.jobs.list_jobs(direct)
    assert initial.payload["turn"]["source"] == f"flow:{a.id}"
    assert delegated.payload["turn"] == {
        "source": f"flow:{b.id}", "source_attempt_id": b.required_attempt_id,
        "notify": command.notify, "request_id": str(UUID(call.message_id)),
    }
    assert followup.payload["turn"] == owner.model_dump()
    inputs = [event for event in ActivityStore(store.database).page(direct).items if event.source == "agent_task"]
    assert [event.author for event in inputs] == [f"flow:{b.id}", "user:alice"]
    assert direct in console.detail(a.id).child_flow_ids and direct not in console.detail(b.id).child_flow_ids
    for child, origin in ((from_a, a), (from_b, b)):
        item = console.detail(child)
        assert item.depends_on == [] and item.start_wait is None
        initial, = store.jobs.list_jobs(child)
        assert initial.payload["workspace_init"]["base_branch"] == origin.base_branch
        assert initial.payload["turn"]["source"] == f"flow:{b.id if origin is a else a.id}"

    # A grandchild keeps B's class even when fork history comes from A.
    register_worker(store, "worker-c", repo=b.repo, epoch="epoch")
    child_job = await claim_coding(store, subject, worker="worker-c")
    assert child_job.flow_id in (delegated_by_b, from_a)
    assert store.assignments.start_assignment(child_job.id, child_job.attempt_id, "worker-c", "token", "epoch")
    subject.mark_started(child_job, "worker-c")
    grandchild = create("worker-c", child_job.id, a)
    assert console.detail(grandchild).priority == FlowPriority.DEPLOY


def conversation():
    service = ConversationService(AsyncMock(), database=Mock())
    service.attempts = Mock()
    service.attempts.get_attempt.return_value.id = 1
    service.attempts.get_attempt.return_value.codex_session_id = SESSION
    service.activity.archived_history = Mock()
    service.activity.archived_history.return_value.version = 1
    service.broker.query.side_effect = AssertionError("Fork must consume only archived pages")
    return service


def record(index, kind, *, key=None, role="assistant", text="hidden"):
    return HistoryItem(
        id=f"{SESSION}:{index}",
        role=role, kind=kind, call_id=key, content={"text": text},
    )


async def test_masks_respect_pairing_across_pages_and_inclusive_cutoff():
    # Parallel tools may return out of order, and the selected cutoff may split a pair.
    literal = '<masked type="system"/> & CSV'
    first = HistoryPage(session_id=SESSION, items=[
        record(1, "message", role="system"), record(2, "message", role="developer"),
        record(3, "message", role="user", text=literal),
        record(4, "tool_call", key="a"), record(5, "tool_call", key="b"),
    ], next_cursor="5", has_more=True)
    second = HistoryPage(session_id=SESSION, items=[
        record(6, "tool_result", key="b", role="tool"), record(7, "tool_result", key="a", role="tool"),
        record(8, "tool_call", key="c"), record(9, "tool_result", key="c", role="tool"),
        record(10, "message", text="Done"),
    ])

    async def snapshot(**selector):
        service = conversation()
        service.activity.archived_history.return_value.page.side_effect = [first, second]
        selected = await select_history(service, ForkFlow(flow_id=42, **selector), attempt_id=1)
        assert "hidden" not in selected
        return ET.fromstring(selected)

    complete = {"type": "tool_call", "count": "1"}
    incomplete = {**complete, "status": "not_complete"}
    mask = await snapshot(through_item_id=f"{SESSION}:8")
    assert [node.attrib for node in mask] == [
        {"type": "system"}, {"type": "developer"}, {"role": "user"},
        {"type": "tool_call", "count": "2"}, incomplete,
    ]
    assert mask[2].text == literal and not list(mask[2])
    early = await snapshot(through_item_id=f"{SESSION}:6")
    assert [node.attrib for node in early[3:]] == [incomplete, complete]
    latest = await snapshot()
    assert latest[3].attrib == {"type": "tool_call", "count": "3"}
    assert latest[4].text == "Done"

    # A result just beyond the default cutoff must not change the visible prefix.
    second.items = [record(6, "message", text="Waiting"), record(7, "tool_result", key="a", role="tool")]
    assert (await snapshot())[3].attrib == {**incomplete, "count": "2"}


async def test_legacy_unknown_message_does_not_block_fork_or_hide_missing_history():
    service = conversation()
    service.activity.archived_history.return_value.page.side_effect = [
        HistoryPage(session_id=SESSION, has_more=True,
                    next_cursor="1",
                    items=[record(1, "message", role="system", text="[unsupported: private]")]),
        HistoryPage(session_id=SESSION, items=[record(2, "message", role="user", text="Continue")]),
        ConversationFailure("history_unavailable"),
    ]
    history = await select_history(service, ForkFlow(flow_id=42), attempt_id=1)
    assert "private" not in history
    mask, request = ET.fromstring(history)
    assert mask.tag == "masked" and request.text == "Continue"
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await select_history(service, ForkFlow(flow_id=42), attempt_id=1)


async def test_masked_or_missing_history_does_not_become_a_task():
    service = conversation()
    service.activity.archived_history.return_value.page.return_value = HistoryPage(session_id=SESSION, items=[record(1, "tool_call", text="CSV")])
    with pytest.raises(ForkRejected, match="position_not_found"):
        await select_history(service, ForkFlow(flow_id=42, through="CSV"), attempt_id=1)
    with pytest.raises(ForkRejected, match="empty_history"):
        await select_history(service, ForkFlow(flow_id=42, through_item_id=f"{SESSION}:1"), attempt_id=1)
    service.attempts.get_attempt.return_value.codex_session_id = None
    with pytest.raises(ConversationFailure, match="no_session"):
        await select_history(service, ForkFlow(flow_id=42), attempt_id=1)
