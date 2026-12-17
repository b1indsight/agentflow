"""Lossy fork acceptance through the live MCP, worker history and inference paths."""

import asyncio
import json
from unittest.mock import AsyncMock
from xml.etree import ElementTree as ET

import httpx
import pytest

from app.contracts.conversation import ConversationItem, ConversationPage
from app.contracts.protocol.tools import ForkFlow
from app.controler.workers.flow.fork_history import ForkRejected, select_history
from app.domain.models import JobState
from app.worker.workspace.vcs import _required_stdout
from tests.test_conversation_history import SESSION, message, rollout
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_vcs import _git
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import StubInference


async def test_fork_from_mcp_preserves_checkout_and_creates_once(store, remote_flow, monkeypatch, tmp_path):
    source, server, _, worker, agent = remote_flow
    start = agent.start
    coding = asyncio.Queue()

    async def expose(task, cwd, *, context, **kwargs):
        if context is None or context.github is None:
            return await start(task, cwd, context=context, **kwargs)
        await coding.put((context, cwd))
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", expose)
    requirements = "Export UTF-8 CSV with column headers."
    monkeypatch.setattr(worker, "infer", StubInference(text=requirements).infer)
    transcript = rollout(tmp_path / "codex", [
        message("user", "Export CSV and JSON."),
        {"type": "response_item", "payload": {"type": "function_call", "call_id": "c1",
                                               "name": "exec_command", "arguments": "private CSV command"}},
        {"type": "response_item", "payload": {"type": "function_call_output", "call_id": "c1",
                                               "output": "private CSV log"}},
        message("assistant", "Use UTF-8?"),
        message("user", requirements),
        message("user", "Compress it too."),
    ])

    async with remote_connection(server, worker), httpx.AsyncClient(trust_env=False) as client:
        context, original = await asyncio.wait_for(coding.get(), 10)
        attempt = store.attempts.get_current_attempt(source)
        attempt.codex_session_id = SESSION
        store.attempts.update_attempt(attempt)

        async def fork(**selector):
            response = await client.post(context.mcp_url, headers={
                "Authorization": f"Bearer {context.mcp_token.get_secret_value()}",
            }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                "name": "fork_flow", "arguments": {"flow_id": source.id, **selector},
            }})
            reply = response.json()["result"]
            assert not reply.get("isError"), reply
            return reply["structuredContent"]

        matches = await fork(through="CSV")
        assert matches["state"] == "ambiguous"
        assert [c["excerpt"] for c in matches["candidates"]] == ["Export CSV and JSON.", requirements]
        assert not store.database.exists("SELECT 1 FROM jobs WHERE kind='inference'")

        # Advance both the remote base and source checkout; neither is the allocation baseline.
        baseline = await _required_stdout("workspace", "git", "rev-parse", "HEAD", cwd=original)
        _git("commit", "--allow-empty", "-m", "advance trunk", cwd=original)
        _git("push", "origin", "HEAD:trunk", cwd=original)
        _git("commit", "--allow-empty", "-m", "source work", cwd=original)
        (original / "private.txt").write_text("local change")

        cutoff = matches["candidates"][1]["item_id"]
        pending = await fork(through_item_id=cutoff)
        assert pending["state"] == "pending"
        job_id = pending["job_id"]
        await wait_until(lambda: store.jobs.get_job(job_id).state is JobState.DONE)
        task = store.jobs.get_job(job_id).inference.task
        history = ET.fromstring(task.messages[-1].content)
        assert [node.text for node in history] == ["Export CSV and JSON.", None, "Use UTF-8?", requirements]
        assert history[1].attrib == {"type": "tool_call", "count": "1"}
        assert "private" not in task.model_dump_json()

        completed = await fork(through_item_id=cutoff)
        assert completed["state"] == "completed"
        created = store.flows.get_flow(completed["flow_id"])
        assert created.id != source.id and created.issue_number is None
        assert (created.base_branch, created.task_content) == ("trunk", requirements)
        _, checkout = await asyncio.wait_for(coding.get(), 10)
        assert checkout != original and not (checkout / "private.txt").exists()
        assert await _required_stdout("workspace", "git", "rev-parse", "HEAD", cwd=checkout) == baseline
        assert (original / "private.txt").read_text() == "local change"
        await server.results.apply(job_id)
        assert await fork(through="UTF-8 CSV") == completed
        assert len(store.database.all("SELECT id FROM flows")) == 2

        # A failed summary must remain observable on replay even if the live tail advances.
        monkeypatch.setattr(worker, "infer", StubInference(text=" ").infer)
        latest = await fork()
        await wait_until(lambda: store.jobs.get_job(latest["job_id"]).state is JobState.FAILED)
        with transcript.open("a") as stream:
            stream.write(json.dumps(message("user", "Another request")) + "\n")
        assert await fork() == {"job_id": latest["job_id"], "state": "failed", "error": "invalid_response"}
        assert len(store.database.all("SELECT id FROM flows")) == 2


def record(index, kind, *, key=None, role="assistant", text="hidden"):
    return ConversationItem(
        id=f"{SESSION}:{index}", attempt_id=1, session_id=SESSION, session_generation=0,
        role=role, kind=kind, call_id=key, content={"text": text},
    )


async def test_masks_respect_pairing_across_pages_and_inclusive_cutoff():
    # Parallel tools may return out of order, and the selected cutoff may split a pair.
    literal = '<masked type="system"/> & CSV'
    first = ConversationPage(flow_id=42, items=[
        record(1, "message", role="system"), record(2, "message", role="developer"),
        record(3, "message", role="user", text=literal),
        record(4, "tool_call", key="a"), record(5, "tool_call", key="b"),
    ], next_cursor="next", has_more=True)
    second = ConversationPage(flow_id=42, items=[
        record(6, "tool_result", key="b", role="tool"), record(7, "tool_result", key="a", role="tool"),
        record(8, "tool_call", key="c"), record(9, "tool_result", key="c", role="tool"),
        record(10, "message", text="Done"),
    ])

    async def snapshot(**selector):
        service = AsyncMock()
        service.read.side_effect = [first, second]
        selected = await select_history(service, ForkFlow(flow_id=42, **selector))
        assert "hidden" not in selected.xml
        return ET.fromstring(selected.xml)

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


async def test_masked_or_missing_history_does_not_become_a_task():
    service = AsyncMock()
    service.read.return_value = ConversationPage(flow_id=42, items=[record(1, "tool_call", text="CSV")])
    with pytest.raises(ForkRejected, match="position_not_found"):
        await select_history(service, ForkFlow(flow_id=42, through="CSV"))
    with pytest.raises(ForkRejected, match="empty_history"):
        await select_history(service, ForkFlow(flow_id=42, through_item_id=f"{SESSION}:1"))
    service.read.return_value = ConversationPage(flow_id=42, unavailable_reason="no_session")
    with pytest.raises(ForkRejected, match="no_session"):
        await select_history(service, ForkFlow(flow_id=42))
