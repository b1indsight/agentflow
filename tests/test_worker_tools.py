import asyncio
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.contracts.protocol.common import result_header
from app.contracts.protocol.tools import (
    CompletionReceipt,
    FlowHistoryQuery,
    FlowSearchQuery,
    FlowToolErrorKind,
    FlowToolResponse,
    MergePR,
    OpenPR,
    ToolSpec,
)
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import VcsKind
from app.worker.execution import mcp
from app.worker.execution.lifecycle import FlowToolCallError
from app.worker.workspace.vcs import VcsExecutionContext, VcsOutcome
from tests.worker_fixtures import UnexpectedFlowTools


async def test_worker_mcp_http_open_pr_and_lifecycle(tmp_path, monkeypatch):
    outcome = VcsOutcome(backend=VcsKind.GIT, branch="flow/test", commit_sha="abc", remote_sha="abc")
    deliveries = []

    async def verify(context):
        return outcome

    commands = []

    class Caller(UnexpectedFlowTools):
        async def live_call(self, query):
            from app.contracts.protocol.tools import FlowSearchPage

            if not isinstance(query, FlowSearchQuery):
                commands.append(query.model_dump())
                return 42
            assert query.q == "status:blocked 登录" and query.limit == 1
            return FlowSearchPage(items=[], counts={"blocked": 0}, has_more=False, next_cursor=None)

        async def call_tool(self, name, arguments, *, call_id, vcs_outcome):
            assert name == "flow.open_pr" and vcs_outcome == outcome and call_id
            assert arguments["review_recipients"] == ["flow:42", "user:alice"]
            deliveries.append(call_id)
            return PreparedDelivery(head_sha="abc", delivery_version=1)

    monkeypatch.setattr(mcp, "verify_pushed_outcome", verify)
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    async with mcp.WorkerMCP(Caller(), context) as server, httpx.AsyncClient(trust_env=False) as client:
        request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        assert (await client.post(server.url, json=request)).status_code == 401
        headers = {"Authorization": f"Bearer {server.token.get_secret_value()}"}
        assert (await client.post(server.url, json=request,
                                  headers={**headers, "Origin": "https://other.example"})).status_code == 403
        initialized = await client.post(server.url, headers=headers, json={
            "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"},
        })
        assert initialized.json()["result"]["protocolVersion"] == "2025-06-18"
        notified = await client.post(server.url, headers=headers, json={
            "jsonrpc": "2.0", "method": "notifications/initialized",
        })
        assert notified.status_code == 202 and not notified.content
        listed = (await client.post(server.url, headers=headers, json=request)).json()
        assert {item["name"] for item in listed["result"]["tools"]} == {
            "open_pr", "search_flows", "read_flow_history", "register_file", "read_file", "share_file",
            "create_flow", "fork_flow", "send_coding_command", "confirm_completion",
            "get_flow_info", "merge_pr",
        }
        for _ in range(2):
            search = (await client.post(server.url, headers=headers, json={
                "jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {
                    "name": "search_flows", "arguments": {"q": "status:blocked 登录", "limit": 1},
                },
            })).json()
            assert search["result"]["structuredContent"]["counts"] == {"blocked": 0}
        # Reject attempts to choose a different repository before forwarding a write.
        invalid = await client.post(server.url, headers=headers, json={
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "create_flow", "arguments": {"task_content": "Fix login", "repo": "other/repo"}},
        })
        assert invalid.json()["error"]["code"] == -32602 and not commands
        for name, args in [
            ("create_flow", {"task_content": "Fix login", "model": "example/login", "base_branch": "release/1.x"}),
            ("send_coding_command", {"flow_id": 42, "instruction": "Add tests"}),
        ]:
            response = await client.post(server.url, headers=headers, json={
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": {"name": name, "arguments": args},
            })
            assert response.json()["result"]["structuredContent"] == {"flow_id": 42}
            assert commands[-1] == args
        assert server.last_result is None
        called = (await client.post(server.url, headers=headers, json={
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "open_pr", "arguments": {
                "title": "Implement", "body": "Done", "review_recipients": ["flow:42", "user:alice"],
            }},
        })).json()
        assert called["result"]["structuredContent"]["status"] == "prepared"
        assert server.last_result == PreparedDelivery(head_sha="abc", delivery_version=1)
        # Correction turns share this endpoint; even concurrent repeats must keep the first receipt.
        repeats = await asyncio.gather(*(client.post(server.url, headers=headers, json={
            "jsonrpc": "2.0", "id": request_id, "method": "tools/call",
            "params": {"name": "open_pr", "arguments": {"title": "Changed", "body": "Again"}},
        }) for request_id in (3, 4)))
        assert all(response.json()["result"] == called["result"] for response in repeats)
        assert len(deliveries) == 1 and server.last_call_id == deliveries[0]
        assert server.last_vcs_outcome == outcome
        # After delivery the guard must win even when the arguments are invalid.
        for name in ("get_flow_info", "register_file", "share_file", "read_file", "merge_pr"):
            with pytest.raises(ValueError, match="a completion tool already succeeded"):
                await server._dispatch({"method": "tools/call", "params": {"name": name, "arguments": {}}})
    async with httpx.AsyncClient(trust_env=False) as client:
        with pytest.raises(httpx.ConnectError):
            await client.post(server.url, json=request)


async def test_open_pr_retries_classified_failure_and_rechecks_pushed_head(tmp_path, monkeypatch):
    # A rate limit must not consume delivery, but a changed push cannot reuse a successful receipt.
    pushed = VcsOutcome(backend=VcsKind.GIT, branch="flow/test", commit_sha="abc", remote_sha="abc")
    changed = VcsOutcome(backend=VcsKind.GIT, branch="flow/test", commit_sha="def", remote_sha="def")
    monkeypatch.setattr(mcp, "verify_pushed_outcome", AsyncMock(side_effect=[pushed, pushed, changed]))
    receipt = PreparedDelivery(head_sha="abc", delivery_version=1)
    error = FlowToolCallError(FlowToolResponse(
        **result_header("a" * 32), method="flow.open_pr", call_id="first", error="busy",
        error_kind=FlowToolErrorKind.RATE_LIMITED, retryable=True, retry_after="60",
    ))
    caller = SimpleNamespace(call_tool=AsyncMock(side_effect=[error, receipt]))
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(caller, context)
    request = {"method": "tools/call", "params": {
        "name": "open_pr", "arguments": {"title": "Implement", "body": "Done"},
    }}
    first = await server._dispatch(request)
    assert first["isError"] and first["content"][0]["text"] == "rate_limited: busy; retryable=true; retry_after=60"
    assert server.last_result is None
    assert (await server._dispatch(request))["structuredContent"] == receipt.model_dump(mode="json")
    third = await server._dispatch(request)
    assert third["isError"] and third["content"][0]["text"] == "VCS outcome changed after flow.open_pr"
    initial, retry = caller.call_tool.await_args_list
    assert initial.kwargs["call_id"] != retry.kwargs["call_id"]


async def test_open_pr_conflict_precedes_receipt_and_retry_checks_only_push(tmp_path, monkeypatch):
    # A repair changes the pushed SHA, so the first call must not freeze a receipt.
    old, new = "a" * 40, "b" * 40
    outcomes = [VcsOutcome(VcsKind.GIT, "topic", sha, sha) for sha in (old, new)]
    monkeypatch.setattr(mcp, "verify_pushed_outcome", AsyncMock(side_effect=outcomes))
    probe = AsyncMock(return_value=mcp.MergeCheck(
        head_sha=old, base_sha="c" * 40, base_branch="main", status="conflict", detail="file.txt",
    ))
    monkeypatch.setattr(mcp, "check_merge", probe)
    caller = SimpleNamespace(call_tool=AsyncMock(return_value=PreparedDelivery(head_sha=new, delivery_version=1)))
    context = VcsExecutionContext(tmp_path, "topic", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(caller, context, base_branch="main")
    request = {"method": "tools/call", "params": {
        "name": "open_pr", "arguments": {"title": "Implement", "body": "Done"},
    }}
    first = await server._dispatch(request)
    assert first["isError"] and "file.txt" in first["content"][0]["text"]
    caller.call_tool.assert_not_awaited()
    assert (await server._dispatch(request))["structuredContent"]["head_sha"] == new
    probe.assert_awaited_once()


async def test_pr_revision_can_delegate_without_reopening_pr(tmp_path):
    # A PR already exists, but the agent may still need a backport or follow-up task.
    caller = SimpleNamespace(live_call=AsyncMock(return_value=42))
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(caller, context, allow_open_pr=False)
    listed = await server._dispatch({"method": "tools/list"})
    assert {tool["name"] for tool in listed["tools"]} == {
        "read_flow_history", "register_file", "read_file", "share_file",
        "create_flow", "fork_flow", "send_coding_command", "confirm_completion",
        "get_flow_info", "merge_pr",
    }
    lookup = next(tool for tool in listed["tools"] if tool["name"] == "get_flow_info")
    assert lookup["annotations"]["readOnlyHint"] is True
    for name, args in [
        ("create_flow", {"task_content": "Backport", "base_branch": "release/1.x"}),
        ("send_coding_command", {"flow_id": 42, "instruction": "Add tests"}),
    ]:
        reply = await server._dispatch({"method": "tools/call", "params": {"name": name, "arguments": args}})
        assert reply["structuredContent"] == {"flow_id": 42}
    for hidden in ("open_pr", "search_flows"):
        with pytest.raises(ValueError, match="unknown MCP"):
            await server._dispatch({"method": "tools/call", "params": {"name": hidden}})
    with pytest.raises(ValueError, match="invalid base_branch"):
        await server._dispatch({"method": "tools/call", "params": {
            "name": "create_flow", "arguments": {"task_content": "Backport", "base_branch": "../bad"},
        }})
    assert caller.live_call.await_count == 2
    caller.live_call.return_value = CompletionReceipt(flow_id=42, status="waiting", remaining=1)
    reply = await server._dispatch({"method": "tools/call", "params": {
        "name": "confirm_completion", "arguments": {"flow_id": 42},
    }})
    assert reply["structuredContent"] == {"flow_id": 42, "status": "waiting", "remaining": 1}


async def test_cancelled_invocation_closes_mcp_without_replacing_worker_signal_handler(tmp_path):
    previous = signal.getsignal(signal.SIGTERM)
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(SimpleNamespace(), context)
    started = asyncio.Event()

    async def invocation():
        async with server:
            assert signal.getsignal(signal.SIGTERM) == previous
            started.set()
            await asyncio.Future()

    running = asyncio.create_task(invocation())
    await asyncio.wait_for(started.wait(), 5)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert signal.getsignal(signal.SIGTERM) == previous
    async with httpx.AsyncClient(trust_env=False) as client:
        with pytest.raises(httpx.ConnectError):
            await client.get(server.url)


@pytest.mark.parametrize(("fault", "error"), [
    ("alias", "invalid MCP binding for new"),
    ("duplicate", "duplicate MCP binding for MergePR"),
    ("misplaced", "incompatible MCP binding for MergePR"),
    ("missing", "missing MCP binding for open_pr"),
])
def test_invalid_binding_rejected_before_serving(tmp_path, monkeypatch, fault, error):
    # An invalid declaration must never give delivery a second name or silently unlock merge.
    if fault == "alias":
        tools = mcp.flow_tools(allow_open_pr=True, allow_commands=True)
        monkeypatch.setattr(mcp, "flow_tools", lambda **kwargs: (*tools, ToolSpec("new", OpenPR, "Unwired")))
    elif fault == "duplicate":
        # Both live handlers are valid alone. Only duplicate detection prevents an unlocked override.
        @mcp.tool(MergePR)
        async def second_merge(self, query):
            return await self.caller.live_call(query)

        monkeypatch.setattr(mcp.WorkerMCP, "second_merge", second_merge, raising=False)
    else:
        delivery = vars(mcp.WorkerMCP._complete)["__guards__"]
        if fault == "missing":
            monkeypatch.delitem(delivery, OpenPR)
        else:
            live = vars(mcp.WorkerMCP._live)["__guards__"]
            monkeypatch.setitem(delivery, MergePR, live[MergePR])
            monkeypatch.delitem(live, MergePR)
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    with pytest.raises(ValueError, match=f"^{error}$"):
        mcp.WorkerMCP(UnexpectedFlowTools(), context)


async def test_worker_binding_uses_decorated_handler_and_guards(tmp_path, monkeypatch):
    # An override must take its policy with it and stay scoped to the assignment's allowlist.
    @mcp.tool(FlowHistoryQuery, delivery_lock=True)
    async def history(self, query):
        assert self._delivery_lock.locked()
        return {"flow_id": query.flow_id}

    monkeypatch.setattr(mcp.WorkerMCP, "history", history, raising=False)
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    request = {"method": "tools/call", "params": {"name": "read_flow_history", "arguments": {"flow_id": 1}}}
    server = mcp.WorkerMCP(UnexpectedFlowTools(), context)
    assert (await server._dispatch(request))["structuredContent"] == {"flow_id": 1}
    restricted = mcp.WorkerMCP(UnexpectedFlowTools(), context, allow_commands=False)
    with pytest.raises(ValueError, match="unknown MCP"):
        await restricted._dispatch(request)


async def test_delivery_and_merge_validate_on_opposite_sides_of_lock(tmp_path):
    # A concurrent delivery can finish while merge waits. Its fence must win over invalid input.
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(UnexpectedFlowTools(), context)

    async def invalid(name):
        await server._dispatch({"method": "tools/call", "params": {"name": name, "arguments": {}}})

    async with asyncio.timeout(2):
        async with server._delivery_lock:
            with pytest.raises(ValueError, match="Field required"):
                await invalid("open_pr")
            pending = asyncio.create_task(invalid("merge_pr"))
            await asyncio.sleep(0)
            server.last_result = PreparedDelivery(head_sha="abc", delivery_version=1)
        with pytest.raises(ValueError, match="a completion tool already succeeded"):
            await pending


async def test_delivery_waits_for_merge_serialization(tmp_path, monkeypatch):
    # Delivery must not verify a head while the merge result is still being collected.
    entered, release = asyncio.Event(), asyncio.Event()
    order = []

    def serialize(**kwargs):
        assert server._delivery_lock.locked()
        order.append("serialized")
        return {}

    async def merge(query):
        entered.set()
        await release.wait()
        return SimpleNamespace(model_dump=serialize)

    async def verify(context):
        order.append("verified")
        return VcsOutcome(backend=VcsKind.GIT, branch="flow/test", commit_sha="abc", remote_sha="abc")

    monkeypatch.setattr(mcp, "verify_pushed_outcome", verify)
    caller = SimpleNamespace(live_call=merge, call_tool=AsyncMock(return_value=PreparedDelivery(
        head_sha="abc", delivery_version=1,
    )))
    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(caller, context)
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        tasks.create_task(server._dispatch({"method": "tools/call", "params": {
            "name": "merge_pr", "arguments": {"pr_number": 42, "expected_head_sha": "a" * 40},
        }}))
        await entered.wait()
        asyncio.get_running_loop().call_soon(release.set)
        await server._dispatch({"method": "tools/call", "params": {
            "name": "open_pr", "arguments": {"title": "Implement", "body": "Done"},
        }})
    assert order == ["serialized", "verified"]


async def test_flow_info_does_not_hold_up_completion(tmp_path):
    # A slow read must not prevent the agent from pausing its assignment.
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_read(query):
        started.set()
        await release.wait()
        return SimpleNamespace(model_dump=lambda **kwargs: {})

    context = VcsExecutionContext(tmp_path, "flow/test", "origin", None, None, None, None, None)
    server = mcp.WorkerMCP(SimpleNamespace(live_call=slow_read), context)
    lookup = asyncio.create_task(server._dispatch({"method": "tools/call", "params": {
        "name": "get_flow_info", "arguments": {"flow_id": 2},
    }}))
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert not server._delivery_lock.locked()
        with pytest.raises(ValueError, match="unknown"):
            await server._dispatch({"method": "tools/call", "params": {
                "name": "request_user_input", "arguments": {"message": "pause"},
            }})
        server.last_result = SimpleNamespace()
    finally:
        release.set()
        await asyncio.gather(lookup, return_exceptions=True)
    with pytest.raises(ValueError, match="completion"):
        await lookup
