"""Exercise assignment-scoped file delivery over real MCP endpoints and duplex Sessions."""

import asyncio
from contextlib import AsyncExitStack
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.execution import CodingTask
from app.contracts.protocol.tools import ShareFile, ShareOutcome
from app.controler.config import FileShareRule, ServerSettings
from app.controler.workflow.service import ControlService
from app.persistence.console import FileLinkStore
from app.worker.execution.lifecycle import WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from app.worker.transfer import WorkerFileService, WorkspaceAccess
from tests.access import AccessIssuer
from tests.test_remote_e2e import prepare_caller, remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_worker_workspaces import acquire, seeded_pool
from tests.worker_fixtures import call_mcp, worker_settings


async def test_artifact_snapshot_is_only_executable_in_its_flow_frame(remote_flow, monkeypatch):
    source, server, _, worker, agent = remote_flow
    start = agent.start
    endpoint = asyncio.Queue()

    async def run(task, cwd, *, context, **kwargs):
        if not context or not context.github:
            return await start(task, cwd, context=context, **kwargs)
        await endpoint.put((context, cwd))
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", run)
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(remote_connection(server, worker))
        sender, cwd = await asyncio.wait_for(endpoint.get(), 15)
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=15))
        issuer = AccessIssuer()
        stack.push_async_callback(issuer.auth.close)
        app = await issuer.install(server)
        http = await stack.enter_async_context(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
        ))
        path = cwd / "chart.html"
        path.write_bytes(b"\xff")
        await call_mcp(client, sender, "register_artifact", path="../chart.html", error="file_not_found")
        for invalid in ("chart.html", str(path), "app.js"):
            await call_mcp(client, sender, "register_artifact", path=invalid, error="file_unreadable")
        original = "<script>document.title='chart'</script>"
        path.write_text(original)
        regular = await call_mcp(client, sender, "register_file", path=path.name)
        result = await call_mcp(client, sender, "register_artifact", path=path.name)
        assert result["artifact_ref"].startswith("artifact:")
        ref = result["artifact_ref"].removeprefix("artifact:")
        path.write_text("changed")
        path.unlink()
        url = f"/api/flows/{source.id}/artifacts/{ref}"
        assert (await http.get(url)).status_code in (401, 403)
        http.headers.update(issuer.headers())
        for denied in (f"/api/files/{ref}", f"/api/flows/{source.id + 1}/artifacts/{ref}",
                       f"/api/flows/{source.id}/artifacts/{regular['file_ref']}"):
            assert (await http.get(denied)).status_code == 404
        missing = await http.get(f"/api/flows/{source.id + 1}/artifacts/{ref}", headers={"Sec-Fetch-Dest": "iframe"})
        assert missing.status_code == 404 and "已失效" in missing.text
        await call_mcp(client, sender, "read_file", file_ref=ref, error="file_not_found")
        plain = await http.get(url)
        assert plain.text == original and plain.headers["content-type"].startswith("text/plain")
        preview = await http.get(url, headers={"Sec-Fetch-Dest": "iframe"})
        assert preview.text == original and preview.headers["content-type"] == "text/html; charset=utf-8"
        assert preview.headers["cache-control"] == "no-store"
        policy = preview.headers["content-security-policy"]
        assert "sandbox allow-scripts;" in policy and "default-src 'none'" in policy
        assert "allow-same-origin" not in policy and "frame-ancestors 'self'" in policy


@pytest.mark.parametrize("mode", ["cross-repo", "two-workers", "same-worker"])
async def test_file_delivery(store, remote_flow, tmp_path, coding_seed, monkeypatch, mode):
    separate = mode != "same-worker"
    cross_repo = mode == "cross-repo"
    source, server, _, worker, agent = remote_flow
    start = agent.start
    endpoints = asyncio.Queue()

    async def run(task, cwd, *, context, **kwargs):
        if not context or not context.github:
            return await start(task, cwd, context=context, **kwargs)
        await endpoints.put((context, cwd))
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", run)
    async with AsyncExitStack() as stack:
        link = await stack.enter_async_context(AsyncExitStack())
        await link.enter_async_context(remote_connection(server, worker))
        sender, origin = await asyncio.wait_for(endpoints.get(), 15)
        if separate:
            store.workers.drain(worker.worker_id, True)
            root = tmp_path / "caller"
            coding_seed(tmp_path / "second", root, "remote")
            if cross_repo:
                (root / "repos/owner/repo").rename(root / "repos/owner/frontend")
            caller = prepare_caller(stack, root, monkeypatch, run)
            await stack.enter_async_context(remote_connection(server, caller))
        target_repo = "owner/frontend" if cross_repo else "owner/repo"
        control = ControlService(database=store.database)
        other = control.flow_service.create_flow(target_repo, 9, 42, base_branch="trunk", priority=source.priority)
        receiver, destination = await asyncio.wait_for(endpoints.get(), 15)
        assert (store.flows.get_flow_execution(other.id).worker_id != worker.worker_id) == separate
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=15))

        async def register(error=None):
            return await call_mcp(client, sender, "register_file", path="count.csv", error=error)

        report = origin / "count.csv"
        report.write_bytes(b"n\n7\n")
        if not separate:
            # Both entry points must reject requests when the shared slots are full.
            async with AsyncExitStack() as busy:
                for _ in range(4):
                    await busy.enter_async_context(worker.transport._registration())
                with pytest.raises(FileFailure, match="query_busy"):
                    await worker.register_file(report)
                await register(error="query_busy")

        jobs = store.database.all("SELECT id FROM jobs ORDER BY id")
        item = await register()
        assert item != await register()
        ref = item["file_ref"]

        async def read(error=None, file_ref=ref):
            return await call_mcp(client, receiver, "read_file", file_ref=file_ref, error=error)

        if cross_repo:
            async def share(error=None, *, revoke=False, target=other.id, actor=sender):
                return await call_mcp(client, actor, "share_file", file_ref=ref, target_flow_id=target,
                                      revoke=revoke, error=error)

            denied = "file_not_found"
            await read(denied)
            await share(denied)
            rule = FileShareRule(installation_id=42, source=source.repo, target=other.repo)
            server.files.rules = (FileShareRule(installation_id=42, source=other.repo, target=source.repo),)
            await share(denied)
            server.files.rules = (rule,)
            await read(denied)
            await share(denied, actor=receiver, target=source.id)
            await share(denied, target=source.id)
            outsider = store.flows.create_flow(target_repo, 10, 77)
            await share(denied, target=outsider.id)
            second = store.flows.create_flow(target_repo, 11, 42)
            await share(target=second.id)
            await read(denied)
            expected = {"target_flow_id": other.id, "target_attempt_id": other.current_attempt_id, "granted": True}
            assert await share() == await share() == expected
            received = Path((await read())["path"])
            assert received.read_bytes() == report.read_bytes()
            server.files.rules = ()
            await read(denied)
            assert await share(revoke=True) == await share(revoke=True) == {
                "target_flow_id": other.id, "granted": False,
            }
            server.files.rules = (rule,)
            await read(denied)
            await share()
            assert FileLinkStore(store.database).granted(ref, second)
            store.database.exec("UPDATE worker_file_grants SET target_attempt_id=%s WHERE target_flow_id=%s",
                                (second.required_attempt_id, other.id))
            await read(denied)
            await share()

            fetch = server.files._fetch

            async def revoke_before_send(link):
                content = await fetch(link)
                await share(revoke=True)
                return content

            with monkeypatch.context() as patch:
                patch.setattr(server.files, "_fetch", revoke_before_send)
                await read(denied)
            assert len(list(received.parent.iterdir())) == 1
            assert store.database.all("SELECT id FROM jobs ORDER BY id") == jobs
            assert FileLinkStore(store.database).granted(ref, second)
            return

        with pytest.raises(FileFailure, match="file_not_found"):
            await server.files.read(ref)
        console = await worker.register_file(report)
        console_id = console.split("/")[-1]
        await read("file_not_found", console_id)
        await read("file_not_found", "0" * 32)
        result = await read()
        received = destination / result["path"]
        assert store.database.all("SELECT id FROM jobs ORDER BY id") == jobs
        assert Path(result["path"]).is_absolute() and not received.is_relative_to(destination)
        assert received.read_bytes() == b"n\n7\n" and result["size_bytes"] == 4
        if not separate:
            fetch = server.files._fetch

            async def reuse(link):
                content = await fetch(link)
                store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (source.id,))
                return content

            monkeypatch.setattr(server.files, "_fetch", reuse)
            await read("file_not_found")
            assert list(received.parent.iterdir()) == [received]
            await read("file_not_found")
            return

        for content in (b"", b"\xff" * MAX_FILE_BYTES):
            report.write_bytes(content)
            assert Path((await read())["path"]).read_bytes() == b"n\n7\n"
            copy = await read(file_ref=(await register())["file_ref"])
            assert (destination / copy["path"]).read_bytes() == content
            assert received.read_bytes() == b"n\n7\n"
        report.write_bytes(b"x" * (MAX_FILE_BYTES + 1))
        assert Path((await read())["path"]).read_bytes() == received.read_bytes()
        await register(error="file_too_large")
        report.rename(origin / "original")
        assert Path((await read())["path"]).read_bytes() == received.read_bytes()
        report.write_bytes(b"replacement")
        assert Path((await read())["path"]).read_bytes() == received.read_bytes()
        owner = FileLinkStore(store.database).get(ref).owner
        wrong_repo = owner.binding.model_copy(update={"repository": "other/repo"})
        update = "UPDATE worker_file_links SET owner=%s::jsonb WHERE link_id=%s"
        for change in ({"installation_id": 111}, {"binding": wrong_repo}):
            store.database.exec(update, (owner.model_copy(update=change).model_dump_json(), ref))
            await read("file_not_found")
        store.database.exec(update, (owner.model_dump_json(), ref))
        await link.aclose()
        await read("worker_unavailable")


def test_file_share_rules(monkeypatch):
    monkeypatch.setenv("AGENTFLOW_FILE_SHARE_RULES", '[{"installation_id":42,"source":"org/a","target":"org/b"}]')
    assert ServerSettings(database_url="test").file_share_rules == (
        FileShareRule(installation_id=42, source="org/a", target="org/b"),
    )
    monkeypatch.setenv("AGENTFLOW_FILE_SHARE_RULES", '[{"installation_id":42,"source":"org/*","target":"org/b"}]')
    with pytest.raises(ValueError):
        ServerSettings(database_url="test")


@pytest.mark.isolated_schema
async def test_upgrade_keeps_existing_links_private(store):
    files = FileLinkStore(store.database)
    existing = files.register("worker-a", "a" * 32)
    store.database.exec("DROP TABLE worker_file_grants")
    store.database.init_db()
    store.database.init_db()
    assert files.get(existing.link_id) == existing
    assert not store.database.exists("SELECT 1 FROM worker_file_grants")


@pytest.fixture
async def workspace_report(tmp_path):
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    access = WorkspaceAccess(binding, 1, lambda: True)
    files = WorkerFileService(root, lambda: pool)
    received = await files.receive(access, b"report")
    handle = await files.register_workspace(received["path"], access)
    return files, access, pool.get(binding).path, received["path"], handle


async def test_artifact_snapshots_are_private_and_bound_after_restart(workspace_report):
    files, access, workspace, _, shared = workspace_report
    binding = access.binding
    app = workspace / "app.html"
    app.write_text("第一版")
    handle = await files.register_workspace(app.name, access, artifact=True)
    app.write_text("第二版")
    second = await files.register_workspace(app.name, access, artifact=True)
    restarted = WorkerFileService(files._root, lambda: pytest.fail("snapshot requested a checkout"))
    assert await restarted.read(handle, binding, artifact_attempt_id=1) == "第一版".encode()
    assert await restarted.read(second, binding, artifact_attempt_id=1) == "第二版".encode()
    for ref, attempt in ((handle, None), (handle, 2), (shared, 1)):
        with pytest.raises(FileFailure, match="file_not_found"):
            await restarted.read(ref, binding, artifact_attempt_id=attempt)
    with pytest.raises(FileFailure, match="file_not_found"):
        await restarted.read(handle)
    snapshot = files._root / "files" / "artifacts" / str(binding.flow_id) / "1" / handle
    with pytest.raises(FileFailure, match="file_not_found"):
        await restarted.register_console(snapshot, "codex")
    snapshot.write_text("改动")
    with pytest.raises(FileFailure, match="file_changed"):
        await restarted.read(handle, binding, artifact_attempt_id=1)
    app.write_bytes(b"a" * (MAX_FILE_BYTES + 1))
    with pytest.raises(FileFailure, match="file_too_large"):
        await files.register_workspace(app.name, access, artifact=True)


async def test_file_service_without_runtime(workspace_report):
    files, access, workspace, path, handle = workspace_report
    binding = access.binding
    restarted = WorkerFileService(files._root, lambda: pytest.fail("snapshot requested a checkout"))
    assert await restarted.read(handle, binding) == b"report"
    Path(path).rename(Path(path).with_suffix(".old"))
    Path(path).write_bytes(b"replacement")
    with pytest.raises(FileFailure, match="file_changed"):
        await files.register_workspace(path, access)
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.register_console(Path(path), "codex")
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.register_workspace(path, WorkspaceAccess(binding, 2, lambda: True))
    report = workspace / "report"
    report.write_bytes(b"new")
    console = await files.register_console(report, "codex")
    stale = binding.model_copy(update={"generation": binding.generation + 1})
    for key, scope in ((handle, None), (console, binding), (handle, stale)):
        with pytest.raises(FileFailure, match="file_not_found"):
            await files.read(key, scope)

    with pytest.raises(FileFailure, match="file_too_large"):
        await files.receive(access, b"x" * (MAX_FILE_BYTES + 1))
    access = WorkspaceAccess(binding, 1, lambda: False)
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.receive(access, b"late")
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.register_workspace(path, access)


async def test_share_checks_lease_before_controller_authorization(workspace_report):
    from app.worker.transport.client import WorkerTransportClient

    _, access, *_ = workspace_report
    client = Mock(spec=WorkerTransportClient)
    execution = Mock()
    assignment = Mock(
        job_id=1, assignment_token="token",
        binding=access.binding, task=CodingTask.model_construct(attempt_id=1),
    )
    execution.lease.side_effect = [assignment, assignment, assignment, None]
    grant = ShareFile(file_ref="a" * 32, target_flow_id=2)
    client._flow_request.return_value.outcome = ShareOutcome(target_flow_id=2, granted=True)
    assert (await WorkerTransportClient._transfer_file(client, execution, assignment, grant))["granted"]
    with pytest.raises(WorkerProtocolError, match="file_not_found"):
        await WorkerTransportClient._transfer_file(client, execution, assignment, grant)
    client._flow_request.assert_awaited_once()
    assert client._flow_request.await_args.args[0].query == grant


async def test_workspace_rejects_unsafe_paths(workspace_report):
    files, access, workspace, relative, handle = workspace_report
    report = workspace / relative
    (workspace / "alias").hardlink_to(report)
    with pytest.raises(FileFailure, match="file_unreadable"):
        await files.register_workspace("alias", access)
    (workspace / "alias").unlink()
    report.parent.rename(workspace / "saved")
    report.parent.symlink_to(workspace / "saved")
    for path in ("../outside", str(workspace / "saved" / report.name)):
        with pytest.raises(FileFailure, match="file_not_found"):
            await files.register_workspace(path, access)
    for path in (relative, ".git/config", "https://example.org/a"):
        with pytest.raises(FileFailure, match="file_unreadable"):
            await files.register_workspace(path, access)
    assert await files.read(handle, access.binding) == b"report"
    with pytest.raises(FileFailure, match="file_unreadable"):
        await files.receive(access, b"unsafe")


async def test_creator_reviews_revised_file_before_archive(store, remote_flow, tmp_path, coding_seed, monkeypatch):
    from app.domain.models import CodingOutput, FlowState, TurnFinish
    from app.worker.agent_models import CodingExecutionResult
    from tests.test_workspace_dispatch import wait_until

    parent, server, _, worker, agent = remote_flow
    original = agent.start
    turns = asyncio.Queue()

    async def expose(prompt, cwd, context):
        answer = asyncio.get_running_loop().create_future()
        turns.put_nowait((context, cwd, answer, prompt))
        return await answer

    async def start(task, cwd, *, context, **kwargs):
        if not context or not context.github:
            return await original(task, cwd, context=context, **kwargs)
        return await expose(task, cwd, context)

    async def resume(session_id, prompt, *, cwd, context, **kwargs):
        return await expose(prompt, cwd, context)

    def finish(answer, summary, message, notify):
        output = CodingOutput(summary=summary, addressed=[], deferred=[],
                              finish=TurnFinish(message=message, notify=notify))
        answer.set_result(CodingExecutionResult("session-1", output.model_dump_json(), 0))

    root = tmp_path / "second-worker"
    coding_seed(tmp_path / "child", root, "remote")
    second = WorkerRuntime(worker_settings(
        root, worker_id="worker-2", worker_repo_workspace_limit=1, worker_workspace_budget_bytes=0,
    ))
    for backend in (agent, second._agents["codex"]):
        monkeypatch.setattr(backend, "start", start)
        monkeypatch.setattr(backend, "resume", resume)
    async with AsyncExitStack() as stack, asyncio.timeout(30):
        second.root_lock.acquire()
        stack.callback(second.root_lock.release)
        second.initialize()
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False))
        await stack.enter_async_context(remote_connection(server, worker))
        creator, destination, reply, _ = await turns.get()
        store.workers.drain(worker.worker_id, True)
        await stack.enter_async_context(remote_connection(server, second))
        recipients = [f"flow:{parent.id}"]
        child = (await call_mcp(client, creator, "create_flow", task_content="Count rows",
                                base_branch="trunk", notify=recipients))["flow_id"]
        for count in (7, 6):
            sender, origin, result, _ = await turns.get()
            assert store.flows.get_flow_execution(child).worker_id == second.worker_id
            store.workers.drain(worker.worker_id, False)
            (origin / "count.csv").write_text(str(count))
            ref = (await call_mcp(client, sender, "register_file", path="count.csv"))["file_ref"]
            finish(reply, "Waiting", "Await report", [])
            finish(result, f"{count} rows", ref, None)
            await wait_until(lambda: all(store.flows.get_flow(i).state is FlowState.REVIEW for i in (parent.id, child)))
            server.notifications.sweep()
            store.database.exec("UPDATE jobs SET payload=payload-'activate_after' WHERE payload ? 'activate_after'")
            server.service.dispatch_pending_inputs()
            creator, destination, reply, prompt = await turns.get()
            assert ref in prompt
            received = await call_mcp(client, creator, "read_file", file_ref=ref)
            assert (destination / received["path"]).read_text() == str(count)
            if count == 7:
                await call_mcp(client, creator, "send_coding_command", flow_id=child,
                               instruction="Exclude header", notify=recipients)
        build = origin / "build"
        build.mkdir()
        (build / "count.o").write_bytes(b"generated")
        receipt = await call_mcp(client, creator, "confirm_completion", flow_id=child)
        assert receipt == {"flow_id": child, "status": "archived", "remaining": 0}
        assert store.flows.get_flow(child).archive_summary == "6 rows"
        assert (build / "count.o").read_bytes() == b"generated"
        store.workers.drain(worker.worker_id, True)
        await call_mcp(client, creator, "create_flow", task_content="Reuse the checkout",
                       base_branch="trunk", notify=recipients)
        _, reused, _, _ = await turns.get()
        assert reused == origin
        assert not build.exists()
        assert not (origin / "count.csv").exists()
        assert Path(received["path"]).read_text() == "6"
        again = await call_mcp(client, creator, "read_file", file_ref=ref)
        assert Path(again["path"]).read_text() == "6"


async def test_console_rejects_case_aliases_of_private_files(workspace_report):
    files, _, workspace, path, _ = workspace_report
    root = files._root
    alias = root / "FILES" / Path(path).relative_to(root / "files")
    checkout = root / "WORKSPACES" / workspace.relative_to(root / "workspaces")
    assert files.requires_session(checkout / "report")
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.register_console(alias, "codex")
    if alias.exists():
        identity = alias.stat()
        handle = files._register_source("codex", {"path": str(alias), "device": identity.st_dev,
                                                   "inode": identity.st_ino})
        with pytest.raises(FileFailure, match="file_not_found"):
            await files.read(handle)
