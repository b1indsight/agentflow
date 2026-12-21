"""Exercise assignment-scoped file delivery over real MCP endpoints and duplex Sessions."""

import asyncio
from contextlib import AsyncExitStack

import httpx
import pytest

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.protocol.tools import ShareFile, ShareOutcome
from app.controler.config import FileShareRule, ServerSettings
from app.controler.workflow.service import ControlService
from app.persistence.console import FileLinkStore
from app.worker.runtime import WorkerRuntime
from app.worker.transfer import WorkerFileService, WorkspaceAccess
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_worker_workspaces import acquire, seeded_pool
from tests.worker_fixtures import call_mcp, worker_settings


@pytest.mark.parametrize(("separate", "cross_repo"), [(True, True), (True, False), (False, False)],
                         ids=["cross-repo", "two-workers", "same-worker"])
async def test_file_delivery(store, remote_flow, tmp_path, coding_seed, monkeypatch, separate, cross_repo):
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
            caller = WorkerRuntime(worker_settings(root, worker_id="worker-2"))
            caller.root_lock.acquire()
            stack.callback(caller.root_lock.release)
            caller.initialize()
            monkeypatch.setattr(caller._agents["codex"], "start", run)
            await stack.enter_async_context(remote_connection(server, caller))
        target_repo = "owner/frontend" if cross_repo else "owner/repo"
        control = ControlService(database=store.database)
        other = control.create_flow(target_repo, 9, 42, base_branch="trunk")
        receiver, destination = await asyncio.wait_for(endpoints.get(), 15)
        assert (store.flows.get_flow_execution(other.id).worker_id != worker.worker_id) == separate
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=15))

        async def register(path="out/count.csv", error=None):
            return await call_mcp(client, sender, "register_file", path=path, error=error)

        report = origin / "out/count.csv"
        report.parent.mkdir()
        report.write_bytes(b"n\n7\n")
        if not separate:
            # Console and Agent requests share the same Worker registration budget.
            request = worker._request_server
            full, release = asyncio.Event(), asyncio.Event()
            waiting = 0

            async def hold_registration(*args, **kwargs):
                nonlocal waiting
                waiting += 1
                if waiting == 4:
                    full.set()
                if waiting <= 4:
                    await release.wait()
                return await request(*args, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(worker, "_request_server", hold_registration)
                async with asyncio.TaskGroup() as group:
                    for _ in range(4):
                        group.create_task(worker.register_file(report))
                    await asyncio.wait_for(full.wait(), 5)
                    try:
                        await register(error="query_busy")
                    finally:
                        release.set()

        item = await register()
        assert item == await register()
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
            assert (destination / (await read())["path"]).read_bytes() == report.read_bytes()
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
            assert len(list((destination / "received").iterdir())) == 1
            assert FileLinkStore(store.database).granted(ref, second)
            await share()

        jobs = store.database.all("SELECT id FROM jobs ORDER BY id")
        with pytest.raises(FileFailure, match="file_not_found"):
            await server.files.read(ref)
        console = await worker.register_file(report)
        console_id = console.split("/")[-1]
        await read("file_not_found", console_id)
        # Reject crossed scopes even if a worker receives an incorrectly routed query.
        workspace_link = FileLinkStore(store.database).get(ref)
        binding = workspace_link.owner.binding
        with pytest.raises(FileFailure, match="file_not_found"):
            await worker.files.read(workspace_link.file_id)
        with pytest.raises(FileFailure, match="file_not_found"):
            await worker.files.read(FileLinkStore(store.database).get(console_id).file_id, binding)
        with pytest.raises(FileFailure, match="file_not_found"):
            await worker.files.read(workspace_link.file_id, binding.model_copy(update={"generation": binding.generation + 1}))
        await read("file_not_found", "0" * 32)
        result = await read()
        received = destination / result["path"]
        assert received.parent == destination / "received"
        assert received.read_bytes() == b"n\n7\n" and result["size_bytes"] == 4
        for content in (b"", b"\xff" * MAX_FILE_BYTES):
            report.write_bytes(content)
            copy = await read()
            assert (destination / copy["path"]).read_bytes() == content
            assert received.read_bytes() == b"n\n7\n"
        report.write_bytes(b"x" * (MAX_FILE_BYTES + 1))
        await read("file_too_large")
        await register(error="file_too_large")
        report.rename(origin / "original")
        await read("file_not_found")
        report.write_bytes(b"replacement")
        await read("file_changed")
        report.unlink()
        (origin / "original").rename(report)
        report.write_bytes(b"ok")
        (origin / "link").symlink_to(report.parent)
        (origin / "alias").hardlink_to(report)
        for path in ("alias", "link/count.csv", "../outside", str(report), ".git/config", "https://example.org/a"):
            await register(path, "file_unreadable")
        (origin / "alias").unlink()
        await register("link/count.csv", "file_unreadable")
        (origin / "out").rename(origin / "real")
        (origin / "out").symlink_to(origin / "real")
        await read("file_unreadable")
        (origin / "out").unlink()
        (origin / "real").rename(origin / "out")
        received.parent.rename(destination / "saved")
        (destination / "received").symlink_to(tmp_path)
        await read("file_unreadable")
        (destination / "received").unlink()
        store.database.exec("UPDATE worker_file_links SET owner=jsonb_set(owner,'{installation_id}','111') "
                            "WHERE link_id=%s", (ref,))
        await read("file_not_found")
        store.database.exec("UPDATE worker_file_links SET owner=jsonb_set(owner,'{installation_id}','42') "
                            "WHERE link_id=%s", (ref,))
        store.database.exec("UPDATE worker_file_links SET owner=jsonb_set(owner,'{binding,repository}',to_jsonb(%s::text)) "
                            "WHERE link_id=%s", ("other/repo", ref))
        await read("file_not_found")
        store.database.exec("UPDATE worker_file_links SET owner=jsonb_set(owner,'{binding,repository}',to_jsonb(%s::text)) "
                            "WHERE link_id=%s", ("owner/repo", ref))
        assert store.database.all("SELECT id FROM jobs ORDER BY id") == jobs
        if separate:
            await link.aclose()
            await read("worker_unavailable")
        else:
            fetch = server.files._fetch

            async def reuse(link):
                content = await fetch(link)
                store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (source.id,))
                return content

            monkeypatch.setattr(server.files, "_fetch", reuse)
            await read("file_not_found")
            assert not (destination / "received").exists()
            await read("file_not_found")


def test_file_share_rules(monkeypatch):
    monkeypatch.setenv("AGENTFLOW_FILE_SHARE_RULES", '[{"installation_id":42,"source":"org/a","target":"org/b"}]')
    assert ServerSettings(database_url="test").file_share_rules == (
        FileShareRule(installation_id=42, source="org/a", target="org/b"),
    )
    monkeypatch.setenv("AGENTFLOW_FILE_SHARE_RULES", '[{"installation_id":42,"source":"org/*","target":"org/b"}]')
    with pytest.raises(ValueError):
        ServerSettings(database_url="test")


async def test_upgrade_keeps_existing_links_private(store):
    files = FileLinkStore(store.database)
    existing = files.register("worker-a", "a" * 32)
    store.database.exec("DROP TABLE worker_file_grants")
    store.database.init_db()
    store.database.init_db()
    assert files.get(existing.link_id) == existing
    assert not store.database.exists("SELECT 1 FROM worker_file_grants")


async def test_file_service_without_runtime(tmp_path):
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 1)
    active = True
    access = WorkspaceAccess(binding, 1, lambda: active)
    files = WorkerFileService(root, lambda: pool)
    received = await files.receive(access, b"report")
    handle = await files.register(str(received["path"]), access)
    assert await files.read(handle, binding) == b"report"

    requests = []

    async def authorize(query: ShareFile) -> ShareOutcome:
        requests.append(query)
        return ShareOutcome(target_flow_id=query.target_flow_id, granted=not query.revoke)

    grant = ShareFile(file_ref="a" * 32, target_flow_id=2)
    assert (await files.share(access, grant, authorize)).granted
    with pytest.raises(FileFailure, match="file_too_large"):
        await files.receive(access, b"x" * (MAX_FILE_BYTES + 1))
    active = False
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.share(access, grant, authorize)
    assert requests == [grant]
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.receive(access, b"late")
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.register(str(received["path"]), access)
