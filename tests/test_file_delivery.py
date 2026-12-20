"""Exercise assignment-scoped file delivery over real MCP endpoints and duplex Sessions."""

import asyncio
from contextlib import AsyncExitStack

import httpx
import pytest

from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.controler.workflow.service import ControlService
from app.worker.runtime import WorkerRuntime
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.worker_fixtures import call_mcp, worker_settings


@pytest.mark.parametrize("separate", [True, False], ids=["two-workers", "same-worker"])
async def test_file_delivery(store, remote_flow, tmp_path, coding_seed, monkeypatch, separate):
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
            caller = WorkerRuntime(worker_settings(root, worker_id="worker-2"))
            caller.root_lock.acquire()
            stack.callback(caller.root_lock.release)
            caller.initialize()
            monkeypatch.setattr(caller._agents["codex"], "start", run)
            await stack.enter_async_context(remote_connection(server, caller))
        other = ControlService(database=store.database).create_flow("owner/repo", 9, 42, base_branch="trunk")
        receiver, destination = await asyncio.wait_for(endpoints.get(), 15)
        assert (store.flows.get_flow_execution(other.id).worker_id != worker.worker_id) == separate
        client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=15))

        async def register(path="out/count.csv", error=None):
            return await call_mcp(client, sender, "register_file", path=path, error=error)

        report = origin / "out/count.csv"
        report.parent.mkdir()
        report.write_bytes(b"n\n7\n")
        item = await register()
        assert item == await register()
        ref = item["file_ref"]

        async def read(error=None, file_ref=ref):
            return await call_mcp(client, receiver, "read_file", file_ref=file_ref, error=error)

        jobs = store.database.all("SELECT id FROM jobs ORDER BY id")
        with pytest.raises(FileFailure, match="file_not_found"):
            await server.files.read(ref)
        console = await worker.register_file(report)
        await read("file_not_found", console.split("/")[-1])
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
            fetch = server.files.fetch

            async def reuse(link):
                content = await fetch(link)
                store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (source.id,))
                return content

            monkeypatch.setattr(server.files, "fetch", reuse)
            await read("file_not_found")
            assert not (destination / "received").exists()
            await read("file_not_found")
