from contextlib import AsyncExitStack
from unittest.mock import AsyncMock

import httpx

from app.controler.http.api import create_app
from app.worker.config import WorkerSettings
from app.worker.runtime import WorkerRuntime
from tests.access import AccessIssuer
from tests.test_remote_e2e import remote_connection
from tests.test_workspace_dispatch import wait_until


async def test_catalog_unions_live_workers_and_survives_partial_failure(server_runtime, tmp_path, monkeypatch):
    # A rolling upgrade exposes a new model or effort on only one of two Codex workers.
    from app.contracts.catalog import CatalogModel
    from app.worker.agents.model_catalog import CatalogUnavailable

    def model(name, *efforts):
        return CatalogModel(id=name, displayName=name, efforts=list(efforts))

    runtime = server_runtime()
    issuer = AccessIssuer()
    await runtime.access.close()
    runtime.access = issuer.auth
    app = create_app(runtime)
    app.state.runtime = runtime
    path = "/api/settings/model-catalog"
    async with AsyncExitStack() as stack:
        http = await stack.enter_async_context(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
        ))
        assert (await http.get(path)).status_code == 401
        http.headers.update(issuer.headers())
        assert (await http.get(path)).json()["codex"] == {"status": "unavailable", "models": []}
        # One worker allows all three agents but starts with agy. Non-startup
        # catalogs must survive a sibling's failure and merge across workers.
        for i, catalogs in enumerate((
            {"codex": [[model("a"), model("b", "low", "ultra")], [model("d")]],
             "amp": [[model("e", "none", "minimal", "max")], CatalogUnavailable()],
             "agy": [[model("gemini", "high", "low")], []]},
            {"codex": [[model("b", "high"), model("c")], CatalogUnavailable()]},
        )):
            worker = WorkerRuntime(WorkerSettings(worker_id=f"w{i}", worker_token="worker-secret",
                                   allowed_coding_agents=tuple(catalogs), serve_ws_url="wss://unused", worker_root=tmp_path / str(i)))
            for agent, responses in catalogs.items():
                monkeypatch.setattr(worker._agents[agent], "discover_models", AsyncMock(side_effect=responses))
            await stack.enter_async_context(remote_connection(runtime, worker))
            await wait_until(lambda worker=worker: worker._connected)
        before = (await http.get("/api/settings")).json()
        first = (await http.get(path)).json()
        assert first["agy"] == {"status": "ok", "models": [model("gemini", "low", "high").model_dump()]}
        assert first["amp"] == {"status": "ok", "models": [model("e", "max").model_dump()]}
        assert first["codex"]["status"] == "ok"
        assert {m["id"]: sorted(m["efforts"]) for m in first["codex"]["models"]} == {
            "a": [], "b": ["high", "low"], "c": [],
        }
        second = (await http.get(path)).json()
        assert second["amp"] == {"status": "unavailable", "models": []}
        assert second["agy"] == {"status": "ok", "models": []}
        assert second["codex"] == {
            "status": "partial", "models": [model("d").model_dump()],
        }
        assert (await http.get("/api/settings")).json() == before


async def test_codex_transports_share_discovery_without_ambiguous_routing(server_runtime, tmp_path, monkeypatch):
    from app.contracts.catalog import CatalogModel
    from app.controler.workers.catalog import matching_backends, read_catalog

    runtime = server_runtime()
    for i, allowed in enumerate((("codex", "codex-app-server"), ("codex-app-server",), ("codex",))):
        worker = WorkerRuntime(WorkerSettings(
            worker_id=f"w{i}", worker_token="worker-secret", allowed_coding_agents=allowed,
            serve_ws_url="wss://unused", worker_root=tmp_path / str(i),
        ))
        discovery = AsyncMock(return_value=[CatalogModel(id="shared", displayName="Shared", efforts=["low"])])
        monkeypatch.setattr(worker._agents[allowed[0]], "discover_models", discovery)
        if len(allowed) == 2:
            monkeypatch.setattr(worker._agents[allowed[1]], "discover_models", AsyncMock(side_effect=AssertionError))
        async with remote_connection(runtime, worker):
            await wait_until(lambda worker=worker: worker._connected)
            catalog = await read_catalog(runtime.gateway, runtime.worker_sessions, shared_settings=True)
            assert [m.id for m in catalog["codex"].models] == ["shared"]
            discovery.assert_awaited_once()
            assert await matching_backends(runtime.gateway, runtime.worker_sessions, "shared") == [allowed[0]]
