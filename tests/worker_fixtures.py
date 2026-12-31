"""Real runtime setup and scripted remote peers for focused protocol tests."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import SecretStr

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.protocol.execution import RecoveryDescriptor
from app.contracts.protocol.messages import Register
from app.contracts.validation import parse_worker_input
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.dispatch_queue import Execution
from app.controler.workers.transport import control_ack, serve_worker
from app.domain.ask import InferenceCapability, StandaloneAskInput, StandaloneAskOutput
from app.domain.models import Job, WorkspaceInventory
from app.worker.config import WorkerSettings
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.runtime import WebSocketTransport, WorkerRuntime, validate_worker_environment
from tests.fakes import Socket
from tests.wire import default_inventory as inventory
from tests.wire import register_message


class UnexpectedFlowTools:
    """Fail on any Flow interaction the test caller has not opted into."""

    async def live_call(self, query):
        raise AssertionError(f"unexpected Flow tool: {type(query).__name__}")


async def call_mcp(client: httpx.AsyncClient, context, name: str, *, error=None, hidden=(), **arguments):
    """Call a real assignment endpoint. Check the whole response before exposing test diagnostics."""
    response = await client.post(context.mcp_url, headers={
        "Authorization": f"Bearer {context.mcp_token.get_secret_value()}",
    }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": name, "arguments": arguments,
    }})
    if any(marker in response.text for marker in hidden):
        pytest.fail("Private history data reached the MCP caller")
    result = response.json()["result"]
    if error:
        assert result["isError"] and error == result["content"][0]["text"], result
        return
    assert not result.get("isError"), result
    return result.get("structuredContent")


def worker_settings(
    worker_root: Path,
    *,
    worker_id: str = "worker-1",
    worker_token: str | SecretStr = "worker-secret",
    serve_ws_url: str = "wss://unused",
    **overrides: Any,
) -> WorkerSettings:
    token = worker_token if isinstance(worker_token, SecretStr) else SecretStr(worker_token)
    return WorkerSettings(
        worker_id=worker_id,
        worker_token=token,
        serve_ws_url=serve_ws_url,
        worker_root=worker_root,
        **overrides,
    )


def stub_standalone_ask(patch, runtime, answer):
    """Keep workspace preparation on the real runner when stubbing supplied-message calls."""

    run = runtime.asks.ask

    async def dispatch(request, **kwargs):
        return await (answer if isinstance(request, StandaloneAskInput) else run)(request, **kwargs)

    patch.setattr(runtime.asks, "ask", dispatch)


class StubStandaloneAsk:
    """Runtime mixin scripting only the model answer, not dispatch or result handling."""

    def __init__(self, text: str = "Stub answer", fn=None):
        self._text, self._fn = text, fn

    def inference_capability(self):
        return InferenceCapability(adapter_version="codex/v1")

    async def ask(self, task, *, coding_agent=None, model=None, effort=None):
        if self._fn is not None:
            return await self._fn(task, coding_agent=coding_agent, model=model, effort=effort)
        return StandaloneAskOutput(
            request_id=task.request_id, request_digest=task.digest, adapter_version="codex/v1",
            text=self._text,
        )


async def worker_runtime(*, execution: WorkerExecution, worker_token="test", read_history=None):
    """Mount an execution paused at a fault boundary on a normally initialized runtime."""
    runtime = WorkerRuntime(worker_settings(
        execution.state.worker_root, worker_id=execution.worker_id, worker_token=worker_token,
    ))
    runtime.root_lock.acquire()
    try:
        runtime.initialize()
        await runtime.workspaces.provision("owner/repo")
    finally:
        runtime.root_lock.release()
    execution._on_change = runtime.notify
    runtime.executions[execution.state.flow_id] = execution
    if read_history is not None:
        async def history(query):
            return await asyncio.to_thread(read_history, query)

        runtime.read_history = history  # type: ignore[method-assign]
    return runtime


async def run_worker(runtime, connection):
    validate_worker_environment(runtime.settings)
    acquired = False
    if runtime.settings.execute and not runtime.root_lock.locked:
        runtime.root_lock.acquire()
        acquired = True
    try:
        runtime.initialize()
        await runtime.transport.serve(WebSocketTransport(connection), runtime._build_callbacks)
    finally:
        if acquired:
            runtime.root_lock.release()


async def serve_socket(
    handler, socket, *, worker_id: str | None = None, token: str = "worker-secret"
) -> None:
    resolved = worker_id or getattr(socket, "worker_id", None) or socket.headers["x-flowtool-worker-id"]
    await serve_worker(
        socket, serve=handler.serve_worker_session, authenticate={token: resolved}.get
    )


def bind_recovered_job(callbacks: ServerCallbacks, job: Job) -> Execution:
    """Install already-dispatched work without scheduling a new worker.execute."""
    assert job.assignment_token is not None
    entry = callbacks.dispatch.ensure(job.required_flow_id, job.id, job.assignment_token)
    entry.bind(job)
    return entry


def server_callbacks(runtime, worker_id, epoch):
    """Construct per-connection callbacks for focused preparation/evidence checks."""
    return ServerCallbacks(
        runtime.coordinator,
        worker_id=worker_id,
        register=register_message(worker_id, inventory_items=inventory()),
        session=Session(Socket(), parse=parse_worker_input, make_ack=control_ack, epoch=epoch),
        database=runtime.database,
        results=runtime.results,
    )


async def open_coding_session(runtime, *, inventory_complete=True):
    callbacks = server_callbacks(runtime, "worker-1", "epoch")
    callbacks.session.send = AsyncMock(return_value=True)
    callbacks.bind(Dispatcher())
    callbacks.routes.freeze()
    callbacks.register.inventory_complete = inventory_complete
    callbacks.on_published()
    await callbacks.on_opened()
    return callbacks


async def prepare_and_poll(callbacks: ServerCallbacks) -> None:
    await callbacks.routes.prepare()
    await callbacks.poll()


def recovery_registration(
    store, job, *, state: Literal["started", "succeeded", "failed"] | None = None,
    assignment_token: str | None = None, executor_active: bool = False, result_digest: str | None = None,
) -> Register:
    """Report the same concrete locations and binding selected by the real repository."""
    recovery = None
    if state is not None:
        token = job.assignment_token if assignment_token is None else assignment_token
        recovery = RecoveryDescriptor(
            job_id=job.id, assignment_token=token, state=state,
            executor_active=executor_active, result_digest=result_digest,
        )
    bindings = {
        item.workspace: item for item in store.flows.get_worker_executions(job.assigned_worker_id)
    }
    items = []
    for workspace in store.workers.list_workspaces(job.assigned_worker_id):
        binding = bindings.get(workspace.workspace)
        items.append(
            WorkspaceInventory(
                workspace=workspace.workspace,
                repository=workspace.repository,
                generation=workspace.generation,
                flow_id=binding.flow_id if binding else None,
            )
        )
    return register_message(job.assigned_worker_id, recovery, inventory_items=items)
