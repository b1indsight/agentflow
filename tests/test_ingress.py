import asyncio
import json
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio
from psycopg import OperationalError

from app.controler.runtime import ServerRuntime
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import FlowState
from app.persistence.store import Store
from tests.webhook_fixtures import issue_event, signed_headers, webhook_client
from tests.workspace_fixtures import register_worker


@pytest.fixture
def runtime(server_runtime) -> ServerRuntime:
    return server_runtime(settings={
        "github_webhook_secret": "webhook-secret", "allowlist": ["alice"], "trigger_label": "flow",
    })


@pytest_asyncio.fixture
async def client(runtime: ServerRuntime) -> AsyncIterator[httpx.AsyncClient]:
    async with webhook_client(runtime) as instance:
        yield instance


async def test_health_and_invalid_signature(client: httpx.AsyncClient) -> None:
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    response = await client.post(
        "/webhook", content=b"{}", headers={"X-Hub-Signature-256": "bad"}
    )
    assert response.status_code == 401


async def test_valid_signature_dispatches_webhook(
    store: Store, runtime, client, current_issue_labels,
) -> None:
    body = json.dumps(issue_event(action="labeled")).encode()
    response = await client.post("/webhook", content=body, headers=signed_headers(body))
    assert response.status_code == 202
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert await asyncio.to_thread(runtime.webhooks.sweep, asyncio.get_running_loop()) == 1
    flow = store.flows.get_active_flow("owner/repo", 7)
    assert flow is not None
    assert flow.state is FlowState.QUEUED
    register_worker(store, "worker-1", repo=flow.repo)
    assert JobSchedulingService(store.database).assign_job("worker-1", "assignment-1") is not None


async def test_receipt_commit_failure_is_not_acknowledged(client, runtime, monkeypatch):
    def unavailable(*args):
        raise OperationalError("secret database URL")

    monkeypatch.setattr(runtime, "receive_webhook", unavailable)
    response = await client.post("/webhook", content=b"{}", headers=signed_headers(b"{}"))
    assert response.status_code == 503
    assert "secret" not in response.text


async def test_missing_delivery_identity_is_rejected(client):
    headers = signed_headers(b"{}")
    del headers["X-GitHub-Delivery"]
    assert (await client.post("/webhook", content=b"{}", headers=headers)).status_code == 400



async def test_streamed_request_body_limit(client, runtime):
    runtime.settings.webhook_max_body_bytes = 3

    async def chunks():
        yield b"{"
        yield b'"large":1}'

    assert (await client.post("/webhook", content=chunks())).status_code == 413
