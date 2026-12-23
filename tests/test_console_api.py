"""Owner authentication, whitelist reads and installed static routing contracts."""

import asyncio
import base64
import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing, closing
from datetime import timedelta
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import ValidationError
from starlette.testclient import TestClient

from app.contracts import console as console_api
from app.contracts.input_images import MAX_IMAGE_BYTES, image_ref
from app.contracts.protocol.execution import AgentUsage, ExecutionStopped, TokenUsage, UsageWindow
from app.contracts.turn import TurnContext
from app.controler.console.events import REPLAY_LIMIT, FlowEventStream
from app.controler.console.sync import ConsoleSynchronizer
from app.controler.http.api import create_app
from app.controler.workflow.service import ControlService
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import InferenceMessage, InferenceTask
from app.domain.models import (
    ArchiveReason,
    DeliveryState,
    Flow,
    FlowState,
    JobKind,
    JobState,
    ReviewItemKind,
)
from app.domain.review_models import BatchState, FeedbackUpdate
from app.github import Batch, PullRequest
from app.github import repositories as repo_api
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.persistence.console_schema import CONSOLE_NOTIFY
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import ControllerListener
from app.telemetry.metrics import Metrics
from tests.access import AccessIssuer
from tests.flow_fixtures import (
    PNG_IMAGE,
    activity_record,
    apply_flow_event,
    enqueue_job,
    later,
    sql_all,
    sql_exec,
    sql_one,
)
from tests.github import RecordingGitHub
from tests.test_cancel_drain import running
from tests.test_conversation_history import SESSION, codex_agent, message, rollout
from tests.test_coordinator import apply_result, coordinator
from tests.test_merge import route_merge
from tests.test_revision_delivery import revision_output, verified_result
from tests.test_workflow_transactions import accepted_coding
from tests.workspace_fixtures import register_worker, report_settled


@pytest.fixture
def console_runtime(store, tmp_path):
    from app.controler.console.job_history import JobHistory

    issuer = AccessIssuer()
    console = ConsoleSynchronizer(SimpleNamespace(), database=store._db)
    return SimpleNamespace(
        database=store._db,
        settings=issuer.settings,
        access=issuer.auth,
        issuer=issuer,
        metrics=Metrics(),
        service=ControlService(database=store._db),
        startup=lambda: None,
        shutdown=issuer.auth.close,
        console_store=ConsoleStore(store._db),
        console=console,
        job_history=JobHistory(store._db, SimpleNamespace(), tmp_path, console),
        conversations=SimpleNamespace(read=AsyncMock()),
        worker_sessions=set(),
        request_skill_sync=Mock(),
    )


@pytest.fixture
def client(console_runtime):
    with TestClient(create_app(console_runtime)) as test_client:
        yield test_client


@pytest.fixture
def headers(console_runtime):
    return console_runtime.issuer.headers()


def test_input_image_requires_owner_and_matching_flow(client, service, headers):
    png = base64.b64decode(PNG_IMAGE.split(",")[1]).ljust(MAX_IMAGE_BYTES, b"\0")
    url = "data:image/png;base64," + base64.b64encode(png).decode()
    flow = service.create_flow("owner/repo", None, 42, task_content="", images=[url])
    other = service.create_flow("owner/repo", None, 42, task_content="Other")
    suffix = "/input-images/" + image_ref(url).removeprefix("image:")
    path = f"/api/flows/{flow.id}" + suffix
    assert client.get(path).status_code == 401
    assert client.get(f"/api/flows/{other.id}" + suffix, headers=headers).status_code == 404
    assert client.get(path + "x", headers=headers).status_code == 422
    response = client.get(path, headers=headers)
    assert response.status_code == 200 and response.content == png
    assert response.headers["content-type"] == "image/png"
    assert response.headers["cache-control"] == "no-store"


def test_settings_are_owner_only_durable_and_reject_stale_tabs(client, headers, store):
    amp_model = " anthropic/claude-opus-5-5 "
    from app.persistence.database import Database
    from app.persistence.workers import SettingsStore

    models = {
        "codex": {"model": " gpt-custom ", "effort": "max", "utility_model": " gpt-fast ", "utility_effort": "low"},
        "amp": {"model": amp_model, "effort": "xhigh", "utility_model": amp_model, "utility_effort": "low"},
        "agy": {"model": " gemini-4-neon ", "effort": "high", "utility_model": " gemini-flash ", "utility_effort": None},
        "future-acp": {"model": "custom/model", "effort": "low"},
    }
    payload = {"models": models, "expected_revision": 0}
    assert client.get("/api/settings").status_code == 401
    assert client.put("/api/settings", json=payload).status_code == 401
    initial = client.get("/api/settings", headers=headers)
    assert initial.status_code == 200
    assert initial.json() == {"models": {}, "revision": 0}
    assert initial.headers["cache-control"] == "no-store"
    assert client.put("/api/settings", json=payload, headers={
        **headers, "Origin": "https://other.test",
    }).status_code == 403
    # An older console and a new console must still share the same revision fence.
    with ThreadPoolExecutor(2) as executor:
        responses = list(executor.map(lambda path: client.put(path, json=payload, headers=headers),
                                      ["/api/settings", "/api/settings/values/coding-models"]))
    assert sorted(response.status_code for response in responses) == [200, 409]
    conflict = next(response for response in responses if response.status_code == 409)
    assert conflict.json() == {"detail": "settings_conflict"}
    saved = {
        "models": {
            agent: {
                "model": entry["model"].strip(),
                "effort": entry["effort"],
                "utility_model": entry["utility_model"].strip() if "utility_model" in entry else None,
                "utility_effort": entry.get("utility_effort"),
            }
            for agent, entry in models.items()
        },
        "revision": 1,
    }
    assert client.get("/api/settings", headers=headers).json() == saved
    # Schema initialization / a second server must retain the saved values.
    with closing(Database(store.database_url)) as other:
        other.init_db()
        assert SettingsStore(other).get().model_dump() == saved
    effort_only = client.put("/api/settings", json={
        "models": {"agy": {"model": "  ", "effort": "low"}}, "expected_revision": 1,
    }, headers=headers)
    assert effort_only.json() == {
        "models": {"agy": {"model": None, "effort": "low", "utility_model": None, "utility_effort": None}},
        "revision": 2,
    }
    reset = client.put("/api/settings", json={"models": {}, "expected_revision": 2}, headers=headers)
    assert reset.json() == {"models": {}, "revision": 3}


def test_settings_can_retain_but_not_copy_a_legacy_effort(client, headers, store):
    from app.domain.models import AgentModelSettings
    from app.persistence.workers import SettingsStore

    SettingsStore(store.database).update(
        {
            "codex": AgentModelSettings(
                model="prior", effort="ultra",
                utility_model="prior-fast", utility_effort="ultra",
            ),
        },
        expected_revision=0,
    )
    path = "/api/settings/values/coding-models"
    models = client.get(path, headers=headers).json()["models"]
    models["agy"] = {"model": None, "effort": "max", "utility_model": None, "utility_effort": None}
    payload = {"models": models, "expected_revision": 1}
    assert client.put(path, json=payload, headers=headers).json() == {"models": models, "revision": 2}
    assert client.put(path, json=payload, headers=headers).status_code == 409
    # Updating utility independently can still retain an untouched legacy coding effort.
    models["codex"]["utility_model"] = "fast-new"
    models["codex"]["utility_effort"] = "low"
    assert client.put(path, json={"models": models, "expected_revision": 2}, headers=headers).json() == {
        "models": models, "revision": 3,
    }
    models["codex"]["model"] = "other"
    assert client.put(path, json={"models": models, "expected_revision": 3}, headers=headers).status_code == 422
    models["codex"]["model"] = "prior"
    models["codex"]["utility_model"] = "other-fast"
    models["codex"]["utility_effort"] = "ultra"
    assert client.put(path, json={"models": models, "expected_revision": 3}, headers=headers).status_code == 422


def test_worker_agent_override_is_scoped_and_survives_reconnect(headers, client, store):
    path = "/api/settings/values/worker-agents"
    register_worker(store, "a", allowed_coding_agents=["codex", "amp"])
    register_worker(store, "b")
    body = {"worker_id": "a", "default_coding_agent": "amp", "expected_default_coding_agent": None}
    assert client.put(path, json=body).status_code == 401
    unsupported = client.put(path, json={**body, "worker_id": "b"}, headers=headers)
    assert unsupported.status_code == 422 and unsupported.json() == {"detail": "unsupported_worker_agent"}
    assert client.put(path, json=body, headers=headers).status_code == 200
    assert client.put(path, json=body, headers=headers).status_code == 409
    # Re-registration can revoke a capability; it must not overwrite the operator's setting.
    register_worker(store, "a", epoch="next")
    a, b = client.get(path, headers=headers).json()["workers"]
    assert a["default_coding_agent"] == "amp" and a["allowed_coding_agents"] == ["codex"]
    assert b["default_coding_agent"] is None
    reset = client.put(path, json={**body, "default_coding_agent": None, "expected_default_coding_agent": "amp"},
                       headers=headers)
    assert reset.json()["workers"][0]["default_coding_agent"] is None


def test_skill_repository_can_be_selected_and_cleared_without_changing_models(console_runtime, client, headers, recording_resources, monkeypatch):
    from app.persistence.workers import SettingsStore, TextSetting

    # The sync consumer must see the committed value even if it runs immediately.
    synced = []
    console_runtime.request_skill_sync.side_effect = lambda: synced.append(
        SettingsStore(console_runtime.database).get_value(TextSetting.SKILL_REPOSITORY)
    )
    console_runtime.github = RecordingGitHub()
    sdk = Mock()
    sdk.rest.apps.async_get_repo_installation = AsyncMock(return_value=SimpleNamespace(
        parsed_data=SimpleNamespace(id=42, suspended_at=None),
    ))
    monkeypatch.setattr(RecordingGitHub, "_client", lambda *args, **kwargs: sdk)
    path = "/api/settings/values/skill-repository"
    assert client.get(path).status_code == 401
    assert client.get(path, headers=headers).json() is None
    body = {"target": {"repo": "owner/skills", "installation_id": 42}, "expected_repository": None}
    assert client.put(path, json=body, headers={**headers, "Origin": "https://other.test"}).status_code == 403
    wrong_grant = {**body, "target": {"repo": "owner/skills", "installation_id": 7}}
    assert client.put(path, json=wrong_grant, headers=headers).status_code == 403
    assert synced == []
    assert client.put(path, json=body, headers=headers).json() == "owner/skills"
    assert synced == ["owner/skills"]
    assert client.get(path, headers=headers).json() == "owner/skills"
    conflict = client.put(path, json={**body, "target": None}, headers=headers)
    assert conflict.status_code == 409 and conflict.json() == {"detail": "settings_conflict"}
    assert synced == ["owner/skills"]
    assert client.put(path, json={"target": None, "expected_repository": "owner/skills"}, headers=headers).json() is None
    assert synced == ["owner/skills", None]
    assert client.get(path, headers=headers).json() is None
    assert client.get("/api/settings/values/coding-models", headers=headers).json()["revision"] == 0


@pytest.mark.parametrize("agent,model,effort", [
    ("codex", "model\nargument", None), ("codex", "x" * 257, None), ("codex", "--flag", None),
    ("codex", 17, None), ("codex", "has space", None), ("codex", None, 17), ("codex", None, "high\n"),
    ("amp", "high", None), ("amp", "openai/has space", None), ("amp", "openai/model\n", None),
    ("amp", "openai/" + "x" * 250, None), ("amp", 17, None), ("amp", "openai/gpt", "--flag"),
    ("amp", None, "high"), ("agy", "--flag", None), ("bad key", None, None),
])
def test_settings_reject_malformed_model_fields(agent, model, effort):
    for entry in model_choices(model, effort):
        with pytest.raises(ValidationError):
            console_api.UpdateSettingsRequest.model_validate({"models": {agent: entry}, "expected_revision": 0})


def model_choices(model, effort):
    yield {"model": model, "effort": effort}
    yield {"model": None, "effort": None, "utility_model": model, "utility_effort": effort}


def test_invalid_settings_never_write(client, headers):
    def save(**changes):
        payload = {"models": {}, "expected_revision": 0, **changes}
        response = client.put("/api/settings", json=payload, headers=headers)
        return response.status_code, client.get("/api/settings", headers=headers).json()["revision"]

    for changes in (
        {"expected_revision": True}, {"expected_revision": -1}, {"extra": "value"},
        {"models": {"agy": {"model": "gemini"}}},
        {"models": {"agy": {"model": None, "effort": None, "utility": {"model": "gemini"}}}},
        {"models": []}, {"codex_model": "obsolete"}, {"utility_models": {}},
    ):
        assert save(**changes) == (422, 0), changes
    for agent, model, effort in (
        ("codex", None, "ultra"), ("codex", None, "minimal"), ("future-acp", None, "deep"),
        ("amp", "openai/gpt", "none"), ("amp", "openai/gpt", "ultra"), ("agy", "gemini", "ultra"),
        ("amp", "openai/", None), ("amp", "--flag/model", None),
    ):
        for entry in model_choices(model, effort):
            assert save(models={agent: entry}) == (422, 0), (agent, entry)
    assert save(models={"amp": {"model": "openai/custom", "effort": None}}) == (200, 1)


@pytest.mark.parametrize("task", [
    "\n完整内容 α\r\n第二行 β\n",
    "中" * 10922 + "ab",
], ids=["exact-text", "32-kib"])
def test_manual_creation_without_issue_is_atomic_visible_and_owner_only(console_runtime, client, headers, store, recording_resources, task):
    console_runtime.github = RecordingGitHub()
    payload = {
        "repo": "owner/new-repo", "installation_id": 42,
        "task_content": task,
        "coding_agent": "amp",
    }
    assert client.post("/api/flows", json=payload).status_code == 401
    assert client.post("/api/flows", json=payload, headers={**headers, "Origin": "https://other.test"}).status_code == 403
    response = client.post("/api/flows", json=payload, headers=headers)
    assert response.status_code == 201, response.text
    detail = response.json()
    assert response.headers["cache-control"] == "no-store"
    assert detail["issue_number"] is None and detail["issue_url"] is None
    assert detail["title"] is None and detail["task_content"] == task
    assert detail["current_attempt_coding_agent"] == "amp"
    assert detail["phase"] == "queued"
    assert client.get(f"/api/flows/{detail['id']}", headers=headers).json()["task_content"] == payload["task_content"]
    assert client.get("/api/flows", headers=headers).json()["items"][0]["id"] == detail["id"]
    flow = store.flows.get_flow(detail["id"])
    assert flow.base_branch == "main"
    assert flow.repo == payload["repo"] and flow.installation_id == 42
    assert store.jobs.latest_initial(flow.required_attempt_id).payload["turn"]["source"] == "user:owner-id"
    assert [job.kind for job in store.jobs.list_jobs(flow.id)] == [JobKind.INITIAL]


def test_creation_reports_incompatible_isolation_even_with_free_slots(
    console_runtime, client, headers, store, recording_resources,
):
    console_runtime.github = RecordingGitHub()
    with store.database.transaction() as tx:
        tx.exec("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        # A quota change after the snapshot would make FOR UPDATE fail before the refusal.
        assert tx.scalar("SELECT max_unarchived_flows FROM runtime_settings") == 20
        store.flows.set_quota(2)
        console_runtime.database = tx
        response = client.post("/api/flows", headers=headers, json={
            "repo": "owner/repo", "installation_id": 42, "task_content": "new task",
        })
    assert response.status_code == 409
    assert response.json() == {"detail": "flow_quota_requires_read_committed"}
    assert store.flows.quota() == (0, 2)


def test_last_global_slot_across_creation_paths(
    console_runtime, client, headers, prepared_initial, store, service, monkeypatch,
):
    from typer.testing import CliRunner

    from app import cli
    from app.contracts.protocol.common import ExecutionIdentity
    from app.contracts.protocol.tools import CreateFlow
    from app.controler.workers.flow.service import FlowToolRejected
    from app.persistence.flows import FlowQuotaExceeded
    from tests.test_webhook_inbox import consumer, receive

    parent, subject, _, request, _ = prepared_initial
    console_runtime.github = RecordingGitHub()
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database_url)
    monkeypatch.setattr(cli.github, "GitHubApp", lambda settings: RecordingGitHub())
    archived = store.flows.create_flow("another/repo", 1, 99)
    service.cancel(archived)
    for number in range(2, 19):
        store.flows.create_flow("another/repo", number, 99)
    waiting = service.flow_service.create_flow(parent.repo, None, 42, task_content="waiting", depends_on=[parent.id])
    assert not store.jobs.list_jobs(waiting.id)
    assert store.flows.quota() == (19, 20)
    receive(store.webhooks)
    identity = ExecutionIdentity(job_id=request.arguments.job_id, assignment_token="token")
    checkout = (parent.required_attempt_id, store.flows.get_flow_execution(parent.id), parent.base_branch)
    payload = {"repo": "owner/new-repo", "installation_id": 42, "task_content": "console"}

    def console():
        response = client.post("/api/flows", json=payload, headers=headers)
        if response.status_code == 201:
            return True
        assert response.status_code == 409 and response.json() == {"detail": "flow_quota_exceeded"}
        return False

    def admin():
        result = CliRunner().invoke(cli.app, [
            "flow", "create", "owner/cli", "--installation-id", "42", "--content", "cli",
        ])
        if result.exit_code == 0:
            return True
        assert result.exit_code == 1 and "flow_quota_exceeded" in result.output
        return False

    def issue():
        if consumer(store).sweep():
            return True
        receipt, = store.webhooks.list()
        assert receipt.error_code == "FlowQuotaExceeded"
        return False

    def agent(fork=None):
        call = CreateFlow(task_content="child", base_branch="main").to_call(identity)
        try:
            subject.tools.create_flow(call, worker_id="worker-a", connection_epoch="epoch", fork=fork)
        except FlowToolRejected as exc:
            assert str(exc) == "flow_quota_exceeded"
            return False
        return True

    def resume():
        try:
            service.resume(archived, expected_attempt_id=archived.required_attempt_id)
        except FlowQuotaExceeded:
            return False
        return True

    commands = {
        "console": console, "cli": admin, "issue": issue, "resume": resume,
        "create_flow": agent, "fork_flow": lambda: agent(checkout),
    }
    start = Barrier(len(commands), timeout=5)

    def compete(name):
        start.wait()
        return name if commands[name]() else None

    def counts():
        return tuple(store.database.scalar(query) for query in (
            "SELECT count(*) FROM flows", "SELECT count(*) FROM attempts", "SELECT count(*) FROM jobs",
        ))

    before = counts()
    with ThreadPoolExecutor(max_workers=len(commands)) as pool:
        winner, = [name for name in pool.map(compete, commands) if name is not None]
    assert store.flows.quota() == (20, 20)
    assert counts() == (before[0] + int(winner != "resume"), before[1] + 1, before[2] + 1)
    children = ConsoleStore(store.database).detail(parent.id).child_flow_ids
    assert len(children) == int(winner in {"create_flow", "fork_flow"})
    assert not console()


def test_history_link_stays_readable_and_rejects_writes(client, headers, store, service):
    source = store.flows.create_flow("owner/repo", None, 42, task_content="旧任务")
    service.cancel(source)
    sql_exec(store, "UPDATE flows SET history_only=true WHERE id=%s", (source.id,))
    path = f"/api/flows/{source.id}"
    identity = {"expected_attempt_id": source.required_attempt_id}
    before = client.get(path, headers=headers).json()
    assert before["history_only"] and before["lifecycle"] == "archived"
    for action, body in (("archive", {**identity, "reason": "abandoned", "summary": ""}),
                         ("resume", identity), ("retry", {}),
                         ("agent-tasks", {"request_id": str(uuid4()), "instruction": "迟到的请求"})):
        response = client.post(f"{path}/{action}", headers=headers, json=body)
        assert (response.status_code, response.json()) == (409, {"detail": "flow_read_only"})
    assert client.get(path, headers=headers).json() == before


@pytest.mark.parametrize("changes", [
    {"task_content": None},
    {"issue_number": 7},
    {"task_content": " \r\n\t"},
    {"task_content": {"title": "old object", "body": "内容"}},
    {"task_content": "中" * 10923},
    {"task_content": "a\0b"},
    {"images": ["data:image/png;base64,PHN2Zz4="]},
    {"images": [PNG_IMAGE] * 5},
    {"installation_id": True},
    {"repo": "owner/repo/extra"},
])
def test_manual_creation_rejects_invalid_input(changes):
    payload = {"repo": "owner/repo", "installation_id": 42, "task_content": "完整任务", **changes}
    with pytest.raises(ValidationError):
        console_api.CreateFlowRequest.model_validate(payload)


def test_manual_creation_invalid_input_never_writes(client, headers, store):
    payload = {"repo": "owner/repo", "installation_id": 42, "task_content": " "}
    assert client.post("/api/flows", json=payload, headers=headers).status_code == 422
    assert store.flows.list_flows() == []


@pytest.mark.parametrize("target_state,status", [("archived", 409), ("permission", 403), ("not_found", 404), ("pull_request", 422)])
def test_manual_creation_rechecks_remote_access_before_writing(console_runtime, headers, client, store, monkeypatch, target_state, status):
    from app.github import GitHubError, GitHubErrorKind, Installation
    from tests.github import RecordingGitHub

    console_runtime.github = RecordingGitHub()

    # GitHub's Issues endpoint also returns PRs; reject before creating any Flow or INITIAL.
    sdk = Mock()
    sdk.rest.repos.async_get = AsyncMock(return_value=SimpleNamespace(parsed_data=SimpleNamespace(
        full_name="owner/repo", default_branch="main", archived=target_state == "archived",
    )))
    if target_state in {"permission", "not_found"}:
        sdk.rest.repos.async_get.side_effect = GitHubError(GitHubErrorKind(target_state), "get_repository")
    sdk.rest.issues.async_get = AsyncMock(return_value=SimpleNamespace(parsed_data=SimpleNamespace(
        number=7, title="Source PR", body="", state="open", pull_request={"url": "https://example.test/pulls/7"},
    )))
    monkeypatch.setattr(Installation, "_client", lambda *args, **kwargs: sdk)
    payload = {"repo": "owner/repo", "installation_id": 42,
               **({"issue_number": 7} if target_state == "pull_request" else {"task_content": "拒绝任务"})}
    response = client.post("/api/flows", json=payload, headers=headers)
    assert response.status_code == status
    assert store.flows.list_flows() == []


def test_creation_targets_include_new_repositories_and_continue_empty_inventory_pages(console_runtime, client, headers, store, monkeypatch):
    from app.github import Batch, GitHubApp, Repository
    from tests.github import RecordingGitHub

    console_runtime.github = RecordingGitHub()

    async def installations(github, *, page=1):
        return Batch(items=() if page == 1 else (github.installation(42), github.installation(43)),
                     next_cursor="2" if page == 1 else None)

    async def repositories(installation, *, page=1):
        if installation.installation_id == 42 and page == 1:
            return Batch(items=(), next_cursor="2")
        return Batch(items=(Repository(installation, f"owner/new-{installation.installation_id}"),), next_cursor=None)

    monkeypatch.setattr(GitHubApp, "fetch_installations", installations)
    monkeypatch.setattr(repo_api, "fetch_repositories", repositories)
    assert client.get("/api/flow-targets").status_code == 401
    cursor, items = None, []
    for _ in range(4):
        page = client.get("/api/flow-targets", params={"cursor": cursor} if cursor else {}, headers=headers)
        assert page.status_code == 200, page.text
        assert page.headers["cache-control"] == "no-store"
        data = page.json()
        items.extend(data["items"])
        cursor = data["next_cursor"]
        assert data["has_more"] is (cursor is not None)
    assert cursor is None
    assert items == [{"repo": "owner/new-42", "installation_id": 42}, {"repo": "owner/new-43", "installation_id": 43}]
    assert client.get("/api/repos", headers=headers).json()["items"] == []
    assert client.get("/api/flow-targets?cursor=bad", headers=headers).status_code == 409
    assert store.flows.list_flows() == []


@pytest.fixture
async def streaming_console(server_runtime, monkeypatch):
    runtime = server_runtime()
    monkeypatch.setattr(type(runtime.github), "fetch_installations", AsyncMock(return_value=Batch()))
    runtime.startup()
    return runtime


async def _next_event(stream, name):
    # Board hooks and PostgreSQL notifications are independent committed event sources.
    async for frame in stream:
        if f"event: {name}\n" in frame:
            return frame
    raise AssertionError(f"stream ended before {name}")


async def test_flow_stream_replays_committed_job_ends_after_last_event_id(streaming_console, store):
    flow, first = running(store)
    expires = int(time.time()) + 60

    def stream(cursor=None):
        return aclosing(streaming_console.flow_events.frames(expires, cursor))

    async with asyncio.timeout(5), stream() as board:
        baseline, ready, _ = (await anext(board)).splitlines()[:3]
        assert ready == "event: ready"
        start = baseline.removeprefix("id: ")
        await streaming_console.coordinator.fail(first, "worker failed")
        finished = await _next_event(board, "flow.job.finished.v2")
        last_id = finished.splitlines()[0].removeprefix("id: ")
        event = json.loads(finished.split("data: ")[1])
        payload = event["payload"]
        assert event["flow_id"] == flow.id and payload["status"]["lifecycle"] == "blocked"
        assert (payload["job_id"], payload["kind"], payload["state"]) == (first.id, "initial", "failed")

    assert await streaming_console.results.apply(first.id) is JobState.FAILED
    enqueue_job(store, flow.id, JobKind.INITIAL)
    enqueue_job(store, flow.id, JobKind.CODING)
    store.inference.enqueue_inference(InferenceTask(messages=[InferenceMessage(role="user", content="name")]),
                                      flow_id=flow.id)
    await asyncio.to_thread(streaming_console.service.cancel, flow)
    async with asyncio.timeout(5), stream(start) as replay, stream(last_id) as resumed:
        assert await _next_event(replay, "flow.job.finished.v2") == finished
        final = await _next_event(resumed, "flow.status.v1")
        assert await _next_event(replay, "flow.status.v1") == final
        final_id = final.splitlines()[0].removeprefix("id: ")
        assert start < last_id < final_id
        stamp, seq, server = final_id.split("-", 2)
        assert int(stamp) > 0 and int(seq) >= 2 and server == start.split("-", 2)[2]
        event = json.loads(final.split("data: ")[1])
        assert event["payload"]["status"]["lifecycle"] == store.flows.get_flow(flow.id).state == "archived"
    async with asyncio.timeout(5), stream(last_id.replace(server, str(uuid4()))) as reset:
        frame = await anext(reset)
        reset_id = frame.splitlines()[0].removeprefix("id: ")
        assert reset_id >= final_id
        assert frame == f"id: {reset_id}\nevent: ready\ndata: {{}}\n\n"


async def test_usage_stream_keeps_attempt_totals_separate_when_worker_quota_is_unchanged():
    server = FlowEventStream()
    expires = int(time.time()) + 60
    window = UsageWindow(used_percent=5, window_minutes=300, resets_at=expires)
    async with asyncio.timeout(5), aclosing(server.frames(expires)) as stream:
        await anext(stream)
        for attempt, count in [(7, 10), (8, 20), (7, 30)]:
            tokens = TokenUsage(input_tokens=count, cached_input_tokens=0, output_tokens=0,
                                reasoning_output_tokens=0, total_tokens=count)
            server.on_agent_usage("w", attempt, AgentUsage(quota_group="codex", windows=[window], tokens=tokens))
            update = json.loads((await anext(stream)).split("data: ")[1])
            assert update["attempt_id"] == attempt
            assert update["tokens"]["total_tokens"] == count
    ready = json.loads((await anext(server.frames(expires))).split("data: ")[1])
    assert ready["agent_usage"] == {"codex:w": [window.model_dump()]}
    assert {key: value["tokens"]["total_tokens"] for key, value in ready["session_usage"].items()} == {"7": 30, "8": 20}


async def test_flow_stream_replay_window_without_database():
    flow = Flow(id=7, repo="owner/repo", issue_number=1, state=FlowState.RUNNING, current_attempt_id=9)
    server = FlowEventStream()
    expires = int(time.time()) + 60

    def identity(frame):
        return frame.splitlines()[0].removeprefix("id: ")

    async with asyncio.timeout(5):
        live = server.frames(expires)
        baseline = identity(await anext(live))
        server.notify_detail(flow.id)
        progress = await anext(live)
        first = identity(progress)
        assert "event: flow.detail.v1" in progress
        assert json.loads(progress.split("data: ")[1]) == {"flow_id": flow.id, "payload": {}}
        assert await anext(server.frames(expires, baseline)) == progress
        for _ in range(REPLAY_LIMIT):
            server.on_flow_state(flow)
        replay = [await anext(live) for _ in range(REPLAY_LIMIT)]
        head = identity(replay[-1])
        # The first cursor can still resume; a tab one event further behind needs a snapshot.
        resumed = server.frames(expires, first)
        assert [await anext(resumed) for _ in range(REPLAY_LIMIT)] == replay
        assert await anext(server.frames(expires, baseline)) == f"id: {head}\nevent: ready\ndata: {{}}\n\n"
        ready = await anext(FlowEventStream().frames(expires, head))
        assert "event: ready" in ready and identity(ready) != baseline
        # The final pre-disconnect detail and the first post-reconnect detail bracket the reset.
        server.notify_detail(flow.id)
        server.notify_resync()
        server.notify_detail(flow.id)
        prior = await anext(live)
        assert "event: flow.detail.v1" in prior
        reset = await anext(live)
        assert "event: ready" in reset and head < identity(prior) < identity(reset)
        assert await anext(server.frames(expires, identity(prior))) == reset
        assert "event: flow.detail.v1" in await anext(live)


async def test_console_listener_shutdown_closes_idle_autocommit_session(monkeypatch):
    # Shutdown must interrupt a quiet LISTEN session without waiting for another database write.
    connection = AsyncMock()
    connection.__aenter__.return_value = connection
    connection.execute.return_value.fetchone.return_value = ("test",)

    async def notices():
        yield SimpleNamespace(channel="console_flow_test", payload="17")
        await asyncio.Event().wait()

    connection.notifies = notices
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", connect)
    listener = ControllerListener("scoped database")
    received: asyncio.Queue[int] = asyncio.Queue()
    resync = Mock()
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(listener.run(received.put_nowait, resync, Mock()))
        assert await received.get() == 17 and listener.first_listen.is_set()
        task.cancel()
    connect.assert_awaited_once_with("scoped database", autocommit=True)
    connection.__aexit__.assert_awaited_once()
    resync.assert_not_called()


@pytest.mark.parametrize("failure", [OSError(), psycopg.DatabaseError(), None], ids=["socket", "database", "eof"])
async def test_console_listener_resyncs_and_delivers_after_reconnect(monkeypatch, failure):
    # Both a broken socket and a finished notification iterator leave a gap in the replay stream.
    first, second = AsyncMock(), AsyncMock()
    for connection in (first, second):
        connection.__aenter__.return_value = connection
        connection.execute.return_value.fetchone.return_value = ("test",)

    async def before_disconnect():
        yield SimpleNamespace(channel="console_flow_test", payload="17")
        if failure is not None:
            raise failure

    async def after_reconnect():
        yield SimpleNamespace(channel="console_flow_test", payload="23")
        await asyncio.Event().wait()

    first.notifies, second.notifies = before_disconnect, after_reconnect
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", AsyncMock(side_effect=[first, second]))
    backoff = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", backoff)
    received: asyncio.Queue[int | str] = asyncio.Queue()
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(ControllerListener("scoped database").run(
            received.put_nowait, lambda: received.put_nowait("ready"), lambda: received.put_nowait("wake"),
        ))
        assert [await received.get() for _ in range(5)] == ["wake", 17, "wake", "ready", 23]
        task.cancel()
    assert task.cancelled()
    backoff.assert_awaited_once_with(1)
    first.__aexit__.assert_awaited_once()
    second.__aexit__.assert_awaited_once()


async def test_flow_stream_notifies_committed_projection_changes(streaming_console, store, service, monkeypatch):
    from app.controler.console import events

    assert events.KEEP_ALIVE_SECONDS == 15
    monkeypatch.setattr(events, "KEEP_ALIVE_SECONDS", 0.1)
    async with asyncio.timeout(10), aclosing(streaming_console.flow_events.frames(int(time.time()) + 60)) as stream:
        async def expect_detail(flow_id):
            frame = await anext(stream)
            while frame.startswith(":"):
                frame = await anext(stream)
            assert frame.splitlines()[1] == "event: flow.detail.v1"
            assert json.loads(frame.split("data: ")[1]) == {"flow_id": flow_id, "payload": {}}

        assert "event: ready" in await anext(stream)
        assert await anext(stream) == ": keep-alive\n\n"
        # An independent writer commits multiple changes to one Flow in a single transaction.
        with store.database.transaction() as tx:
            flow = ControlService(database=tx).create_flow("owner/repo", 7, None)
            assert flow is not None
            assert await anext(stream) == ": keep-alive\n\n"
        await expect_detail(flow.id)

        # Neither an aborted title change nor an idempotent update has anything to publish.
        with pytest.raises(RuntimeError, match="rollback"), store.connection() as conn:
            conn.execute("UPDATE flows SET title='Discarded' WHERE id=%s", (flow.id,))
            raise RuntimeError("rollback")
        sql_exec(store, "UPDATE flows SET title=title WHERE id=%s", (flow.id,))
        with pytest.raises(ValueError, match="conclusion"):
            streaming_console.service.finish(flow, reason=ArchiveReason.SUCCEEDED, summary="",
                                             expected_attempt_id=flow.required_attempt_id)
        observation = activity_record(flow, "issue:7", "issue.description", "description", "owner",
                          title="Issue title")
        assert ActivityStore(store.database).append(flow.id, observation)
        await expect_detail(flow.id)
        # The next distinct Flow fences all prior commits, including the title update.
        sentinel = store.flows.create_flow("owner/repo", 9, None)
        await expect_detail(sentinel.id)

        # Both commands commit a projection. Only serve's command publishes a board status.
        service.cancel(flow)
        await expect_detail(flow.id)
        streaming_console.service.cancel(sentinel)
        status = await _next_event(stream, "flow.status.v1")
        data = json.loads(status.split("data: ")[1])
        assert data["flow_id"] == sentinel.id and data["payload"]["status"]["lifecycle"] == "archived"


async def test_flow_stream_isolates_schemas_and_resyncs_after_listener_loss(streaming_console, store, service):
    async with asyncio.timeout(10), aclosing(streaming_console.flow_events.frames(int(time.time()) + 60)) as stream:
        assert "event: ready" in await anext(stream)
        # A recovery schema in the same database uses the very same publication trigger.
        other = sql.Identifier("other_" + uuid4().hex)
        with store.connection() as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(other))
            conn.execute(sql.SQL("SET LOCAL search_path TO {}").format(other))
            conn.execute("CREATE TABLE console_flows(flow_id bigint, state_version bigint)")
            conn.execute(CONSOLE_NOTIFY)
            conn.execute("INSERT INTO console_flows VALUES (999,1)")
            conn.execute("UPDATE console_flows SET state_version=2")
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(other))
        flow = store.flows.create_flow("owner/repo", 8, None)
        first = await _next_event(stream, "flow.detail.v1")
        assert json.loads(first.split("data: ")[1])["flow_id"] == flow.id
        with store.connection() as conn:
            terminated = conn.execute(
                """SELECT pg_terminate_backend(pid) AS ok FROM pg_stat_activity
                   WHERE datname=current_database() AND query='LISTEN "console_flow_' || md5(current_schema()) || '"'"""
            ).fetchall()
            assert terminated == [{"ok": True}]
        assert "event: ready" in await _next_event(stream, "ready")
        service.cancel(flow)
        resumed = await _next_event(stream, "flow.detail.v1")
        assert json.loads(resumed.split("data: ")[1]) == {"flow_id": flow.id, "payload": {}}


def test_console_and_every_public_read_require_owner_before_io(console_runtime, headers, issue_flow, client, store):
    ActivityStore(store._db).append(
        issue_flow.id,
        activity_record(issue_flow, "comment:7", "issue.comments", "comment", "owner", body="会话正文"),
    )
    paths = [
        "/console",
        "/console/",
        "/console/assets/missing.js",
        "/api/repos",
        "/api/flows",
        "/api/flow-events",
        f"/api/flows/{issue_flow.id}",
        f"/api/flows/{issue_flow.id}/jobs",
        f"/api/flows/{issue_flow.id}/activity",
        f"/api/flows/{issue_flow.id}/activity/content?key=x&version=1",
        f"/api/flows/{issue_flow.id}/activity/versions?key=x",
    ]
    for path in paths:
        assert client.get(path, headers={"If-None-Match": "anything"}).status_code == 401
    response = client.get("/api/flows?q=repo:owner/repo", headers=headers)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["counts"]["queued"] == 1
    summary = response.json()["items"][0]
    assert summary["lifecycle"] == summary["phase"] == "queued"
    assert summary["current_attempt_id"] == issue_flow.current_attempt_id
    assert (
        summary["archive_reason"]
        is summary["archive_summary"]
        is summary["archived_at"]
        is None
    )
    assert "installation_id" not in response.text and "payload" not in response.text
    assert client.get("/api/flows/99999", headers=headers).status_code == 404
    assert client.get("/api/flows?limit=101", headers=headers).status_code == 422
    assert client.get("/api/flows?cursor=garbage", headers=headers).status_code == 409
    assert client.get("/api/flows?q=secret:bad", headers=headers).status_code == 422
    for query in ("is:done", "status:done"):
        rejected = client.get("/api/flows", params={"q": query}, headers=headers)
        assert rejected.status_code == 422 and rejected.json() == {"detail": "search_invalid"}
    assert (
        client.get("/api/flows", params={"phase": "done"}, headers=headers).status_code == 422
    )
    body = client.get(f"/api/flows/{issue_flow.id}/activity", headers=headers).json()
    item = body["items"][0]
    assert (
        client.get(
            f"/api/flows/{issue_flow.id}/activity/content",
            headers=headers,
            params={"key": item["key"], "version": item["version"]},
        ).status_code
        == 200
    )
    console = client.get("/console/", headers=headers)
    policy = console.headers["content-security-policy"]
    assert "img-src 'self' blob: data: https: http:;" in policy
    assert "script-src 'self';" in policy and "connect-src 'self';" in policy
    assert console.headers["referrer-policy"] == "no-referrer"
    console_runtime.settings.access_owner_email = None
    assert client.get("/console/", headers=headers).status_code == 503


@pytest.fixture
def flow_ready_for_agent_task(store):
    flow = store.flows.create_flow("owner/repo", 7, 42)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    attempt.codex_session_id = "original-session"
    store.attempts.update_attempt(attempt)
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch")
    initial = enqueue_job(store, flow.id, JobKind.INITIAL)
    assert store.assignments.assign_job("worker-1", "token", "epoch") is not None
    assert store.assignments.finish_assignment(initial.id, "worker-1", "token", JobState.DONE, "epoch")
    report_settled(store, initial.id, epoch="epoch")
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/7")
    delivery.pr_number, delivery.state = 17, DeliveryState.OPEN
    delivery.head_sha, delivery.base_branch = "abc123", "main"
    store.attempts.update_delivery(delivery)
    return apply_flow_event(store, flow, FlowEvent.DELIVERY_APPLIED)


@pytest.mark.parametrize("images,questions", [([], []), ([PNG_IMAGE], ["Which shortcut?"])])
async def test_append_agent_task_delivers_to_existing_pr_and_records_input_once(
    console_runtime, headers, store, flow_ready_for_agent_task, recording_resources, images, questions
):
    # A lost response must not duplicate work, including after the ordinary revision completes.
    flow = flow_ready_for_agent_task
    path = f"/api/flows/{flow.id}/agent-tasks"
    body = {"instruction": "  添加键盘导航\n保留现有行为  ", "request_id": str(uuid4())}
    body["images"] = images
    body["notify"] = ["flow:123", "user:owner-id"]
    with TestClient(create_app(console_runtime)) as client:
        response = client.post(path, json=body, headers=headers)
        assert response.status_code == 200
        assert response.json()["phase"] == "queued"
        assert response.json()["branch"] == "flow/7"
        assert client.post(path, json=body | {"source": "flow:123"}, headers=headers).status_code == 422
        assert client.post(path, json=body | {"notify": []}, headers=headers).status_code == 409
        assert client.post(path, json=body, headers=headers).status_code == 200
        conflict = client.post(path, json=body | {"instruction": "不同要求"}, headers=headers)
        assert conflict.status_code == 409
        assert conflict.json()["detail"] == "agent_task_request_conflict"
        client.portal.call(lambda: None)
        page = client.get(f"/api/flows/{flow.id}/activity", headers=headers).json()
    messages = [item for item in page["items"] if item["source"] == "agent_task"]
    assert len(messages) == 1
    assert messages[0]["body"].startswith("添加键盘导航\n保留现有行为")
    assert PNG_IMAGE not in messages[0]["body"]
    assert messages[0]["attempt_id"] == flow.current_attempt_id
    assert messages[0]["author"] == "user:owner-id"
    turn = json.loads(messages[0]["metadata"]["turn"])
    assert turn == {"source": "user:owner-id", "request_id": body["request_id"], "notify": body["notify"]}
    job = store.jobs.list_jobs(flow.id)[-1]
    assert job.kind is JobKind.CODING
    assert job.payload["agent_task_request_id"] == body["request_id"]
    assert store.reviews.batch_for_job(job) is None
    assigned = store.assignments.assign_job("worker-1", "next-token", "epoch")
    assert assigned.id == job.id
    github = RecordingGitHub()
    github.pull_request = PullRequest(
        repo=flow.repo, number=17, state="open", head_branch="flow/7", head_sha="abc123",
        head_repository=flow.repo, base_branch="main",
    )
    subject = coordinator(store, github)
    task = await subject.prepare(assigned)
    assert task.turn.model_dump() == turn
    assert task.flow_id == flow.id and task.attempt_id == flow.current_attempt_id
    assert task.resume_session_id == "original-session" and task.branch == "flow/7"
    assert task.pr_number == 17 and messages[0]["body"] in task.task_content
    assert task.images == body.get("images", [])
    assert task.purpose == "code"
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-1", "next-token", "epoch")
    subject.mark_started(assigned, "worker-1")
    # A console result stays in the Flow even when it delivers code or asks a follow-up.
    github.pull_request = github.pull_request.model_copy(update={"head_sha": "new"})
    github.refs = {task.branch: "new"}
    output = revision_output(summary="Keyboard navigation added", input_request="\n".join(questions) or None)
    result = verified_result(task, commit_sha="new", remote_sha="new", output=output)
    assert await apply_result(subject, assigned, result) is JobState.DONE
    assert github.comments == github.thread_replies == github.review_requests == github.labels == []
    assert store.attempts.get_current_attempt(flow).last_revision_summary == output.summary
    assert store.attempts.get_delivery(flow.id).head_sha == "new"
    assert not store.attempts.get_current_attempt(flow).awaiting_input
    assert store.flows.get_flow(flow.id).state is FlowState.REVIEW
    assert store.attempts.get_current_attempt(flow).codex_session_id == "original-session"
    with TestClient(create_app(console_runtime)) as client:
        assert client.post(path, json=body, headers=headers).status_code == 200
        assert client.post(path, json=body | {"instruction": "不同要求"},
                           headers=headers).status_code == 409
    assert len(store.jobs.list_jobs(flow.id)) == 2


@pytest.mark.parametrize("scenario", [
    "blocked", "archived", "finalizing", "closed", "merged", "no_binding", "no_installation",
    "queued", "running", "pending_result", "unknown_execution", "triage", "stop",
])
@pytest.mark.ledger_unverified
def test_append_agent_task_accepts_without_starting_unsafe_work(console_runtime, headers, client, store, flow_ready_for_agent_task, scenario):
    flow = flow_ready_for_agent_task
    with store.connection() as connection:
        if scenario in ("archived", "finalizing"):
            connection.execute(
                "UPDATE flows SET state=%s,archive_reason='abandoned',"
                " archived_at=CASE WHEN %s='archived' THEN now() END WHERE id=%s",
                (scenario, scenario, flow.id),
            )
        elif scenario == "blocked":
            connection.execute("UPDATE flows SET state=%s WHERE id=%s", (scenario, flow.id))
        elif scenario in ("closed", "merged"):
            connection.execute("UPDATE attempts SET delivery_state=%s WHERE id=%s", (scenario, flow.current_attempt_id))
        elif scenario == "no_binding":
            connection.execute("UPDATE flow_executions SET released_at=now() WHERE flow_id=%s", (flow.id,))
        elif scenario == "no_installation":
            connection.execute("UPDATE flows SET installation_id=NULL WHERE id=%s", (flow.id,))
        elif scenario in ("queued", "running"):
            connection.execute("UPDATE jobs SET state=%s WHERE flow_id=%s", (scenario, flow.id))
        elif scenario == "pending_result":
            connection.execute("UPDATE jobs SET result_received_at=now(),result_applied_at=NULL WHERE flow_id=%s", (flow.id,))
        elif scenario in ("unknown_execution", "stop"):
            # The simulated start belongs to this binding, just as a real start uses the controller clock.
            connection.execute("UPDATE jobs SET started_at=%s WHERE flow_id=%s", (store.database.now(), flow.id))
        elif scenario == "triage":
            with store.flows.locked(flow.id) as context:
                store.reviews.using(context.database).create_batch(
                    context.flow, trigger="discussion", feedback=[],
                )
    if scenario == "stop":
        with store.flows.locked(flow.id) as context:
            store.stops.using(context.database).request(flow.id)
        assert store.stops.has_pending(flow.id)
    response = client.post(f"/api/flows/{flow.id}/agent-tasks", headers=headers,
                           json={"instruction": "继续", "request_id": str(uuid4())})
    assert response.status_code == (409 if scenario in {"archived", "finalizing"} else 200)
    page = client.get(f"/api/flows/{flow.id}/activity", headers=headers).json()
    messages = [item["body"] for item in page["items"] if item["source"] == "agent_task"]
    assert messages == ([] if scenario in {"archived", "finalizing"} else ["继续"])
    queued = store.jobs.list_jobs(flow.id)[1:]
    assert [j.payload["instruction"] for j in queued] == messages
    assert all(j.state is JobState.QUEUED and j.payload["awaiting_turn"] for j in queued)
    if scenario == "stop":
        # After a disconnect, a confirmed stop can be the only evidence the previous writer exited.
        stop, = store.stops.pending_for_worker("worker-1")
        receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
        assert store.stops.confirm("worker-1", receipt, "epoch")
        console_runtime.service.dispatch_pending_inputs()
        claimed = store.assignments.assign_job("worker-1", "followup", "epoch")
        assert claimed is not None and claimed.id == queued[0].id


async def test_early_messages_own_distinct_jobs_before_first_session(store, service, recording_resources):
    # No PR or worker exists when either message is received.
    flow = service.create_flow("owner/repo", None, 42, task_content="Original task", images=[PNG_IMAGE])
    legacy_id = str(uuid4())
    service.append_agent_task(flow.id, "First note", legacy_id)
    # A replay after upgrade cannot prove who originally wrote a legacy request.
    service.append_agent_task(flow.id, "First note", legacy_id,
                              turn=TurnContext(source="user:alice", request_id=legacy_id))
    service.append_agent_task(flow.id, "Second note", str(uuid4()))
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch")
    from tests.test_coordinator import claim_coding

    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    job = await claim_coding(store, subject, worker="worker-1")
    first = subject.load_coding_task(job)
    replay = subject.load_coding_task(job)
    assert first.turn is replay.turn is None
    assert "turn" not in replay.model_dump()
    assert first.images == replay.images == [PNG_IMAGE]
    assert first.task_content == replay.task_content == flow.task_content
    queued = [j for j in store.jobs.list_jobs(flow.id) if (j.payload or {}).get("awaiting_turn")]
    assert [j.payload["instruction"] for j in queued] == ["First note", "Second note"]
    assert "turn" not in queued[0].payload


@pytest.mark.parametrize("when", ["during_execution", "after_failure"])
async def test_new_message_survives_failed_revision_once(store, service, recording_resources, when):
    job, result = accepted_coding(store, receive=False)
    request_id = str(uuid4())
    if when == "during_execution":
        service.append_agent_task(job.flow_id, "Continue the review", request_id)
        assert store.jobs.list_jobs(job.flow_id)[-1].id > job.id
    subject = coordinator(store, RecordingGitHub())
    result.exit_code, result.failure_stage = 124, "execution"
    result.failure_detail = "Codex: no new stdout/stderr for 600s; execution timed out"
    assert await apply_result(subject, job, result) is JobState.FAILED
    assert store.flows.get_flow(job.flow_id).state is FlowState.BLOCKED
    if when == "after_failure":
        service.append_agent_task(job.flow_id, "Continue the review", request_id)
    restarted = service
    restarted.dispatch_pending_inputs()
    restarted.append_agent_task(job.flow_id, "Continue the review", request_id)
    restarted.dispatch_pending_inputs()
    replacement, = [later for later in store.jobs.list_jobs(job.flow_id) if later.id > job.id]
    assert replacement.kind is JobKind.CODING
    assert "retry_status" not in replacement.payload
    assert replacement.payload["instruction"] == "Continue the review"
    assert store.reviews.batch_for_job(replacement) is None


def test_append_agent_task_requires_owner_same_origin_and_valid_input(console_runtime, client, headers, store, flow_ready_for_agent_task):
    path = f"/api/flows/{flow_ready_for_agent_task.id}/agent-tasks"
    body = {"instruction": "继续", "request_id": str(uuid4())}
    assert client.post(path, json=body).status_code == 401
    assert client.post(path, json=body, headers=console_runtime.issuer.headers(
        email="other@example.com")).status_code == 403
    assert client.post(path, json=body, headers=headers | {"Origin": "https://evil.test"}).status_code == 403
    assert client.post(path, json=body | {"force": True}, headers=headers).status_code == 422
    assert client.post(path, json=body | {"author": "someone@example.com"}, headers=headers).status_code == 422
    for text in ("", " \n ", "x" * 16001, "bad\0text"):
        assert client.post(path, json=body | {"instruction": text}, headers=headers).status_code == 422
    assert client.post(path, json=body | {"request_id": "invalid"}, headers=headers).status_code == 422
    assert client.post("/api/flows/99999/agent-tasks", json=body, headers=headers).status_code == 404
    assert len(store.jobs.list_jobs(flow_ready_for_agent_task.id)) == 1


def test_concurrent_agent_task_requests_enqueue_once(client, headers, store, flow_ready_for_agent_task):
    # Two browser tabs can submit the same request before either receives a response.
    barrier = Barrier(2)
    body = {"instruction": "继续处理边界情况", "request_id": str(uuid4())}

    def submit():
        barrier.wait()
        return client.post(f"/api/flows/{flow_ready_for_agent_task.id}/agent-tasks", json=body, headers=headers)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _: submit(), range(2)))
    assert [response.status_code for response in responses] == [200, 200]
    assert len(store.jobs.list_jobs(flow_ready_for_agent_task.id)) == 2


def test_append_agent_task_preserves_due_feedback(headers, client, store, flow_ready_for_agent_task):
    # Already-relayed feedback keeps its deadline; the owner batch does not consume or reschedule it.
    flow = flow_ready_for_agent_task
    store.reviews.ingest(flow.id, "feedback", "issue_comment", {}, FeedbackUpdate(
        kind=ReviewItemKind.CONVERSATION, github_id=101, author="alice", body="Which limit?",
        updated_at=flow.created_at,
    ), settle_seconds=0, submit_grace_seconds=0)
    waiting = store.reviews.claim_due()[0]
    store.reviews.relayed(waiting)
    store.reviews.complete(waiting.id, BatchState.WAITING, [])
    with store.connection() as connection:
        connection.execute("UPDATE review_buffers SET due_at=now() WHERE flow_id=%s", (flow.id,))
        before = connection.execute("SELECT due_at FROM review_buffers WHERE flow_id=%s", (flow.id,)).fetchone()
    response = client.post(f"/api/flows/{flow.id}/agent-tasks", headers=headers,
                           json={"instruction": "Use 10", "request_id": str(uuid4())})
    assert response.status_code == 200
    job = store.jobs.list_jobs(flow.id)[-1]
    assert store.reviews.batch_for_job(job) is None
    assert [item.body for item in store.reviews.pending(flow.id)] == ["Which limit?"]
    assert sql_one(store, "SELECT due_at FROM review_buffers WHERE flow_id=%s", (flow.id,)) == before
    assert store.reviews.claim_due() == []
    sql_exec(store, "UPDATE jobs SET state='done' WHERE id=%s", (job.id,))
    resumed = store.reviews.claim_due()[0]
    assert resumed.id > waiting.id
    assert [item.github_id for item in resumed.feedback] == [101]


def test_append_agent_task_rolls_back_when_input_cannot_be_recorded(client, headers, store, flow_ready_for_agent_task, monkeypatch):
    path = f"/api/flows/{flow_ready_for_agent_task.id}/agent-tasks"
    body = {"instruction": "继续", "request_id": str(uuid4())}
    with monkeypatch.context() as patch:
        patch.setattr(ActivityStore, "append", Mock(side_effect=RuntimeError("archive unavailable")))
        with pytest.raises(RuntimeError, match="archive unavailable"):
            client.post(path, json=body, headers=headers)
    assert len(store.jobs.list_jobs(flow_ready_for_agent_task.id)) == 1
    assert client.post(path, json=body, headers=headers).status_code == 200


@pytest.mark.parametrize("method,path", [
    ("POST", "/api/flows"),
    ("POST", "/api/flows/1/archive"),
    ("POST", "/api/flows/1/archive/preview"),
    ("POST", "/api/flows/1/resume"),
    ("POST", "/api/flows/1/retry"),
    ("POST", "/api/flows/1/agent-tasks"),
    ("PUT", "/api/settings"),
    ("PUT", "/api/settings/values/coding-models"),
    ("PUT", "/api/settings/values/worker-agents"),
    ("PUT", "/api/settings/values/skill-repository"),
])
def test_console_write_guards_precede_body_validation(client, headers, console_runtime, method, path):
    # A cross-site form can send both the wrong media type and an invalid payload.
    # Reject it before exposing model validation errors or starting a command.
    foreign = headers | {"Origin": "https://evil.test"}
    plain = {"Content-Type": "text/plain"}
    invalid = {"force": True}
    for response in (
        client.request(method, path, json=invalid, headers=foreign),
        client.request(method, path, content="{}", headers=foreign | plain),
    ):
        assert response.status_code == 403
        assert response.json() == {"detail": "cross_origin_request"}
    response = client.request(method, path, content="{}", headers=headers | plain)
    assert response.status_code == 415
    assert response.json() == {"detail": "json_required"}
    assert client.request(method, path, json=invalid, headers=headers).status_code == 422
    console_runtime.request_skill_sync.assert_not_called()


@pytest.mark.parametrize("command,base_url,origin_headers", [
    ("archive", "http://testserver", {"Origin": "http://testserver"}),
    ("resume", "https://admin.example.com", {"Origin": "https://admin.example.com"}),
    ("retry", "http://admin.example.com", {"Origin": "https://admin.example.com", "Sec-Fetch-Site": "same-origin"}),
    ("archive", "http://serve:8000", {"Origin": "https://admin.example.com", "Sec-Fetch-Site": "same-origin"}),
])
def test_console_commands_require_owner_json_and_same_origin(
    console_runtime, headers, issue_flow, store, service, base_url, origin_headers, command
):
    # TLS termination (and sometimes Host rewriting) changes the backend URL,
    # while the browser still sends the public HTTPS Origin for a same-origin POST.
    if command == "resume":
        service.cancel(issue_flow)
    elif command == "retry":
        issue_flow = apply_flow_event(store, issue_flow, FlowEvent.RESULT_FAILED)
    payload = {
        "archive": {"reason": "succeeded", "summary": "调查完成", "expected_attempt_id": issue_flow.current_attempt_id},
        "resume": {"expected_attempt_id": issue_flow.current_attempt_id},
        "retry": {},
    }[command]
    path = f"/api/flows/{issue_flow.id}/{command}"
    console = ConsoleStore(store.database)
    before = console.detail(issue_flow.id)
    with TestClient(create_app(console_runtime), base_url=base_url) as client:
        assert client.post(path, json=payload).status_code == 401
        other = console_runtime.issuer.headers(email="other@example.com")
        assert client.post(path, json=payload, headers=other).status_code == 403
        for extra in (
            {"Origin": "https://evil.test"},
            {"Origin": "null"},
            {"Origin": base_url, "Sec-Fetch-Site": "cross-site"},
            {"Origin": base_url, "Sec-Fetch-Site": "same-site"},
            {"Origin": "https://evil.test", "Sec-Fetch-Site": "none"},
            {
                "Origin": "https://evil.test",
                "X-Forwarded-Proto": "https",
                "X-Forwarded-Host": "evil.test",
            },
        ):
            response = client.post(path, json=payload, headers=headers | extra)
            assert response.status_code == 403
            assert response.json()["detail"] == "cross_origin_request"
        assert client.post(path, json=payload | {"force": True}, headers=headers).status_code == 422
        assert console.detail(issue_flow.id) == before
        assert store.jobs.list_jobs(issue_flow.id) == []
        response = client.post(path, json=payload, headers=headers | origin_headers)
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert (
            client.post(f"/api/flows/99999/{command}", json=payload, headers=headers).status_code
            == 404
        )


async def test_merged_console_is_archived_while_original_cleanup_is_pending(console_runtime, headers, store):
    job, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(job.flow_id)
    await route_merge(store, flow)
    with TestClient(create_app(console_runtime)) as client:
        response = client.get(f"/api/flows/{flow.id}", headers=headers)
        assert response.status_code == 200
        archived = response.json()
        assert archived["phase"] == archived["lifecycle"] == "archived"
        assert archived["archive_reason"] == "succeeded" and archived["archived_at"] is not None
        active = client.get("/api/flows", params={"q": "is:active"}, headers=headers).json()
        assert not active["items"]
        refused = client.post(f"/api/flows/{flow.id}/resume",
                              json={"expected_attempt_id": flow.current_attempt_id}, headers=headers)
        assert refused.status_code == 409 and refused.json() == {"detail": "resume_rejected"}
    assert store.flows.get_flow_execution(flow.id).released_at is None
    assert store.stops.has_pending(flow.id)


@pytest.mark.parametrize("reason", ["succeeded", "abandoned"])
def test_archive_is_idempotent_and_resume_starts_a_new_attempt(headers, activity, client, store, reason):
    flow = store.flows.create_flow("owner/repo", 7, 42, coding_agent="codex")
    path = f"/api/flows/{flow.id}/archive"
    payload = {"reason": reason, "summary": "本次执行结论", "expected_attempt_id": flow.current_attempt_id}
    response = client.post(path, json=payload, headers=headers)
    assert response.status_code == 200
    archived = response.json()
    assert archived["phase"] == archived["lifecycle"] == "archived"
    assert archived["current_attempt_id"] == flow.current_attempt_id and archived["archive_reason"] == reason
    assert archived["archive_summary"] == "本次执行结论"
    assert (
        archived["archived_at"]
        == store.flows.get_flow(flow.id).model_dump(mode="json")["archived_at"]
    )
    assert archived["archived_at"] is not None
    assert client.post(path, json=payload, headers=headers).json() == archived
    store.flows.set_quota(1)
    other = store.flows.create_flow("another/repo", 7, 43)
    refused = client.post(f"/api/flows/{flow.id}/resume", headers=headers,
                          json={"expected_attempt_id": flow.current_attempt_id})
    assert refused.status_code == 409 and refused.json() == {"detail": "flow_quota_exceeded"}
    assert client.get(f"/api/flows/{flow.id}", headers=headers).json() == archived
    assert store.database.scalar("SELECT count(*) FROM attempts WHERE flow_id=%s", (flow.id,)) == 1
    assert client.post(f"/api/flows/{other.id}/archive", headers=headers,
                       json=payload | {"expected_attempt_id": other.current_attempt_id}).status_code == 200
    assert store.flows.quota() == (0, 1)
    first_archive = activity.archived(flow.id, flow.required_attempt_id)
    assert first_archive is not None and first_archive.metadata["archive_reason"] == reason
    assert first_archive.metadata["archive_summary"] == payload["summary"]
    assert first_archive.occurred_at == store.flows.get_flow(flow.id).archived_at
    assert store.attempts.get_delivery(flow.id) is None
    refused = client.post(f"/api/flows/{flow.id}/retry", json={}, headers=headers)
    assert refused.status_code == 409 and refused.json() == {"detail": "retry_archived"}
    assert ConsoleStore(store.database).detail(flow.id).current_attempt_id == flow.current_attempt_id
    resumed = client.post(
        f"/api/flows/{flow.id}/resume",
        json={"expected_attempt_id": flow.current_attempt_id, "coding_agent": "amp"},
        headers=headers,
    )
    assert resumed.status_code == 200
    body = resumed.json()
    assert archived["current_attempt_coding_agent"] == "codex" and body["current_attempt_coding_agent"] == "amp"
    assert body["id"] == flow.id and body["current_attempt_id"] != flow.current_attempt_id
    assert body["lifecycle"] == body["phase"] == "queued"
    assert body["archive_reason"] is body["archive_summary"] is body["archived_at"] is None
    for command, stale, code in (
        ("archive", payload, "archive_rejected"),
        ("resume", {"expected_attempt_id": flow.current_attempt_id}, "resume_rejected"),
        ("resume", {"expected_attempt_id": body["current_attempt_id"]}, "resume_rejected"),
    ):
        rejected = client.post(f"/api/flows/{flow.id}/{command}", json=stale, headers=headers)
        assert rejected.status_code == 409 and rejected.json() == {"detail": code}
    assert activity.archived(flow.id, flow.required_attempt_id) == first_archive
    assert activity.archived(flow.id, body["current_attempt_id"]) is None
    jobs = store.jobs.list_jobs(flow.id)
    assert [j.kind for j in jobs] == [JobKind.INITIAL]
    assert all(j.attempt_id == body["current_attempt_id"] for j in jobs)

    # Once the replacement also archives, state alone would allow the old tab to start C.
    latest = client.post(path, json=payload | {"expected_attempt_id": body["current_attempt_id"]},
                         headers=headers)
    assert latest.status_code == 200 and latest.json()["lifecycle"] == "archived"
    stale = client.post(f"/api/flows/{flow.id}/resume",
                        json={"expected_attempt_id": flow.current_attempt_id}, headers=headers)
    assert stale.status_code == 409
    assert store.flows.get_flow(flow.id).current_attempt_id == body["current_attempt_id"]


@pytest.mark.parametrize(
    "model,payload,field,error",
    [
        (console_api.ArchiveRequest, {}, "reason", "missing"),
        (
            console_api.ArchiveRequest,
            {"reason": "cancelled", "summary": "结论", "expected_attempt_id": 1},
            "reason",
            "enum",
        ),
        (console_api.ArchiveRequest, {"reason": "succeeded", "expected_attempt_id": 1}, "summary", "missing"),
        (
            console_api.ArchiveRequest,
            {"reason": "succeeded", "summary": "结论", "expected_attempt_id": True},
            "expected_attempt_id",
            "int_type",
        ),
        (console_api.ResumeRequest, {}, "expected_attempt_id", "missing"),
        (console_api.ResumeRequest, {"expected_attempt_id": 0}, "expected_attempt_id", "greater_than"),
        (console_api.ResumeRequest, {"expected_attempt_id": "1"}, "expected_attempt_id", "int_type"),
    ],
)
def test_archive_and_resume_reject_invalid_fields(model, payload, field, error):
    # Field validation needs only the request DTO; HTTP rejection is covered above.
    with pytest.raises(ValidationError) as failure:
        model.model_validate(payload)
    assert ((field,), error) in [(e["loc"], e["type"]) for e in failure.value.errors()]


def test_archive_refuses_empty_success_or_unmerged_pr_without_changes(headers, issue_flow, client, store):
    console = ConsoleStore(store.database)
    for summary in ("", "   ", "PR has not merged"):
        if summary.strip():
            delivery = store.attempts.bind_delivery(issue_flow.required_attempt_id, "flow/7")
            delivery.state, delivery.pr_number = DeliveryState.OPEN, 17
            store.attempts.update_delivery(delivery)
        before = console.detail(issue_flow.id)
        response = client.post(
            f"/api/flows/{issue_flow.id}/archive",
            headers=headers,
            json={"reason": "succeeded", "summary": summary, "expected_attempt_id": issue_flow.current_attempt_id},
        )
        assert response.status_code == 409 and response.json() == {"detail": "archive_rejected"}
        assert console.detail(issue_flow.id) == before


def test_archive_request_reports_server_outcome_while_stop_is_pending(headers, client, store):
    flow, job = running(store)
    response = client.post(
        f"/api/flows/{flow.id}/archive",
        headers=headers,
        json={"reason": "abandoned", "summary": "停止本次执行", "expected_attempt_id": flow.current_attempt_id},
    )
    client.portal.call(lambda: None)
    assert response.status_code == 200
    body = response.json()
    assert body["lifecycle"] == "archived" and body["phase"] == "archived"
    assert body["archive_reason"] == "abandoned" and body["archive_summary"] == "停止本次执行"
    assert body["archived_at"] is not None and body["current_attempt_id"] == flow.current_attempt_id
    assert [s.job_id for s in store.stops.pending_for_worker("w")] == [job.id]
    assert store.flows.get_flow_execution(flow.id).released_at is None


def test_retry_commits_one_replacement_job(headers, issue_flow, client, store):
    store.flows.set_quota(1)
    # A blocked retry requeues work within this round and notifies only after commit.
    original = enqueue_job(store, issue_flow.id, JobKind.INITIAL, payload={"issue_number": 7})
    sql_exec(store, "UPDATE jobs SET state='failed' WHERE id=%s", (original.id,))
    issue_flow = apply_flow_event(store, issue_flow, FlowEvent.RESULT_FAILED)
    path = f"/api/flows/{issue_flow.id}/retry"
    response = client.post(path, json={}, headers=headers)
    repeated = client.post(path, json={}, headers=headers)
    assert repeated.status_code == 409
    assert repeated.json() == {"detail": "retry_no_change"}
    client.portal.call(lambda: None)
    assert response.status_code == 200
    assert response.json()["lifecycle"] == "queued"
    assert response.json()["phase"] == "queued"
    assert response.json()["current_attempt_id"] == issue_flow.current_attempt_id
    jobs = store.jobs.list_jobs(issue_flow.id)
    assert len(jobs) == 2
    assert jobs[1].kind == original.kind and jobs[1].payload == original.payload


@pytest.mark.parametrize("command", ["retry", "resume"])
def test_concurrent_browser_commands_enqueue_only_once(console_runtime, headers, issue_flow, store, service, command):
    # Two tabs can submit despite local button disabling; the business lock is authoritative.
    if command == "resume":
        service.cancel(issue_flow)
    else:
        issue_flow = apply_flow_event(store, issue_flow, FlowEvent.RESULT_FAILED)
    payload = {"expected_attempt_id": issue_flow.current_attempt_id} if command == "resume" else {}
    barrier = Barrier(2)
    with TestClient(create_app(console_runtime)) as client, ThreadPoolExecutor(2) as pool:

        def submit():
            barrier.wait(timeout=5)
            return client.post(f"/api/flows/{issue_flow.id}/{command}", json=payload, headers=headers)

        responses = list(pool.map(lambda _: submit(), range(2)))
        client.portal.call(lambda: None)
    assert sorted(response.status_code for response in responses) == [200, 409]
    rejected = next(response for response in responses if response.status_code == 409)
    assert rejected.json() == {
        "detail": "resume_rejected" if command == "resume" else "retry_no_change"
    }
    assert [j.kind for j in store.jobs.list_jobs(issue_flow.id)] == [JobKind.INITIAL]
    assert (store.flows.get_flow(issue_flow.id).current_attempt_id != issue_flow.current_attempt_id) == (command == "resume")


def test_browser_retry_reports_business_refusal_without_changes(headers, issue_flow, client, store):
    # The API translates canonical refusals; individual safety rules have service-level coverage.
    issue_flow = apply_flow_event(store, issue_flow, FlowEvent.RESULT_FAILED)
    delivery = store.attempts.bind_delivery(issue_flow.required_attempt_id, "flow/7")
    delivery.state = DeliveryState.CLOSED
    store.attempts.update_delivery(delivery)
    console = ConsoleStore(store.database)
    before = console.detail(issue_flow.id)
    response = client.post(
        f"/api/flows/{issue_flow.id}/retry", json={}, headers=headers
    )
    assert response.status_code == 409
    assert response.json() == {"detail": "retry_delivery_closed"}
    assert console.detail(issue_flow.id) == before
    assert store.jobs.list_jobs(issue_flow.id) == []


@pytest.mark.parametrize(
    "scenario,state,reason,condition",
    [
        ("queued", FlowState.QUEUED, "等待分配 Worker", "可用 Worker"),
        ("preparing", FlowState.RUNNING, "准备失败", "自动重试"),
        ("dispatching", FlowState.RUNNING, "等待 Worker 确认开始", "确认执行"),
        ("running", FlowState.RUNNING, "初始化正在执行", "执行结果"),
        ("revision", FlowState.RUNNING, "编码正在执行", "执行结果"),
        ("execution_failed", FlowState.BLOCKED, "初始化失败", "执行记录"),
        ("recovering", FlowState.RUNNING, "执行状态待确认", "原 Worker"),
        ("verifying", FlowState.RUNNING, "结果校验暂时失败", "自动重试"),
        ("applying", FlowState.RUNNING, "结果已收到", "校验与应用"),
        ("effect_failed", FlowState.BLOCKED, "GitHub 写入失败", "核对远端写入结果"),
        ("older_result", FlowState.BLOCKED, "GitHub 写入失败", "核对远端写入结果"),
        ("closed", FlowState.BLOCKED, "GitHub 写入失败", "核对远端写入结果"),
        ("archive_recovery", FlowState.BLOCKED, "归档执行状态待确认", "不能强制释放"),
        ("archive_failed", FlowState.BLOCKED, "归档失败", "原 Worker"),
        ("archive_effect_failed", FlowState.BLOCKED, "GitHub 写入失败", "核对远端写入结果"),
        ("archive_running", FlowState.FINALIZING, "正在结束本次执行，尚未归档", "停止确认"),
        ("archive_queued", FlowState.FINALIZING, "正在结束本次执行，尚未归档", "工作区处置"),
        ("review", FlowState.REVIEW, "PR 已打开", "审核或人工合并"),
        ("finalizing", FlowState.FINALIZING, "正在结束本次执行，尚未归档", "不会继续编码"),
    ],
)
def test_detail_explains_execution_facts_without_exposing_internal_errors(
    headers, issue_flow, client, store, scenario, state, reason, condition
):
    # Multiple blocked states need different recovery instructions; a phase alone is insufficient.
    kind = JobKind.ARCHIVE if scenario.startswith("archive_") else JobKind.INITIAL
    if scenario == "revision":
        kind = JobKind.CODING
    job = enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    if scenario != "queued":
        register_worker(store, "worker-safe", repo=issue_flow.repo, epoch="epoch-safe")
        assert store.assignments.assign_job("worker-safe", "private-assignment", "epoch-safe")
    delivery = store.attempts.bind_delivery(issue_flow.required_attempt_id, "flow/7")
    delivery.pr_number = 17
    delivery.state = DeliveryState.MERGED if kind is JobKind.ARCHIVE else DeliveryState.OPEN
    if scenario == "closed":
        delivery.state = DeliveryState.CLOSED
    store.attempts.update_delivery(delivery)
    now = issue_flow.created_at
    result_pending = scenario in {
        "verifying",
        "applying",
        "effect_failed",
        "archive_effect_failed",
        "older_result",
        "closed",
    }
    job_state = "running"
    if scenario in {"queued", "archive_queued"}:
        job_state = "queued"
    elif scenario == "review":
        job_state = "done"
    elif scenario in {"archive_failed", "execution_failed", "closed"}:
        job_state = "failed"
    with store._db.connection() as connection:
        connection.execute(
            "UPDATE jobs SET kind=%s,state=%s,started_at=%s,recovery_deadline=%s,"
            "result_received_at=%s,prepare_next_at=%s,verify_next_at=%s,last_error=%s WHERE id=%s",
            (
                kind,
                job_state,
                None if job_state == "queued" or scenario in {"preparing", "dispatching"} else now,
                now + timedelta(minutes=5)
                if scenario in {"archive_recovery", "recovering", "applying"}
                else None,
                now if result_pending else None,
                now + timedelta(minutes=1) if scenario == "preparing" else None,
                now + timedelta(minutes=1) if scenario == "verifying" else None,
                "private-exception /private/repo token=private-token",
                job.id,
            ),
        )
        if scenario in {"effect_failed", "archive_effect_failed", "older_result", "closed"}:
            connection.execute(
                "INSERT INTO result_applications(job_id,digest,plan,created_at) VALUES (%s,'d','{}',%s)",
                (job.id, now),
            )
            connection.execute(
                "INSERT INTO result_effects(job_id,effect_key,position,payload,state,next_attempt_at)"
                " VALUES (%s,'private-effect',0,'{}','failed',%s)",
                (job.id, now),
            )
    if scenario == "older_result":
        enqueue_job(store, issue_flow.id, JobKind.CODING)
    with store.flows.locked(issue_flow.id) as context:
        issue_flow = context.flow
        if kind is JobKind.ARCHIVE or state is FlowState.FINALIZING:
            issue_flow.archive_reason = (
                ArchiveReason.SUCCEEDED if kind is JobKind.ARCHIVE else ArchiveReason.ABANDONED
            )
            issue_flow.archive_summary = "Requested round completion"
        if state is not FlowState.QUEUED:
            store.flows.using(context.database).transition(issue_flow, {
                FlowState.RUNNING: FlowEvent.JOB_CLAIMED,
                FlowState.REVIEW: FlowEvent.DELIVERY_APPLIED,
                FlowState.BLOCKED: FlowEvent.RESULT_FAILED,
                FlowState.FINALIZING: FlowEvent.FINALIZATION_REQUESTED,
            }[state])
    response = client.get(f"/api/flows/{issue_flow.id}", headers=headers)
    assert response.status_code == 200
    body = response.json()
    assert reason in body["reason"]
    assert condition in body["next_condition"]
    assert "private-" not in response.text and "/private/repo" not in response.text
    assert body["lifecycle"] == state
    assert store.flows.quota() == (1, 20)
    assert body["phase"] == ("running" if state is FlowState.FINALIZING else state.value)
    assert body["current_attempt_id"] == issue_flow.current_attempt_id and body["archived_at"] is None
    if scenario.startswith("archive_"):
        assert body["archive_reason"] == "succeeded"
        assert (body["action"] == "archive_blocked") is (
            scenario in {"archive_failed", "archive_recovery", "archive_effect_failed"}
        )
    if scenario in {"effect_failed", "older_result", "running", "preparing"}:
        assert f"#{job.id}" in body["reason"]
    if scenario == "older_result":
        sql_exec(store, "DELETE FROM result_effects WHERE job_id=%s", (job.id,))
        detail = ConsoleStore(store.database).detail(issue_flow.id)
        assert detail.state_version > body["state_version"] and "尚未完成校验与应用" in detail.reason


@pytest.mark.parametrize("state", list(FlowState))
def test_explicit_refresh_retries_stopped_sources_in_every_lifecycle(client, issue_flow, headers, store, service, state):
    # After repairing App permissions, the owner must also be able to retry a
    # failed source on a completed Flow without reopening its execution.
    if state is FlowState.ARCHIVED:
        service.cancel(issue_flow)
    elif state is not FlowState.QUEUED:
        with store.flows.locked(issue_flow.id) as context:
            issue_flow = context.flow
            if state is FlowState.FINALIZING:
                issue_flow.archive_reason = ArchiveReason.ABANDONED
            store.flows.using(context.database).transition(issue_flow, {
                FlowState.RUNNING: FlowEvent.JOB_CLAIMED,
                FlowState.REVIEW: FlowEvent.DELIVERY_APPLIED,
                FlowState.BLOCKED: FlowEvent.RESULT_FAILED,
                FlowState.FINALIZING: FlowEvent.FINALIZATION_REQUESTED,
            }[state])
    sync = ConsoleSyncStore(store._db)

    def stopped_sources():
        sql_exec(store, 
            "UPDATE console_sync SET pending=FALSE,dirty=FALSE,"
            "status='unavailable',reason='authentication' WHERE flow_id=%s",
            (issue_flow.id,),
        )

    stopped_sources()
    ConsoleStore(store._db).request_sync(issue_flow.id)
    pending = sql_all(store, 
        "SELECT pending FROM console_sync WHERE flow_id=%s", (issue_flow.id,)
    )
    assert all(row["pending"] == (state is not FlowState.ARCHIVED) for row in pending)
    stopped_sources()
    path = f"/api/flows/{issue_flow.id}/activity"
    assert client.get(path, headers=headers).status_code == 200
    assert client.get(path, params={"refresh": True}).status_code == 401
    assert sync.claim() is None
    # SSE revalidates locally many times during execution. It must not restart source scans.
    assert client.get(f"/api/flows/{issue_flow.id}?sync=false", headers=headers).status_code == 200
    assert sync.claim() is None
    response = client.get(path, headers=headers, params={"refresh": True})
    assert response.status_code == 200
    assert all(source["status"] == "pending" for source in response.json()["sources"])
    claim = sync.claim()
    assert claim is not None and claim.flow_id == issue_flow.id and claim.source == "github"
    assert sync.finish(claim, [], cursor=None, more=False, limitations=[])
    assert sync.claim() is None
    recovered = client.get(path, headers=headers).json()["sources"]
    assert all(
        source["status"] == "available" and source["reason"] is None for source in recovered
    )
    assert store.flows.get_flow(issue_flow.id).state == state


def test_conversation_excludes_flow_audit_from_items_pagination_and_changes(client, activity, issue_flow, headers, store):
    # Flow changes must not become chat messages or inflate unread/update counts.
    path = f"/api/flows/{issue_flow.id}/activity"
    initial = client.get(path, headers=headers).json()
    assert initial["items"] == [] and initial["total"] == 0
    assert not initial["has_more"] and initial["next_cursor"] is None
    for source in ("issue.comments", "worker"):
        activity.append(issue_flow.id, activity_record(issue_flow, source, source, "message", "owner", body="保留的会话正文"))
    first = client.get(
        path, headers=headers, params={"limit": 1, "since": initial["snapshot"]}
    ).json()
    assert first["total"] == 2 and first["has_more"]
    assert first["changes"] == {"new": 2}
    issue_flow = apply_flow_event(store, issue_flow, FlowEvent.RESULT_FAILED)
    second = client.get(
        path, headers=headers, params={"limit": 1, "cursor": first["next_cursor"]}
    ).json()
    assert second["snapshot"] > first["snapshot"] and second["total"] == 2
    assert not second["has_more"] and second["next_cursor"]
    assert {item["source"] for item in first["items"] + second["items"]} == {
        "issue.comments",
        "worker",
    }
    refreshed = client.get(
        path, headers=headers, params={"refresh": True, "since": first["snapshot"]}
    ).json()
    assert refreshed["snapshot"] > first["snapshot"]
    assert refreshed["total"] == 2 and refreshed["changes"] == {}
    assert all(item["source"] != "flow" for item in refreshed["items"])


def test_edited_hint_and_diff_compare_full_immutable_content_not_preview(client, activity, issue_flow, headers, store):
    original = activity_record(issue_flow, "comment:7", "issue.comments", "comment", "owner",
                   body="共有正文" * 5000 + "\n最初的结论😀")
    activity.append(issue_flow.id, original)
    path = f"/api/flows/{issue_flow.id}/activity"

    def comment():
        return next(
            i
            for i in client.get(path, headers=headers).json()["items"]
            if i["key"] == original.key
        )

    assert comment()["previous_version"] is None
    # An extra observation with unchanged text must not advertise an edit.
    activity.append(issue_flow.id, later(original, 1, metadata={"state": "observed"}))
    assert comment()["previous_version"] is None
    activity.append(issue_flow.id, later(original, 2, body=original.body.replace("最初", "修改后")))
    edited = comment()
    assert edited["previous_version"] is not None
    params = {"key": original.key, "version": edited["version"], "compare": True}
    assert client.get(path + "/content", params=params).status_code == 401
    diff = client.get(path + "/content", headers=headers, params=params).json()
    assert "-最初的结论😀" in diff["text"] and "+修改后的结论😀" in diff["text"]
    assert diff["previous_version"] == edited["previous_version"]
    # A long context line crosses the old 16K response boundary: parsers need the entire patch.
    assert len(diff["text"]) > 16384
    assert diff["next_offset"] is None and diff["total"] == len(diff["text"])
    assert (
        client.get(path + "/content", headers=headers, params={**params, "limit": 20}).json()
        == diff
    )
    assert (
        client.get(
            path + "/content", headers=headers, params={**params, "offset": 1}
        ).status_code
        == 422
    )
    activity.append(issue_flow.id, later(original, 3, body="x" * 65537))
    # Later ingestion cannot change the pair selected for the old reading version.
    assert client.get(path + "/content", headers=headers, params=params).json() == diff
    params["version"] = comment()["version"]
    response = client.get(path + "/content", headers=headers, params=params)
    assert response.status_code == 422 and response.json()["detail"] == "diff_too_large"


@pytest.fixture
def history_rollout(console_runtime, issue_flow, store, tmp_path, monkeypatch):
    def create(*, terminal=False, extra=0, fail=(), gap=False, batch=20):
        from app.contracts.conversation import JobHistoryRange
        from app.persistence.job_history import JobHistoryStore

        flow, attempt = issue_flow.id, issue_flow.required_attempt_id
        register_worker(store, "worker-a", repo=issue_flow.repo, epoch="epoch-1")
        reader = codex_agent(tmp_path, monkeypatch)
        path = rollout(tmp_path, [message("assistant", "first")])
        if extra:
            with path.open("a") as file:
                for i in range(extra):
                    file.write(json.dumps(message("assistant", str(i))) + "\n")
        first = reader.history_cursor(SESSION)

        def publish(start, end, *, gap=False, live=False):
            with store.database.transaction() as tx:
                tx.exec("UPDATE attempts SET coding_agent='codex' WHERE id=%s", (attempt,))
                job = tx.scalar(
                    "INSERT INTO jobs(flow_id,attempt_id,kind,state,assigned_worker_id,started_at,created_at,updated_at)"
                    " VALUES(%s,%s,'coding','done','worker-a',now(),now(),now()) RETURNING id",
                    (flow, attempt),
                )
                jobs = JobHistoryStore(tx)
                jobs.publish(job, "worker-a", None, live=True)
                if gap:
                    jobs.publish(job, "worker-a", None, live=False, outcome="failed")
                else:
                    source = JobHistoryRange(session_id=SESSION, start=start, end=end)
                    if live:
                        jobs.observe(flow, job, None, source)
                    else:
                        jobs.publish(job, "worker-a", source, live=False)
                return job

        if gap:
            publish(None, None, gap=True)
        job = publish(None, first if terminal else None, live=not terminal)
        calls = []

        def append():
            with path.open("a") as file:
                file.write(json.dumps(message("assistant", "second")) + "\n")
            return reader.history_cursor(SESSION)

        async def query(worker, request):
            calls.append(request.cursor)
            if len(calls) in fail:
                from app.contracts.conversation import ConversationFailure

                raise ConversationFailure("worker_unavailable")
            page = reader.read_history(request.model_copy(update={"limit": batch}))
            if request.live_job_id:
                page.snapshot_end = reader.history_cursor(SESSION)
            return page

        history = console_runtime.job_history
        history.root = tmp_path / "cache"
        history.broker = SimpleNamespace(query=query)

        async def read(snapshot=None, marker=None):
            return await history.page(
                flow,
                cursor=None,
                backward=False,
                snapshot=snapshot,
                history_cursor=marker,
                since=None,
                parent=None,
                limit=50,
            )

        return SimpleNamespace(
            flow=flow,
            job=job,
            calls=calls,
            read=read,
            append=append,
            first=first,
            history=history,
            publish=publish,
            query=query,
        )

    return create


async def test_job_history_cold_tail(history_rollout, store, issue_flow):
    h = history_rollout(terminal=True)
    # The comment fills the window but the last Job still comes after it.
    ActivityStore(store.database).append(
        h.flow,
        activity_record(
            issue_flow, "comment:1", "issue.comments", "comment", "owner", body="comment"
        ),
    )
    h.publish(h.first, h.append())
    tail = await h.history.page(
        h.flow, cursor=None, backward=True, snapshot=None, since=None, parent=None, limit=1
    )
    assert [i.body for i in tail.items] == ["second"]
    assert h.calls == [None, h.first]


async def test_job_history_background(history_rollout, store):
    h = history_rollout(terminal=True, gap=True)
    from app.contracts.conversation import JobHistoryRange
    from app.persistence.job_history import JobHistoryStore

    # No frontend read is needed. A restarted controller consumes pending work.
    task = asyncio.create_task(h.history.run())
    try:
        async with asyncio.timeout(4):
            while store.database.scalar(
                "SELECT pending FROM console_sync WHERE flow_id=%s AND source=%s",
                (h.flow, f"worker:job:{h.job}"),
            ):
                await asyncio.sleep(0.03)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert h.calls == [None]
    assert any(
        s.source == "worker" and s.status == "partial"
        for s in ConsoleStore(store.database).sources(h.flow)
    )
    assert [item.body for item in (await h.read()).items] == ["first"] and h.calls == [None]
    with store.database.transaction() as tx:
        JobHistoryStore(tx).publish(
            h.job, "worker-a", JobHistoryRange(session_id=SESSION, end=h.first), live=False
        )
    events = store.database.all(
        "SELECT key,metadata FROM console_activity WHERE flow_id=%s AND source='job_history' ORDER BY version",
        (h.flow,),
    )
    assert len(events) == 4
    events = events[-2:]
    assert [e["key"] for e in events] == [f"job:{h.job}:started", f"job:{h.job}:completed"]
    assert events[0]["metadata"]["end"] is None and events[1]["metadata"]["end"] == h.first


async def test_job_history_comment(history_rollout, store, issue_flow):
    h = history_rollout()
    ActivityStore(store.database).append(
        h.flow,
        activity_record(
            issue_flow, "comment:1", "issue.comments", "comment", "owner", body="comment"
        ),
    )
    original = await h.read()
    assert [item.body for item in original.items] == ["first", "comment"]
    h.append()
    delta = await h.history.page(
        h.flow,
        cursor=original.next_cursor,
        backward=False,
        snapshot=None,
        since=original.snapshot,
        parent=None,
        limit=20,
        history_cursor=original.history_cursor,
    )
    from app.contracts.console import ConsoleFailure

    with pytest.raises(ConsoleFailure, match="history_cursor_expired"):
        await h.history.page(
            h.flow,
            cursor=original.next_cursor,
            backward=False,
            snapshot=None,
            since=original.snapshot,
            parent=None,
            limit=20,
            history_cursor="a" * 64,
        )
    assert not delta.items and delta.changes == {"backfilled": 1}
    assert [item.body for item in (await h.read(delta.snapshot)).items] == [
        "first",
        "second",
        "comment",
    ]


async def test_job_history_display(history_rollout):
    h = history_rollout()

    async def rendered(worker, request):
        page = await h.query(worker, request)
        page.items[0].content.text = json.dumps(
            {
                "summary": "摘要",
                "needs_clarification": ["问题"],
                "input_request": "补充",
                "vcs_backend_used": "jj",
            }
        )
        page.items[0].timestamp = "invalid-date"
        page.items[0].truncated = True
        return page

    h.history.broker.query = rendered
    reply = await h.read()
    assert reply.items[0].body == "摘要\n\n待澄清：\n\n- 问题\n\n补充"
    assert reply.items[0].metadata["timestamp_unknown"]
    assert any("worker_source_truncated" in source.limitations for source in reply.sources)


async def test_job_history_pinned(history_rollout, store):
    h = history_rollout(extra=20, fail=(2,))
    from app.contracts.conversation import JobHistoryRange
    from app.persistence.job_history import JobHistoryStore

    # The terminal receipt must not expand a retry of an earlier live sample.
    failed = await h.read()
    assert failed.error and len(failed.items) == 20
    with store.database.transaction() as tx:
        JobHistoryStore(tx).publish(
            h.job,
            "worker-a",
            JobHistoryRange(
                session_id=SESSION,
                end=h.append(),
            ),
            live=False,
        )
    recovered = await h.read(failed.snapshot, failed.history_cursor)
    assert not recovered.error and len(recovered.items) == 21
    assert len(h.calls) == 3
    assert (await h.read()).items[-1].body == "second"


async def test_job_history_cached(history_rollout):
    h = history_rollout()
    # A sample's EOF stops being the job's EOF after a second block arrives.
    first_page = await h.read()
    assert first_page.history_pending and not first_page.has_more
    h.append()
    assert [r.body for r in (await h.read()).items] == ["first", "second"]
    assert (await h.read(first_page.snapshot, first_page.history_cursor)).items == first_page.items
    assert len(h.calls) == 2


async def test_job_history_retry(history_rollout):
    h = history_rollout(fail=(1, 2))
    # No block exists yet to carry the continuation across pinned retries.
    failed = await h.read()
    assert failed.error == "worker_unavailable"
    assert failed.retry_latest and (await h.read()).error == "worker_unavailable"
    h.append()
    recovered = await h.read()
    assert recovered.snapshot == failed.snapshot and not recovered.error
    assert recovered.history_cursor and not failed.history_cursor
    assert [row.body for row in recovered.items] == ["first", "second"]
    assert len(h.calls) == 3


async def test_job_history_publish(history_rollout):
    h = history_rollout(terminal=True)

    async def concurrent(worker, request):
        if not h.calls:
            h.publish(h.first, h.append())
        return await h.query(worker, request)

    h.history.broker.query = concurrent
    page = await h.read()
    latest = await h.read()
    assert [row.body for row in latest.items] == ["first", "second"]
    assert page.snapshot < latest.snapshot or page.items == latest.items


async def test_job_history_gap_does_not_block_next_range(history_rollout):
    h = history_rollout(terminal=True, gap=True)
    page = await h.read()
    assert [item.body for item in page.items] == ["first"]
    assert not page.history_pending
    assert any(s.source == "worker" and s.status == "partial" for s in page.sources)


async def test_job_history_incomplete_boundary_still_blocks_later_jobs(history_rollout):
    h = history_rollout(terminal=True)
    # A terminal receipt with a start but no end is not an empty job.
    h.publish(h.first, None)
    h.publish(h.first, h.append())
    page = await h.read()
    assert [i.body for i in page.items] == ["first"]
    assert h.calls == [None]


async def test_job_history_terminal_coverage(history_rollout):
    h = history_rollout(terminal=True)
    page = await h.read()
    assert any(s.source == "worker" and s.status == "available" for s in page.sources)


async def test_job_history_cold_window(history_rollout, monkeypatch):
    from unittest.mock import AsyncMock, Mock

    h = history_rollout(terminal=True, extra=5, batch=1)
    index = AsyncMock(wraps=h.history.index)
    window = Mock(wraps=h.history.activity.page)
    monkeypatch.setattr(h.history, "index", index)
    monkeypatch.setattr(h.history.activity, "page", window)
    page = await h.read()
    assert len(page.items) == 6 and len(h.calls) == 6
    assert index.await_count == 1 and window.call_count == 1


async def test_activity_retries_an_interrupted_terminal_range_at_the_same_snapshot(
    client, headers, console_runtime, issue_flow, store, tmp_path, monkeypatch,
):
    # Terminal records already belong to the snapshot even if delivery stops
    # halfway through this page. Replaying the request must not report new activity.
    from app.contracts.conversation import ConversationFailure, JobHistoryRange
    from app.persistence.job_history import JobHistoryStore

    flow = issue_flow.id
    attempt = issue_flow.required_attempt_id
    register_worker(store, "worker-a", repo=issue_flow.repo, epoch="epoch-1")
    reader = codex_agent(tmp_path, monkeypatch)
    rollout(tmp_path, [message("assistant", f"item-{i}") for i in range(100)])
    with store.database.transaction() as tx:
        tx.exec("UPDATE attempts SET coding_agent='codex' WHERE id=%s", (attempt,))
        job = tx.scalar(
            "INSERT INTO jobs(flow_id,attempt_id,kind,state,assigned_worker_id,started_at,created_at,updated_at)"
            " VALUES(%s,%s,'coding','done','worker-a',now(),now(),now()) RETURNING id", (flow, attempt),
        )
        JobHistoryStore(tx).publish(job, "worker-a", JobHistoryRange(
            session_id=SESSION, end=reader.history_cursor(SESSION),
        ), live=False)

    calls = []

    async def query(worker_id, request):
        calls.append(request.cursor)
        if len(calls) in (1, 3):
            raise ConversationFailure("worker_unavailable")
        return reader.read_history(request.model_copy(update={"limit": 20}))

    console_runtime.job_history.broker = SimpleNamespace(query=query)
    url = f"/api/flows/{flow}/activity"
    empty = client.get(url, headers=headers, params={"limit": 50}).json()
    assert empty["error"] == "worker_unavailable" and not empty["items"]
    params = {"snapshot": empty["snapshot"], "since": empty["snapshot"], "limit": 50}
    partial = client.get(url, headers=headers, params=params).json()
    assert partial["error"] == "worker_unavailable" and len(partial["items"]) == 20
    assert not partial["next_cursor"]
    complete = client.get(url, headers=headers, params=params).json()
    assert not complete.get("error") and complete["items"][:20] == partial["items"]
    assert calls[2] == calls[3] and calls[2] is not None
    assert complete["has_more"] and len(complete["items"]) == 50
    assert len(calls)==5  # 60 available, last two windows are outside the requested page.
    tail = client.get(url, headers=headers, params={**params, "cursor": complete["next_cursor"]}).json()
    assert not tail["has_more"] and not tail.get("error")
    assert [row["body"] for row in complete["items"] + tail["items"]] == [f"item-{i}" for i in range(100)]
    assert all(page["snapshot"] == empty["snapshot"] and not page["changes"] for page in (partial, complete, tail))

    # A missing line cannot turn the following valid lines into a contiguous prefix.
    cache = console_runtime.job_history.path(flow, attempt)
    lines = cache.read_bytes().splitlines(keepends=True)
    assert len(lines) == 5
    cache.with_suffix(".idx").unlink()
    cache.write_bytes(lines[0] + b"".join(lines[2:]))
    before_repair = len(calls)
    restored = client.get(url, headers=headers, params={**params, "backward": True}).json()
    assert restored["items"] == tail["items"]
    assert calls[before_repair:] == [calls[3], *calls[4:before_repair]]
    assert cache.read_bytes() == b"".join(lines)


async def test_job_history_is_lazy_and_isolated_across_rolling_session_boundaries(
    console_runtime, headers, issue_flow, store, tmp_path, monkeypatch
):
    register_worker(store, "worker-a", repo=issue_flow.repo, epoch="epoch-1")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert store.assignments.assign_job("worker-a", "assignment-1", "epoch-1")
    attempt = store.attempts.get_current_attempt(issue_flow)
    assert attempt is not None
    attempt.codex_session_id = SESSION
    store.attempts.update_attempt(attempt)

    def stamped(role: str, text: str, seconds: int) -> dict:
        row = message(role, text)
        row["timestamp"] = (issue_flow.created_at + timedelta(seconds=seconds)).isoformat()
        return row

    # Multi-page history (> 50 items) with early additional_tools metadata, structured tools,
    # compaction metadata, and non-text placeholders.
    records = [
        {
            "type": "response_item",
            "timestamp": (issue_flow.created_at + timedelta(seconds=1)).isoformat(),
            "payload": {"type": "additional_tools", "tools": [{"name": "mcp__demo__lookup"}]},
        },
        {
            "type": "response_item",
            "timestamp": (issue_flow.created_at + timedelta(seconds=2)).isoformat(),
            "payload": {"type": "compaction", "encrypted_content": "opaque"},
        },
        {
            "type": "response_item",
            "timestamp": (issue_flow.created_at + timedelta(seconds=3)).isoformat(),
            "payload": {
                "type": "web_search_call",
                "id": "ws-1",
                "status": "completed",
                "action": {"type": "search", "query": "incremental checkpoint"},
            },
        },
        {
            "type": "response_item",
            "timestamp": (issue_flow.created_at + timedelta(seconds=4)).isoformat(),
            "payload": {
                "type": "message",
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Attached UI screenshot"},
                    {"type": "input_image", "image_url": "data:image/png;base64,INLINE"},
                ],
            },
        },
        *(
            stamped("user" if index % 2 == 0 else "assistant", f"message-{index}", index + 5)
            for index in range(72)
        ),
    ]
    path = rollout(tmp_path, records)
    reader = codex_agent(tmp_path, monkeypatch)
    from app.contracts.conversation import ConversationFailure, JobHistoryRange

    seen_cursors: list[str | None] = []
    interrupt = True
    different = False

    async def query(worker_id, request):
        nonlocal interrupt
        assert worker_id == "worker-a"
        seen_cursors.append(request.cursor)
        if interrupt and len(seen_cursors) == 2:
            interrupt = False
            raise ConversationFailure("worker_unavailable")
        result = reader.read_history(request.model_copy(update={"limit": 20}))
        if different:
            result.items[0].content.text = "Different"
        return result

    from app.controler.console.job_history import JobHistory
    from app.persistence.job_history import JobHistoryStore

    flow = issue_flow.id
    console_runtime.job_history = JobHistory(store.database, SimpleNamespace(query=query), tmp_path / "cache",
                                             console_runtime.console)

    def publish(start, end, attempt_id=attempt.id, *, live=False):
        with store.database.transaction() as tx:
            job = tx.scalar(
                "INSERT INTO jobs(flow_id,attempt_id,kind,state,assigned_worker_id,started_at,created_at,updated_at)"
                " VALUES(%s,%s,'coding','done','worker-a',now(),now(),now()) RETURNING id",
                (flow, attempt_id),
            )
            JobHistoryStore(tx).publish(job, "worker-a", JobHistoryRange(session_id=SESSION, start=start, end=end),
                                        live=live)
            return job

    with store.connection() as conn:
        conn.execute("UPDATE attempts SET coding_agent='codex' WHERE id=%s", (attempt.id,))
    boundary = reader.history_cursor(SESSION)
    first_job = publish(None, boundary)
    comment = activity_record(issue_flow, "comment:7", "issue.comments", "comment", "owner", body="interleaved")
    comment = comment.model_copy(update={"occurred_at": issue_flow.created_at + timedelta(seconds=78)})
    ActivityStore(store.database).append(flow, comment)
    with path.open("a") as file:
        for number in range(20):
            file.write(json.dumps(stamped("assistant", f"second-{number}", number + 79)) + "\n")
        file.write(json.dumps(stamped("assistant", "Final appended assistant reply", 100)) + "\n")
    end = reader.history_cursor(SESSION)
    second = publish(boundary, end)
    with TestClient(create_app(console_runtime)) as client:
        url = f"/api/flows/{flow}"
        assert client.get(url, headers=headers).status_code == 200
        assert not seen_cursors
        latest = url + "/activity?backward=true&limit=20"
        assert client.get(latest).status_code == 401
        assert client.get(latest.replace(f"flows/{flow}", "flows/999999"), headers=headers).status_code == 404
        # A failed second request must leave a resumable prefix, not a complete Job.
        incomplete = client.get(latest, headers=headers).json()
        assert any(status["status"] == "partial" for status in incomplete["sources"])
        assert incomplete["error"] == "worker_unavailable"
        assert len(incomplete["items"]) == 20
        assert incomplete["next_cursor"] is None and incomplete["previous_cursor"] is None
        history = console_runtime.job_history
        prefix, = (await history.index(flow,attempt.id)).blocks
        assert prefix.job == first_job
        assert prefix and prefix.next_cursor != end
        assert seen_cursors == [None, prefix.next_cursor]
        snapshot = incomplete["snapshot"]
        page = client.get(f"{latest}&snapshot={snapshot}&since={snapshot}", headers=headers).json()
        assert not page.get("error") and page["snapshot"] == incomplete["snapshot"] and not page["changes"]
        blocks = (await history.index(flow,attempt.id)).blocks
        assert blocks[-1].job == second and blocks[-1].next_cursor == end
        assert len(page["items"]) == 20
        assert page["items"][-1]["body"] == "Final appended assistant reply"
        assert seen_cursors[2] == prefix.next_cursor and seen_cursors.count(boundary) == 1
        restore = {"cursor": page["previous_cursor"], "snapshot": page["snapshot"]}
        assert client.get(url + "/activity", params=restore, headers=headers).json()["items"] == page["items"]
        assert seen_cursors.count(None) == 1
        earlier = page
        items = []
        while earlier["previous_cursor"]:
            params = {"cursor": earlier["previous_cursor"], "snapshot": page["snapshot"], "backward": True}
            earlier = client.get(url + "/activity", headers=headers, params=params).json()
            items = earlier["items"] + items
        assert [i["body"] for i in items[-3:]] == ["message-71", "interleaved", "second-0"]
        assert None in seen_cursors
        assert "message-71" not in str(store.database.all(
            "SELECT * FROM console_activity WHERE flow_id=%s", (flow,),
        ))
        assert len({i["key"] for i in items}) == len(items)
        assert not any(i["source"] == "job_history" for i in items)
        assert any(i["title"] == "web_search" and "incremental checkpoint" in i["body"] for i in items)
        assert any(i["body"] == "Attached UI screenshot\n[image]" for i in items)
        assert len(list((tmp_path / "cache").rglob("*.jsonl"))) == 1
        history.path(flow,attempt.id).with_suffix(".idx").unlink()
        seen_cursors.clear()
        console_runtime.job_history = JobHistory(store.database, SimpleNamespace(query=query), tmp_path / "cache",
                                                 console_runtime.console)
        assert client.get(latest, headers=headers).json()["items"] == page["items"]
        target = page["items"][-1]
        key = {"key": target["key"], "version": target["version"]}
        assert client.get(url + "/activity/content", headers=headers, params=key).json()["text"] == target["body"]
        assert client.get(url + "/activity/versions", headers=headers, params=key).json()["items"] == [target]
        assert not seen_cursors

        # A reopened attempt may share the same native session. Losing just its cache
        # must neither replay the older jobs nor invalidate their published offsets.
        from app.persistence.flows import AttemptStore

        with store.database.transaction() as tx:
            reopened = AttemptStore(tx).create(flow, coding_agent="codex", created_at=tx.now())
        with path.open("a") as file:
            file.write(json.dumps(stamped("assistant", "Reopened", 110)) + "\n")
        third = publish(end, reader.history_cursor(SESSION), reopened.id)
        history = console_runtime.job_history
        async def read_third():
            return await history.page(flow,cursor=None,snapshot=None,backward=True,limit=1,since=None,parent=None)

        result, concurrent = await asyncio.gather(read_third(), read_third())
        assert result == concurrent and [item.body for item in result.items] == ["Reopened"]
        assert seen_cursors == [end]
        cache = tmp_path / "cache" / f"flow-{flow}" / f"attempt-{reopened.id}.jsonl"
        assert b"message-1" not in cache.read_bytes()
        cache.unlink()
        assert await read_third() == result
        assert client.get(latest, headers=headers).json()["items"][-1]["body"] == "Reopened"
        assert seen_cursors == [end, end]

        # A changed projection invalidates old pointers, but cannot block repair.
        saved, = (await history.index(flow,reopened.id)).blocks
        assert saved.job == third
        cache.write_bytes(cache.read_bytes().replace(b"Reopened", b"Tampered"))
        different = True
        repaired=await read_third()
        assert repaired.items[0].body=="Different"
        assert repaired.items[0].key!=result.items[0].key
        expired=client.get(url+"/activity",headers=headers,params={"cursor":result.next_cursor})
        assert expired.status_code==409
        different=False
        cache.unlink()
        assert await read_third()==result

        # A different deployment can reuse these numeric IDs. No endpoint
        # may serve bytes belonging to the previous start event.
        from app.contracts.console import ConsoleFailure
        original_jobs = history.store.jobs
        def replaced_jobs(flow_id, snapshot):
            jobs=original_jobs(flow_id,snapshot)
            for job in jobs:
                if job.job==third:
                    job.origin="different-start"
            return jobs
        with monkeypatch.context() as patch:
            patch.setattr(history.store,"jobs",replaced_jobs)
            foreign=result.items[0]
            assert (await read_third()).error=="history_unreadable"
            assert not (await history.versions(flow,foreign.key,None,None,1)).items
            with pytest.raises(ConsoleFailure,match="content_not_found"):
                await history.content(flow,foreign.key,foreign.version,0,128,False)

        # Completion can win while the live page is in flight. Never attach the
        # stale read to a version newer than the accepted terminal receipt.
        start = reader.history_cursor(SESSION)
        with path.open("a") as file:
            file.write(json.dumps(stamped("assistant", "Finishing", 120)) + "\n")
        final = reader.history_cursor(SESSION)
        fourth = publish(start, None, reopened.id, live=True)

        async def finish_during_read(worker, request):
            reply = reader.read_history(request)
            if request.live_job_id:
                reply.snapshot_end = final
                with store.database.transaction() as tx:
                    JobHistoryStore(tx).publish(fourth, worker, JobHistoryRange(
                        session_id=SESSION, start=start, end=final,
                    ), live=False)
            return reply

        history.broker.query = finish_during_read
        assert (await read_third()).items[0].body == "Finishing"
        terminal = JobHistoryStore(store.database).jobs(flow,2**63-1)[-1]
        block = (await history.index(flow,reopened.id)).blocks[-1]
        assert terminal.job == fourth and not terminal.live and block.origin == terminal.origin and not block.live
        assert block.next_cursor == final


def test_codex_transports_share_persisted_model_settings(client, headers, store):
    from app.contracts.console import CreateFlowRequest, ResumeRequest, UpdateWorkerAgentRequest
    from app.domain.models import AgentModelSettings
    from app.persistence.workers import SettingsStore

    path = "/api/settings/values/coding-models"
    old = AgentModelSettings(model="prior", effort="high", utility_model="fast", utility_effort="low")
    SettingsStore(store.database).update({"codex-app-server": old}, expected_revision=0)
    assert client.get(path, headers=headers).json()["models"] == {"codex": old.model_dump()}
    models = {"codex": {**old.model_dump(), "model": "new"}, "codex-app-server": old.model_dump()}
    saved = client.put(path, json={"models": models, "expected_revision": 1}, headers=headers)
    assert saved.json()["models"] == {"codex": models["codex"]}
    settings = SettingsStore(store.database).get()
    assert settings.for_backend("codex-app-server") == settings.for_backend("codex")
    assert CreateFlowRequest.model_validate({
        "repo": "owner/repo", "installation_id": 1, "task_content": "task", "coding_agent": "codex-app-server",
    }).coding_agent == "codex"
    assert ResumeRequest.model_validate({
        "expected_attempt_id": 1, "coding_agent": "codex-app-server",
    }).coding_agent == "codex"
    updated_worker = UpdateWorkerAgentRequest.model_validate({
        "worker_id": "w1", "default_coding_agent": "codex-app-server",
        "expected_default_coding_agent": "codex-app-server",
    })
    assert updated_worker.default_coding_agent == "codex" and updated_worker.expected_default_coding_agent == "codex"


@pytest.mark.parametrize("tree", [False, True])
def test_archive_creation_tree(headers, client, store, service, console_runtime, monkeypatch, tree):
    def create(name, *parents):
        return service.flow_service.create_flow("owner/repo", None, 42, task_content=name,
                                   depends_on=[p.id for p in parents])

    root, middle, leaf, upstream, unrelated = map(create, ("root", "middle", "leaf", "outside", "other"))
    both = create("both", leaf, upstream)
    outside = create("outside waiter", both)
    last = create("indirect", outside)
    store.flows.set_child_flow_ids(root.id, [root.id, middle.id, both.id, middle.id])
    store.flows.set_child_flow_ids(middle.id, [leaf.id])
    store.flows.set_child_flow_ids(leaf.id, [root.id])
    service.cancel(middle)
    delivery = store.attempts.bind_delivery(leaf.required_attempt_id, "flow/leaf")
    delivery.state, delivery.pr_number = DeliveryState.OPEN, 88
    store.attempts.update_delivery(delivery)
    path = f"/api/flows/{root.id}/archive"
    body = {"expected_attempt_id": root.required_attempt_id}
    notified = []
    monkeypatch.setattr(console_runtime.service, "notify_flow_state", lambda flow: notified.append(flow.id))
    expected = {root.id}
    if tree:
        expected.update([leaf.id, both.id, outside.id, last.id])
        preview = client.post(path + "/preview", headers=headers, json=body).json()
        targets = {item["flow_id"]: item for item in preview["targets"]}
        assert targets.keys() == expected and targets[leaf.id]["pr_number"] == 88
        assert set(targets[both.id]["reasons"]) == {"descendant", "dependency"}
        assert [item["flow_id"] for item in preview["skipped"]] == [middle.id]
        assert {(e["upstream_id"], e["downstream_id"], e["effect"])
                for e in preview["external_dependencies"]} == {
            (upstream.id, both.id, "unchanged"), (both.id, outside.id, "cancelled"),
        }
        assert not notified and all(store.flows.get_flow(i).archive_reason is None for i in expected)
        # A generated title may arrive while the operator is reading the confirmation.
        with store.transaction() as tx:
            job = tx.jobs.list_jobs(leaf.id)[0]
            tx.flows.set_title_job(leaf.id, job.id)
            tx.flows.set_title(leaf.id, job.id, "Updated title")
        updated = client.post(path + "/preview", headers=headers, json=body).json()
        assert updated["scope"] == preview["scope"]
        assert next(t for t in updated["targets"] if t["flow_id"] == leaf.id)["title"] == "Updated title"
        assert targets[outside.id]["title"] == f"Flow #{outside.id}"
        request = body | {"scope": preview["scope"], "include_descendants": True,
                          "reason": "abandoned", "summary": "Close project"}
        result = client.post(path, headers=headers, json=request)
        assert result.status_code == 200 and len(result.json()["results"]) == len(expected)
        assert store.flows.get_flow(root.id).archive_summary == "Close project"
        assert client.post(path, headers=headers, json=request).status_code == 409
    else:
        result = client.post(path, headers=headers, json=body | {"reason": "abandoned", "summary": ""})
        assert result.status_code == 200 and result.json()["id"] == root.id
    assert sorted(notified) == sorted(expected)
    for item in (root, leaf, both, upstream, outside, last, unrelated):
        assert (store.flows.get_flow(item.id).archive_reason is not None) == (item.id in expected)
    assert store.attempts.get_delivery(leaf.id) == delivery


def test_archive_tree_rechecks_scope(headers, client, store, service):
    root, child, new = [store.flows.create_flow("owner/repo", i, 42) for i in range(1, 4)]
    store.flows.set_child_flow_ids(root.id, [child.id])
    path = f"/api/flows/{root.id}/archive"
    body = {"expected_attempt_id": root.required_attempt_id}
    assert client.post(path + "/preview", headers=headers | {"sec-fetch-site": "cross-site"},
                       json=body).status_code == 403
    preview = client.post(path + "/preview", headers=headers, json=body).json()
    single = body | {"reason": "abandoned", "summary": ""}
    batch = single | {"include_descendants": True, "scope": preview["scope"]}
    for invalid in (single | {"scope": preview["scope"]}, single | {"include_descendants": True},
                    batch | {"include_descendants": 1}, batch | {"reason": "succeeded", "summary": "Done"}):
        assert client.post(path, headers=headers, json=invalid).status_code == 422
    store.flows.set_child_flow_ids(child.id, [new.id])
    changed = client.post(path, headers=headers, json=batch)
    assert changed.status_code == 409 and changed.json() == {"detail": "archive_scope_changed"}
    foreign = store.flows.create_flow("owner/repo", 4, 99)
    store.flows.set_child_flow_ids(child.id, [foreign.id])
    unavailable = client.post(path + "/preview", headers=headers, json=body)
    assert unavailable.status_code == 409 and unavailable.json() == {"detail": "archive_scope_unavailable"}
    assert all(store.flows.get_flow(f.id).archive_reason is None for f in (root, child, new, foreign))


def test_single_archive_does_not_require_a_valid_creation_tree(headers, client, store):
    root = store.flows.create_flow("owner/repo", 1, 42)
    foreign = store.flows.create_flow("other/repo", 2, 42)
    store.flows.set_child_flow_ids(root.id, [foreign.id])
    path = f"/api/flows/{root.id}/archive"
    body = {"expected_attempt_id": root.required_attempt_id}
    unavailable = client.post(path + "/preview", headers=headers, json=body)
    assert unavailable.status_code == 409 and unavailable.json() == {"detail": "archive_scope_unavailable"}
    result = client.post(path, headers=headers, json={
        **body, "include_descendants": False, "reason": "abandoned", "summary": "",
    })
    assert result.status_code == 200 and result.json()["id"] == root.id
    assert store.flows.get_flow(foreign.id).archive_reason is None
