"""Duplex worker/server runtime coverage with PostgreSQL and a scripted external agent."""

import asyncio
import json
import shutil
import subprocess
from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import SecretStr

from app.contracts.catalog import CatalogModel
from app.contracts.protocol import execution as execution_rpc
from app.contracts.protocol.messages import parse_server_message
from app.contracts.protocol.workspace import SkillRepositorySource
from app.contracts.receipts import decode_result_inbox
from app.controler.console.events import FlowEventStream
from app.controler.workflow.service import ControlService
from app.domain import models
from app.github import GitHubError, GitHubErrorKind, Installation, RemoteRef
from app.github import repositories as repo_api
from app.github.models import pull_requests as pr_api
from app.persistence.database import required
from app.persistence.workers import SettingsStore, TextSetting
from app.worker.agent_models import CodingExecutionResult
from app.worker.errors import VcsVerificationError
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import KeyValue
from app.worker.workspace import skill
from app.worker.workspace.credentials import git_credential_environment
from app.worker.workspace.vcs_cmd import vcs_stdout
from app.worker.workspace.workspaces import WorkspaceCheckout
from tests.access import AccessIssuer
from tests.async_helpers import managed_tasks
from tests.fakes import QueueSocket, queue_pair
from tests.github import RecordingGitHub, record_open_pull_request
from tests.test_vcs import _git, _git_fixture
from tests.test_worker_executor import RecordingAgent
from tests.test_workspace_dispatch import wait_until
from tests.test_workspace_skills import BUILTIN_DIRS
from tests.worker_fixtures import (
    StubStandaloneAsk,
    call_mcp,
    run_worker,
    serve_socket,
    stub_standalone_ask,
    worker_settings,
)


@pytest.fixture
def remote_flow(
    store, tmp_path, monkeypatch, recording_resources, server_runtime, request, coding_seed, fast_server_poll, offline_gh,
    remote_priority,
):
    """Use the normal coordinator/executor; only GitHub and the coding agent are scripted."""
    # Connection-only tests have no placement loop. Start them already classified.
    flow = required(ControlService(database=store.database).flow_service.create_flow(
        "owner/repo", 8, 42, base_branch="trunk", priority=remote_priority,
    ))
    monkeypatch.setattr("app.worker.transport.workspace.sample", lambda root: None)
    github = RecordingGitHub()
    server = server_runtime(github=github)
    root = tmp_path / "worker"
    remote = coding_seed(tmp_path, root, "remote")

    def remote_sha(branch):
        return subprocess.check_output(
            ["git", "--git-dir", str(remote), "rev-parse", f"refs/heads/{branch}"], text=True,
        ).strip()

    async def fetch_ref(installation, full_name, branch, *, retry_transient=False):
        try:
            return RemoteRef(branch=branch, sha=await asyncio.to_thread(remote_sha, branch))
        except subprocess.CalledProcessError as error:
            raise GitHubError(GitHubErrorKind.NOT_FOUND, "get_ref", status_code=404) from error

    async def open_pull_request(repo, head, base, title, body):
        pull = await record_open_pull_request(repo, head, base, title, body)
        github.pull_request = pull.model_copy(update={"head_sha": remote_sha(head)})
        return github.pull_request

    monkeypatch.setattr(repo_api, "fetch_ref", fetch_ref)
    monkeypatch.setattr(pr_api, "open_pull_request", open_pull_request)

    class Agent(RecordingAgent):
        def __init__(self):
            super().__init__()
            self.coding_started = asyncio.Event()
            self.models: list[str | None] = []
            self.efforts: list[str | None] = []

        async def start(self, task, cwd, *, output_schema=None, context=None, model=None,
                        effort=None, max_output_bytes=None, timeout_seconds=None):
            if context is None or context.github is None:
                assert timeout_seconds is None
                payload: dict[str, object] = {}
                schema = (
                    json.loads(output_schema.read_text(encoding="utf-8"))
                    if isinstance(output_schema, Path)
                    else output_schema
                )
                props = schema.get("properties", {}) if isinstance(schema, dict) else {}
                if "title" in props:
                    payload["title"] = "Implement task"
                if "branch_slug" in props:
                    slug = "feat/implement-task"
                    suffix = 2
                    while isinstance(task, str) and f"\n{slug}\n" in task:
                        slug = f"feat/implement-task-{suffix}"
                        suffix += 1
                    payload["branch_slug"] = slug
                if "skills" in props:
                    payload["skills"] = []
                return CodingExecutionResult("ask-session", json.dumps(payload), 0)
            self.models.append(model)
            self.efforts.append(effort)
            self.started.append((task, cwd))
            self.coding_started.set()
            branch = store.attempts.get_delivery(flow.id).branch
            _git("checkout", "-b", branch, cwd=cwd)
            (cwd / "README.md").write_text("implemented\n")
            _git("add", "README.md", cwd=cwd)
            _git("commit", "-m", "implement", cwd=cwd)
            _git("push", "origin", branch, cwd=cwd)
            return await self.finish(context)

    agent = Agent()
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    worker = WorkerRuntime(
        worker_settings(root, allowed_coding_agents=(getattr(request, "param", "codex"),))
    )
    # Script coding on the shared backend instance while keeping native history reads real.
    monkeypatch.setattr(agent, "read_history", worker._agents[worker.settings.coding_agent].read_history)
    monkeypatch.setitem(worker._agents, worker.settings.coding_agent, agent)
    inference = StubStandaloneAsk()
    stub_standalone_ask(monkeypatch, worker, inference.ask)
    monkeypatch.setattr(worker, "inference_capability", inference.inference_capability)
    worker.root_lock.acquire()
    worker.initialize()
    try:
        yield flow, server, github, worker, agent
    finally:
        worker.root_lock.release()


def prepare_caller(stack, root, monkeypatch, start) -> WorkerRuntime:
    caller = WorkerRuntime(worker_settings(root, worker_id="worker-2"))
    caller.root_lock.acquire()
    stack.callback(caller.root_lock.release)
    caller.initialize()
    monkeypatch.setattr(caller._agents["codex"], "start", start)
    return caller


@asynccontextmanager
async def remote_connection(server, worker, *, shutdown=True):
    """Keep the existing duplex wire while sharing runtime setup with HTTP history tests."""
    sock, conn = queue_pair(worker.settings.worker_id)
    tasks = [
        asyncio.create_task(serve_socket(server, sock)),
        asyncio.create_task(run_worker(worker, conn)),
    ]
    try:
        serving, working = tasks
        yield working, serving
    finally:
        for task in tasks:
            task.cancel()
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        if shutdown:
            await asyncio.gather(*(execution.shutdown() for execution in worker.executions.values()))
        for outcome in outcomes:
            if isinstance(outcome, Exception):
                raise outcome


async def test_mcp_create_flow_discovers_model_on_the_calling_connection(store, remote_flow, monkeypatch):
    # The active worker must still answer catalog queries while its coding task waits on MCP.
    flow, server, _, worker, agent = remote_flow
    model = CatalogModel(id="custom-model", displayName="Custom model", efforts=[])
    monkeypatch.setattr(agent, "discover_models", AsyncMock(return_value=[model]))
    start = agent.start
    endpoints = asyncio.Queue()

    async def expose_endpoint(task, cwd, *, context, **kwargs):
        if context is None or context.github is None:
            return await start(task, cwd, context=context, **kwargs)
        endpoints.put_nowait(context)
        await asyncio.Event().wait()

    monkeypatch.setattr(agent, "start", expose_endpoint)
    async with remote_connection(server, worker), httpx.AsyncClient(trust_env=False) as client:
        context = await asyncio.wait_for(endpoints.get(), 10)
        # The paused caller never pushes its working branch. Both children need the published base.
        result = await call_mcp(client, context, "create_flow", task_content="Add tests",
                                base_branch=flow.base_branch, model=model.id)
        created = store.flows.get_flow(result["flow_id"])
        assert created.id != flow.id
        attempt = store.attempts.get_current_attempt(created)
        assert (attempt.coding_agent, attempt.coding_model) == ("codex", model.id)
        later = await call_mcp(client, context, "create_flow", task_content="Integrate tests",
                               base_branch=flow.base_branch, depends_on=[created.id])
        waiting = later["flow_id"]
        # Observe the dependency after its checkout, even when the worker is slow.
        await asyncio.wait_for(endpoints.get(), 10)
        page = await call_mcp(client, context, "search_flows", q=str(waiting))
        item = next(row for row in page["items"] if row["id"] == waiting)
        assert item["depends_on"] == item["start_wait"]["pending"] == [created.id]
        assert not store.jobs.list_jobs(waiting)
        assert store.flows.get_flow(flow.id).child_flow_ids == [created.id, waiting]


async def test_coding_completion_pushes_quota_without_persisting_it(store, remote_flow, monkeypatch):
    # A second tab opened after the worker disconnects should reuse the last in-memory reading.
    flow, server, _, worker, agent = remote_flow
    events = FlowEventStream()
    server.service.plugins.register(events)
    expires = int(datetime.now(UTC).timestamp()) + 120
    window = execution_rpc.UsageWindow(used_percent=27, window_minutes=300, resets_at=expires)
    sessions = []

    tokens = execution_rpc.TokenUsage(input_tokens=100, cached_input_tokens=90, output_tokens=20,
                        reasoning_output_tokens=10, total_tokens=120)

    async def sample(session_id):
        sessions.append(session_id)
        return execution_rpc.AgentUsage(quota_group="codex", windows=[window], tokens=tokens)

    monkeypatch.setattr(agent, "read_usage", sample)
    async with asyncio.timeout(15), aclosing(events.frames(expires)) as stream:
        assert "event: ready" in await anext(stream)
        async with remote_connection(server, worker):
            async for frame in stream:
                if "event: agent.usage.v1" in frame:
                    update = json.loads(frame.split("data: ")[1])
                    attempt_id = update.pop("attempt_id")
                    assert update == {
                        "tokens": tokens.model_dump(), "quota_key": "codex:worker-1",
                        "windows": [window.model_dump()],
                    }
                    break
            await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
    assert sessions == ["session-1"]
    job = next(j for j in store.jobs.list_jobs(flow.id) if j.kind is models.JobKind.CODING)
    assert attempt_id == job.attempt_id
    assert "total_tokens" not in json.dumps(job.result_payload)
    assert "used_percent" not in json.dumps(job.result_payload)
    ready = await anext(events.frames(expires))
    assert json.loads(ready.split("data: ")[1])["attempt_usage"][str(attempt_id)]["tokens"] == tokens.model_dump()
    assert json.loads(ready.split("data: ")[1])["agent_usage"] == {"codex:worker-1": [window.model_dump()]}


async def test_running_worker_obtains_replacement_over_current_connection(store, remote_flow, monkeypatch):
    flow, server, _, worker, agent = remote_flow
    issue = Installation.create_push_capability
    clock = datetime.now(UTC)
    monkeypatch.setattr("app.worker.execution.executor.utcnow", lambda: clock)

    async def mint(installation, repo):
        cap = await issue(installation, repo)
        return cap.model_copy(update={"expires_at": clock + timedelta(hours=1),
                                      "token": SecretStr(f"test-token-{clock.date()}")})

    start = agent.start

    async def delayed_push(task, cwd, *, context, **kwargs):
        if context is None or context.github is None:
            return await start(task, cwd, context=context, **kwargs)
        nonlocal clock
        agent.started.append((task, cwd))
        branch = store.attempts.get_delivery(flow.id).branch
        _git("checkout", "-b", branch, cwd=cwd)
        _git("commit", "--allow-empty", "-m", "original", cwd=cwd)
        clock += timedelta(hours=25)
        return CodingExecutionResult("session-1", "push failed", 1)

    async def resumed_push(session, prompt, *, cwd, context, **kwargs):
        assert session == "session-1" and cwd == agent.started[0][1]
        filled = await asyncio.to_thread(
            subprocess.run, ["git", "credential", "fill"], cwd=cwd, env=git_credential_environment(context.github),
            input="url=https://github.com/owner/repo.git\n\n", capture_output=True, text=True, check=True,
        )
        assert f"password=test-token-{clock.date()}\n" in filled.stdout
        _git("push", "origin", store.attempts.get_delivery(flow.id).branch, cwd=cwd)
        return await agent.finish(context)

    monkeypatch.setattr(Installation, "create_push_capability", mint)
    monkeypatch.setattr(agent, "start", delayed_push)
    monkeypatch.setattr(agent, "resume", resumed_push)
    async with remote_connection(server, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        assert required(store.flows.get_flow(flow.id)).state is models.FlowState.REVIEW
        assert len(agent.started) == 1


async def test_cancel_unreceived_dispatch_after_worker_restart(store, service, remote_flow, monkeypatch):
    flow, server, _, worker, _ = remote_flow
    control = service
    lost, stops = asyncio.Event(), []
    send = QueueSocket.send_text

    async def intercept(socket, raw):
        for item in parse_server_message(raw).payload:
            if isinstance(item, execution_rpc.ExecuteRequest) and item.arguments.flow_id == flow.id:
                lost.set()
                return  # Drop the dispatch before the Worker receives it.
            if isinstance(item, execution_rpc.StopExecution):
                stops.append(item.arguments)
        await send(socket, raw)

    monkeypatch.setattr(QueueSocket, "send_text", intercept)
    async with remote_connection(server, worker):
        await asyncio.wait_for(lost.wait(), 5)
    control.cancel(flow)
    intent, = store.stops.pending_for_worker("worker-1")
    # Simulate the previous worker process exiting and releasing its root lock before restart.
    worker.root_lock.release()
    restarted = WorkerRuntime(worker.settings)
    monkeypatch.setattr("app.worker.execution.executor.WorkerExecutor.execute",
                        AsyncMock(side_effect=RuntimeError("scripted executor exit")))
    async with remote_connection(server, restarted):
        await wait_until(lambda: not store.stops.pending_for_worker("worker-1"))
        assert required(store.jobs.get_job(intent.job_id)).started_at is None
        assert server.console_store.detail(flow.id).cancellation.stop == "not_received"
        assert required(store.flows.get_flow_execution(flow.id)).released_at is not None
        other = required(control.flow_service.create_flow(
            "owner/repo", 9, 42, base_branch="trunk", priority=flow.priority,
        ))
        await wait_until(lambda: any(j.kind.value == "initial" and j.started_at for j in store.jobs.list_jobs(other.id)))
        assert [stop.model_dump() for stop in stops] == [intent.fence().model_dump()]


async def test_console_reads_live_diff_and_keeps_only_completed_counts(store, remote_flow):
    # Later local edits and disconnects must not change the last completed execution's counts.
    flow, server, _, worker, agent = remote_flow
    issuer = AccessIssuer()
    app = await issuer.install(server)
    endpoint = f"/api/flows/{flow.id}"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                 headers=issuer.headers()) as http:
        assert (await http.get(endpoint)).json()["workspace_diff"] is None
        async with remote_connection(server, worker):
            await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
            (_, repo), = agent.started
            (repo / "draft").write_text("one\ntwo\n")
            response = await http.get(f"{endpoint}/workspace-diff")
            assert response.status_code == 200, response.text
            live = response.json()
            assert live["counts"] == {"added": 2, "deleted": 0, "modified": 1}
            assert "diff --git a/draft b/draft" in live["patch"] and "+two\n" in live["patch"]
        assert (await http.get(f"{endpoint}/workspace-diff")).status_code == 503
        assert (await http.get(endpoint)).json()["workspace_diff"] == {"added": 0, "deleted": 0, "modified": 1}
        assert store.flows.release_flow_execution(flow.id)
        assert (await http.get(f"{endpoint}/workspace-diff")).status_code == 410
        assert (await http.get(endpoint)).json()["workspace_diff"]["modified"] == 1


async def test_clearing_skills_during_token_issuance_discards_the_queued_source(store, remote_flow, monkeypatch):
    # A console update can supersede the first connection refresh before its token arrives.
    flow, server, github, worker, _ = remote_flow
    settings = SettingsStore(store.database)
    settings.set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    issuing, release = asyncio.Event(), asyncio.Event()

    async def read_token(repository):
        issuing.set()
        await release.wait()
        return SecretStr("superseded")

    monkeypatch.setattr(github, "repository_read_token", read_token)
    received = []
    sync = worker.skills.sync

    def record_sync(source):
        received.append(source)
        return sync(source)

    monkeypatch.setattr(worker.skills, "sync", record_sync)
    async with remote_connection(server, worker):
        await asyncio.wait_for(issuing.wait(), 5)
        settings.set_value(TextSetting.SKILL_REPOSITORY, None, expected="owner/skills")
        server.request_skill_sync()
        release.set()
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        assert received == []
        assert store.database.scalar("SELECT last_error FROM jobs WHERE kind='worker_sync_skills'") == "source_changed"


async def test_skill_jobs_follow_publication_failure_and_clear(store, remote_flow, skill_repository, monkeypatch):
    # A late same-repository clone must not overwrite a newer push, even when its reply was retired.
    flow, server, github, worker, _ = remote_flow
    settings = SettingsStore(store.database)
    entered, release = asyncio.Event(), asyncio.Event()
    clone = skill.clone_skills

    async def slow_clone(inference, source):
        original = await clone(inference, source)
        entered.set()
        await release.wait()
        return original

    def states():
        return [(row["state"], row["last_error"]) for row in store.database.all(
            "SELECT state,last_error FROM jobs WHERE kind='worker_sync_skills' ORDER BY id"
        )]

    async with remote_connection(server, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        assert states() == []
        settings.set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
        monkeypatch.setattr(skill, "clone_skills", slow_clone)
        server.request_skill_sync()
        try:
            await asyncio.wait_for(entered.wait(), 5)
            first = required(worker.skills.pending)
            assert states() == [("running", None)]
            published = skill_repository / "style/SKILL.md"
            published.write_text(published.read_text() + "Updated\n")
            _git("commit", "-am", "refresh", cwd=skill_repository)
            monkeypatch.setattr(skill, "clone_skills", clone)
            server.request_skill_sync()
            await wait_until(lambda: states() == [("failed", "superseded"), ("done", None)])
        finally:
            release.set()
        await first
        # A missing grant is still a configured source. Keep its last usable snapshot.
        monkeypatch.setattr(github, "repository_read_token", AsyncMock(
            side_effect=GitHubError(GitHubErrorKind.NOT_FOUND, "repository_read_token"),
        ))
        server.request_skill_sync()
        await wait_until(lambda: states()[-1] == ("failed", "sync_failed"))
        async with worker.skills.acquire() as snapshot:
            assert (snapshot / "style/SKILL.md").read_text() == published.read_text()
        # Clearing disables future installs immediately but acknowledges only after cleanup.
        release.clear()
        monkeypatch.setattr(worker.skills, "_prune", lambda path: release.wait())
        settings.set_value(TextSetting.SKILL_REPOSITORY, None, expected="owner/skills")
        server.request_skill_sync()
        try:
            await wait_until(lambda: worker.skills.repository is None)
            assert states()[-1] == ("running", None)
        finally:
            release.set()
        await wait_until(lambda: states()[-1] == ("done", None))
        assert len(states()) == 4


@pytest.mark.parametrize("remote_flow", ["codex", "amp"], indirect=True)
async def test_control_gateway_and_worker_client_complete_one_remote_job(store, remote_flow, skill_repository, monkeypatch):
    settings = SettingsStore(store.database)
    settings.update(
        {
            "codex": models.AgentModelSettings(model="codex-wire-model", effort="ultra"),
            "amp": models.AgentModelSettings(model="anthropic/claude-opus-5-5", effort="low"),
        }, expected_revision=0,
    )
    settings.set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    published = skill_repository / "style/SKILL.md"
    original = published.read_text()
    flow, subject, github, worker, agent = remote_flow
    # Search before editing the checkout: no pushed branch or PR receipt exists yet.
    store.flows.create_flow("other/repo", 8, 42)
    start = agent.start

    async def search_then_start(task, cwd, *, context, **kwargs):
        if context is None or context.github is None:
            assert context is not None and context.mcp_url is None and context.keep_session is False
            return await start(task, cwd, context=context, **kwargs)
        link = cwd / ".agents/skills/style"
        assert link.is_symlink() and link.resolve().is_relative_to(worker.workspaces.inference_path)
        assert (link / "SKILL.md").read_text() == original
        assert context.skill_dirs == (*BUILTIN_DIRS, link.resolve())
        async with httpx.AsyncClient(trust_env=False) as client:
            page = await call_mcp(client, context, "search_flows", q="issue:8")
        assert [row["id"] for row in page["items"]] == [flow.id] and sum(page["counts"].values()) == 1
        return await start(task, cwd, context=context, **kwargs)

    monkeypatch.setattr(agent, "start", search_then_start)
    initial, = store.jobs.list_jobs(flow.id)
    async with remote_connection(subject, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        job = next(j for j in store.jobs.list_jobs(flow.id) if j.kind is models.JobKind.CODING)
        assert job.source_job_id == initial.id
        # A server commit alone is not completion: the correlated business ACK must
        # reach the worker and retire its durable journal, independently of inventory.
        await wait_until(lambda: worker.executions[flow.id].state.load().acknowledged)
        state = worker.executions[flow.id].state
        assert state.assignment is None and state.load() is not None
        journal = state.load()
        assert journal.terminal.result.delivery_receipt.status == "prepared"

        # A skill push refreshes future workspaces without retargeting an initialized Flow.
        (_, workspace), = agent.started
        linked = workspace / ".agents/skills/style/SKILL.md"
        published.write_text(original + "Updated\n")
        _git("commit", "-am", "refresh skill", cwd=skill_repository)
        snapshots = linked.resolve().parents[2]
        refreshed = snapshots / await vcs_stdout("bootstrap", "git", "rev-parse", "HEAD", cwd=skill_repository)
        await subject.receive_webhook("push", "skill-push", {
            "repository": {"full_name": "Owner/Skills", "default_branch": "main"},
            "ref": "refs/heads/main", "sender": {"type": "Bot"},
        }, "digest")
        assert await asyncio.to_thread(subject.webhooks.sweep, asyncio.get_running_loop()) == 1
        await wait_until(refreshed.is_dir)
        assert (refreshed / "style/SKILL.md").read_text() == published.read_text()
        # A later sync can reclaim the unused intermediate version, but not the live Flow's.
        published.write_text(original + "Newest\n")
        _git("commit", "-am", "publish newest", cwd=skill_repository)
        newest = snapshots / await vcs_stdout("bootstrap", "git", "rev-parse", "HEAD", cwd=skill_repository)
        subject.request_skill_sync()
        await wait_until(newest.is_dir)
        assert not refreshed.exists()
        settings.set_value(TextSetting.SKILL_REPOSITORY, None, expected="owner/skills")
        subject.request_skill_sync()
        await wait_until(lambda: worker.skills.repository is None)
        await required(worker.skills.pending)
        assert linked.read_text() == original
        assert (newest / "style/SKILL.md").read_text() == published.read_text()

    persisted = required(store.jobs.get_job(job.id))
    assert persisted.state is models.JobState.DONE and persisted.started_at is not None
    terminal = decode_result_inbox(
        persisted.result_payload, job_id=job.id, assignment_token=persisted.assignment_token,
        result_digest=persisted.result_digest,
    ).terminal
    assert terminal == journal.terminal and "session_id" not in terminal.result.model_dump()
    assert required(store.flows.get_flow(flow.id)).state is models.FlowState.REVIEW
    delivery = required(store.attempts.get_delivery(flow.id))
    assert delivery.state is models.DeliveryState.OPEN and delivery.pr_number == 17
    assert delivery.head_sha == terminal.result.commit_sha
    call = required(store.tool_calls.for_delivery(job.id, terminal.result.delivery_receipt))
    assert call.response == terminal.result.delivery_receipt
    assert github.opened == ["feat/implement-task"] and len(agent.started) == 1
    assert agent.models == ["codex-wire-model" if worker.settings.coding_agent == "codex"
                            else "anthropic/claude-opus-5-5"]
    assert agent.efforts == ["ultra" if worker.settings.coding_agent == "codex" else "low"]
    named = store.flows.get_flow(flow.id)
    assert named.title == "Implement task" and delivery.branch == "feat/implement-task"
    assert len([j for j in store.jobs.list_jobs(flow.id) if j.kind is models.JobKind.ASK]) == 1


@pytest.mark.parametrize("next_action", ["continue", "dirty", "unpublished", "early_input", "succeeded", "abandoned"])
async def test_initial_yields_until_input_or_archive(store, remote_flow, monkeypatch, next_action):
    from uuid import uuid4

    from app.controler.http.api import create_app
    from app.persistence.activity import ActivityStore
    from app.persistence.console import ConsoleStore
    from tests.access import AccessIssuer

    flow, server, github, worker, agent = remote_flow
    deliver = agent.finish
    issuer = AccessIssuer()
    monkeypatch.setattr(server, "access", issuer.auth)
    app = create_app(server)
    app.state.runtime, app.state.metrics = server, server.metrics
    request_id = str(uuid4())

    async def submit_input():
        response = await console.post(f"/api/flows/{flow.id}/agent-tasks", headers=issuer.headers(),
                                      json={"instruction": "Verification passed", "request_id": request_id})
        response.raise_for_status()

    async def pause(context):
        if next_action == "early_input":
            # A delegated result can arrive through the input queue before the worker's terminal.
            await submit_input()
        return CodingExecutionResult("session-1", models.CodingOutput(
            summary="initial done", addressed=[], deferred=[],
            finish=models.TurnFinish(message="Waiting for verification", notify=["user:owner-id"]),
        ).model_dump_json(), 0)

    async def resume(session_id, prompt, *, cwd, output_schema, context):
        assert session_id == "session-1" and "Verification passed" in prompt
        if next_action in {"dirty", "unpublished"}:
            assert (cwd / "README.md").read_text() == "unfinished work\n"
            if next_action == "dirty":
                _git("commit", "-am", "finish pending work", cwd=cwd)
            _git("push", "origin", "HEAD", cwd=cwd)
        return await deliver(context)

    monkeypatch.setattr(agent, "finish", pause)
    monkeypatch.setattr(agent, "resume", resume)
    initial, = store.jobs.list_jobs(flow.id)
    async with (httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://test") as console,
                remote_connection(server, worker)):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        job = next(j for j in store.jobs.list_jobs(flow.id) if j.kind is models.JobKind.CODING)
        assert job.source_job_id == initial.id
        assert store.jobs.get_job(job.id).state is models.JobState.DONE
        assert store.flows.get_flow(flow.id).state is models.FlowState.REVIEW and not github.opened
        assert ConsoleStore(store.database).detail(flow.id).action == "awaiting_input"
        assert any(item.body == "Waiting for verification\n\ninitial done" for item in ActivityStore(store.database).page(flow.id).items)
        if next_action != "early_input":
            from app.controler.events.notifications import NotificationConsumer

            NotificationConsumer(server.service.database, lambda: "user:owner-id").sweep()
            for sub in ("owner-id", "other"):
                page = await console.get(f"/api/flows/{flow.id}/activity", headers=issuer.headers(sub=sub))
                page.raise_for_status()
                assert any(i["title"] == "给你的结果" for i in page.json()["items"]) == (sub == "owner-id")
        if next_action not in {"succeeded", "abandoned"}:
            if next_action != "early_input":
                # A failed continuation can leave these changes in the original workspace.
                if next_action in {"dirty", "unpublished"}:
                    cwd = agent.started[0][1]
                    (cwd / "README.md").write_text("unfinished work\n")
                    if next_action == "unpublished":
                        _git("commit", "-am", "pending work", cwd=cwd)
                for _ in range(2):
                    await submit_input()
            else:
                server.service.dispatch_pending_inputs()
            await wait_until(lambda: store.attempts.get_delivery(flow.id).pr_number is not None)
            assert len([j for j in store.jobs.list_jobs(flow.id) if j.kind.value == "initial"]) == 1
            assert len([j for j in store.jobs.list_jobs(flow.id) if j.kind.value == "coding"]) == 2
            followup = next(j for j in store.jobs.list_jobs(flow.id) if j.kind.value == "coding" and j.id != job.id)
            assert store.jobs.frozen_coding(followup).continue_attempt
            assert len(agent.started) == 1 and len(github.opened) == 1
        else:
            response = await console.post(f"/api/flows/{flow.id}/archive", headers=issuer.headers(), json={
                "reason": next_action, "summary": "Reviewed", "expected_attempt_id": flow.current_attempt_id,
            })
            response.raise_for_status()
            await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED)
            assert not github.opened
    await issuer.auth.close()


async def test_existing_remote_branch_is_not_taken_over(store, remote_flow):
    # Even a valid model answer cannot authorize coding on an unrelated existing ref.
    flow, server, github, worker, agent = remote_flow
    seed = worker.settings.worker_root / "repos/owner/repo"
    branch = "feat/implement-task"
    _git("branch", branch, cwd=seed)
    _git("push", "origin", branch, cwd=seed)
    before = _git("ls-remote", "origin", f"refs/heads/{branch}", cwd=seed)

    async def stubborn_ask(task, cwd, *, context=None, **kwargs):
        return CodingExecutionResult(
            "ask-session", json.dumps({"title": "Implement task", "branch_slug": branch}), 0,
        )

    agent.start = stubborn_ask
    async with remote_connection(server, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED)
    assert not any(j.kind is models.JobKind.CODING for j in store.jobs.list_jobs(flow.id))
    failed = store.jobs.get_job(store.flows.get_flow(flow.id).title_job_id)
    assert failed.state is models.JobState.FAILED
    assert "already exists" in failed.last_error
    assert store.attempts.get_delivery(flow.id) is None
    assert github.opened == agent.started == []
    assert sum(call["operation"] == "create_push_capability" for call in github.resource_calls) == 1
    assert _git("ls-remote", "origin", f"refs/heads/{branch}", cwd=seed) == before


async def test_existing_remote_branch_feeds_back_and_recovers_automatically(store, remote_flow):
    flow, server, _github, worker, agent = remote_flow
    seed = worker.settings.worker_root / "repos/owner/repo"
    taken = "feat/implement-task"
    _git("branch", taken, cwd=seed)
    _git("push", "origin", taken, cwd=seed)
    before = _git("ls-remote", "origin", f"refs/heads/{taken}", cwd=seed)

    ask_prompts: list[str] = []
    original_start = agent.start

    async def start(task, cwd, *, output_schema=None, context=None, **kwargs):
        if context is None or context.github is None:
            ask_prompts.append(task)
            slug = "feat/implement-task-v2" if taken in task else taken
            return CodingExecutionResult(
                "ask-session", json.dumps({"title": "Implement task", "branch_slug": slug}), 0,
            )
        return await original_start(task, cwd, output_schema=output_schema, context=context, **kwargs)

    agent.start = start
    async with remote_connection(server, worker):
        await wait_until(lambda: store.attempts.get_delivery(flow.id) is not None
                         and store.attempts.get_delivery(flow.id).pr_number is not None)
    assert len(ask_prompts) == 2
    assert taken not in ask_prompts[0]
    assert f"<unavailable_branches>\n{taken}\n</unavailable_branches>" in ask_prompts[1]
    assert store.attempts.get_delivery(flow.id).branch == "feat/implement-task-v2"
    assert _git("ls-remote", "origin", f"refs/heads/{taken}", cwd=seed) == before


@pytest.fixture
def skill_repository(tmp_path, monkeypatch):
    from app.worker.workspace.vcs_cmd import vcs_environment

    source = tmp_path / "skill-source"
    source.mkdir()
    publisher, _ = _git_fixture(source)
    skill = publisher / "style"
    skill.mkdir()
    (skill / "SKILL.md").write_text('---\nname: style\ndescription: Style rules\nmetadata:\n  always_on: "true"\n---\n')
    _git("add", "style", cwd=publisher)
    _git("commit", "-m", "publish skill", cwd=publisher)
    config = source / "gitconfig"
    config.write_text(f'[url "{publisher.as_uri()}"]\n insteadOf = https://github.com/owner/skills.git\n')
    base_environment = vcs_environment
    monkeypatch.setattr(
        "app.worker.workspace.vcs_cmd.vcs_environment",
        lambda source=None: base_environment(source) | {"GIT_CONFIG_GLOBAL": str(config)},
    )
    monkeypatch.setattr(RecordingGitHub, "repository_read_token", AsyncMock(return_value=SecretStr("read")))
    return publisher


async def test_install_uses_local_skills_and_sync_retains_the_last_snapshot(tmp_path, skill_repository, monkeypatch):
    workspace = tmp_path / "project"
    links = workspace / ".agents/skills"
    links.mkdir(parents=True)
    cache = skill.SkillService(tmp_path, lambda: tmp_path, lambda: [workspace])
    source = SkillRepositorySource(repository="owner/skills", token=SecretStr("read"))
    await cache.sync(source)
    unrelated = tmp_path / "skill-repositories" / ("0" * 40)
    unrelated.mkdir()  # A SHA-shaped name alone is not permission to delete.
    original = (skill_repository / "style/SKILL.md").read_text()
    (skill_repository / "style/SKILL.md").write_text(original + "B\n")
    _git("commit", "-am", "B", cwd=skill_repository)

    # A cold worker with a warm disk can start selection while the publisher is unreachable.
    cache = skill.SkillService(tmp_path, lambda: tmp_path, lambda: [workspace])
    resume = asyncio.Event()
    clone = skill.clone_skills

    async def blocked(*args):
        await resume.wait()
        return await clone(*args)

    monkeypatch.setattr(skill, "clone_skills", blocked)
    refresh = cache.sync(source)
    async with asyncio.timeout(5), cache.acquire() as a:
        assert (a / "style/SKILL.md").read_text() == original
        resume.set()
        await refresh  # No symlink yet: the selector alone keeps A alive.
        assert (a / "style/SKILL.md").read_text() == original
        receipt = skill.SkillLinks(tmp_path, "slot-pin-test")
        KeyValue(tmp_path, skill.pin_key("slot-pin-test")).set(a.name)

    # Restart through an alias of the parent (e.g. /var vs /private/var on macOS).
    alias = tmp_path / "worker-path-alias"
    alias.symlink_to(tmp_path, target_is_directory=True)
    cache = skill.SkillService(tmp_path, lambda: alias, lambda: [alias / workspace.name])
    await cache.sync(source)
    # Persisted slot pin keeps A alive across restarts and syncs even without symlinks yet.
    assert a.is_dir()
    (links / "style").symlink_to(a / "style")
    receipt.clear(workspace)
    with pytest.raises(VcsVerificationError, match="read credential unavailable"):
        await cache.sync(source.model_copy(update={"token": None}))
    async with cache.acquire() as b:
        assert (b / "style/SKILL.md").read_text() == original + "B\n"
        assert (links / "style/SKILL.md").read_text() == original
    (links / "style").unlink()
    other_style = tmp_path / "elsewhere" / a.name / "style"
    other_style.mkdir(parents=True)
    (links / "style").symlink_to(other_style)  # Same SHA in a different directory does not pin A.
    await cache.sync(None)
    assert not a.exists() and b.is_dir() and unrelated.is_dir()
    async with cache.acquire() as disabled:
        assert disabled is None
    inaccessible = SkillRepositorySource(repository="other/skills", token=None)
    with pytest.raises(VcsVerificationError, match="read credential unavailable"):
        await cache.sync(inaccessible)
    with pytest.raises(VcsVerificationError, match="read credential unavailable"):
        async with cache.acquire():
            pytest.fail("an inaccessible source must not borrow the retained snapshot")


async def test_first_new_assignment_without_a_source_ignores_previous_connection_skills(remote_flow, skill_repository):
    flow, server, _, worker, agent = remote_flow
    # The worker still has the old source, but the controller has none configured on this connection.
    await worker.skills.sync(SkillRepositorySource(repository="owner/skills", token=SecretStr("read")))
    async with remote_connection(server, worker):
        await wait_until(lambda: bool(agent.started))
        (_, workspace), = agent.started
        assert not (workspace / ".agents/skills/style").is_symlink()
        for directory in BUILTIN_DIRS:
            assert (workspace / ".agents/skills" / directory.name).resolve() == directory
        await wait_until(lambda: worker.executions[flow.id].state.load().acknowledged)


@pytest.mark.parametrize("utility_model,utility_effort", [("gpt-6-luna", "low"), (None, None)])
async def test_skill_selection_uses_utility_model_independently_of_coding_model(
    store, remote_flow, skill_repository, monkeypatch, utility_model, utility_effort,
):

    optional = skill_repository / "database"
    optional.mkdir()
    (optional / "SKILL.md").write_text("---\nname: database\ndescription: Schema migrations\n---\n")
    _git("add", ".", cwd=skill_repository)
    _git("commit", "-m", "add optional skill", cwd=skill_repository)

    settings = SettingsStore(store.database)
    settings.update(
        {
            "codex": models.AgentModelSettings(
                model="gpt-6.1-sol", effort="high",
                utility_model=utility_model, utility_effort=utility_effort,
            ),
        },
        expected_revision=0,
    )
    settings.set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    flow, server, _, worker, agent = remote_flow
    calls: list[tuple[str, str | None, str | None]] = []
    start = agent.start

    async def capture_start(task, cwd, *, output_schema=None, context=None, model=None, effort=None, **kwargs):
        if context is None or context.github is None:
            assert context is not None and context.mcp_url is None and context.keep_session is False
            assert (cwd / ".agents/skills/style").is_symlink()
            assert context.skill_dirs == (*BUILTIN_DIRS, (cwd / ".agents/skills/style").resolve())
            assert "<name>database</name>" in task and "<name>style</name>" not in task
            assert isinstance(output_schema, Path) and not output_schema.is_relative_to(cwd)
            schema = json.loads(output_schema.read_text(encoding="utf-8"))
            assert schema["properties"]["skills"]["items"]["enum"] == ["database"]
            calls.append(("ask", model, effort))
            return CodingExecutionResult(
                "ask-1",
                '{"title":"Implement task","branch_slug":"feat/implement-task","skills":["database"]}',
                0,
            )
        calls.append(("coding", model, effort))
        assert (cwd / ".agents/skills/style").is_symlink()
        assert (cwd / ".agents/skills/database").is_symlink()
        assert set(context.skill_dirs) == {
            *BUILTIN_DIRS, (cwd / ".agents/skills/style").resolve(), (cwd / ".agents/skills/database").resolve(),
        }
        return await start(task, cwd, output_schema=output_schema, context=context,
                           model=model, effort=effort, **kwargs)

    monkeypatch.setattr(agent, "start", capture_start)
    async with remote_connection(server, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        await wait_until(lambda: worker.executions[flow.id].state.load().acknowledged)

    assert calls == [
        ("ask", utility_model, utility_effort),
        ("coding", "gpt-6.1-sol", "high"),
    ]
    assert [job.kind.value for job in store.jobs.list_jobs(flow.id)] == ["initial", "ask", "coding"]


async def test_workspace_failure_retries_initialization_before_coding(store, remote_flow, monkeypatch, spans):
    # A failed checkout must not start ask or coding; retry can reuse the reserved slot.
    flow, server, _, worker, agent = remote_flow
    prepare = worker.workspaces.prepare
    with monkeypatch.context() as patch:
        patch.setattr(worker.workspaces, "prepare", AsyncMock(side_effect=OSError("checkout failed")))
        async with remote_connection(server, worker):
            await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.BLOCKED)
            initial, = store.jobs.list_jobs(flow.id)
            assert initial.state is models.JobState.FAILED
            assert not agent.started
            await wait_until(lambda: worker.executions[flow.id].state.load().acknowledged)
            patch.setattr(worker.workspaces, "prepare", prepare)
            assert server.service.retry(store.flows.get_flow(flow.id))
            await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
            jobs = store.jobs.list_jobs(flow.id)
            assert [job.kind.value for job in jobs] == ["initial", "initial", "ask", "coding"]
            assert jobs[3].source_job_id == jobs[1].id and len(agent.started) == 1
            retry, = [s for s in spans() if s.name == "agentflow.retry"]
            assert retry.attributes["agentflow.flow_id"] == flow.id
            roots = [s for s in spans() if s.name == "agentflow.dispatch"]
            assert len(roots) == len(jobs)
            assert {s.context.trace_id for s in [retry, *roots]} == {int(flow.trace_id, 16)}
            assert len({s.context.span_id for s in roots}) == len(jobs)
            assert all(s.parent is None for s in roots)


async def test_relocated_worker_recovers_unacknowledged_result(
    store, service, remote_flow, tmp_path, monkeypatch, spans,
):
    from uuid import uuid4

    # A volume restore after a lost ACK changes every inode, including the active checkout.
    flow, server, _, worker, agent = remote_flow
    worker.workspaces.limit = 1  # Use a standalone copy without absolute Git worktree links.
    lost = asyncio.Event()
    send = QueueSocket.send_text

    async def drop_coding_ack(socket, raw):
        for item in parse_server_message(raw).payload:
            if isinstance(item, execution_rpc.AcceptResultResponse) and store.jobs.get_job(item.result.job_id).kind is models.JobKind.CODING:
                lost.set()
                return
        await send(socket, raw)

    with monkeypatch.context() as patch:
        patch.setattr(QueueSocket, "send_text", drop_coding_ack)
        async with remote_connection(server, worker):
            await asyncio.wait_for(lost.wait(), 10)
    record = worker.executions[flow.id].state.load()
    assert record.result_digest and not record.acknowledged
    binding = record.workspace
    (worker.workspaces.get(binding).path / "local.txt").write_text("pending edits")
    inventory = worker.workspaces.inventory()
    worker.root_lock.release()
    root = shutil.copytree(worker.settings.worker_root, tmp_path / "restored", symlinks=True)
    restored = WorkerRuntime(worker.settings.model_copy(update={"worker_root": root}))
    monkeypatch.setitem(restored._agents, restored.settings.coding_agent, agent)
    restored.root_lock.acquire()
    try:
        restored.initialize()
        assert restored.workspaces.inventory() == inventory
        async with remote_connection(server, restored):
            state = restored.executions[flow.id].state
            await wait_until(lambda: state.load().acknowledged)
            assert state.load().result_digest == record.result_digest
            history = [s for s in spans() if s.attributes.get("agentflow.job_id") == record.job_id]
            assert sum(s.name == "agentflow.execute" for s in history) == 1
            applied, = [s for s in history if s.name == "agentflow.result.apply"]
            # Losing the receipt must not generate a second delivery fact or a second transition Span.
            delivery, = [s for s in history if s.attributes.get("agentflow.event") == "delivery_applied"]
            assert delivery.attributes["agentflow.committed"]
            assert delivery.parent.span_id == applied.context.span_id
            assert delivery.context.trace_id == applied.context.trace_id
            replay, = [s for s in history if s.name == "agentflow.result.send"
                       and s.attributes.get("agentflow.replay")]
            assert replay.parent is None and replay.attributes["agentflow.context_missing"]
            assert {s.context.trace_id for s in history} == {int(flow.trace_id, 16)}
            assert replay.attributes["agentflow.attempt_id"] == record.attempt_id
            recovery, = [s for s in history if s.name == "agentflow.recovery"]
            assert recovery.attributes["agentflow.recovery_action"] == "replay_applied"
            assert recovery.attributes["agentflow.attempt_id"] == store.jobs.get_job(record.job_id).attempt_id
            assert len(agent.started) == 1
            assert state.load().workspace == binding
            checkout = restored.workspaces.get(binding).path
            assert (checkout / "local.txt").read_text() == "pending edits"
            (checkout / "local.txt").unlink()
            resume = AsyncMock(wraps=agent.resume)
            monkeypatch.setattr(agent, "resume", resume)
            service.append_agent_task(flow.id, "Check the change again", str(uuid4()))
            await wait_until(lambda: resume.await_count > 0)
            assert resume.await_args.kwargs["cwd"] == checkout
    finally:
        restored.root_lock.release()


@pytest.mark.parametrize("dirty", [False, True])
async def test_incoming_merge_then_own_delivery(store, remote_flow, tmp_path, monkeypatch, dirty):
    """Use the real MCP, both wire directions and SDK with an in-process fake remote."""
    from tests.github import patch_sdk
    from tests.test_pr_merges import github_pr, source_flow

    flow, server, _, worker, agent = remote_flow
    ready = asyncio.Future()
    release = asyncio.Event()
    finish = agent.finish

    async def paused(context):
        ready.set_result(context)
        await release.wait()
        return await finish(context)

    monkeypatch.setattr(agent, "finish", paused)
    async with asyncio.timeout(20), remote_connection(server, worker), httpx.AsyncClient(trust_env=False) as client:
        context = await ready
        cwd = agent.started[-1][1]
        branch = _git("branch", "--show-current", cwd=cwd)
        base = _git("rev-parse", "HEAD", cwd=cwd)
        remote = _git("remote", "get-url", "origin", cwd=cwd)
        author = tmp_path / "author"
        _git("clone", "-b", branch, remote, str(author), cwd=tmp_path)
        (author / "csv").write_text("csv")
        _git("add", "csv", cwd=author)
        _git("-c", "user.name=A", "-c", "user.email=a@example.com", "commit", "-m", "csv", cwd=author)
        head = _git("rev-parse", "HEAD", cwd=author)
        _git("push", "origin", "HEAD:refs/pull/31/head", cwd=author)
        repo, node = github_pr(flow.repo, branch, base, head)
        writes = []

        def handler(request):
            if request.url.path == "/graphql":
                return {"data": {"repository": repo}}
            assert request.method == "PUT" and request.url.path == "/repos/owner/repo/pulls/31/merge"
            writes.append(json.loads(request.content))
            if dirty:
                (cwd / "csv").write_text("local work")
            _git("push", "origin", branch, cwd=author)
            repo["destination"]["target"]["oid"] = head
            node.update(state="MERGED", mergedAt="2026-12-18T10:00:00Z", mergeCommit={"oid": head})
            return {"merged": True, "sha": head}

        patch_sdk(monkeypatch, handler)

        async def call(name, **args):
            response = await client.post(context.mcp_url, headers={
                "Authorization": f"Bearer {context.mcp_token.get_secret_value()}",
            }, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": {"name": name, "arguments": args}})
            data = response.json()
            assert "structuredContent" in data.get("result", {}), data
            return data["result"]["structuredContent"]

        detail = await call("get_flow_info", flow_id=source_flow(store, flow, branch))
        assert detail["can_merge"] and detail["pr_number"] == 31
        _git("fetch", "origin", "refs/pull/31/head", cwd=cwd)
        assert _git("rev-parse", "FETCH_HEAD", cwd=cwd) == detail["head_sha"]
        assert _git("diff", "--name-only", f"{base}...{head}", cwd=cwd) == "csv"
        args = {"pr_number": 31, "expected_head_sha": head}
        result = await call("merge_pr", **args)
        assert result["state"] == "merged" and result["merge_sha"] == head
        assert (await call("merge_pr", **args)) == result
        assert _git("rev-parse", "HEAD", cwd=cwd) == base
        if dirty:
            assert (cwd / "csv").read_text() == "local work"
            (cwd / "csv").rename(tmp_path / "saved")
        _git("fetch", "origin", branch, cwd=cwd)
        _git("merge", "--ff-only", "FETCH_HEAD", cwd=cwd)
        assert writes == [{"sha": head, "merge_method": "merge"}]
        release.set()
        await wait_until(lambda: store.flows.get_flow(flow.id).state is models.FlowState.REVIEW)
        assert store.attempts.get_delivery(flow.id).head_sha == head


async def test_running_worker_reconnects_to_new_controller_and_finishes_once(
    store, remote_flow, server_runtime, skill_repository, monkeypatch, job_events,
):
    # Normal disconnect must not cancel the executor. Tools and terminal journal
    # replay on the new connection without a deployment pause or second execution.
    flow, original, github, client, agent = remote_flow
    SettingsStore(store.database).set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    started, proceed = asyncio.Event(), asyncio.Event()
    issuing, issue = asyncio.Event(), asyncio.Event()
    configure = WorkspaceCheckout.configure_git_identity
    read_token = github.repository_read_token

    async def paused(*args, **kwargs):
        await configure(*args, **kwargs)
        started.set()
        await proceed.wait()  # Disconnect during workspace preparation, before the agent starts.

    async def delayed_token(repository):
        issuing.set()
        await issue.wait()
        return await read_token(repository)

    monkeypatch.setattr(WorkspaceCheckout, "configure_git_identity", paused)
    try:
        async with managed_tasks() as tasks:
            old_sock, old_conn = queue_pair(close_error=True)
            server = tasks.spawn(serve_socket(original, old_sock))
            worker = tasks.spawn(run_worker(client, old_conn))
            await asyncio.wait_for(started.wait(), 5)
            job, = [j for j in store.jobs.list_jobs(flow.id) if j.kind.value == "coding"]
            owner = client.executions[flow.id]
            session = owner.state
            await old_sock.close(code=1001)
            with pytest.raises(ConnectionError, match="1001"):
                await asyncio.wait_for(worker, 2)
            await asyncio.wait_for(server, 2)
            assert owner.lease() is not None
            assert github.opened == []
            assert store.jobs.get_job(job.id).state is models.JobState.RUNNING
            assert store.jobs.get_job(job.id).result_received_at is None

            # The replacement runs in the same process and must keep the shared event sink.
            monkeypatch.setattr("app.controler.runtime.configure_logging", lambda *_: None)
            replacement = server_runtime(github=github)
            replacement.workers.recover_abandoned_assignments()
            monkeypatch.setattr(github, "repository_read_token", delayed_token)
            new_sock, new_conn = queue_pair(close_error=True)
            tasks.spawn(serve_socket(replacement, new_sock))
            tasks.spawn(run_worker(client, new_conn))
            await asyncio.wait_for(issuing.wait(), 5)
            await wait_until(lambda: client.connected)
            assert not agent.started
            proceed.set()
            await asyncio.wait_for(agent.coding_started.wait(), 5)
            (_, workspace), = agent.started
            installed = workspace / ".agents/skills/style/SKILL.md"
            assert installed.read_bytes() == (skill_repository / "style/SKILL.md").read_bytes()
            issue.set()
            await wait_until(lambda: session.load().acknowledged)
            assert len(agent.started) == 1
            journal = session.load()
            assert (journal.trace_id, journal.attempt_id) == (flow.trace_id, flow.required_attempt_id)
            for current in store.jobs.list_jobs(flow.id):
                rows = [e for e in job_events if e["job_id"] == current.id]
                assert {"job_dispatched", "job_started", "job_result"} <= {e["event"] for e in rows}
                assert {(e["trace_id"], e["attempt_id"]) for e in rows} == {(flow.trace_id, flow.required_attempt_id)}
            assert any(e["event"] == "job_recovered" and e["job_id"] == job.id for e in job_events)
            assert owner.lease() is None
            assert store.jobs.get_job(job.id).state is models.JobState.DONE
            assert github.opened == ["feat/implement-task"]
            receipt = session.load().terminal.result.delivery_receipt
            assert receipt.status == "prepared"
            assert receipt.head_sha == store.attempts.get_delivery(flow.id).head_sha
            assert store.flows.get_flow_execution(flow.id).released_at is None
    finally:
        proceed.set()
        issue.set()
        await asyncio.gather(*(execution.shutdown() for execution in client.executions.values()))
