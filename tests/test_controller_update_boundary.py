"""Ordinary Controller replacement preserves the Worker executor and journal."""

import asyncio

import pytest

from app.domain.models import JobState
from app.persistence.workers import SettingsStore, TextSetting
from app.worker.workspace.workspaces import Workspace
from tests.fakes import queue_pair
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_remote_e2e import skill_repository as skill_repository  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import managed_tasks, run_worker, serve_socket


async def test_running_worker_reconnects_to_new_controller_and_finishes_once(
    store, remote_flow, server_runtime, skill_repository, monkeypatch,
):
    # Normal disconnect must not cancel the executor. Tools and terminal journal
    # replay on the new connection without a deployment pause or second execution.
    flow, original, github, client, agent = remote_flow
    SettingsStore(store.database).set_value(TextSetting.SKILL_REPOSITORY, "owner/skills", expected=None)
    started, proceed = asyncio.Event(), asyncio.Event()
    issuing, issue = asyncio.Event(), asyncio.Event()
    configure = Workspace.configure_git_identity
    read_token = github.repository_read_token

    async def paused(*args, **kwargs):
        await configure(*args, **kwargs)
        started.set()
        await proceed.wait()  # Disconnect during workspace preparation, before the agent starts.

    async def delayed_token(repository):
        issuing.set()
        await issue.wait()
        return await read_token(repository)

    monkeypatch.setattr(Workspace, "configure_git_identity", paused)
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
            assert store.jobs.get_job(job.id).state is JobState.RUNNING
            assert store.jobs.get_job(job.id).result_received_at is None

            replacement = server_runtime(github=github)
            replacement.workers.recover_abandoned_assignments()
            monkeypatch.setattr(github, "repository_read_token", delayed_token)
            new_sock, new_conn = queue_pair(close_error=True)
            tasks.spawn(serve_socket(replacement, new_sock))
            tasks.spawn(run_worker(client, new_conn))
            await asyncio.wait_for(issuing.wait(), 5)
            await wait_until(lambda: client._connected)
            proceed.set()
            await wait_until(lambda: bool(agent.started))
            (_, workspace), = agent.started
            installed = workspace / ".agents/skills/style/SKILL.md"
            assert installed.read_bytes() == (skill_repository / "style/SKILL.md").read_bytes()
            issue.set()
            await wait_until(lambda: session.load().acknowledged)
            assert len(agent.started) == 1
            assert owner.lease() is None
            assert store.jobs.get_job(job.id).state is JobState.DONE
            assert github.opened == ["feat/implement-task"]
            receipt = session.load().terminal.result.delivery_receipt
            assert receipt.status == "prepared"
            assert receipt.head_sha == store.attempts.get_delivery(flow.id).head_sha
            assert store.flows.get_flow_execution(flow.id).released_at is None
    finally:
        proceed.set()
        issue.set()
        await asyncio.gather(*(execution.shutdown() for execution in client.executions.values()))
