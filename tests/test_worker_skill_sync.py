"""Durable Worker skill refreshes outside the execution queue."""

import asyncio
from unittest.mock import AsyncMock

import pytest
from psycopg.errors import CheckViolation, UniqueViolation
from pydantic import SecretStr

from app.contracts.protocol.common import result_header
from app.contracts.protocol.messages import parse_worker_message
from app.contracts.protocol.workspace import SyncSkillsResult
from app.controler.workers.skills import WorkerSkillSync
from app.domain.jobs import JobKind, JobState
from app.persistence.skill_sync import SkillSyncStore
from app.persistence.workers import SettingsStore, TextSetting
from tests.test_workspace_claims import connect
from tests.wire import worker_message
from tests.worker_fixtures import open_coding_session

SOURCE = TextSetting.SKILL_REPOSITORY


@pytest.mark.isolated_schema
def test_upgrade_provision_schema_and_reconcile_queued_source(store):
    # A v73 Controller may have installed the provision index and old kind constraint already.
    store.database.exec("""
        DROP INDEX ux_jobs_active_skill_sync;
        ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields,
          ADD CONSTRAINT ck_jobs_kind_fields CHECK (kind <> 'worker_sync_skills');
    """)
    store.init_db()
    store.init_db()
    connect(store, "a")
    jobs = SkillSyncStore(store.database)
    settings = SettingsStore(store.database)
    assert jobs.pending("a", "epoch", configured=False) is None
    settings.set_value(SOURCE, "owner/old", expected=None)
    old = jobs.pending("a", "epoch", configured=False)
    assert old.state is JobState.QUEUED
    assert jobs.pending("a", "epoch", configured=False) == old
    with pytest.raises(UniqueViolation):
        store.database.exec(
            "INSERT INTO jobs(kind,state,trace_id,target_worker_id,payload,created_at,updated_at)"
            " SELECT kind,'running',trace_id,target_worker_id,payload,now(),now() FROM jobs WHERE id=%s", (old.id,),
        )
    with pytest.raises(CheckViolation):
        store.database.exec("""UPDATE jobs SET payload=payload || '{"token":"unsafe"}' WHERE id=%s""", (old.id,))
    settings.set_value(SOURCE, "owner/new", expected="owner/old")
    assert not jobs.claim(old, "stale", "epoch")
    current = jobs.pending("a", "epoch", configured=False)
    assert current.payload == {"repository": "owner/new"}
    assert store.jobs.get_job(old.id).last_error == "source_changed"


@pytest.mark.parametrize("loss", ["disconnect", "restart", "replacement"])
def test_reclaim_unacknowledged_clear_only_on_current_connection(store, loss):
    # A clear can lose its receipt even though a fresh connection normally has no source to send.
    connect(store, "a")
    jobs = SkillSyncStore(store.database)
    clear = jobs.pending("a", "epoch", configured=True)
    assert clear.payload == {"repository": None}
    assert jobs.claim(clear, "first", "epoch")
    if loss == "disconnect":
        store.workers.worker_disconnected("a", connection_epoch="epoch")
    elif loss == "restart":
        store.workers.recover_abandoned_assignments()
    connect(store, "a", epoch="next")
    retry = jobs.pending("a", "next", configured=False)
    assert retry.id == clear.id and retry.state is JobState.QUEUED
    assert retry.assignment_token is retry.assigned_worker_id is None
    assert not jobs.claim(retry, "stale", "epoch")
    assert jobs.claim(retry, "second", "next")
    assert not jobs.finish(clear.id, "a", "first", "next", None)
    assert not jobs.finish(clear.id, "a", "second", "epoch", None)
    assert not jobs.finish(clear.id, "b", "second", "next", None)
    assert jobs.finish(clear.id, "a", "second", "next", None)
    assert store.jobs.get_job(clear.id).attempt == 2
    assert jobs.pending("a", "next", configured=False) is None


@pytest.mark.parametrize("late_reply", [True, False])
async def test_sync_timeout_and_duplicate_results_cannot_finish_new_push(
    store, server_runtime, recording_resources, monkeypatch, late_reply,
):
    # A clone may finish after another push to exactly the same repository.
    runtime = server_runtime()
    worker = await open_coding_session(runtime)
    worker.session.send.side_effect = lambda message, *, is_current: is_current()
    runtime.github.repository_read_token = AsyncMock(return_value=SecretStr("private-read-grant"))
    sync = WorkerSkillSync(worker, runtime.github)
    settings = SettingsStore(store.database)
    settings.set_value(SOURCE, "owner/skills", expected=None)

    async def deliver(pending, error=None):
        reply = SyncSkillsResult(**result_header(pending.token), method="worker.sync_skills", error=error)
        message = parse_worker_message(worker_message(reply, epoch="epoch").model_dump_json())
        await worker.routes.route(message).run()

    try:
        sync.request()
        sync.request()
        await sync.sync()
        first = sync.pending
        running = store.jobs.get_job(first.job_id)
        assert running.kind is JobKind.WORKER_SYNC_SKILLS and running.state is JobState.RUNNING
        assert running.target_worker_id == running.assigned_worker_id == worker.worker_id
        assert running.flow_id is running.attempt_id is running.workspace is running.budget is None
        assert running.payload == {"repository": "owner/skills"}
        assert "private-read-grant" not in running.model_dump_json()
        assert not any(slot.current_job_id for slot in store.workers.list_workspaces(worker.worker_id))
        assert not worker.dispatch.executions(workspace_only=False)
        await sync.sync()
        runtime.github.repository_read_token.assert_awaited_once()
        sync.request()
        await sync.sync()
        second = sync.pending
        assert store.jobs.get_job(first.job_id).last_error == "superseded"
        await deliver(first)
        assert sync.pending is second
        with monkeypatch.context() as patch:
            patch.setattr(asyncio.get_running_loop(), "time", lambda: second.deadline)
            if late_reply:
                await deliver(second)
            else:
                await sync.sync()
        await deliver(second)
        assert store.jobs.get_job(second.job_id).last_error == "timeout"
        assert sync.pending is None
        sync.request()
        await sync.sync()
        current = sync.pending
        await deliver(current)
        await deliver(current, "sync_failed")
        await sync.sync()
        assert store.jobs.get_job(current.job_id).state is JobState.DONE
        assert store.database.scalar("SELECT count(*) FROM jobs WHERE kind='worker_sync_skills'") == 3
    finally:
        await worker.aclose()


async def test_setting_changed_while_waiting_for_transport_lock(store, server_runtime, recording_resources):
    # Console writes run in a thread. The DB commit can become visible before the wake callback.
    runtime = server_runtime()
    worker = await open_coding_session(runtime)
    settings = SettingsStore(store.database)
    settings.set_value(SOURCE, "owner/old", expected=None)
    runtime.github.repository_read_token = AsyncMock(side_effect=[SecretStr("old"), SecretStr("new")])
    sync = WorkerSkillSync(worker, runtime.github)
    sent = []

    def send(message, *, is_current):
        call, = message.payload
        if call.source.repository == "owner/old":
            settings.set_value(SOURCE, "owner/new", expected="owner/old")
        if not is_current():
            return False
        sent.append(call.source.repository)
        return True

    worker.session.send.side_effect = send
    try:
        await sync.sync()
        assert sent == ["owner/new"]
        assert store.jobs.get_job(sync.pending.job_id).payload == {"repository": "owner/new"}
    finally:
        await worker.aclose()


@pytest.mark.parametrize("interrupted", [False, True])
async def test_clear_keeps_its_identity_until_acknowledged(store, server_runtime, recording_resources, interrupted):
    runtime = server_runtime()
    settings = SettingsStore(store.database)
    settings.set_value(SOURCE, "owner/skills", expected=None)
    runtime.github.repository_read_token = AsyncMock(return_value=SecretStr("grant"))
    worker = await open_coding_session(runtime)
    sync = WorkerSkillSync(worker, runtime.github)
    sent = []

    def send(message, *, is_current):
        assert is_current()
        call, = message.payload
        sent.append(call)
        if interrupted and call.source is None:
            raise ConnectionError("lost transport")
        return True

    worker.session.send.side_effect = send
    try:
        await sync.sync()
        settings.set_value(SOURCE, None, expected="owner/skills")
        sync.request()
        if interrupted:
            with pytest.raises(ConnectionError):
                await sync.sync()
            worker.on_closed()
            retry = store.jobs.get_job(store.database.scalar(
                "SELECT id FROM jobs WHERE kind='worker_sync_skills' AND payload->>'repository' IS NULL",
            ))
            assert retry.state is JobState.QUEUED and retry.attempt == 1
            assert retry.assignment_token is None
        else:
            await sync.sync()
            clear = sync.pending
            sync.request()
            await sync.sync()
            assert sync.pending is clear and len(sent) == 2
            result = SyncSkillsResult(**result_header(clear.token), method="worker.sync_skills", error=None)
            await worker.routes.route(worker_message(result, epoch="epoch")).run()
            assert store.jobs.get_job(clear.job_id).state is JobState.DONE
    finally:
        await worker.aclose()
