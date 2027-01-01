"""Capacity Jobs persist across connections; inventory alone authorizes job allocation."""

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from unittest.mock import AsyncMock, Mock

import pytest
from loguru import logger
from psycopg.errors import UniqueViolation

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol import common
from app.contracts.protocol.messages import parse_worker_message
from app.contracts.protocol.workspace import ProvisionError, ProvisionResult, RepositoryDemand
from app.controler.workers.provisioning import PROVISION_RETRY_SECONDS, WorkspaceProvisioning
from app.domain.models import JobKind, JobState, WorkspaceBinding
from app.persistence.provisioning import ProvisionStore
from app.telemetry.logging import configure_logging
from app.worker.state.database import KeyValue
from app.worker.transport.framing import WorkerConnectionState
from app.worker.transport.workspace import WorkerWorkspaceCallbacks
from app.worker.workspace.vcs import VcsVerificationError
from app.worker.workspace.workspaces import (
    RepositoryProvisionError,
    RepositoryWorkspaces,
    WorkspaceOwnershipError,
)
from tests.test_workspace_claims import claim, connect, finish, provision, queued
from tests.wire import server_message, worker_message
from tests.worker_fixtures import open_coding_session
from tests.worker_storage import manifest_json


def guarded_send(message, *, is_current=None):
    return is_current is None or is_current()


@pytest.fixture
async def controller(server_runtime, recording_resources):
    connections = []

    async def connect():
        callbacks = await open_coding_session(server_runtime())
        callbacks.session.send.side_effect = guarded_send
        connections.append(callbacks)
        return callbacks, callbacks.routes

    yield connect
    for callbacks in connections:
        await callbacks.aclose()


def requests(callbacks):
    return [
        item
        for call in callbacks.session.send.call_args_list
        for item in call.args[0].payload
        if isinstance(item, RepositoryDemand)
    ]


async def deliver(callbacks, routes, call, error=None, *, repository=None, epoch="epoch"):
    reply = ProvisionResult(
        **common.result_header(call.message_id),
        method="worker.provision",
        repository=repository or call.repository,
        error=error,
    )
    message = parse_worker_message(worker_message(reply, epoch=epoch).model_dump_json())
    await routes.route(message).run()


def provision_job(store, call):
    return store.jobs.get_job(store.database.scalar(
        "SELECT id FROM jobs WHERE kind='worker_provision' AND assignment_token=%s", (call.message_id,),
    ))


async def test_initial_can_acquire_inventory_while_provision_receipt_is_pending(store, controller):
    # Putting the capacity job behind initial would deadlock a worker without inventory.
    initial = queued(store, repo="owner/missing")
    callbacks, routes = await controller()
    await callbacks.poll()
    call, = requests(callbacks)
    job = provision_job(store, call)
    assert job.kind is JobKind.WORKER_PROVISION and job.state is JobState.RUNNING
    assert job.target_worker_id == job.assigned_worker_id == "worker-1"
    assert job.flow_id is job.attempt_id is job.workspace is job.generation is job.budget is None
    assert store.jobs.list_jobs(initial.flow_id) == [initial]
    assert not any(slot.current_job_id for slot in store.workers.list_workspaces("worker-1"))
    provision(store, "worker-1", repo=call.repository)
    assert claim(store, "worker-1").id == initial.id
    await deliver(callbacks, routes, call)
    await deliver(callbacks, routes, call, ProvisionError.FILESYSTEM_ERROR)
    done = store.jobs.get_job(job.id)
    assert done.state is JobState.DONE and done.result_received_at == done.result_applied_at is not None
    assert store.jobs.get_job(initial.id).state is JobState.RUNNING


@pytest.mark.parametrize("loss", ["disconnect", "restart", "replacement"])
def test_lost_provision_reclaims_only_on_current_worker_connection(store, loss):
    queued(store)
    connect(store, "a")
    jobs = ProvisionStore(store.database)
    job, = jobs.pending("a", "epoch", set(), 1)
    assert job.state is JobState.QUEUED
    assert jobs.pending("a", "epoch", set(), 1) == [job]
    assert not jobs.claim(job, "old", "stale")
    assert jobs.claim(job, "old", "epoch")
    assert not jobs.claim(job, "duplicate", "epoch")
    if loss == "disconnect":
        store.workers.worker_disconnected("a", connection_epoch="epoch")
    elif loss == "restart":
        store.workers.recover_abandoned_assignments()
    if loss != "replacement":
        assert store.jobs.get_job(job.id).state is JobState.QUEUED
    connect(store, "a", epoch="next")
    recovered = store.jobs.get_job(job.id)
    assert recovered.state is JobState.QUEUED and recovered.assignment_token is recovered.assigned_worker_id is None
    assert jobs.claim(recovered, "new", "next")
    assert not jobs.finish(job.id, "a", "new", "epoch", None)
    assert not jobs.finish(job.id, "a", "old", "next", None)
    assert not jobs.finish(job.id, "b", "new", "next", None)
    assert jobs.finish(job.id, "a", "new", "next", None)
    assert not jobs.finish(job.id, "a", "new", "next", "late")
    assert store.jobs.get_job(job.id).attempt == 2


async def test_inventory_update_while_waiting_to_write_skips_obsolete_demand(store, controller):
    queued(store, repo="owner/missing")
    callbacks, _ = await controller()

    def inventory_before_write(message, *, is_current):
        call, = message.payload
        for index in range(call.target_count):
            provision(store, "worker-1", index, call.repository)
        assert not is_current()
        return False

    callbacks.session.send.side_effect = inventory_before_write
    await callbacks.poll()
    assert not callbacks.provisioning.pending
    await callbacks.poll()
    assert store.database.scalar("SELECT last_error FROM jobs WHERE kind='worker_provision'") == "demand_changed"


def test_reconnected_worker_replaces_queued_target_after_quota_change(store):
    queued(store)
    connect(store, "a", limit=3)
    jobs = ProvisionStore(store.database)
    old, = jobs.pending("a", "epoch", set(), 1)
    connect(store, "a", limit=1, epoch="next")
    assert not jobs.claim(old, "stale", "next")
    current, = jobs.pending("a", "next", set(), 1)
    assert current.payload == {"repository": "owner/repo", "target_count": 1}
    assert store.jobs.get_job(old.id).state is JobState.FAILED
    assert jobs.claim(current, "current", "next")


@pytest.mark.isolated_schema
def test_existing_target_worker_schema_upgrades_active_provision_identity(store):
    # Existing v3 installations already have target_worker_id, so column additions alone cannot upgrade them.
    store.database.exec("""
        DROP INDEX ux_jobs_active_provision;
        ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields,
          ADD CONSTRAINT ck_jobs_kind_fields CHECK ((target_worker_id IS NOT NULL) = (kind='attempt_archive'));
    """)
    with ThreadPoolExecutor(max_workers=2) as pool:
        starts = [pool.submit(store.init_db) for _ in range(2)]
        for start in starts:
            start.result(timeout=10)
    store.init_db()
    queued(store)
    connect(store, "a")
    job, = ProvisionStore(store.database).pending("a", "epoch", set(), 1)
    with pytest.raises(UniqueViolation):
        store.database.exec(
            "INSERT INTO jobs(kind,state,trace_id,target_worker_id,payload,created_at,updated_at)"
            " SELECT kind,'running',trace_id,target_worker_id,payload,now(),now() FROM jobs WHERE id=%s", (job.id,),
        )


async def test_bounded_demands_skip_blocked_repositories_and_reset_on_reconnect(store, service, controller):
    # A full page of bad repositories must not starve later demand or repeat each poll.
    demand = [f"owner/repo-{i:03}" for i in range(common.MAX_PAYLOAD_ITEMS + 1)]
    store.flows.set_quota(len(demand))
    for repo in demand:
        assert service.create_flow(repo, 1, 42) is not None
    callbacks, routes = await controller()
    await callbacks.poll()
    await callbacks.poll()
    batch = requests(callbacks)
    assert len(batch) == common.MAX_PAYLOAD_ITEMS
    for call in batch:
        await deliver(callbacks, routes, call, ProvisionError.WORKSPACE_CONFLICT)
        await deliver(callbacks, routes, call, ProvisionError.WORKSPACE_CONFLICT)  # duplicate
    await callbacks.poll()
    assert [call.repository for call in requests(callbacks)] == demand
    last = requests(callbacks)[-1]
    # Real inventory, not the capacity result, removes this repository's demand.
    for index in range(2):
        provision(store, "worker-1", index, last.repository)
    assert last.repository not in store.assignments.workspace_demand("worker-1", "epoch")
    await deliver(callbacks, routes, last)
    await callbacks.poll()
    assert len(requests(callbacks)) == common.MAX_PAYLOAD_ITEMS + 1
    replacement, _ = await controller()
    await replacement.poll()
    assert len(requests(replacement)) == common.MAX_PAYLOAD_ITEMS


@pytest.mark.parametrize("failure", ["timeout", "late_success", "filesystem_error"])
async def test_capacity_retry_is_delayed_and_old_results_cannot_complete_it(
    store, service, controller, monkeypatch, failure,
):
    assert service.create_flow("owner/missing", 1, 42) is not None
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    callbacks, routes = await controller()
    await callbacks.poll()
    first = requests(callbacks)[0]
    if failure in ("timeout", "late_success"):
        now += callbacks.heartbeat_timeout
        if failure == "late_success":
            await deliver(callbacks, routes, first)
        else:
            await callbacks.poll()
    else:
        await deliver(callbacks, routes, first, ProvisionError.FILESYSTEM_ERROR)
    await callbacks.poll()
    assert len(requests(callbacks)) == 1
    failed = provision_job(store, first)
    assert failed.state is JobState.FAILED
    assert failed.last_error == ("timeout" if failure == "late_success" else failure)
    now += PROVISION_RETRY_SECONDS - 1
    await callbacks.poll()
    assert len(requests(callbacks)) == 1
    now += 1
    await callbacks.poll()
    second = requests(callbacks)[1]
    assert first.message_id != second.message_id
    assert provision_job(store, second).id != failed.id
    await deliver(callbacks, routes, first)
    await callbacks.poll()
    assert len(requests(callbacks)) == 2  # A stale success cannot trigger another request.
    with pytest.raises(ProtocolViolation, match="epoch"):
        await deliver(callbacks, routes, second, epoch="old")
    with pytest.raises(ProtocolViolation, match="another repository"):
        await deliver(callbacks, routes, second, repository="owner/other")
    await deliver(callbacks, routes, second, ProvisionError.INVALID_REPOSITORY)
    now += PROVISION_RETRY_SECONDS * 10
    await callbacks.poll()
    assert len(requests(callbacks)) == 2


async def test_provision_send_failure_and_validation_rejection_retire_waiters(store, service, controller):
    assert service.create_flow("owner/missing", 1, 42) is not None
    callbacks, routes = await controller()

    def fail_write(message, *, is_current):
        assert is_current()
        raise ConnectionError("write failed")

    callbacks.session.send.side_effect = fail_write
    with pytest.raises(ConnectionError):
        await callbacks.poll()
    assert provision_job(store, requests(callbacks)[0]).last_error == "send_failed"
    callbacks.session.send.side_effect = guarded_send
    await callbacks.poll()
    assert len(requests(callbacks)) == 2
    call = requests(callbacks)[-1]
    rejected = common.ValidationErrorResult(
        **common.result_header(call.message_id),
        method=call.method,
        error=common.PayloadValidationError(
            code="validation_error", message="message payload failed validation"
        ),
    )
    await routes.route(worker_message(rejected, epoch="epoch")).run()
    await callbacks.poll()
    assert len(requests(callbacks)) == 2
    late = ProvisionResult(
        **common.result_header(call.message_id), method=call.method, repository=call.repository, error=None,
    )
    assert not await routes.reject_reply(late, "late")
    assert provision_job(store, call).last_error == "invalid_response"


@pytest.mark.parametrize("created", [False, True])
async def test_failed_directory_creation_retries_only_proven_absent_slots(
    tmp_path, monkeypatch, created
):
    pool = RepositoryWorkspaces(tmp_path, "worker", limit=1)
    pool.initialize()
    mkdir = type(tmp_path).mkdir

    def fail(path, *args, **kwargs):
        if path.parent == tmp_path / "workspaces/owner/repo":
            if created:
                mkdir(path, *args, **kwargs)
            raise OSError("private path")
        return mkdir(path, *args, **kwargs)

    (tmp_path / "workspaces/owner/repo").mkdir(parents=True)
    with monkeypatch.context() as patch:
        patch.setattr(type(tmp_path), "mkdir", fail)
        with pytest.raises(RepositoryProvisionError) as raised:
            await pool.provision("owner/repo")
        assert raised.value.code is ProvisionError.FILESYSTEM_ERROR
    slot = json.loads(manifest_json(pool))["slots"][0]
    assert len(pool.inventory()) == 1  # No proven directory is advertised as capacity.
    target = WorkspaceBinding(workspace=slot["workspace"], repository="owner/repo", generation=1, flow_id=1)
    with pytest.raises(WorkspaceOwnershipError):
        pool.for_assignment(target, initial=True)
    if created:
        with pytest.raises(RepositoryProvisionError) as raised:
            await pool.provision("owner/repo")
        assert raised.value.code is ProvisionError.WORKSPACE_CONFLICT
        assert len(pool.inventory()) == 1
    else:
        await pool.provision("owner/repo")
        slots = pool.inventory()[1:]
        assert len(slots) == 1 and slots[0].workspace == slot["workspace"]
        assert slots[0].flow_id is None


@pytest.mark.parametrize("failure", ["identity", "write", "programmer"])
async def test_global_state_failures_are_not_repository_results(tmp_path, monkeypatch, failure):
    pool = RepositoryWorkspaces(tmp_path, "worker")
    pool.initialize()
    if failure == "identity":
        KeyValue(tmp_path, "worker/id").set("other")
        expected = VcsVerificationError
    else:
        expected = OSError if failure == "write" else TypeError
        monkeypatch.setattr(pool, "_save", Mock(side_effect=expected("global failure")))
    with pytest.raises(expected) as raised:
        await pool.provision("owner/repo")
    assert not isinstance(raised.value, RepositoryProvisionError)


def test_provision_logs_expose_repository_and_fixed_code_without_exception_paths():
    output = StringIO()
    configure_logging("serve", "json", output)
    try:
        logger.bind(
            event="workspace_provision_failed",
            reason_code="filesystem_error",
            worker_id="worker",
            repository="owner/repo",
        ).opt(exception=OSError("/private/secret-root")).warning("private diagnostic")
        row = json.loads(output.getvalue())
        assert (row["event"], row["reason_code"], row["repository"]) == (
            "workspace_provision_failed",
            "filesystem_error",
            "owner/repo",
        )
        assert "private" not in output.getvalue()
    finally:
        configure_logging("worker", "text")


async def test_reconnect_provisions_only_room_left_by_missing_binding(store, tmp_path):
    # The restored worker has lost both identities, but one still owns a Flow.
    pool = RepositoryWorkspaces(tmp_path, "a", limit=2)
    pool.initialize()

    def reconnect(epoch):
        items = list(pool.inventory())
        store.workers.worker_connected(
            "a", common.PROTOCOL_VERSION, epoch, workspace=items[0].workspace,
            repo_workspace_limit=2, execution_limit=10, coding_agent="codex",
        )
        store.workers.report_inventory("a", epoch, items)

    reconnect("epoch")
    provision(store, "a")
    provision(store, "a", 1)
    queued(store)
    finish(store, claim(store))
    pending = queued(store, 2)
    reconnect("next")
    send = AsyncMock(side_effect=guarded_send)
    routes = Mock()
    provisioning = WorkspaceProvisioning("a", "next", ProvisionStore(store.database), routes, Mock(send_payload=send), 10)
    await provisioning.poll()
    demand = send.await_args.args[0]
    session = Mock(epoch="next", send=AsyncMock())
    connection = WorkerConnectionState()
    connection.set_connected(True)
    worker = WorkerWorkspaceCallbacks(
        session=session, workspaces=pool, skills=Mock(), worker_root=tmp_path, connection=connection,
    )
    for _ in range(2):
        await worker.on_provision(demand, server_message(demand, epoch="next"))
        page, _ = session.send.await_args.args
        for item in page.inventory:
            assert store.workers.report_workspace("a", "next", item)
    assert len(pool.inventory()) == 2
    reconnect("last")
    assert claim(store, epoch="last").id == pending.id
