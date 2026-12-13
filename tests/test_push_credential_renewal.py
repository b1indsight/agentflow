"""A running worker can request a fresh repository grant, never a fresh lease."""

import asyncio
import json
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.communication.dispatch import Dispatcher
from app.contracts.protocol import (
    Failed,
    Heartbeat,
    call_header,
    message_header,
    parse_server_message,
    parse_worker_message,
)
from app.domain.models import JobKind, WorkspaceInventory
from app.github import Installation
from tests.flow_fixtures import enqueue_job
from tests.github import record_create_push_capability
from tests.worker_fixtures import server_callbacks


def renewal_message(job_id, token):
    return {
        **message_header("epoch"), "control": None,
        "payload": [{**call_header(), "method": "worker.renew_push_credential",
                     "arguments": {"job_id": job_id, "assignment_token": token}}],
    }


async def renew(runtime, job, *, reconnect=False):
    callbacks = server_callbacks(runtime, "worker-a", "epoch")
    if reconnect:
        claim, = callbacks.assignments.reconnect_claims("worker-a")
        callbacks.dispatch.reserve(claim)
    else:
        callbacks.dispatch.add(job)
    flow = runtime.create_flow_callbacks(callbacks)
    routes = Dispatcher(callbacks.session.record_peer_activity)
    flow.bind(routes)
    callbacks.bind(routes)
    routes.freeze()
    message = parse_worker_message(json.dumps(renewal_message(job.id, job.assignment_token)))
    call, = message.payload
    session = callbacks.session
    session.start()
    try:
        # A renewal alone cannot extend liveness. Stop delivery has its own deadline.
        session.set_receive_timeout(45)
        deadline = session.receive_deadline
        await routes.route(message).run()
        assert callbacks.session.receive_deadline == deadline
        async with asyncio.timeout(2):
            while True:
                if session._transport.sent.empty():
                    assert await session.next_event() is None
                    await routes.prepare()
                packet = parse_server_message(await session._transport.sent.get())
                for reply in packet.payload:
                    if reply.reply_to == call.message_id:
                        assert reply.method == call.method
                        if reconnect:
                            # Signing authenticates the scope. Only the later heartbeat proves liveness.
                            before = callbacks.jobs.get_job(job.id)
                            assert before.recovery_deadline == job.recovery_deadline
                            assert before.lease_expires_at == job.lease_expires_at
                            await routes.route(Heartbeat(
                                **message_header("epoch"), control="heartbeat", payload=[],
                                job_id=job.id, assignment_token=job.assignment_token,
                            )).run()
                        return reply
    finally:
        await session.close()
        await asyncio.gather(callbacks.aclose(), flow.aclose())


async def test_long_running_job_receives_usable_scoped_secret(store, prepared_initial, server_runtime, monkeypatch):
    # After the dispatch grant expires, the same assignment must receive a real token
    # over Session's wire serializer, not SecretStr's redacted display value.
    flow, _, _, request, _ = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    now = job.started_at + timedelta(hours=25)
    # Model the latest normal heartbeat of an uninterrupted 25-hour run, without
    # polling for a day or changing the production lease duration.
    with store.connection() as conn:
        conn.execute("UPDATE jobs SET heartbeat_at=%s,lease_expires_at=%s WHERE id=%s",
                     (now, now + store.database.lease_duration, job.id))
    job = store.jobs.get_job(job.id)
    runtime = server_runtime(clock=lambda: now)

    async def sign_at_hour_25(installation, repo):
        capability = await record_create_push_capability(installation, repo)
        return capability.model_copy(update={"expires_at": now + timedelta(hours=1)})

    monkeypatch.setattr(Installation, "create_push_capability", sign_at_hour_25)
    reply = await renew(runtime, job)
    assert reply.secret.token.get_secret_value() == "push-token"
    assert reply.secret.expires_at == now + timedelta(hours=1)
    assert "push-token" not in repr(reply)
    assert reply.secret.repository == flow.repo
    assert runtime.coordinator.github.resource_calls == [
        {"operation": "create_push_capability", "installation_id": flow.installation_id, "repo": flow.repo},
    ]
    assert store.jobs.get_job(job.id) == job


async def test_started_revision_can_renew(store, completed_open_initial, server_runtime):
    flow, _, _, _, _ = completed_open_initial
    revision = enqueue_job(store, flow.id, JobKind.CODING)
    job = store.assignments.assign_job("worker-a", "revision", "epoch")
    assert job.id == revision.id
    runtime = server_runtime()
    assert (await renew(runtime, job)).secret is None
    assert not runtime.coordinator.github.resource_calls
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-a", "revision", "epoch")
    # A credential request can arrive before the first heartbeat on a new connection.
    with store.connection() as conn:
        conn.execute("UPDATE jobs SET recovery_deadline=%s WHERE id=%s", (store.now() + timedelta(minutes=5), job.id))
    started = store.jobs.get_job(job.id)
    assert (await renew(runtime, started, reconnect=True)).secret.repository == flow.repo
    assert store.jobs.get_job(job.id).recovery_deadline is None


@pytest.mark.parametrize("race", ["stop", "terminal", "lease", "epoch", "workspace", "reassign"])
async def test_revocation_during_signing_withholds_token(store, prepared_initial, server_runtime, monkeypatch, race):
    flow, _, _, request, _ = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    runtime = server_runtime()

    async def revoke_while_signing(installation, repo):
        # Control changes while GitHub has our request: the worker still has its old
        # connection and local execution, neither of which can authorize delivery.
        capability = await record_create_push_capability(installation, repo)
        if race == "stop":
            with store.transaction() as tx:
                tx.lock_workflow(flow.id)
                tx.stops.request(flow.id)
        elif race == "terminal":
            failed = Failed(job_id=job.id, assignment_token="token", error="stopped")
            assert store.assignments.record_assignment_result(job.id, "worker-a", "token", "epoch", failed) == "pending"
        elif race == "lease":
            monkeypatch.setattr(runtime.database, "_clock", lambda: job.lease_expires_at)
        else:
            with store.connection() as conn:
                if race == "epoch":
                    conn.execute("UPDATE workers SET connection_epoch='replacement' WHERE repository IS NULL")
                elif race == "workspace":
                    conn.execute("UPDATE workers SET generation=generation+1 WHERE current_job_id=%s", (job.id,))
                else:
                    conn.execute("UPDATE jobs SET assignment_token='replacement' WHERE id=%s", (job.id,))
        return capability

    monkeypatch.setattr(Installation, "create_push_capability", revoke_while_signing)
    for _ in range(2):
        reply = await renew(runtime, job)
        assert reply.secret is None and reply.error
    assert len(runtime.coordinator.github.resource_calls) == 1
    assert store.jobs.get_job(job.id).lease_expires_at == job.lease_expires_at


def test_renewal_cannot_choose_scope_or_be_bundled_with_lease_renewal():
    raw = renewal_message(1, "token")
    args = raw["payload"][0]["arguments"]
    for field, value in [("repository", "other/repo"), ("installation_id", 99), ("permissions", {})]:
        args[field] = value
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps(raw))
        del args[field]
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps({**raw, "control": "heartbeat", **args}))


async def test_slow_signer_does_not_block_sibling_heartbeat_renewal_or_stop(
    store, prepared_initial, server_runtime, monkeypatch,
):
    flow, _, _, request, _ = prepared_initial
    first = store.jobs.get_job(request.arguments.job_id)
    runtime = server_runtime()
    sibling = runtime.service.create_flow("owner/other", 19, 42)
    assert store.workers.report_workspace("worker-a", "epoch", WorkspaceInventory(
        workspace="c" * 32, generation=1, repository=sibling.repo, flow_id=None,
    ))
    second = store.assignments.assign_job("worker-a", "sibling", "epoch")
    assert second.flow_id == sibling.id
    assert store.assignments.start_assignment(second.id, second.attempt_id, "worker-a", "sibling", "epoch")
    previous_heartbeat = store.jobs.get_job(second.id).heartbeat_at

    entered, release = asyncio.Event(), asyncio.Event()

    async def delayed(installation, repo):
        if repo == flow.repo:
            entered.set()
            await release.wait()
        return await record_create_push_capability(installation, repo)

    monkeypatch.setattr(Installation, "create_push_capability", delayed)
    callbacks = server_callbacks(runtime, "worker-a", "epoch")
    # Both jobs are already registered and started in PostgreSQL. Resume the real
    # serial driver at that point; its inbox, poll, stop and write paths stay intact.
    monkeypatch.setattr(callbacks, "on_published", lambda: None)
    monkeypatch.setattr(callbacks, "on_opened", AsyncMock())
    callbacks.registration.ready = True
    callbacks.session.set_receive_timeout(10)
    for job in (first, second):
        callbacks.dispatch.add(job)
    session = callbacks.session
    socket = session._transport
    session.start()
    flow_callbacks = runtime.create_flow_callbacks(callbacks)
    driver = asyncio.create_task(runtime.gateway.serve("worker-a", session, flow_callbacks, callbacks, replace=True))

    async def receive_item():
        while True:
            packet = parse_server_message(await socket.sent.get())
            if packet.payload:
                item, = packet.payload
                return item

    try:
        async with asyncio.timeout(3):
            slow = renewal_message(first.id, first.assignment_token)
            await socket.incoming.put(json.dumps(slow))
            await entered.wait()
            # Heartbeat and another slot's renewal queue behind the blocked signer.
            heartbeat = Heartbeat(**message_header("epoch"), control="heartbeat", payload=[],
                                  job_id=second.id, assignment_token=second.assignment_token)
            await socket.incoming.put(heartbeat.model_dump_json())
            fast = renewal_message(second.id, second.assignment_token)
            await socket.incoming.put(json.dumps(fast))
            done = await receive_item()
            assert done.reply_to == fast["payload"][0]["message_id"] and done.secret.repository == sibling.repo
            assert store.jobs.get_job(second.id).heartbeat_at > previous_heartbeat

            duplicate = renewal_message(first.id, first.assignment_token)
            await socket.incoming.put(json.dumps(duplicate))
            busy = await receive_item()
            assert busy.reply_to == duplicate["payload"][0]["message_id"] and busy.error
            with store.transaction() as tx:
                tx.lock_workflow(flow.id)
                tx.stops.request(flow.id)
            session.wake()
            stop = await receive_item()
            assert stop.method == "worker.stop" and stop.arguments.job_id == first.id
            release.set()
            denied = await receive_item()
            assert denied.reply_to == slow["payload"][0]["message_id"] and denied.secret is None
    finally:
        driver.cancel()
        await asyncio.gather(driver, return_exceptions=True)
        await asyncio.gather(callbacks.aclose(), flow_callbacks.aclose())
