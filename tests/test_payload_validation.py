"""Validation failures cross the real Runtime paths without granting business authority."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from pydantic import ValidationError

from app.communication.session import Session
from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.contracts.protocol import common, messages
from app.contracts.protocol.execution import Started
from app.contracts.protocol.queries import ConversationResult
from app.contracts.protocol.tools import FlowToolArguments, FlowToolRequest
from app.contracts.protocol.workspace import RepositoryDemand
from app.contracts.validation import parse_worker_input
from app.controler.workers.conversation import ConversationBroker
from app.controler.workers.transport import control_ack
from app.domain.models import VcsKind
from app.persistence.database import required
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import FlowToolCallError, WorkerExecution, WorkerProtocolError
from app.worker.state.execution import ExecutionState
from app.worker.workspace.vcs import VcsOutcome
from tests import wire
from tests.async_helpers import managed_tasks
from tests.fakes import QueueConnection, Socket, StubExecutor
from tests.test_conversation_history import SESSION
from tests.test_worker_handler import queued_coding as queued_coding  # noqa: PLC0414
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import run_worker, worker_runtime

ERROR = {"code": "validation_error", "message": "message payload failed validation"}
pytestmark = pytest.mark.usefixtures("recording_resources")


@asynccontextmanager
async def server_connection(store, runtime):
    socket = Socket()
    session = Session[messages.WorkerMessageUnion, messages.ServerMessageUnion](
        socket, parse=parse_worker_input, make_ack=control_ack, epoch="epoch",
    )
    session.start()
    async with managed_tasks(
        runtime.serve_worker_session("worker-1", wire.register_message(), session)
    ) as (serving,):
        yield runtime, store, socket, serving


async def receive(socket):
    async with asyncio.timeout(2):
        while True:
            message = messages.parse_server_message(await socket.sent.get())
            if message.payload and not all(isinstance(item, RepositoryDemand) for item in message.payload):
                return message


async def test_bad_assignment_rejects_every_sibling_without_recording_then_continues(tmp_path, monkeypatch):
    # A valid first sibling must not launch before a later sibling fails schema validation.
    connection, stub = QueueConnection(), StubExecutor(expect_repo="owner/repo")
    monkeypatch.setattr(WorkerExecutor, "execute", lambda _self, *a, **k: stub.execute(*a, **k))
    state = ExecutionState(tmp_path, 3)
    execution = WorkerExecution(worker_id="worker", executor=stub, state=state)
    runtime = await worker_runtime(worker_token="token", execution=execution)
    try:
        async with managed_tasks(run_worker(runtime, connection)):
            await connection.outgoing.get()
            await connection.incoming.put(wire.registered().model_dump_json())
            valid = wire.assignment_message(wire.assignment_args(workspace=runtime.workspaces.inventory()[1].workspace))
            invalid = wire.assignment_message(wire.assignment_args()).model_dump(mode="json")
            invalid["payload"][0]["message_id"] = common.call_header()["message_id"]
            invalid["payload"][0]["arguments"] = {"private-token": "secret-input"}
            invalid["payload"].insert(0, valid.payload[0].model_dump(mode="json"))
            await connection.incoming.put(json.dumps(invalid))
            response = await connection.receive_message()
            assert [item.reply_to for item in response.payload] == [
                item["message_id"] for item in invalid["payload"]
            ]
            assert all(
                item.method == "worker.execute" and item.error.model_dump() == ERROR
                for item in response.payload
            )
            assert "secret-input" not in response.model_dump_json()
            assert state.load() is None
            await connection.incoming.put(valid.model_dump_json())
            assert isinstance((await connection.receive_message()).payload[0], Started)
            terminal = await connection.receive_message()
            assert terminal.payload[0].result.exit_code == 0
            assert runtime._connected
    finally:
        await execution.shutdown()


@pytest.mark.parametrize("kind", ["malformed", "rejection", "critical_batch"])
async def test_tool_failure_retires_original_waiter_before_critical_recovery(tmp_path, kind):
    failed = asyncio.Event()

    async def execute(task, _secret, tool_caller):
        with pytest.raises(FlowToolCallError) as raised:
            await tool_caller.call_tool(
                "flow.open_pr", {},
                vcs_outcome=VcsOutcome(backend=VcsKind.GIT, branch=task.branch,
                                       commit_sha="abc", remote_sha="abc"),
            )
        assert not raised.value.retryable
        if kind == "malformed":
            assert "outcome unknown" in str(raised.value)
        failed.set()
        await asyncio.Event().wait()

    connection = QueueConnection()
    state = ExecutionState(tmp_path, 3)
    execution = WorkerExecution(worker_id="worker", executor=StubExecutor(execute), state=state)
    runtime = await worker_runtime(worker_token="token", execution=execution)
    work = wire.assignment_args(workspace=runtime.workspaces.inventory()[1].workspace)
    execution.receive(work)
    try:
        async with managed_tasks(run_worker(runtime, connection)) as (running,):
            await connection.outgoing.get()
            await connection.incoming.put(wire.registered().model_dump_json())
            await connection.incoming.put(wire.assignment_message(work).model_dump_json())
            started = (await connection.receive_message()).payload[0]
            tool = (await connection.receive_message()).payload[0]
            items = [common.ValidationErrorResult(
                **common.result_header(tool.message_id), method=tool.method,
                error=common.PayloadValidationError(**ERROR),
            )]
            if kind == "critical_batch":
                # A stale epoch, a different method or a different ID cannot force recovery.
                for epoch, method, identity in (
                    ("old", started.method, started.message_id),
                    ("epoch-1", "worker.execute", started.message_id),
                    ("epoch-1", started.method, tool.message_id),
                ):
                    ignored = common.ValidationErrorResult(
                        **common.result_header(identity), method=method, error=common.PayloadValidationError(**ERROR),
                    )
                    await connection.incoming.put(wire.server_message(ignored, epoch=epoch).model_dump_json())
                # The critical error comes first; it must not prevent failing the ordinary call.
                items.insert(0, common.ValidationErrorResult(
                    **common.result_header(started.message_id), method=started.method,
                    error=common.PayloadValidationError(**ERROR),
                ))
            message = messages.ServerMessage(
                **common.message_header("epoch-1"), control=None, payload=items
            ).model_dump(mode="json")
            if kind == "malformed":
                message["payload"][0].pop("error")
                message["payload"][0]["result"] = {"secret": "invalid-response"}
            await connection.incoming.put(json.dumps(message))
            await asyncio.wait_for(failed.wait(), 2)
            if kind == "critical_batch":
                with pytest.raises(WorkerProtocolError, match="recovery required"):
                    await running
                assert not runtime._connected
            else:
                assert not running.done() and runtime._connected
            # Closing communication cannot cancel execution or acknowledge its persistent evidence.
            assert execution.lease() is not None
            assert state.load().state == "started" and not state.load().acknowledged
    finally:
        await execution.shutdown()


async def test_bad_heartbeat_tool_batch_has_no_ack_lease_or_tool_effect_then_continues(store, queued_coding, monkeypatch, server_runtime):
    async with server_connection(store, server_runtime()) as (_runtime, _store, socket, serving):
        assignment = (await receive(socket)).payload[0]
        identity = common.ExecutionIdentity(
            job_id=assignment.arguments.job_id,
            assignment_token=assignment.arguments.assignment_token,
        )
        await socket.incoming.put(
            wire.worker_message(
                Started(
                    **common.call_header(),
                    method="server.execution_started",
                    arguments=identity,
                ),
                epoch="epoch",
            ).model_dump_json()
        )
        await wait_until(lambda: required(store.jobs.get_job(identity.job_id)).started_at is not None)
        before = required(store.jobs.get_job(identity.job_id))
        later = store.database.now() + timedelta(seconds=10)
        monkeypatch.setattr(store.database, "_clock", lambda: later)
        task = assignment.arguments.task
        tool = FlowToolRequest(
            **common.call_header(),
            method="flow.open_pr",
            arguments=FlowToolArguments(
                **identity.model_dump(),
                flow_id=task.flow_id,
                attempt_id=task.attempt_id,
                call_id="open",
                arguments={"title": "Implement", "body": "Done"},
                vcs_backend="git",
                branch=task.branch,
                commit_sha="abc123",
                remote_sha="abc123",
            ),
        )
        heartbeat = messages.Heartbeat(
            **common.message_header("epoch"), control="heartbeat", payload=[tool], **identity.model_dump()
        )
        bad = heartbeat.model_dump(mode="json")
        bad["payload"][0]["arguments"] = {"token": "private-token"}
        await socket.incoming.put(json.dumps(bad))
        response = await receive(socket)
        assert response.ack_id != heartbeat.message_id
        assert response.payload[0].error.model_dump() == ERROR
        assert response.payload[0].reply_to == tool.message_id
        assert required(store.jobs.get_job(identity.job_id)).heartbeat_at == before.heartbeat_at
        assert required(store.jobs.get_job(identity.job_id)).lease_expires_at == before.lease_expires_at
        assert store.tool_calls.get("open") is None
        await socket.incoming.put(wire.worker_message(tool, epoch="epoch").model_dump_json())
        reply = (await receive(socket)).payload[0]
        assert reply.call_id == "open" and reply.error is None
        assert required(store.tool_calls.get("open")).response == reply.result
        assert not serving.done()


@pytest.mark.parametrize("kind", ["malformed", "repeated_reply", "rejection", "eof"])
async def test_history_invalid_response_finishes_original_query_and_allows_next(store, queued_coding, kind, server_runtime):
    async with server_connection(store, server_runtime()) as (runtime, _store, socket, serving):
        await receive(socket)  # Read-only replies do not need the execution's Started.
        broker = ConversationBroker(runtime.gateway)
        query = asyncio.create_task(broker.query("worker-1", HistoryQuery(session_id=SESSION)))
        request = (await receive(socket)).payload[0]
        reply = common.ValidationErrorResult(
            **common.result_header(request.message_id),
            method="worker.history",
            error=common.PayloadValidationError(**ERROR),
        )
        message = wire.worker_message(reply, epoch="epoch").model_dump(mode="json")
        if kind != "rejection":
            message["payload"][0].pop("error")
            message["payload"][0]["page"] = {"session_id": 123}
        if kind == "repeated_reply":
            # Distinct reply items may share one call; reject its Future exactly once.
            message["payload"].append(
                dict(message["payload"][0], message_id=common.call_header()["message_id"])
            )
        await socket.incoming.put(json.dumps(message))
        if kind == "eof":
            # A disconnect immediately after the malformed reply cannot replace its error.
            socket.incoming.put_nowait(ConnectionError("EOF"))
        with pytest.raises(ConversationFailure, match="invalid_response"):
            await asyncio.wait_for(query, 2)
        if kind == "eof":
            await asyncio.wait_for(serving, 2)
            return
        if kind != "rejection":
            errors = (await receive(socket)).payload
            assert [item.reply_to for item in errors] == [
                item["message_id"] for item in message["payload"]
            ]
            assert all(item.error.model_dump() == ERROR for item in errors)
        again = asyncio.create_task(broker.query("worker-1", HistoryQuery(session_id=SESSION)))
        request = (await receive(socket)).payload[0]
        await socket.incoming.put(
            wire.worker_message(
                ConversationResult(
                    **common.result_header(request.message_id),
                    method="worker.history",
                    error="history_unreadable",
                ),
                epoch="epoch",
            ).model_dump_json()
        )
        with pytest.raises(ConversationFailure, match="history_unreadable"):
            await again
        assert not serving.done() and not broker._inflight


@pytest.mark.parametrize("change", ["extra", "missing", "wrong"])
def test_error_has_only_fixed_required_fields(change):
    error = dict(ERROR)
    if change == "extra":
        error["details"] = []
    elif change == "missing":
        error.pop("message")
    else:
        error["message"] = "secret input"
    with pytest.raises(ValidationError):
        common.PayloadValidationError.model_validate(error)
