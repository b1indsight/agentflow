from threading import Event
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from typer.testing import CliRunner

from app.cli import app
from app.contracts.protocol import common, execution, tools
from app.contracts.protocol.messages import Inventory, Register, Registered, parse_server_message
from app.contracts.protocol.queries import ConversationQuery, ConversationResult
from app.contracts.protocol.workspace import RepositoryDemand
from app.controler.http.api import create_app
from app.controler.runtime import ServerRuntime
from app.domain.models import CodingOutput, DeliveryState, FlowState, JobState, VcsKind
from app.github import Batch
from app.persistence.database import required
from app.persistence.store import Store
from tests.github import RecordingGitHub
from tests.test_worker_handler import queued_coding as queued_coding  # noqa: PLC0414
from tests.wire import register_message, worker_message
from tests.worker_fixtures import inventory


def test_worker_token_signs_in_without_an_id(store: Store, server_runtime, monkeypatch) -> None:
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    runner = CliRunner()
    url = "/internal/workers/connect"
    with TestClient(create_app(server_runtime())) as client:
        # Issuance after startup must work without reloading the controller's environment.
        result = runner.invoke(app, ["worker-token", "--name", "  上海构建机  "])
        assert result.exit_code == 0
        token = result.stdout.strip()
        worker_id = store.workers.authenticate_worker(token)
        assert worker_id and UUID(worker_id).version == 4
        assert not store.workers.list_workers()
        headers = {"Authorization": f"Bearer {token}"}
        for invalid in ({"Authorization": "Bearer invalid"}, {**headers, "X-FlowTool-Worker-ID": "other"}):
            with pytest.raises(WebSocketDisconnect), client.websocket_connect(url, headers=invalid):
                pytest.fail("invalid credentials accepted")
        with client.websocket_connect(url, headers=headers) as socket:
            assert socket.extra_headers is not None
            assert dict(socket.extra_headers)[b"x-flowtool-worker-id"].decode() == worker_id
            socket.send_text(register_message(worker_id).model_dump_json())
            assert isinstance(parse_server_message(socket.receive_text()), Registered)
            listing = runner.invoke(app, ["workers"])
            assert listing.exit_code == 0 and worker_id in listing.stdout and "上海构建机" in listing.stdout
            assert token not in listing.stdout
        second = runner.invoke(app, ["worker-token", "--name", "上海构建机"])
        assert store.workers.authenticate_worker(second.stdout.strip()) not in (None, worker_id)
        unnamed = runner.invoke(app, ["worker-token"])
        identity = store.workers.authenticate_worker(unnamed.stdout.strip())
        assert identity and store.database.scalar(
            "SELECT name FROM worker_identities WHERE worker_id=%s", (identity,),
        ) == identity


@pytest.mark.isolated_schema
def test_worker_import_upgrades_existing_database_atomically(store: Store, monkeypatch) -> None:
    store.database.exec("DROP TABLE worker_identities")
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKENS", '{"worker-1":"old-token"}')
    runner = CliRunner()
    for _ in range(2):
        result = runner.invoke(app, ["worker-import"])
        assert result.exit_code == 0 and "old-token" not in result.output
    for conflict in ('"worker-1":"new-token"', '"another":"old-token"'):
        monkeypatch.setenv("AGENTFLOW_WORKER_TOKENS", '{"worker-2":"second-token",' + conflict + '}')
        result = runner.invoke(app, ["worker-import"])
        assert result.exit_code == 1 and "conflicts" in result.output
        assert store.workers.authenticate_worker("second-token") is None
        assert store.workers.authenticate_worker("old-token") == "worker-1"


def test_real_asgi_websocket_completes_a_postgresql_job(
    store: Store, queued_coding, recording_resources, monkeypatch, server_runtime,
) -> None:
    disconnected = Event()
    serve = ServerRuntime.serve_worker_session

    async def handle_until_disconnected(self, worker_id, register, connection):
        await serve(self, worker_id, register, connection)
        disconnected.set()

    monkeypatch.setattr(ServerRuntime, "serve_worker_session", handle_until_disconnected)
    flow, job = queued_coding
    store.workers.import_credentials({"worker-1": "worker-secret"})
    github = RecordingGitHub()
    monkeypatch.setattr(RecordingGitHub, "fetch_installations", AsyncMock(return_value=Batch()))
    runtime = server_runtime(github=github)
    application = create_app(runtime)

    with (
        TestClient(application) as client,
        client.websocket_connect(
            "/internal/workers/connect",
            headers={
                "Authorization": "Bearer worker-secret",
                "X-FlowTool-Worker-ID": "worker-1",
            },
        ) as socket,
    ):
        socket.send_text(
            Register(
                **common.message_header(None),
                control="register",
                payload=[],
                worker_id="worker-1",
                coding_agent="codex",
                workspace="b" * 32,
                repo_workspace_limit=2, execution_limit=10,
                inventory=inventory(),
                recoveries=[],
                inventory_complete=True,
                inference=None,
            ).model_dump_json()
        )
        def receive():
            while True:
                incoming = parse_server_message(socket.receive_text())
                if not incoming.payload or not isinstance(incoming.payload[0], ConversationQuery):
                    return incoming
                query, = incoming.payload
                reply = ConversationResult(
                    **common.result_header(query.message_id), method="worker.history", error="history_unavailable",
                )
                socket.send_text(worker_message(reply, epoch=incoming.connection_epoch).model_dump_json())

        ready = False
        assignment = None
        epoch = None
        while assignment is None:
            message = receive()
            if isinstance(message, Registered):
                ready = True
            for item in message.payload:
                if isinstance(item, RepositoryDemand):
                    assert ready and item.repository == "owner/repo"
                    socket.send_text(Inventory(
                        **common.message_header(message.connection_epoch), control="inventory", payload=[],
                        inventory=inventory(), recoveries=[], inventory_complete=True,
                    ).model_dump_json())
                    continue
                assert isinstance(item, execution.ExecuteRequest) and ready
                assignment, epoch = item, message.connection_epoch
        assert epoch is not None
        work = assignment.arguments
        assert isinstance(work.task, execution.CodingTask)
        assert assignment.message_id == execution.execution_call_id(work.job_id, work.assignment_token)
        started = execution.Started(
            **common.call_header(),
            method="server.execution_started",
            arguments=common.ExecutionIdentity(job_id=work.job_id, assignment_token=work.assignment_token),
        )
        socket.send_text(worker_message(started, epoch=epoch).model_dump_json())
        tool = tools.FlowToolRequest(
            **common.call_header(), method="flow.open_pr",
            arguments=tools.FlowToolArguments(
                job_id=work.job_id, flow_id=flow.id, attempt_id=work.task.attempt_id,
                assignment_token=work.assignment_token, call_id="asgi-open",
                arguments={"title": "Title", "body": "Body"},
                vcs_backend=VcsKind.GIT, branch=work.task.branch,
                commit_sha="abc123", remote_sha="abc123",
            ),
        )
        # The separately mounted Flow handler must also own calls without a registered method.
        unknown = tools.FlowToolRequest(
            **common.call_header(), method="flow.unknown",
            arguments=tool.arguments.model_copy(update={"call_id": "asgi-unknown"}),
        )
        socket.send_text(worker_message(unknown, tool, epoch=epoch).model_dump_json())
        while True:
            message = receive()
            if message.payload:
                error, = message.payload
                assert isinstance(error, tools.FlowToolResponse) and error.error_kind is tools.FlowToolErrorKind.INVALID_REQUEST
                assert (error.reply_to, error.method, error.call_id) == (
                    unknown.message_id, unknown.method, unknown.arguments.call_id,
                )
                break
        while True:
            message = receive()
            if message.payload:
                receipt, = message.payload
                assert isinstance(receipt, tools.FlowToolResponse) and receipt.reply_to == tool.message_id
                assert receipt.result is not None
                break
        terminal = execution.Succeeded(
            job_id=work.job_id,
            assignment_token=work.assignment_token,
            result=execution.CodingResult(
                last_message="done", exit_code=0,
                output=CodingOutput(summary="done", addressed=[], deferred=[]), branch=work.task.branch,
                commit_sha="abc123", remote_sha="abc123",
                delivery_receipt=receipt.result,
            ),
        )
        assert isinstance(terminal.result, execution.CodingResult)
        outcome = execution.ExecuteResult(
            **common.result_header(assignment.message_id, execution.terminal_id(terminal)),
            method="worker.execute",
            job_id=work.job_id,
            assignment_token=work.assignment_token,
            result=terminal.result,
        )
        acceptance = execution.AcceptResultRequest(
            **common.call_header(execution.accept_result_id(outcome.message_id)),
            method="server.accept_result",
            arguments=execution.AcceptResultArguments(
                job_id=work.job_id,
                assignment_token=work.assignment_token,
                result_id=outcome.message_id,
            ),
        )
        socket.send_text(worker_message(outcome, acceptance, epoch=epoch).model_dump_json())
        while True:
            message = receive()
            if message.payload:
                assert len(message.payload) == 1 and message.connection_epoch == epoch
                accepted = message.payload[0]
                assert isinstance(accepted, execution.AcceptResultResponse)
                assert accepted.reply_to == acceptance.message_id
                assert accepted.result.state == "done"
                assert (accepted.result.job_id, accepted.result.assignment_token) == (
                    work.job_id,
                    work.assignment_token,
                )
                break

        # Wait for the peer to finish disconnecting before TestClient cancels its ASGI task.
        socket.close()
        assert disconnected.wait(timeout=2)

    completed = store.jobs.get_job(job.id)
    assert completed is not None
    assert completed.state is JobState.DONE
    assert required(store.flows.get_flow(flow.id)).state is FlowState.REVIEW
    assert required(store.attempts.get_delivery(flow.id)).state is DeliveryState.OPEN
    assert github.opened == ["flow/implement-task"]
