from threading import Event
from unittest.mock import AsyncMock

from starlette.testclient import TestClient

from app.contracts.protocol.common import (
    ExecutionIdentity,
    call_header,
    message_header,
    result_header,
)
from app.contracts.protocol.execution import (
    AcceptResultArguments,
    AcceptResultRequest,
    AcceptResultResponse,
    CodingResult,
    CodingTask,
    ExecuteRequest,
    ExecuteResult,
    Started,
    Succeeded,
    accept_result_id,
    execution_call_id,
    terminal_id,
)
from app.contracts.protocol.messages import Inventory, Register, Registered, parse_server_message
from app.contracts.protocol.tools import (
    FlowToolArguments,
    FlowToolErrorKind,
    FlowToolRequest,
    FlowToolResponse,
)
from app.contracts.protocol.workspace import RepositoryDemand
from app.controler.http.api import create_app
from app.controler.runtime import ServerRuntime
from app.domain.models import CodingOutput, DeliveryState, FlowState, JobState, VcsKind
from app.github import Batch
from app.persistence.database import required
from app.persistence.store import Store
from tests.github import RecordingGitHub
from tests.test_worker_handler import queued_coding as queued_coding  # noqa: PLC0414
from tests.wire import worker_message
from tests.worker_fixtures import inventory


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
                **message_header(None),
                control="register",
                payload=[],
                worker_id="worker-1",
                coding_agent="codex",
                workspace="b" * 32,
                repo_workspace_limit=2,
                inventory=inventory(),
                recoveries=[],
                inventory_complete=True,
                inference=None,
            ).model_dump_json()
        )
        ready = False
        assignment = None
        epoch = None
        while assignment is None:
            message = parse_server_message(socket.receive_text())
            if isinstance(message, Registered):
                ready = True
            for item in message.payload:
                if isinstance(item, RepositoryDemand):
                    assert ready and item.repository == "owner/repo"
                    socket.send_text(Inventory(
                        **message_header(message.connection_epoch), control="inventory", payload=[],
                        inventory=inventory(), recoveries=[], inventory_complete=True,
                    ).model_dump_json())
                    continue
                assert isinstance(item, ExecuteRequest) and ready
                assignment, epoch = item, message.connection_epoch
        assert epoch is not None
        work = assignment.arguments
        assert isinstance(work.task, CodingTask)
        assert assignment.message_id == execution_call_id(work.job_id, work.assignment_token)
        started = Started(
            **call_header(),
            method="server.execution_started",
            arguments=ExecutionIdentity(job_id=work.job_id, assignment_token=work.assignment_token),
        )
        socket.send_text(worker_message(started, epoch=epoch).model_dump_json())
        tool = FlowToolRequest(
            **call_header(), method="flow.open_pr",
            arguments=FlowToolArguments(
                job_id=work.job_id, flow_id=flow.id, attempt_id=work.task.attempt_id,
                assignment_token=work.assignment_token, call_id="asgi-open",
                arguments={"title": "Title", "body": "Body"},
                vcs_backend=VcsKind.GIT, branch=work.task.branch,
                commit_sha="abc123", remote_sha="abc123",
            ),
        )
        # The separately mounted Flow handler must also own calls without a registered method.
        unknown = FlowToolRequest(
            **call_header(), method="flow.unknown",
            arguments=tool.arguments.model_copy(update={"call_id": "asgi-unknown"}),
        )
        socket.send_text(worker_message(unknown, tool, epoch=epoch).model_dump_json())
        while True:
            message = parse_server_message(socket.receive_text())
            if message.payload:
                error, = message.payload
                assert isinstance(error, FlowToolResponse) and error.error_kind is FlowToolErrorKind.INVALID_REQUEST
                assert (error.reply_to, error.method, error.call_id) == (
                    unknown.message_id, unknown.method, unknown.arguments.call_id,
                )
                break
        while True:
            message = parse_server_message(socket.receive_text())
            if message.payload:
                receipt, = message.payload
                assert isinstance(receipt, FlowToolResponse) and receipt.reply_to == tool.message_id
                assert receipt.result is not None
                break
        terminal = Succeeded(
            job_id=work.job_id,
            assignment_token=work.assignment_token,
            result=CodingResult(
                session_id="session-1", last_message="done", exit_code=0,
                output=CodingOutput(summary="done", addressed=[], deferred=[]), branch=work.task.branch,
                commit_sha="abc123", remote_sha="abc123",
                delivery_receipt=receipt.result,
            ),
        )
        assert isinstance(terminal.result, CodingResult)
        outcome = ExecuteResult(
            **result_header(assignment.message_id, terminal_id(terminal)),
            method="worker.execute",
            job_id=work.job_id,
            assignment_token=work.assignment_token,
            result=terminal.result,
        )
        acceptance = AcceptResultRequest(
            **call_header(accept_result_id(outcome.message_id)),
            method="server.accept_result",
            arguments=AcceptResultArguments(
                job_id=work.job_id,
                assignment_token=work.assignment_token,
                result_id=outcome.message_id,
            ),
        )
        socket.send_text(worker_message(outcome, acceptance, epoch=epoch).model_dump_json())
        while True:
            message = parse_server_message(socket.receive_text())
            if message.payload:
                assert len(message.payload) == 1 and message.connection_epoch == epoch
                accepted = message.payload[0]
                assert isinstance(accepted, AcceptResultResponse)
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
