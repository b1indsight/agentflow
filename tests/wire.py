"""Explicit current-wire message builders for runtime peers; business items remain typed."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import SecretStr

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
    ArchiveResult,
    AssignmentArguments,
    CodingTask,
    ExecuteRequest,
    ExecuteResult,
    ExecutionTask,
    Failed,
    InitialTaskResult,
    RecoveryDecision,
    RecoveryDescriptor,
    ResultAcceptance,
    Started,
    Succeeded,
    TerminalPayload,
    accept_result_id,
    execution_call_id,
    terminal_id,
)
from app.contracts.protocol.messages import (
    Heartbeat,
    Register,
    Registered,
    ServerMessage,
    ServerPayload,
    WorkerMessage,
    WorkerPayload,
)
from app.contracts.protocol.tools import FlowToolRequest, FlowToolResponse
from app.domain.delivery_models import DeliveryReceipt
from app.domain.inference_models import InferenceCapability
from app.domain.models import PushCapability, WorkspaceInventory


def default_inventory() -> list[WorkspaceInventory]:
    """Inventory reported by scripted remote peers, never by a local WorkerRuntime."""
    return [
        WorkspaceInventory(workspace="b" * 32, repository=None, generation=1, flow_id=None),
        WorkspaceInventory(workspace="a" * 32, repository="owner/repo", generation=1, flow_id=None),
    ]


def server_message(*items: ServerPayload, epoch: str = "epoch-1") -> ServerMessage:
    return ServerMessage(**message_header(epoch), control=None, payload=list(items))


def worker_message(*items: WorkerPayload, epoch: str = "epoch-1") -> WorkerMessage:
    return WorkerMessage(**message_header(epoch), control=None, payload=list(items))


def registered(
    epoch: str = "epoch-1", *, recovery: RecoveryDecision | None = None,
    recoveries: list[RecoveryDecision] | None = None, interval: float = 60, ready: bool = True,
) -> Registered:
    items = list(recoveries) if recoveries is not None else ([recovery] if recovery else [])
    return Registered(
        **message_header(epoch), control="registered", payload=[],
        heartbeat_interval=interval, recoveries=items, ready=ready,
    )


def register_message(
    worker_id: str = "worker-1", recovery: RecoveryDescriptor | None = None, *,
    inventory_items: list[WorkspaceInventory] | None = None,
    inference: InferenceCapability | None = None,
) -> Register:
    items = default_inventory() if inventory_items is None else inventory_items
    return Register(
        **message_header(None), control="register", worker_id=worker_id, coding_agent="codex",
        workspace=next(i.workspace for i in items if i.repository is None), repo_workspace_limit=2,
        inventory=items, recoveries=[recovery] if recovery is not None else [],
        inventory_complete=True, inference=inference, payload=[],
    )


def assignment_args(
    *, job_id: int = 5, flow_id: int = 3, assignment_token: str = "assignment-1",
    workspace: str = "a" * 32, generation: int = 1, repo: str = "owner/repo",
    issue_number: int = 8, attempt_id: int = 7, task_content: str = "Issue\n\nBody",
    branch: str = "flow/issue-8", base_branch: str = "main", task: ExecutionTask | None = None,
    with_secret: bool = True, secret: PushCapability | None = None,
) -> AssignmentArguments:
    task = task or CodingTask(
        flow_id=flow_id, attempt_id=attempt_id, repo=repo, issue_number=issue_number,
        task_content=task_content, branch=branch, base_branch=base_branch,
    )
    if secret is None and with_secret:
        secret = PushCapability(
            token=SecretStr("push-secret"), repository=repo,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            bot_login="agentflow[bot]", bot_user_id=7654321,
        )
    return AssignmentArguments(
        job_id=job_id, flow_id=flow_id, assignment_token=assignment_token,
        workspace=workspace, generation=generation, task=task, secret=secret,
    )


def assignment_message(work: AssignmentArguments, epoch: str = "epoch-1") -> ServerMessage:
    return server_message(ExecuteRequest(
        **call_header(execution_call_id(work.job_id, work.assignment_token)),
        method="worker.execute", arguments=work,
    ), epoch=epoch)


def accepted_message(
    call: AcceptResultRequest, epoch: str = "epoch-1", *,
    state: Literal["done", "failed"] = "done",
) -> ServerMessage:
    arg = call.arguments
    return server_message(AcceptResultResponse(
        **result_header(call.message_id), method="server.accept_result",
        result=ResultAcceptance(
            job_id=arg.job_id, assignment_token=arg.assignment_token, state=state,
        ),
    ), epoch=epoch)


def tool_response_message(
    request: FlowToolRequest, result: DeliveryReceipt, *, epoch: str = "epoch-1",
) -> ServerMessage:
    return server_message(FlowToolResponse(
        **result_header(request.message_id), method=request.method,
        call_id=request.arguments.call_id, result=result,
    ), epoch=epoch)


def started_item(job_id: int, assignment_token: str) -> Started:
    return Started(
        **call_header(), method="server.execution_started",
        arguments=ExecutionIdentity(job_id=job_id, assignment_token=assignment_token),
    )


def heartbeat_message(
    epoch: str, job_id: int, assignment_token: str, *items: WorkerPayload,
) -> Heartbeat:
    return Heartbeat(
        **message_header(epoch), control="heartbeat", payload=list(items),
        job_id=job_id, assignment_token=assignment_token,
    )


def terminal_items(terminal: TerminalPayload) -> tuple[ExecuteResult, AcceptResultRequest]:
    identity = terminal_id(terminal)
    payload = terminal.result if isinstance(terminal, Succeeded) else None
    assert not isinstance(payload, (InitialTaskResult, ArchiveResult))
    result = ExecuteResult(
        **result_header(execution_call_id(terminal.job_id, terminal.assignment_token), identity),
        method="worker.execute", job_id=terminal.job_id, assignment_token=terminal.assignment_token,
        result=payload, error=terminal.error if isinstance(terminal, Failed) else None,
    )
    accept = AcceptResultRequest(
        **call_header(accept_result_id(identity)), method="server.accept_result",
        arguments=AcceptResultArguments(
            job_id=terminal.job_id, assignment_token=terminal.assignment_token, result_id=identity,
        ),
    )
    return result, accept
