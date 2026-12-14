"""Explicit current-wire message builders for runtime peers; business items remain typed."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import SecretStr

from app.contracts import protocol as p
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import WorkspaceInventory


def default_inventory() -> list[WorkspaceInventory]:
    """Inventory reported by scripted remote peers, never by a local WorkerRuntime."""
    return [
        WorkspaceInventory(workspace="b" * 32, repository=None, generation=1, flow_id=None),
        WorkspaceInventory(workspace="a" * 32, repository="owner/repo", generation=1, flow_id=None),
    ]


def server_message(*items: p.ServerPayload, epoch: str = "epoch-1") -> p.ServerMessage:
    return p.ServerMessage(**p.message_header(epoch), control=None, payload=list(items))


def worker_message(*items: p.WorkerPayload, epoch: str = "epoch-1") -> p.WorkerMessage:
    return p.WorkerMessage(**p.message_header(epoch), control=None, payload=list(items))


def registered(
    epoch: str = "epoch-1", *, recovery: p.RecoveryDecision | None = None,
    recoveries: list[p.RecoveryDecision] | None = None, interval: float = 60, ready: bool = True,
) -> p.Registered:
    items = list(recoveries) if recoveries is not None else ([recovery] if recovery else [])
    return p.Registered(
        **p.message_header(epoch), control="registered", payload=[],
        heartbeat_interval=interval, recoveries=items, ready=ready,
    )


def register_message(
    worker_id: str = "worker-1", recovery: p.RecoveryDescriptor | None = None, *,
    inventory_items: list[WorkspaceInventory] | None = None,
    inference: p.InferenceCapability | None = None,
) -> p.Register:
    items = default_inventory() if inventory_items is None else inventory_items
    return p.Register(
        **p.message_header(None), control="register", worker_id=worker_id, coding_agent="codex",
        workspace=next(i.workspace for i in items if i.repository is None), repo_workspace_limit=2,
        inventory=items, recoveries=[recovery] if recovery is not None else [],
        inventory_complete=True, inference=inference, payload=[],
    )


def assignment_args(
    *, job_id: int = 5, flow_id: int = 3, assignment_token: str = "assignment-1",
    workspace: str = "a" * 32, generation: int = 1, repo: str = "owner/repo",
    issue_number: int = 8, attempt_id: int = 7, task_content: str = "Issue\n\nBody",
    branch: str = "flow/issue-8", base_branch: str = "main", task: p.ExecutionTask | None = None,
    with_secret: bool = True, secret: p.AssignmentSecret | None = None,
) -> p.AssignmentArguments:
    task = task or p.CodingTask(
        flow_id=flow_id, attempt_id=attempt_id, repo=repo, issue_number=issue_number,
        task_content=task_content, branch=branch, base_branch=base_branch,
    )
    if secret is None and with_secret:
        secret = p.AssignmentSecret(push=p.PushSecret(
            token=SecretStr("push-secret"), repository=repo,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            bot_login="agentflow[bot]", bot_user_id=7654321,
        ))
    return p.AssignmentArguments(
        job_id=job_id, flow_id=flow_id, assignment_token=assignment_token,
        workspace=workspace, generation=generation, task=task, secret=secret,
    )


def assignment_message(work: p.AssignmentArguments, epoch: str = "epoch-1") -> p.ServerMessage:
    return server_message(p.ExecuteRequest(
        **p.call_header(p.execution_call_id(work.job_id, work.assignment_token)),
        method="worker.execute", arguments=work,
    ), epoch=epoch)


def accepted_message(
    call: p.AcceptResultRequest, epoch: str = "epoch-1", *,
    state: Literal["done", "failed"] = "done",
) -> p.ServerMessage:
    arg = call.arguments
    return server_message(p.AcceptResultResponse(
        **p.result_header(call.message_id), method="server.accept_result",
        result=p.ResultAcceptance(
            job_id=arg.job_id, assignment_token=arg.assignment_token, state=state,
        ),
    ), epoch=epoch)


def tool_response_message(
    request: p.FlowToolRequest, result: DeliveryReceipt, *, epoch: str = "epoch-1",
) -> p.ServerMessage:
    return server_message(p.FlowToolResponse(
        **p.result_header(request.message_id), method=request.method,
        call_id=request.arguments.call_id, result=result,
    ), epoch=epoch)


def started_item(job_id: int, assignment_token: str) -> p.Started:
    return p.Started(
        **p.call_header(), method="server.execution_started",
        arguments=p.ExecutionIdentity(job_id=job_id, assignment_token=assignment_token),
    )


def heartbeat_message(
    epoch: str, job_id: int, assignment_token: str, *items: p.WorkerPayload,
) -> p.Heartbeat:
    return p.Heartbeat(
        **p.message_header(epoch), control="heartbeat", payload=list(items),
        job_id=job_id, assignment_token=assignment_token,
    )


def terminal_items(terminal: p.TerminalPayload) -> tuple[p.ExecuteResult, p.AcceptResultRequest]:
    identity = p.terminal_id(terminal)
    payload = terminal.result if isinstance(terminal, p.Succeeded) else None
    assert not isinstance(payload, p.InitialTaskResult)
    result = p.ExecuteResult(
        **p.result_header(p.execution_call_id(terminal.job_id, terminal.assignment_token), identity),
        method="worker.execute", job_id=terminal.job_id, assignment_token=terminal.assignment_token,
        result=payload, error=terminal.error if isinstance(terminal, p.Failed) else None,
    )
    accept = p.AcceptResultRequest(
        **p.call_header(p.accept_result_id(identity)), method="server.accept_result",
        arguments=p.AcceptResultArguments(
            job_id=terminal.job_id, assignment_token=terminal.assignment_token, result_id=identity,
        ),
    )
    return result, accept
