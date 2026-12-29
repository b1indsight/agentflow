"""Explicit current-wire message builders for runtime peers; business items remain typed."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import SecretStr

from app.contracts.protocol import common, execution, messages, queries
from app.contracts.protocol.tools import FlowToolRequest, FlowToolResponse
from app.domain.ask import InferenceCapability
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import PushCapability, WorkspaceInventory


def default_inventory() -> list[WorkspaceInventory]:
    """Inventory reported by scripted remote peers, never by a local WorkerRuntime."""
    return [
        WorkspaceInventory(workspace="b" * 32, repository=None, generation=1, flow_id=None),
        WorkspaceInventory(workspace="a" * 32, repository="owner/repo", generation=1, flow_id=None),
    ]


def server_message(*items: messages.ServerPayload, epoch: str = "epoch-1") -> messages.ServerMessage:
    return messages.ServerMessage(**common.message_header(epoch), control=None, payload=list(items))


def worker_message(*items: messages.WorkerPayload, epoch: str = "epoch-1") -> messages.WorkerMessage:
    return messages.WorkerMessage(**common.message_header(epoch), control=None, payload=list(items))


def registered(
    epoch: str = "epoch-1", *, recovery: execution.RecoveryDecision | None = None,
    recoveries: list[execution.RecoveryDecision] | None = None, interval: float = 60, ready: bool = True,
) -> messages.Registered:
    items = list(recoveries) if recoveries is not None else ([recovery] if recovery else [])
    return messages.Registered(
        **common.message_header(epoch), control="registered", payload=[],
        heartbeat_interval=interval, recoveries=items, ready=ready,
    )


def register_message(
    worker_id: str = "worker-1", recovery: execution.RecoveryDescriptor | None = None, *,
    inventory_items: list[WorkspaceInventory] | None = None,
    inference: InferenceCapability | None = None,
) -> messages.Register:
    items = default_inventory() if inventory_items is None else inventory_items
    return messages.Register(
        **common.message_header(None), control="register", worker_id=worker_id, coding_agent="codex",
        workspace=next(i.workspace for i in items if i.repository is None), repo_workspace_limit=2, execution_limit=10,
        inventory=items, recoveries=[recovery] if recovery is not None else [],
        inventory_complete=True, inference=inference, payload=[],
    )


def assignment_args(
    *, job_id: int = 5, flow_id: int = 3, assignment_token: str = "assignment-1",
    workspace: str = "a" * 32, generation: int = 1, repo: str = "owner/repo",
    issue_number: int = 8, attempt_id: int = 7, task_content: str = "Issue\n\nBody",
    branch: str = "flow/issue-8", base_branch: str = "main", task: execution.ExecutionTask | None = None,
    with_secret: bool = True, secret: PushCapability | None = None,
) -> execution.AssignmentArguments:
    task = task or execution.CodingTask(
        flow_id=flow_id, attempt_id=attempt_id, repo=repo, issue_number=issue_number,
        task_content=task_content, branch=branch, base_branch=base_branch,
    )
    if secret is None and with_secret:
        secret = PushCapability(
            token=SecretStr("push-secret"), repository=repo,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            bot_login="agentflow[bot]", bot_user_id=7654321,
        )
    return execution.AssignmentArguments(
        job_id=job_id, flow_id=flow_id, assignment_token=assignment_token,
        workspace=workspace, generation=generation, task=task, secret=secret,
    )


def history_query(session_id: str, *, attempt_id: int | None = None, cursor: str | None = None) -> queries.ConversationQuery:
    return queries.ConversationQuery(
        **common.call_header(), method="worker.history",
        arguments=queries.HistoryArguments(session_id=session_id, attempt_id=attempt_id, cursor=cursor),
    )


def assignment_message(work: execution.AssignmentArguments, epoch: str = "epoch-1") -> messages.ServerMessage:
    return server_message(execution.ExecuteRequest(
        **common.call_header(execution.execution_call_id(work.job_id, work.assignment_token)),
        method="worker.execute", arguments=work,
    ), epoch=epoch)


def accepted_message(
    call: execution.AcceptResultRequest, epoch: str = "epoch-1", *,
    state: Literal["done", "failed"] = "done",
) -> messages.ServerMessage:
    arg = call.arguments
    return server_message(execution.AcceptResultResponse(
        **common.result_header(call.message_id), method="server.accept_result",
        result=execution.ResultAcceptance(
            job_id=arg.job_id, assignment_token=arg.assignment_token, state=state,
        ),
    ), epoch=epoch)


def tool_response_message(
    request: FlowToolRequest, result: DeliveryReceipt, *, epoch: str = "epoch-1",
) -> messages.ServerMessage:
    return server_message(FlowToolResponse(
        **common.result_header(request.message_id), method=request.method,
        call_id=request.arguments.call_id, result=result,
    ), epoch=epoch)


def started_item(job_id: int, assignment_token: str) -> execution.Started:
    return execution.Started(
        **common.call_header(), method="server.execution_started",
        arguments=common.ExecutionIdentity(job_id=job_id, assignment_token=assignment_token),
    )


def heartbeat_message(
    epoch: str, job_id: int, assignment_token: str, *items: messages.WorkerPayload,
) -> messages.Heartbeat:
    return messages.Heartbeat(
        **common.message_header(epoch), control="heartbeat", payload=list(items),
        job_id=job_id, assignment_token=assignment_token,
    )


def stop_message(fence: common.StopArguments, epoch: str = "epoch-1") -> messages.ServerMessage:
    return server_message(execution.StopExecution(
        **common.call_header(execution.stop_call_id(fence)), method="worker.stop", arguments=fence,
    ), epoch=epoch)


def stop_result(receipt: execution.ExecutionStopped | execution.MissingExecution) -> execution.StopResult:
    return execution.StopResult(
        **common.result_header(execution.stop_call_id(receipt), execution.stop_receipt_id(receipt)),
        method="worker.stop", result=receipt,
    )


def accept_stop(fence: common.StopArguments, result: execution.StopResult) -> execution.AcceptStop:
    return execution.AcceptStop(
        **common.call_header(execution.accept_stop_id(result.message_id)), method="server.accept_stop",
        arguments=execution.AcceptStopArguments(**fence.model_dump(), receipt_id=result.message_id),
    )


def terminal_items(terminal: execution.TerminalPayload) -> tuple[execution.ExecuteResult, execution.AcceptResultRequest]:
    identity = execution.terminal_id(terminal)
    payload = terminal.result if isinstance(terminal, execution.Succeeded) else None
    assert not isinstance(payload, (execution.InitialTaskResult, execution.ArchiveResult))
    result = execution.ExecuteResult(
        **common.result_header(execution.execution_call_id(terminal.job_id, terminal.assignment_token), identity),
        method="worker.execute", job_id=terminal.job_id, assignment_token=terminal.assignment_token,
        result=payload, error=terminal.error if isinstance(terminal, execution.Failed) else None,
    )
    accept = execution.AcceptResultRequest(
        **common.call_header(execution.accept_result_id(identity)), method="server.accept_result",
        arguments=execution.AcceptResultArguments(
            job_id=terminal.job_id, assignment_token=terminal.assignment_token, result_id=identity,
        ),
    )
    return result, accept
