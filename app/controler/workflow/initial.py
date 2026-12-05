"""Convert verified initial coding results into delivery plans."""

from __future__ import annotations

from collections.abc import Sequence

from app.contracts.protocol import CodingResult
from app.contracts.result_models import Effect, PullRequestEffect, ResultPlan, RunUpdate
from app.controler.workflow.plans import failed_plan, installation_id, review_effects
from app.domain.models import (
    Attempt,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowToolCall,
    Job,
)
from app.persistence.tool_calls import ToolCallStore


def initial_plan(
    base: ResultPlan, flow: Flow, job: Job, attempt: Attempt, result: CodingResult, *,
    tool_calls: ToolCallStore, in_review_label: str, reviewers: Sequence[str],
) -> ResultPlan:
    """Freeze PR creation only after matching the worker result to its persisted tool intent."""
    base = base.model_copy(
        update={
            "run": RunUpdate(
                kind=result.kind,
                session_id=result.session_id,
                exit_code=result.exit_code,
            )
        }
    )
    if result.exit_code != 0 or not result.session_id:
        stage = f"，阶段={result.failure_stage}" if result.failure_stage else ""
        reason = f"编码失败（exit={result.exit_code}{stage}）"
        if result.failure_detail:
            reason += f"：{result.failure_detail}"
        return failed_plan(base, f"{reason}。未开 PR。")
    delivery = attempt.delivery
    call = tool_calls.for_delivery(job.id, result.delivery_receipt)
    mismatch = initial_delivery_mismatch(job, attempt, result, delivery, call)
    if mismatch is not None:
        return failed_plan(
            base,
            f"编码结果与已验证的 Flow delivery 不一致：{mismatch}。",
        )
    assert delivery is not None
    if result.input_request is not None:
        return base.model_copy(update={"input_request": result.input_request, "delivery": delivery.model_copy(
            update={"head_sha": result.commit_sha or delivery.head_sha, "state": DeliveryState.WAITING},
        )})
    if (
        not delivery.base_branch
        or not delivery.head_sha
        or not delivery.title
        or delivery.body is None
    ):
        return failed_plan(base, "Flow delivery has no complete prepared PR intent")
    effects: list[Effect] = [
        PullRequestEffect(
            key="open-pr",
            installation_id=installation_id(flow),
            repo=flow.repo,
            branch=delivery.branch,
            base_branch=delivery.base_branch,
            head_sha=delivery.head_sha,
            title=delivery.title,
            body=delivery.body,
        ),
        *review_effects(flow, "created_pr", in_review_label=in_review_label, reviewers=reviewers),
    ]
    return base.model_copy(update={"delivery": delivery, "effects": effects})


def initial_delivery_mismatch(
    job: Job,
    attempt: Attempt,
    result: CodingResult,
    delivery: FlowDelivery | None,
    tool_call: FlowToolCall | None,
) -> str | None:
    """Validate the coding task and tool invariants before recording any PR creation intent."""
    if delivery is None:
        return "delivery is missing"
    if delivery.attempt_id != attempt.id or job.attempt_id != attempt.id:
        return "delivery does not belong to the Job's Attempt"
    if result.failure_stage or result.failure_detail:
        return "successful coding turn reports an execution failure"
    if result.output is None or result.output.addressed or result.output.deferred:
        return "coding turn without feedback requires an unscoped summary"
    if attempt.codex_session_id and result.session_id != attempt.codex_session_id:
        return "coding session changed within attempt"
    if result.input_request is not None:
        if (delivery.state not in {DeliveryState.NONE, DeliveryState.WAITING}
                or result.delivery_receipt is not None):
            return "input request conflicts with PR delivery"
        return None
    if result.branch != delivery.branch:
        return "result branch does not match delivery branch"
    if not result.commit_sha:
        return "verified commit SHA is missing"
    if result.commit_sha != result.remote_sha:
        return "local and remote commit SHAs differ"
    if delivery.state not in {DeliveryState.OPENING, DeliveryState.OPEN}:
        return f"delivery state is {delivery.state.value}, expected opening or open"
    if result.commit_sha != delivery.head_sha:
        return "result commit SHA does not match delivery head"
    if tool_call is None:
        return "flow.open_pr call is not persisted"
    if (tool_call.flow_id, tool_call.attempt_id, tool_call.job_id) != (
        job.flow_id,
        attempt.id,
        job.id,
    ):
        return "flow.open_pr call fence does not match the result"
    if result.delivery_receipt is None:
        return "delivery receipt is missing"
    if tool_call.response != result.delivery_receipt:
        return "delivery receipt does not match the persisted tool response"
    if result.delivery_receipt.head_sha != delivery.head_sha:
        return "prepared delivery head SHA does not match delivery"
    return None
