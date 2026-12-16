"""Verify local merge notices and freeze their GitHub effects."""

from datetime import UTC

from app.contracts.receipts import MergeArchiveNotice
from app.contracts.result_models import CommentEffect, Effect, LabelEffect, ResultPlan
from app.domain.models import (
    Flow,
    FlowDelivery,
    FlowState,
    Job,
    JobKind,
)
from app.persistence.activity import ActivityStore
from app.persistence.flows import FlowStore


def merge_notice_plan(
    base: ResultPlan, flow: Flow, job: Job, notice: MergeArchiveNotice, *,
    activity: ActivityStore, done_label: str, in_review_label: str,
) -> ResultPlan:
    """Build control notification intent independently of worker cleanup and retirement."""
    verify_merge_notice(flow, job, notice, activity=activity)
    return base.model_copy(update={
        "archive_notice": notice,
        "effects": archive_effects(
            flow, notice, done_label=done_label, in_review_label=in_review_label,
        ) if flow.installation_id is not None else [],
    })


def verify_merge_notice(
    flow: Flow, job: Job, notice: MergeArchiveNotice, *, activity: ActivityStore,
) -> None:
    """Authorize only an unassigned Control notice backed by immutable archive facts."""
    archived = activity.archived(flow.id, notice.attempt_id)
    if (job.kind is not JobKind.ARCHIVE or notice.job_id != job.id
            or notice.flow_id != flow.id or notice.repo != flow.repo
            or notice.attempt_id != job.attempt_id
            or job.started_at is not None or job.dispatch_authorized_at is not None
            or any(value is not None for value in (
                job.assigned_worker_id, job.assignment_token, job.workspace, job.generation,
            ))
            or archived is None
            or archived.metadata.get("archive_reason") != "succeeded"
            or archived.metadata.get("repo") != notice.repo
            or archived.metadata.get("pr_number") != notice.pr_number
            or archived.metadata.get("merge_commit_sha") != notice.merge_commit_sha
            or archived.metadata.get("merged_at") != notice.merged_at.isoformat()):
        raise ValueError("merge notice does not match its archived attempt")


def archive_effects(
    flow: Flow, delivery: FlowDelivery | MergeArchiveNotice, *, done_label: str, in_review_label: str,
) -> list[Effect]:
    """Freeze deterministic completion messages and labels for the PR and any linked Issue."""
    if (flow.installation_id is None or delivery.pr_number is None
            or delivery.merge_commit_sha is None or delivery.merged_at is None):
        raise ValueError("archive notification requires installation and persisted merge facts")
    issue_line = f"关联 Issue：{flow.repo}#{flow.issue_number}\n" if flow.issue_number is not None else ""
    body = (
        f"✅ Flow {flow.id} 的 PR 已合并，本次执行已归档\n\n"
        f"{issue_line}"
        f"关联 PR：{flow.repo}#{delivery.pr_number}\n"
        f"合并 SHA：`{delivery.merge_commit_sha}`\n"
        f"合并时间：{delivery.merged_at.astimezone(UTC).isoformat()}\n\n"
        "工作区由原 Worker 异步回收；本通知不代表工作区清理已完成。"
    )
    effects: list[Effect] = []
    for number in (flow.issue_number, delivery.pr_number):
        if number is None:
            continue
        key = f"archive:{delivery.pr_number}:{number}"
        effects.extend([
            LabelEffect(key=f"{key}:done", installation_id=flow.installation_id,
                        repo=flow.repo, number=number, label=done_label, present=True),
            LabelEffect(key=f"{key}:in-review", installation_id=flow.installation_id,
                        repo=flow.repo, number=number, label=in_review_label, present=False),
            CommentEffect(key=f"{key}:comment", installation_id=flow.installation_id,
                          repo=flow.repo, number=number, body=body),
        ])
    return effects


def archive_progress(
    flow: Flow, jobs: list[Job], *, flows: FlowStore
) -> str:
    """Report resource settlement independently of the local merge notification."""
    notice = next((job for job in reversed(jobs)
                   if job.kind is JobKind.ARCHIVE and job.assigned_worker_id is None
                   and job.attempt_id == flow.current_attempt_id and job.result_received_at is not None), None)
    if flow.state is FlowState.ARCHIVED:
        binding = flows.get_flow_execution(flow.id)
        cleanup = ("execution binding released" if binding is None or binding.released_at is not None
                   else "workspace cleanup pending on original worker")
        notification = ("no notification intent" if notice is None
                        else "GitHub notification complete" if notice.result_applied_at is not None
                        else "GitHub notification failed; use flow retry" if notice.last_error
                        else "GitHub notification pending")
        return f"archived; {cleanup}; {notification}"
    return "GitHub notification pending" if notice is not None else "waiting for execution settlement"
