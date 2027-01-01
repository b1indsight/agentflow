"""Freeze review requests with delivery, independently of permission to merge."""

from loguru import logger

from app.contracts.result_models import ResultPlan, unique_pull_request_receipt
from app.contracts.turn import CodingNotice, NotificationMember
from app.controler.config import ServerSettings
from app.domain.models import DeliveryState, Flow, FlowDelivery, FlowState, Job, JobState
from app.domain.review_models import BatchState
from app.github import GitHubApp, Repository, merges
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.job_activity import job_key
from app.persistence.jobs import JobStore
from app.persistence.notifications import Notification, NotificationStore
from app.persistence.results import ResultStore

REVIEW = "pr_review"


class ReviewNotice(CodingNotice):
    job_id: int
    installation_id: int
    repo: str
    repo_id: str
    number: int
    branch: str
    base: str
    head: str
    automatic: bool

    async def matches(self, github: GitHubApp) -> bool:
        repo = Repository(github.installation(self.installation_id), self.repo)
        remote = await merges.incoming(repo, self.base, self.number)
        return remote.repo_id == self.repo_id and matches(remote, self.branch, self.base, self.head, self.automatic)


def matches(remote: merges.Destination, branch: str, base: str, head: str, automatic: bool) -> bool:
    pr = remote.pr
    return bool(pr and pr.state == "OPEN" and pr.head_ref == branch and pr.head_sha == head
                and remote.targets(base) and (not automatic or (remote.default and base != remote.default)))


def reviewers(settings: ServerSettings, selection: list[str] | None) -> list[str]:
    if selection is None:
        return settings.reviewers
    return [settings.reviewer_logins[r] for r in selection if r.startswith("user:") and r in settings.reviewer_logins]


def freeze(tx: Database, job: Job, plan: ResultPlan, summary: str, settings: ServerSettings) -> ResultPlan:
    delivery, revision = plan.delivery, plan.pr_turn
    if (not delivery or plan.state != JobState.DONE or plan.input_request or plan.batch_state == BatchState.WAITING
            or (revision and (job.coding_purpose != "code" or not revision.commit_sha
                             or revision.commit_sha in {delivery.head_sha, revision.baseline_sha}))):
        return plan
    refs = delivery.review_recipients
    if refs == []:
        return plan
    task = JobStore.frozen_coding(job)
    targets = NotificationStore(tx).targets(refs or [], task.turn, task.notification_batch)
    return plan.model_copy(update={
        "review_summary": summary, "review_targets": targets,
        "unmapped_reviewers": [r for r in refs or [] if r.startswith("user:") and r not in settings.reviewer_logins],
    })


async def destination(db: Database, github: GitHubApp, flow: Flow, job: Job, plan: ResultPlan) -> merges.Destination | None:
    delivery = plan.delivery
    if not delivery or not flow.installation_id:
        return None
    base = delivery.base_branch
    if plan.pr_turn:
        base = JobStore.frozen_coding(job).base_branch
    if not base or (not plan.review_targets and not AttemptStore(db).branch_owners(flow.repo, base)):
        return None
    number = (delivery.required_pr_number if plan.pr_turn else
              unique_pull_request_receipt(ResultStore(db).list_effects(plan.job_id)).number)
    return await merges.incoming(Repository(github.installation(flow.installation_id), flow.repo), base, number)


def owner(tx: Database, flow: Flow, base: str) -> Flow | None:
    candidates = AttemptStore(tx).branch_owners(flow.repo, base)
    if len(candidates) != 1:
        return None
    target = candidates[0]
    if target.id == flow.id or target.repo != flow.repo or target.installation_id != flow.installation_id:
        return None
    return target


def record(tx: Database, flow: Flow, job: Job, delivery: FlowDelivery, plan: ResultPlan,
           remote: merges.Destination | None) -> None:
    if not plan.review_summary or flow.state != FlowState.REVIEW or delivery.state != DeliveryState.OPEN:
        return
    base, head = delivery.base_branch, delivery.head_sha
    automatic = delivery.review_recipients is None
    targets = plan.review_targets
    reason = ""
    if automatic and base:
        target = owner(tx, flow, base)
        if target:
            task = JobStore.frozen_coding(job)
            targets = NotificationStore(tx).targets([f"flow:{target.id}"], task.turn, task.notification_batch)
        else:
            reason = "目标分支没有唯一活跃评审 Flow"
    if not reason and (not remote or not base or not head or not matches(remote, delivery.branch, base, head, automatic)):
        reason = "无法确认 PR 目标、版本或工作分支"
    if reason and automatic:
        logger.info("Skipping automatic PR review for job {}: {}", job.id, reason)
        return
    if reason or plan.unmapped_reviewers:
        now = tx.now()
        ActivityStore(tx).append(flow.id, Observation(
            key=job_key(job.id, "review-routing"), source="workflow_result", kind="message",
            attempt_id=job.attempt_id, author="Agent", title="评审通知",
            body=reason or f"未配置 GitHub 登录名，仅发送用户通知：{', '.join(plan.unmapped_reviewers)}",
            occurred_at=now, updated_at=now, metadata={"job_id": job.id},
        ))
    if reason:
        return
    assert remote and base and head and flow.installation_id
    number = delivery.required_pr_number
    event = f"{remote.repo_id}:{number}:{delivery.attempt_id}:{head}"
    message = f"请先复核 {flow.repo} {delivery.url} 的目标分支 {base} 和提交 {head}，仅审阅，不合并。"
    notice = ReviewNotice(
        flow_id=flow.id, attempt_id=delivery.attempt_id, job_id=job.id, reference=event,
        installation_id=flow.installation_id, repo=flow.repo, repo_id=remote.repo_id, number=number,
        branch=delivery.branch, base=base, head=head, automatic=automatic, summary=plan.review_summary,
        message=message, display_body=f"{message}\n\n{plan.display_body}" if plan.display_body else None,
    )
    NotificationStore(tx).record(event_type=REVIEW, event_id=event,
                                 payload=notice.model_dump(mode="json"), recipients=targets)


def current(tx: Database, item: Notification) -> bool:
    notice = ReviewNotice.model_validate(item.payload)
    flows = FlowStore(tx)
    source = flows.get_flow(notice.flow_id)
    delivery = AttemptStore(tx).get_delivery(notice.flow_id)
    if (not source or source.history_only or source.archive_reason or source.current_attempt_id != notice.attempt_id
            or source.state in {FlowState.ARCHIVED, FlowState.FINALIZING}
            or source.repo != notice.repo or source.installation_id != notice.installation_id
            or not delivery or delivery.state != DeliveryState.OPEN or delivery.pr_number != notice.number
            or delivery.branch != notice.branch or delivery.base_branch != notice.base or delivery.head_sha != notice.head):
        return False
    if item.recipient.startswith("user:"):
        return True
    target = (owner(tx, source, notice.base) if notice.automatic else flows.get_flow(int(item.recipient[5:])))
    return bool(target and target.id != source.id and item.recipient == f"flow:{target.id}"
                and target.repo == source.repo and target.installation_id == source.installation_id
                and target.current_attempt_id == item.target_attempt and not target.history_only
                and not target.archive_reason and target.state not in {FlowState.ARCHIVED, FlowState.FINALIZING})


def active_members(tx: Database, members: list[NotificationMember]) -> list[NotificationMember]:
    """Do not invalidate unrelated inputs batched behind a superseded review."""
    store = NotificationStore(tx)
    expired = set()
    for item in store.queued_reviews([m.turn.request_id for m in members]):
        if current(tx, item):
            continue
        expired.add(str(item.request_id))
        store.expire(item)
        notice = ReviewNotice.model_validate(item.payload)
        now = tx.now()
        ActivityStore(tx).append(notice.flow_id, Observation(
            key=f"notification:{item.request_id}", source="workflow_result", kind="message",
            attempt_id=notice.attempt_id, author="Agent", title=f"{item.recipient} · 未送达",
            body="评审版本或接收对象已失效", occurred_at=now, updated_at=now, metadata={"job_id": notice.job_id},
        ))
    return [m for m in members if m.turn.request_id not in expired]
