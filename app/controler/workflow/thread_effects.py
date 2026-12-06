"""Refresh remote thread evidence around mutations and retain unprocessed feedback for the next batch."""

from collections.abc import Callable

from app.contracts.result_models import (
    EffectReceipt,
    EffectRecord,
    ResolveEffect,
    ResultPending,
    ResultPlan,
)
from app.controler.review.resolution import covered_thread
from app.controler.workflow.revisions import frozen_revision
from app.domain.models import TERMINAL_STATES, ReviewItemKind
from app.github import GitHubError, PullRequest, Repository, ReviewThread, ReviewThreads
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore


def observe(
    plan: ResultPlan, snapshot: ReviewThreads, *, database: Database, reviews: ReviewStore
) -> None:
    """Persist observations separately from ACK; a crash must not lose webhook-missing feedback."""
    with database.transaction() as tx:
        reviews_tx = reviews.using(tx)
        flow = tx.lock_workflow(plan.flow_id)
        if (flow is None or flow.state in TERMINAL_STATES
                or flow.current_attempt_id != plan.attempt_id):
            raise ResultPending("Flow changed during thread refresh")
        assert plan.batch_id is not None
        reviews_tx.observe_threads(flow.id, snapshot, reviews_tx.get_batch(plan.batch_id).feedback)


async def revision_current(repo: Repository, plan: ResultPlan, number: int, *, jobs: JobStore, posting_reply: bool = False) -> bool:
    if plan.pr_turn is None or plan.delivery is None:
        return False
    job = jobs.get_job(plan.job_id)
    if job is None:
        return False
    task = frozen_revision(job)
    effect = plan.effects[0]
    # Revision authorization retains the first frozen effect's identity, even on recovery.
    target = Repository(repo.installation.app.installation(effect.installation_id), effect.repo)
    current = await PullRequest(target, number).refetch()
    head = task.previous_head_sha if task.purpose == "answer" else plan.pr_turn.commit_sha
    return (current.repo == effect.repo and current.number == task.pr_number == number
            and current.state == "open" and not current.merged
            and ((posting_reply and task.purpose == "answer") or current.head_sha == head)
            and current.head_branch == task.branch
            and current.base_branch == task.base_branch
            and current.head_repository == effect.repo)


def has_pending_thread_feedback(
    plan: ResultPlan, effect: ResolveEffect, *, reviews: ReviewStore
) -> bool:
    """Fence locally known updates too, including input whose thread mapping has not arrived yet."""
    assert plan.batch_id is not None
    batch = reviews.get_batch(plan.batch_id)
    other_ids = {c.github_id for t in batch.threads.threads if t.thread_id != effect.thread_id
                 for c in t.comments.items} if batch.threads else set()
    covered_refs = {(f.item_id, f.version) for f in effect.covered}
    return any(
        f.kind is ReviewItemKind.INLINE and f.github_id not in other_ids
        and (f.item_id, f.version) not in covered_refs for f in reviews.pending(plan.flow_id)
    )


async def resolve_thread(
    repo: Repository,
    plan: ResultPlan,
    record: EffectRecord,
    records: list[EffectRecord],
    dispatch: Callable[[ResultPlan, EffectRecord], None],
    *,
    database: Database,
    reviews: ReviewStore,
) -> EffectReceipt:
    """A successful note and exact human coverage are required even on uncertain-write recovery."""
    effect = record.payload
    assert isinstance(effect, ResolveEffect)
    thread = await ReviewThread(PullRequest(repo, effect.number), effect.thread_id).refetch()
    snapshot = ReviewThreads(
        repo=thread.repo, pr_number=thread.pr_number, fetched_at=thread.fetched_at,
        threads=(thread,) if "resolved" in thread.model_fields_set else (),
        limitations=thread.limitations,
    )
    observe(plan, snapshot, database=database, reviews=reviews)
    present = thread.thread_id == effect.thread_id and "resolved" in thread.model_fields_set
    local_pending = has_pending_thread_feedback(plan, effect, reviews=reviews)
    reason = None
    receipt = EffectReceipt(thread_id=effect.thread_id,
                            remote_resolved=thread.resolved if present else None)
    if not snapshot.complete or not present:
        reason = "线程数据缺失或不完整"
    elif local_pending or not effect.allow_resolve or not covered_thread(thread, effect.covered):
        reason = "线程仍有未处理反馈或新的评论版本"
    elif not any(r.effect_key == effect.reply_key and r.receipt is not None
                 and r.receipt.comment_id is not None and not r.receipt.pending_reason for r in records):
        reason = "线程处理说明尚未确认发送"
    elif not await revision_current(repo, plan, effect.number, jobs=JobStore(database)):
        reason = "PR 已关闭或 head 已变化"
    if reason:
        return receipt.model_copy(update={"pending_reason": f"{effect.thread_id}：{reason}"})
    if not thread.resolved:
        dispatch(plan, record)
        updated = await thread.resolve()
        # GitHub has no conditional resolve. Retain raced comments without automatically reopening.
        try:
            refreshed = await updated.refetch()
            after = ReviewThreads(
                repo=refreshed.repo, pr_number=refreshed.pr_number, fetched_at=refreshed.fetched_at,
                threads=(refreshed,) if "resolved" in refreshed.model_fields_set else (),
                limitations=refreshed.limitations,
            )
        except GitHubError as error:
            # A rejected confirmation read says nothing about the completed mutation.
            raise ResultPending(f"resolve confirmation is pending: {error}") from error
        observe(plan, after, database=database, reviews=reviews)
        if (refreshed.thread_id != effect.thread_id or "resolved" not in refreshed.model_fields_set
                or not after.complete):
            raise ResultPending("resolve outcome awaits a complete remote thread read")
        receipt = EffectReceipt(thread_id=effect.thread_id, remote_resolved=refreshed.resolved)
        if not refreshed.resolved:
            raise ResultPending("resolve outcome awaits remote confirmation")
        if not covered_thread(refreshed, effect.covered):
            return receipt.model_copy(update={"pending_reason": f"{effect.thread_id}：resolve 期间出现新反馈"})
    return receipt.model_copy(update={"remote_resolved": True})
