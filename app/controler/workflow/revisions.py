"""REVISION preparation, remote verification, and feedback result planning."""

from __future__ import annotations

from collections.abc import Sequence

from app.contracts.protocol.execution import CodingResult, CodingTask, Succeeded
from app.contracts.receipts import decode_result_inbox
from app.contracts.result_models import CommentEffect, ResultPending, ResultPlan, RunUpdate
from app.contracts.turn_content import build_revision_prompt, build_revision_retry_prompt
from app.controler.review.resolution import ResolutionNotes, plan_resolution
from app.controler.workflow.plans import (
    failed_plan,
    installation_id,
    review_effects,
)
from app.controler.workflow.preparation import (
    FailJob,
    PreparationReadFailure,
    PreparationReads,
    preparation_retired,
)
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    TERMINAL_STATES,
    AddressedComment,
    Attempt,
    DeferredComment,
    DeliveryState,
    FeedbackRef,
    Flow,
    Job,
    JobState,
    ReviewItemKind,
)
from app.domain.review_models import BatchState, ReviewBatch
from app.github import GitHubApp, GitHubError, Installation, PullRequest, Repository
from app.github import repositories as repo_api
from app.github import threads as thread_api
from app.persistence.activity import AgentInputStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.merges import MergeStore
from app.persistence.results import ResultStore
from app.persistence.reviews import ReviewStore


async def prepare_revision(
    job: Job, flow: Flow, attempt: Attempt, *, database: Database, github: GitHubApp,
    reads: PreparationReads, fail: FailJob,
) -> CodingTask | JobState:
    """Read current PR facts outside locks, then freeze only a still-current assignment."""
    if job.attempt_id != attempt.id or flow.current_attempt_id != attempt.id:
        return JobState.DONE
    flows = FlowStore(database)
    batch = ReviewStore(database).batch_for_job(job)
    if batch and (batch.attempt_id != attempt.id or batch.state not in {BatchState.READY, BatchState.PROCESSING}):
        raise ValueError("review batch is no longer current")

    delivery = AttemptStore(database).get_delivery(flow.id)
    if delivery is None:
        raise ValueError(f"flow {flow.id} has no delivery")
    if delivery.attempt_id != job.attempt_id:
        return JobState.DONE
    number = delivery.required_pr_number
    assert flow.installation_id is not None
    installation = github.installation(flow.installation_id)
    repository = Repository(installation, flow.repo)
    pr = PullRequest(repository, number)
    threads = None
    if batch and batch.threads is None and any(f.kind is ReviewItemKind.INLINE for f in batch.feedback):
        # Bind persisted identity; the thread query does not need current PR facts.
        try:
            threads = await reads.read(job, lambda: thread_api.list_review_threads(pr))
        except GitHubError as exc:
            raise PreparationReadFailure(exc) from exc

    payload = job.payload or {}
    purpose = job.coding_purpose
    assert purpose is not None
    retry_status = payload.get("retry_status") if purpose == "code" else None
    execution = flows.get_flow_execution(flow.id)
    if execution is None or execution.released_at is not None:
        await fail(job, "修订任务缺少有效 worker binding。")
        return JobState.FAILED
    try:
        remote = await reads.read(job, pr.refetch)
        mismatch = (payload["pr_number"] != number or delivery.state is not DeliveryState.OPEN or not delivery.head_sha
            or remote.repo != flow.repo or remote.number != delivery.pr_number
            or remote.state != "open" or remote.merged
            or remote.head_repository != flow.repo or remote.head_branch != delivery.branch)
        task_content = None
        if not mismatch and payload.get("coding") is None:
            task_content = (payload["retry_context"] if retry_status is not None
                            else await reads.task_content(job, flow, repository))
    except GitHubError as exc:
        raise PreparationReadFailure(exc) from exc
    if mismatch:
        await fail(job, "original PR or source branch changed; revision paused")
        return JobState.FAILED
    assert delivery.base_branch
    instruction = payload.get("instruction", "Address the review feedback." if retry_status is None else "")
    with flows.locked(flow.id) as locked:
        tx = locked.database
        attempts_tx = AttemptStore(tx)
        reviews_tx = ReviewStore(tx)
        flows_tx = FlowStore(tx)
        fresh = locked.flow
        current = tx.lock_job(job.id)
        binding = flows_tx.get_flow_execution(flow.id)
        latest = attempts_tx.get_delivery(flow.id)
        if (
            fresh is None
            or current is None
            or preparation_retired(fresh, job.kind, job.attempt_id, attempts=attempts_tx)
            or fresh.current_attempt_id != attempt.id
        ):
            return JobState.DONE
        if (binding != execution or latest != delivery
                or current.assignment_token != job.assignment_token
                or current.assigned_worker_id != job.assigned_worker_id
                or current.state is not JobState.RUNNING
                or current.started_at is not None or current.dispatch_authorized_at is not None
                or current.result_payload is not None
                or (job.assignment_token is not None and (
                    current.lease_expires_at is None
                    or current.lease_expires_at <= tx.now()))):
            return JobState.QUEUED
        if retry_status is None and payload.get("ci_head_sha", remote.head_sha) != remote.head_sha:
            # Another push may fix CI while this revision waits for a worker.
            JobStore(tx).retire_preparation(current)
            flows_tx.transition(fresh, FlowEvent.DELIVERY_APPLIED)
            return JobState.DONE
        if retry_status is None and batch and batch.context is not None and (
            batch.context.pull_request is None
            or (batch.context.pull_request.head_sha, batch.context.pull_request.base_sha,
                batch.context.pull_request.base_branch)
            != (remote.head_sha, remote.base_sha, remote.base_branch)
        ):
            if "agent_task_request_id" not in payload:
                # An undispatched Judge decision can be replaced by fresh triage.
                reviews_tx.invalidate_context(batch, batch.context, job=current)
                return JobState.DONE
            # The user is replying to a question about the earlier snapshot.
            instruction = (f"The PR now points to {remote.head_sha}. Check the current changes "
                           f"before applying the earlier review context.\n\n{instruction}")
        if threads is not None:
            reviews_tx.freeze_threads(current, threads)
        if batch is not None:
            reviews_tx.for_job(current)
        jobs = JobStore(tx)
        review_head = remote.head_sha if purpose == "answer" else None
        if (current.payload or {}).get("coding") is not None:
            return jobs.freeze_coding(current, review_head_sha=review_head)
        assert task_content is not None
        images = AgentInputStore(tx).images_for(flow.id, task_content + "\n" + instruction)
        if retry_status:
            content = build_revision_retry_prompt(retry_status, task_content)
        else:
            content = build_revision_prompt(
                task_content=task_content, repo=flow.repo, pr_number=number, branch=delivery.branch,
                base_branch=remote.base_branch, previous_summary=attempt.last_revision_summary,
                feedback=batch.feedback if batch else [], purpose=purpose,
                context=batch.context if batch else None, instruction=instruction,
            )
        turn = CodingTask(
            flow_id=flow.id, attempt_id=attempt.id, repo=flow.repo, issue_number=flow.issue_number,
            task_content=content, images=images, branch=delivery.branch, base_branch=remote.base_branch,
            purpose=purpose, pr_number=number,
            previous_head_sha=delivery.head_sha, resume_session_id=attempt.codex_session_id,
        )
        return jobs.freeze_coding(current, turn, review_head_sha=review_head)


async def verify_revision_result(
    job: Job, *, github: GitHubApp, database: Database,
) -> str | None:
    """Perform network reads outside the result transaction, once per frozen plan."""
    result_store = ResultStore(database)
    if (not job.continues_pr or job.result_applied_at is not None
            or job.result_payload is None or result_store.get_plan(job.id) is not None):
        return None
    flow = FlowStore(database).get_flow(job.required_flow_id)
    if (flow is None or flow.state in TERMINAL_STATES or job.attempt_id is None
            or flow.current_attempt_id != job.attempt_id):
        return None
    delivery = AttemptStore(database).get_current_attempt(flow).delivery
    if flow.retires(job.kind, job.attempt_id, delivery):
        return None
    if job.result_digest is None:
        raise ValueError("result inbox is missing its digest")
    message = decode_result_inbox(
        job.result_payload,
        job_id=job.id,
        assignment_token=job.assignment_token,
        result_digest=job.result_digest,
    ).terminal
    if not isinstance(message, Succeeded) or not isinstance(message.result, CodingResult):
        return None
    result = message.result
    task = JobStore.frozen_coding(job)
    mismatch = revision_mismatch(task, result)
    if mismatch:
        return mismatch
    if (delivery is None or task.attempt_id != job.attempt_id
            or delivery.head_sha != task.previous_head_sha):
        return "revision baseline no longer matches delivery"
    if job.verify_next_at is not None and job.verify_next_at > database.now():
        raise ResultPending(job.verify_last_error or "revision verification backoff")
    if flow.installation_id is None:
        return "revision has no open verified delivery"
    try:
        installation = github.installation(flow.installation_id)
        if result.input_request or task.purpose == "answer":
            return await verify_answer_remote(Repository(installation, flow.repo), flow, task)
        assert result.commit_sha
        error = await verify_incoming_merges(database, Repository(installation, flow.repo), task.attempt_id,
                                             result.commit_sha)
        return error or await verify_revision_remote(installation, flow, task, result)
    except GitHubError as error:
        if error.retryable:
            result_store.defer_verification(job, error)
            raise ResultPending(str(error)) from error
        return str(error)


def revision_plan(
    tx: Database, base: ResultPlan, flow: Flow, job: Job, attempt: Attempt, batch: ReviewBatch | None,
    result: CodingResult, revision_error: str | None, *,
    in_review_label: str, reviewers: Sequence[str],
) -> ResultPlan:
    """Freeze accepted revision facts, exact feedback consumption, and ordered effects."""
    base = base.model_copy(
        update={
            "run": RunUpdate(
                session_id=result.session_id,
                exit_code=result.exit_code,
            )
        }
    )
    if result.exit_code != 0:
        return failed_plan(
            base,
            f"修订失败（exit={result.exit_code}, stage={result.failure_stage}）："
            f"{result.failure_detail or '执行结果不确定'}。反馈保留，需核对工作区和远端。",
        )
    task = JobStore.frozen_coding(job)
    delivery = attempt.delivery
    execution = FlowStore(tx).get_flow_execution(flow.id)
    mismatch = revision_error or revision_mismatch(task, result)
    if mismatch:
        return failed_plan(base, mismatch)
    if (delivery is None or flow.current_attempt_id != attempt.id or task.attempt_id != job.attempt_id
            or task.attempt_id != attempt.id or delivery.head_sha != task.previous_head_sha
            or delivery.state is not DeliveryState.OPEN
            or delivery.pr_number != task.pr_number or delivery.branch != task.branch
            or attempt.codex_session_id != task.resume_session_id
            or execution is None or execution.released_at is not None
            or execution.worker_id != job.assigned_worker_id):
        return failed_plan(base, "revision assignment is no longer current")
    assert result.output is not None
    number = delivery.required_pr_number
    feedback = batch.feedback if batch else []
    members = {(f.item_id, f.version): f for f in feedback}
    reported: list[AddressedComment | DeferredComment] = [
        *result.output.addressed, *result.output.deferred,
    ]
    keys = [(f.item_id, f.version) for f in reported]
    if (len(keys) != len(set(keys)) or any(
        key not in members or members[key].github_id != item.comment_id
        for key, item in zip(keys, reported, strict=True)
    )):
        return failed_plan(base, "revision reported unknown or conflicting feedback")
    if result.input_request is not None:
        return base.model_copy(update={"delivery": delivery, "input_request": result.input_request,
                                       "batch_state": BatchState.WAITING if batch else None})
    addressed_sha = (job.payload or {}).get("review_head_sha") if task.purpose == "answer" else result.commit_sha
    if not isinstance(addressed_sha, str) or not addressed_sha:
        return failed_plan(base, "coding turn lacks a commit for feedback attribution")
    consumed = [FeedbackRef(item_id=f.item_id, version=f.version) for f in result.output.addressed]
    # Empty review summaries carry metadata, not an additional coding request.
    reported_keys = set(keys)
    consumed.extend(
        FeedbackRef(item_id=f.item_id, version=f.version) for f in feedback
        if not f.body.strip()
        and (f.kind is ReviewItemKind.REVIEW_BODY or f.signal == "request_changes")
        and (f.item_id, f.version) not in reported_keys
    )
    unresolved = (len(consumed) != len(feedback)
                  or bool(result.output.input_request or result.input_request))
    notes = ResolutionNotes()
    # Console requests and CI repairs have no review comments to reply to.
    if batch and batch.feedback:
        notes = plan_resolution(flow, number, batch, result,
                                ReviewStore(tx).addressed(flow.id, attempt.id), purpose=task.purpose)
        blocked = {(f.item_id, f.version) for f in notes.blocked}
        consumed = [f for f in consumed if (f.item_id, f.version) not in blocked]
        unresolved |= bool(blocked)
        new_commit = task.purpose == "code" and result.commit_sha != result.baseline_sha
        notes.effects.append(
            CommentEffect(
                key="summary",
                installation_id=installation_id(flow),
                repo=flow.repo,
                number=number,
                body=f"问题答复：{result.output.summary}" if task.purpose == "answer" else
                f"修订交付（{'已核验新提交' if new_commit else '无新提交'}）：{result.output.summary}",
            )
        )
        if not unresolved and new_commit:
            notes.effects.extend(review_effects(flow, number, in_review_label=in_review_label, reviewers=reviewers))
    return base.model_copy(
        update={
            "effects": notes.effects,
            "delivery": delivery,
            "pr_turn": result,
            "addressed_sha": addressed_sha,
            "input_request": result.input_request,
            "batch_state": BatchState.WAITING if unresolved else BatchState.COMPLETED,
            "consumed": consumed,
        }
    )


def revision_mismatch(task: CodingTask, result: CodingResult) -> str | None:
    if result.exit_code or result.output is None or not result.session_id or result.failure_stage:
        return "coding turn lacks successful execution evidence"
    if result.session_id != task.resume_session_id:
        return "coding turn resumed a different session"
    if result.delivery_receipt is not None:
        return "existing PR turn cannot create a PR"
    if result.input_request is not None:
        return None
    if not result.commit_sha:
        return "coding turn lacks verified commit"
    if task.purpose == "code" and (
        not result.baseline_sha or result.branch != task.branch or result.commit_sha != result.remote_sha
    ):
        return "coding turn lacks verified remote delivery evidence"
    return None


async def verify_answer_remote(
    repo: Repository, flow: Flow, task: CodingTask,
) -> str | None:
    """Require the original open PR and source branch for answers and pauses."""
    if flow.installation_id is None:
        return "answer has no open verified delivery"
    assert task.pr_number is not None
    pr = await PullRequest(repo, task.pr_number).refetch()
    if (pr.repo != task.repo or pr.number != task.pr_number or pr.state != "open" or pr.merged
            or pr.head_repository != task.repo or pr.head_branch != task.branch
            or pr.base_branch != task.base_branch):
        return "original PR closed or head changed; answer paused"
    return None


async def verify_incoming_merges(database: Database, repo: Repository, attempt_id: int, head: str) -> str | None:
    """Neither a new PR nor a revision may publish a tip missing a confirmed incoming merge."""
    for record in MergeStore(database).delivery_merges(attempt_id):
        if record.state != "verified" or not record.outcome:
            return f"inspect unresolved incoming PR #{record.number} before delivery"
        sha = record.outcome.get("merge_sha")
        if not isinstance(sha, str) or (sha != head and not await repo.compare_commits(sha, head)):
            return f"delivery does not contain incoming PR #{record.number}"
    return None


async def verify_revision_remote(
    installation: Installation, flow: Flow, task: CodingTask, result: CodingResult,
) -> str | None:
    """Verify publication against the actual fetched baseline, never historical delivery ancestry."""
    if flow.installation_id is None:
        return "revision has no open verified delivery"
    baseline = result.baseline_sha
    if not baseline or not result.commit_sha:
        return "revision lacks its synchronized coding baseline"
    repo = Repository(installation, flow.repo)
    assert task.pr_number is not None
    pr = await PullRequest(repo, task.pr_number).refetch()
    ref = await repo_api.fetch_ref(installation, flow.repo, task.branch)
    if (pr.repo != task.repo or pr.number != task.pr_number or pr.state != "open" or pr.merged
            or pr.head_repository != flow.repo or pr.head_branch != task.branch
            or pr.base_branch != task.base_branch or ref.branch != task.branch
            or pr.head_sha != result.commit_sha or ref.sha != result.commit_sha):
        return "original PR or remote branch changed; revision paused"
    if result.commit_sha != baseline and not await repo.compare_commits(baseline, result.commit_sha):
        return "revision commit does not advance the synchronized coding baseline"
    return None
