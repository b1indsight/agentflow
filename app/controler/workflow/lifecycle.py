"""Own delivery identity, PR creation adoption, close/reopen and merge transitions."""

from dataclasses import dataclass

from pluggy import PluginManager

from app.contracts.protocol.execution import CodingResult, Succeeded
from app.contracts.receipts import decode_result_inbox
from app.contracts.result_models import ResultPending
from app.controler.workflow.initial import initial_delivery_mismatch
from app.controler.workflow.plans import observed_session_error
from app.controler.workflow.revisions import (
    revision_mismatch,
)
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    ArchiveReason,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowState,
    Job,
)
from app.github import Installation, PullRequest, PullRequestMerge, Repository
from app.github import repositories as repo_api
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.results import ToolCallStore
from app.persistence.stops import StopStore
from app.plugins import emit_hook


@dataclass(frozen=True)
class ReopenProof:
    head_sha: str
    session_id: str | None = None


class DeliveryConflict(RuntimeError):
    """The observed PR cannot fulfill this delivery intent."""


def validate_open_pull_request(
    remote: PullRequest, branch: str, base: str, head_sha: str,
) -> None:
    """Require an open PR with the exact prepared branch, base and commit."""
    if remote.state.casefold() != "open":
        raise DeliveryConflict(f"pull request is {remote.state}, expected open")
    if remote.head_branch != branch or remote.base_branch != base or remote.head_sha != head_sha:
        raise DeliveryConflict("pull request head, base, or SHA conflicts with Flow delivery")


def validate_created_pull_request(
    remote: PullRequest, repo: str, number: int, expected: FlowDelivery,
) -> None:
    """Closed/cancelled creation recovery must prove repository ownership too."""
    if (remote.repo != repo or remote.number != number or remote.head_repository != repo
            or remote.head_branch != expected.branch or remote.base_branch != expected.base_branch
            or remote.head_sha != expected.head_sha):
        raise DeliveryConflict("INITIAL PR identity changed during recovery")


def adopt_created_pull_request(
    attempt_id: int | None,
    expected: FlowDelivery,
    remote: PullRequest,
    *,
    database: Database,
    plugins: PluginManager,
) -> None:
    """Bind a verified creation receipt and apply its lifecycle under the unchanged intent."""
    with FlowStore(database).locked(expected.flow_id) as context:
        tx = context.database
        attempts_tx = AttemptStore(tx)
        flow = context.flow
        current = attempts_tx.get_delivery(expected.flow_id)
        if (flow is None or current is None or flow.current_attempt_id != attempt_id
                or expected.attempt_id != attempt_id
                or current.version != expected.version or current.head_sha != expected.head_sha
                or current.pr_number not in {None, remote.number}):
            raise ResultPending("INITIAL delivery changed during PR verification")
        cancelled = flow.archive_reason is not None
        if cancelled and (current.state is not DeliveryState.OPENING or current.pr_number is not None
                          or current.branch != expected.branch):
            raise ResultPending("cancelled delivery changed during recovery")
        if not cancelled and remote.state != "closed":
            raise ResultPending("active PR creation has not closed")
        current.pr_number = remote.number
        current.url = f"https://github.com/{flow.repo}/pull/{remote.number}"
        archived = False
        if remote.merged:
            archived = record_merge(
                tx, flow, current, _merge_observation(remote), origin="delivery_recovery",
            )
        elif cancelled:
            current.state = DeliveryState.CLOSED if remote.state == "closed" else DeliveryState.OPEN
            current.version += 1
            attempts_tx.update_delivery(current)
        else:
            flow = close_delivery(tx, flow, current)
    if archived or not cancelled:
        emit_hook(plugins, "on_flow_state", flow=flow)
    if archived:
        # Match ControlService.notify_merge: plugins observe the committed business
        # conclusion, including PR creation recovered after a lost response.
        emit_hook(plugins, "on_merged", flow=flow)
        emit_hook(plugins, "on_archived", flow=flow)


def _merge_observation(remote: PullRequest) -> PullRequestMerge:
    assert remote.merged_at is not None and remote.merge_commit_sha is not None
    return PullRequestMerge(number=remote.number, merged=True, merged_at=remote.merged_at,
                            merge_commit_sha=remote.merge_commit_sha)


def pause_delivery(
    delivery: FlowDelivery, *, attempts: AttemptStore, assignments: AssignmentStore,
) -> None:
    """Runs under the Flow lock; leave running executors and the binding untouched."""
    if _mark_closed(delivery, attempts):
        assignments.retire_queued_work(
            delivery.flow_id, reason="PR closed or baseline changed; queued work retired")


def _mark_closed(delivery: FlowDelivery, attempts: AttemptStore) -> bool:
    if delivery.state in {DeliveryState.CLOSED, DeliveryState.MERGED}:
        return False
    delivery.state = DeliveryState.CLOSED
    delivery.version += 1
    attempts.update_delivery(delivery)
    return True


def validate_conclusion(tx: Database, flow: Flow, delivery: FlowDelivery | None, summary: str) -> None:
    """Shared prerequisites for success without a merge, under the workflow lock."""
    if JobStore(tx).awaiting_start(flow):
        raise ValueError("cannot finish before start dependencies are satisfied")
    if not summary.strip():
        raise ValueError("successful completion requires a conclusion")
    if delivery is not None and delivery.pr_number is not None:
        raise ValueError("a delivered PR must be merged before successful completion")


def finalize_flow(
    tx: Database, flow: Flow, reason: ArchiveReason, *, summary: str | None = None,
    merged: FlowDelivery | None = None, retirement_reason: str = "Flow cancelled",
) -> Flow:
    """Under the Flow lock, persist intent before retiring even undispatched assignments."""
    flows = FlowStore(tx)
    if flow.archive_reason is None or merged is not None:
        flow.archive_reason = reason
        if merged is None:
            flow.archive_summary = summary
        flows.transition(flow, FlowEvent.FINALIZATION_REQUESTED)
    StopStore(tx).request(flow.id)
    AssignmentStore(tx).retire_queued_work(flow.id, reason=retirement_reason)
    if merged is not None:
        JobStore(tx).record_merge_notice(flow, merged)
        flows.archive_attempt(flow, merged)
        return flow
    return flows.try_archive(flow.id) or flow


def close_delivery(tx: Database, flow: Flow, delivery: FlowDelivery) -> Flow:
    """An unmerged close ends the current attempt; a later reopen grants no new work."""
    if (delivery.attempt_id != flow.current_attempt_id or flow.state is FlowState.ARCHIVED
            or delivery.state is DeliveryState.MERGED):
        return flow
    _mark_closed(delivery, AttemptStore(tx))
    return finalize_flow(
        tx, flow, ArchiveReason.ABANDONED, summary="Current PR closed without merge",
        retirement_reason="PR closed or baseline changed; queued work retired",
    )


async def prove_reopen(
    installation: Installation,
    flow: Flow,
    delivery: FlowDelivery,
    remote: PullRequest,
    job: Job | None,
    *,
    attempts: AttemptStore,
    tool_calls: ToolCallStore,
) -> tuple[ReopenProof | None, str | None]:
    """Retain settled delivery evidence while accepting external updates to the same source branch."""
    if (not delivery.head_sha or not delivery.base_branch or flow.installation_id is None
            or remote.repo != flow.repo or remote.number != delivery.pr_number
            or remote.head_repository != flow.repo or remote.head_branch != delivery.branch
            or remote.state != "open" or remote.merged):
        return None, "PR source identity requires manual reconciliation"
    proof = ReopenProof(delivery.head_sha)
    if job is not None:
        if job.attempt_id != delivery.attempt_id:
            return None, "coding job belongs to another attempt"
        if job.result_payload is None or job.result_applied_at is None:
            return None, "old executor or result is not settled"
        if job.result_digest is None:
            raise ValueError("reopen result inbox is missing its digest")
        message = decode_result_inbox(
            job.result_payload,
            job_id=job.id,
            assignment_token=job.assignment_token,
            result_digest=job.result_digest,
        ).terminal
        if not isinstance(message, Succeeded):
            return None, "old coding execution failed; repository requires manual reconciliation"
        result = message.result
        if error := observed_session_error(job, message):
            return None, error
        if isinstance(result, CodingResult) and not job.continues_pr:
            attempt = attempts.get_current_attempt(flow)
            call = tool_calls.for_delivery(job.id, result.delivery_receipt)
            if (attempt is None or result.exit_code != 0 or not result.session_id
                    or initial_delivery_mismatch(job, attempt, result,
                                                delivery.model_copy(update={"state": DeliveryState.OPEN}), call)):
                return None, "INITIAL delivery incomplete; manual reconciliation required"
            proof = ReopenProof(delivery.head_sha, result.session_id)
        elif isinstance(result, CodingResult):
            task = JobStore.frozen_coding(job)
            if (revision_mismatch(task, result) or task.attempt_id != flow.current_attempt_id
                    or task.repo != flow.repo or task.pr_number != delivery.pr_number
                    or task.branch != delivery.branch
                    or delivery.head_sha not in {
                        task.previous_head_sha, result.commit_sha,
                    }):
                return None, "old revision does not prove the frozen delivery"
            commit = result.commit_sha or delivery.head_sha
            baseline = result.baseline_sha
            if (task.purpose == "code" and baseline and commit != baseline
                    and not await Repository(installation, flow.repo).compare_commits(baseline, commit)):
                return None, "old revision does not advance its coding baseline"
            head = commit if task.purpose == "code" and not result.input_request else delivery.head_sha
            proof = ReopenProof(head, result.session_id)
        else:
            return None, "unexpected coding result; manual reconciliation required"
    ref = await repo_api.fetch_ref(installation, flow.repo, delivery.branch)
    if ref.branch != delivery.branch or ref.sha != remote.head_sha:
        return None, "PR and remote branch disagree"
    return proof, None


def record_reopen(
    tx: Database,
    flow: Flow,
    delivery: FlowDelivery,
    proof: ReopenProof,
) -> None:
    """Record verified baseline facts only; reopen never resumes business work."""
    if flow.current_attempt_id != delivery.attempt_id:
        raise ValueError("cannot reopen a historical delivery")
    attempts = AttemptStore(tx)
    delivery.state, delivery.head_sha = DeliveryState.OPEN, proof.head_sha
    delivery.version += 1
    attempts.update_delivery(delivery)
    if proof.session_id is not None:
        attempt = attempts.get_current_attempt(flow)
        if attempt is None:
            raise ValueError("reopen attempt disappeared")
        attempt.codex_session_id = proof.session_id
        attempts.update_attempt(attempt)


def record_merge(
    tx: Database,
    flow: Flow,
    delivery: FlowDelivery,
    merge: PullRequestMerge,
    *,
    origin: str,
) -> bool:
    """Apply verified merge facts under the caller's workflow lock, for webhook or poll."""
    if delivery.flow_id != flow.id or delivery.pr_number != merge.number:
        raise ValueError("merge does not belong to delivery")
    if ((delivery.merged_at is not None and delivery.merged_at != merge.merged_at)
            or (delivery.merge_commit_sha is not None
                and delivery.merge_commit_sha != merge.merge_commit_sha)):
        raise ValueError("merge event conflicts with recorded merge facts")
    flows = FlowStore(tx)
    first_merge = delivery.state is not DeliveryState.MERGED
    if first_merge or delivery.merged_at is None or delivery.merge_commit_sha is None:
        delivery.state = DeliveryState.MERGED
        delivery.merged_at = merge.merged_at
        delivery.merge_commit_sha = merge.merge_commit_sha
        delivery.version += 1
        AttemptStore(tx).update_delivery(delivery)
    if delivery.attempt_id != flow.current_attempt_id or flow.state is FlowState.ARCHIVED:
        flows.observe_archived_merge(flow.id, delivery.attempt_id, merge, origin=origin)
        return False
    finalize_flow(tx, flow, ArchiveReason.SUCCEEDED, merged=delivery,
                  retirement_reason="PR merged; queued work retired")
    return True
