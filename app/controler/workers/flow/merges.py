"""Authorize incoming PRs by the calling Attempt's live delivery branch."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, replace

from app.contracts.protocol.tools import (
    FlowInfo,
    FlowToolErrorKind,
    GetFlowInfo,
    MergeCall,
    MergeOutcome,
    MergePR,
    MergeReply,
)
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import DeliveryState, FlowDelivery
from app.domain.vcs import is_commit_sha
from app.github import GitHubError, GitHubErrorKind, PullRequest, Repository, merges
from app.github.merges import Destination
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.merges import MergeStore, MergeWrite


@dataclass(frozen=True)
class Scope:
    installation: int
    repo: str
    delivery: FlowDelivery


def _reject(reason: str) -> FlowToolRejected:
    return FlowToolRejected(FlowToolErrorKind.CONFLICT, reason)


async def _read(repo: Repository, branch: str, number: int) -> Destination:
    """Validate commit IDs before using GitHub observations in the tool protocol."""
    remote = await merges.incoming(repo, branch, number)
    pr = remote.pr
    if (remote.target_sha is not None and not is_commit_sha(remote.target_sha)
            or pr and (not is_commit_sha(pr.head_sha) or not is_commit_sha(pr.base_sha)
                       or pr.merge_sha is not None and not is_commit_sha(pr.merge_sha))):
        raise GitHubError(GitHubErrorKind.UNEXPECTED_RESPONSE, "incoming_pull_requests")
    return remote


def _blocked(d: FlowDelivery, remote: Destination) -> str | None:
    """Shared eligibility for informational reads and the independent write preflight."""
    pr = remote.pr
    if (not pr or not pr.head_ref or pr.head_ref == d.branch or pr.number == d.pr_number
            or pr.base_ref != d.branch or not remote.default or remote.default == d.branch
            or pr.base_sha != remote.target_sha):
        return "outside_scope_or_changed_refs"
    if (not remote.method or pr.state != "OPEN" or pr.draft or pr.checks not in {"NONE", "SUCCESS"}
            or pr.mergeability != "CLEAN"):
        return f"{pr.state} draft={pr.draft} {pr.checks} {pr.mergeability}"
    return None


async def _verify(repo: Repository, write: MergeWrite, remote: Destination) -> MergeOutcome:
    """Read-only verification, also used for observed external merges and uncertain sends."""
    pr, tip = remote.pr, remote.target_sha
    result = MergeOutcome(
        state="unknown", pr_number=write.number, base_ref=write.base_ref, base_sha=write.base_sha,
        head_sha=write.head_sha, target_sha=tip, reason="merge_unverified",
    )
    if not pr or pr.node_id != write.node_id or remote.repo_id != write.repo_id:
        return result
    if pr.base_ref != write.base_ref or not remote.default or remote.default == write.base_ref:
        result.reason = "target_mismatch"
        result.observed_base_ref = pr.base_ref
        return result
    sha = pr.merge_sha
    if (pr.state != "MERGED" or not pr.merged_at or pr.head_sha != write.head_sha
            or not sha or not tip
            or (write.response_sha is not None and write.response_sha != sha)
            or (tip != sha and not await repo.compare_commits(sha, tip))
            or (write.base_sha != sha and not await repo.compare_commits(write.base_sha, sha))):
        return result
    result.state = "merged" if write.response_sha else "already_merged"
    result.merge_sha = sha
    result.reason = None
    return result


class MergeService:
    """One invocation, bound to its original session. Only claim() can authorize a PUT."""

    def __init__(self, tools: FlowToolService, call: MergeCall, worker: str, epoch: str,
                 stopping: Callable[[int], bool]) -> None:
        self.tools, self.call = tools, call
        self.worker, self.epoch, self.stopping = worker, epoch, stopping
        self.db = tools.database
        self.store = MergeStore(self.db)

    def _scope(self, tx: Database) -> Scope:
        flow, job = self.tools._require_source(tx, self.call, self.worker, self.epoch)
        execution = FlowStore(tx).get_flow_execution(flow.id)
        d = AttemptStore(tx).get_current_attempt(flow).delivery
        if (not flow.installation_id or not d or not d.base_branch or not d.branch
                or d.state not in {DeliveryState.NONE, DeliveryState.OPEN}
                or not job.lease_expires_at or job.lease_expires_at <= tx.now()
                or not execution or execution.released_at or execution.worker_id != self.worker
                or (job.workspace, job.generation) != (execution.workspace, execution.generation)
                or MergeStore(tx).shared(flow.repo, d.branch, d.attempt_id)):
            raise _reject("inactive or ambiguous merge assignment")
        if not (job.payload or {}).get("coding"):
            raise _reject("coding assignment not frozen")
        task = JobStore.frozen_coding(job)
        if (d.state == DeliveryState.OPEN) != (d.pr_number is not None):
            raise _reject("invalid delivery state")
        if (task.flow_id, task.repo, task.branch, task.attempt_id, task.pr_number) != (
                flow.id, flow.repo, d.branch, d.attempt_id, d.pr_number):
            raise _reject("delivery changed")
        return Scope(flow.installation_id, flow.repo, d)

    def _check(self, expected: Scope | None = None) -> Scope:
        with self.db.read_snapshot() as tx:
            scope = self._scope(tx)
            if expected and scope != expected:
                raise _reject("assignment changed")
            return scope

    def _claim(self, scope: Scope, write: MergeWrite) -> bool:
        with self.db.transaction() as tx:
            tx.lock_workflow(scope.delivery.flow_id)
            tx.lock_job(self.call.arguments.job_id)
            if not MergeStore(tx).claim(write):
                return False
            if self._scope(tx) != scope:
                raise _reject("assignment changed")
            return True

    async def execute(self) -> MergeReply:
        scope = await asyncio.to_thread(self._check)
        repo = Repository(self.tools.github.installation(scope.installation), scope.repo)
        d = scope.delivery
        if d.state == DeliveryState.OPEN:
            own = await PullRequest(repo, d.required_pr_number).refetch()
            if (own.number != d.pr_number or own.state != "open" or own.merged or own.repo != scope.repo
                    or own.head_repository != scope.repo or own.head_branch != d.branch):
                raise _reject("delivery no longer open")
        query = self.call.query
        result: MergeReply
        if isinstance(query, GetFlowInfo):
            result = await self._info(scope, repo, query.flow_id)
        else:
            result = await self._merge(scope, repo, query)
        await asyncio.to_thread(self._check, scope)
        if self.stopping(self.call.arguments.job_id):
            raise _reject("assignment stopping")
        return result

    def _source(self, scope: Scope, flow_id: int) -> FlowDelivery | None:
        with self.db.read_snapshot() as tx:
            flow = FlowStore(tx).get_flow(flow_id)
            if (not flow or flow.history_only or flow.repo != scope.repo
                    or flow.installation_id != scope.installation):
                raise _reject("Flow unavailable")
            return AttemptStore(tx).get_delivery(flow_id)

    async def _info(self, scope: Scope, repo: Repository, flow_id: int) -> FlowInfo:
        source = await asyncio.to_thread(self._source, scope, flow_id)
        info = FlowInfo(
            flow_id=flow_id, repo=scope.repo, branch=source.branch if source else None,
            base_branch=source.base_branch if source else None, pr_number=source.pr_number if source else None,
        )
        if not source or not source.pr_number:
            info.reason = "no_pull_request"
            return info
        remote = await _read(repo, scope.delivery.branch, source.pr_number)
        if source != await asyncio.to_thread(self._source, scope, flow_id):
            raise _reject("Flow delivery changed")
        pr = remote.pr
        if not pr or pr.head_ref != source.branch:
            info.reason = "source_changed_or_unavailable"
            return info
        info.base_branch, info.head_sha, info.base_sha = pr.base_ref, pr.head_sha, pr.base_sha
        info.checks = pr.checks
        info.reason = _blocked(scope.delivery, remote)
        if info.reason is None and (
            await asyncio.to_thread(self.store.get, remote.repo_id, pr.number) is not None
        ):
            info.reason = "merge_pending"
        info.can_merge = info.reason is None
        return info

    async def _merge(self, scope: Scope, repo: Repository, query: MergePR) -> MergeOutcome:
        d = scope.delivery
        number, head = query.pr_number, query.expected_head_sha
        if number == d.pr_number:
            raise _reject("cannot merge own delivery")
        remote = await _read(repo, d.branch, number)
        result = MergeOutcome(state="blocked", pr_number=number, base_ref=d.branch,
                              base_sha=remote.target_sha, head_sha=head)
        prior = await asyncio.to_thread(self.store.get, remote.repo_id, number)
        if prior:
            if (prior.attempt_id, prior.base_ref, prior.head_sha) != (d.attempt_id, d.branch, head):
                result.reason = "other_merge_pending"
                return result
            return await _verify(repo, prior, remote)

        pr = remote.pr
        if not pr or pr.head_sha != head or pr.base_ref != d.branch:
            result.state, result.reason = "stale", "review_changed"
            return result
        write = MergeWrite(remote.repo_id, number, self.call.message_id, d.attempt_id,
                           pr.node_id, d.branch, pr.base_sha, head)
        if pr.state == "MERGED":
            return await _verify(repo, write, remote)
        result.reason = _blocked(d, remote)
        if result.reason or not remote.method:
            return result
        if not await asyncio.to_thread(self._claim, scope, write):
            result.state, result.reason = "unknown", "check_existing_request"
            return result
        if self.stopping(self.call.arguments.job_id):
            await asyncio.to_thread(self.store.rejected, write.request_id)
            raise _reject("assignment stopping")
        try:
            sha = await merges.merge(repo, number, head, remote.method)
        except GitHubError as exc:
            if exc.definitely_rejected:
                await asyncio.to_thread(self.store.rejected, write.request_id)
                result.state = "stale" if exc.status_code == 409 else "blocked"
                result.reason = str(exc)
                return result
        else:
            await asyncio.to_thread(self.store.response, write.request_id, sha)
            write = replace(write, response_sha=sha)
        try:
            return await _verify(repo, write, await _read(repo, d.branch, number))
        except GitHubError:
            result.state, result.reason = "unknown", "verification_unavailable"
            return result
