"""Authorize incoming PRs by the calling Attempt's live delivery branch."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, replace

from app.contracts.protocol.tools import (
    FlowToolErrorKind,
    MergeCall,
    MergeOutcome,
    MergePR,
)
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import DeliveryState, Flow, FlowDelivery, Job
from app.domain.vcs import is_commit_sha
from app.github import GitHubError, GitHubErrorKind, PullRequest, Repository, merges
from app.github.merges import Destination
from app.persistence.database import Database
from app.persistence.flows import AttemptStore
from app.persistence.jobs import JobStore
from app.persistence.merges import MergeStore, MergeWrite


@dataclass(frozen=True)
class Scope:
    installation: int
    repo: str
    delivery: FlowDelivery


def _reject(reason: str) -> FlowToolRejected:
    return FlowToolRejected(FlowToolErrorKind.CONFLICT, reason)


def merge_destination(tx: Database, flow: Flow, job: Job) -> FlowDelivery | None:
    """Missing or ambiguous write authority must not prevent a same-repository lookup."""
    d = AttemptStore(tx).get_current_attempt(flow).delivery
    if (not d or not d.base_branch or not d.branch or d.state not in {DeliveryState.NONE, DeliveryState.OPEN}
            or (d.state == DeliveryState.OPEN) != (d.pr_number is not None)
            or MergeStore(tx).shared(flow.repo, d.branch, d.attempt_id)):
        return None
    task = JobStore.frozen_coding(job)
    if (task.flow_id, task.repo, task.branch, task.attempt_id, task.pr_number) != (
            flow.id, flow.repo, d.branch, d.attempt_id, d.pr_number):
        return None
    return d


async def delivery_open(repo: Repository, d: FlowDelivery) -> bool:
    if d.state != DeliveryState.OPEN:
        return True
    own = await PullRequest(repo, d.required_pr_number).refetch()
    return (own.number == d.pr_number and own.state == "open" and not own.merged and own.repo == repo.full_name
            and own.head_repository == repo.full_name and own.head_branch == d.branch)


async def read_pr(repo: Repository, branch: str, number: int) -> Destination:
    """Validate commit IDs before using GitHub observations in the tool protocol."""
    remote = await merges.incoming(repo, branch, number)
    pr = remote.pr
    if (remote.target_sha is not None and not is_commit_sha(remote.target_sha)
            or pr and (not is_commit_sha(pr.head_sha) or not is_commit_sha(pr.base_sha)
                       or pr.merge_sha is not None and not is_commit_sha(pr.merge_sha))):
        raise GitHubError(GitHubErrorKind.UNEXPECTED_RESPONSE, "incoming_pull_requests")
    return remote


def merge_blocker(d: FlowDelivery, remote: Destination) -> str | None:
    """Shared eligibility for informational reads and the independent write preflight."""
    pr = remote.pr
    if (not pr or not remote.targets(d.branch) or pr.number == d.pr_number
            or not remote.default or remote.default == d.branch):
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
            or not sha or not tip or not remote.targets(write.base_ref)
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
        flow, job, installation = self.tools.require_coding_workspace(tx, self.call, self.worker, self.epoch)
        d = merge_destination(tx, flow, job)
        if not d:
            raise _reject("inactive or ambiguous merge assignment")
        return Scope(installation, flow.repo, d)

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

    async def execute(self) -> MergeOutcome:
        scope = await asyncio.to_thread(self._check)
        repo = Repository(self.tools.github.installation(scope.installation), scope.repo)
        if not await delivery_open(repo, scope.delivery):
            raise _reject("delivery no longer open")
        result = await self._merge(scope, repo, self.call.query)
        await asyncio.to_thread(self._check, scope)
        if self.stopping(self.call.arguments.job_id):
            raise _reject("assignment stopping")
        return result

    async def _merge(self, scope: Scope, repo: Repository, query: MergePR) -> MergeOutcome:
        d = scope.delivery
        number, head = query.pr_number, query.expected_head_sha
        if number == d.pr_number:
            raise _reject("cannot merge own delivery")
        remote = await read_pr(repo, d.branch, number)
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
        # An external merge predates this read. Its current tip may already descend from the merge.
        base = pr.base_sha if pr.state == "MERGED" else remote.target_sha
        if not base:
            result.reason = "outside_scope_or_changed_refs"
            return result
        write = MergeWrite(remote.repo_id, number, self.call.message_id, d.attempt_id,
                           pr.node_id, d.branch, base, head)
        if pr.state == "MERGED":
            return await _verify(repo, write, remote)
        result.reason = merge_blocker(d, remote)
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
            return await _verify(repo, write, await read_pr(repo, d.branch, number))
        except GitHubError:
            result.state, result.reason = "unknown", "verification_unavailable"
            return result
