"""Authorize incoming PRs by the calling Attempt's live delivery branch."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256

from app.contracts.protocol.tools import (
    FlowToolErrorKind,
    ListMergeCandidates,
    MergeCall,
    MergeCandidate,
    MergeOutcome,
    MergePage,
    MergePR,
    MergeReply,
    MergeState,
)
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import DeliveryState, FlowDelivery
from app.domain.vcs import is_commit_sha
from app.github import GitHubError, PullRequest, Repository, merges
from app.github.merges import Destination, IncomingPR
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.merges import REVIEW_WINDOW, MergeRecord, MergeStore


@dataclass(frozen=True)
class Scope:
    installation: int
    repo: str
    delivery: FlowDelivery
    assignment: str


def _reject(reason: str) -> FlowToolRejected:
    return FlowToolRejected(FlowToolErrorKind.CONFLICT, reason)


def _candidate(repo: str, pr: IncomingPR) -> MergeCandidate:
    return MergeCandidate(
        repo=repo, number=pr.number, title=pr.title, url=pr.url, base_ref=pr.base_ref,
        base_sha=pr.base_sha, head_ref=pr.head_ref, head_sha=pr.head_sha, draft=pr.draft,
        checks=pr.checks, mergeability=pr.mergeability,
    )


def _eligible(scope: Scope, remote: Destination, pr: IncomingPR) -> bool:
    d = scope.delivery
    return (bool(remote.default) and remote.default != d.branch and d.branch == pr.base_ref
            and pr.number != d.pr_number and bool(pr.head_ref) and pr.head_ref != d.branch
            and is_commit_sha(remote.target_sha) and is_commit_sha(pr.base_sha)
            and is_commit_sha(pr.head_sha) and pr.repo_id == remote.repo_id)


def _outcome(record: MergeRecord, state: MergeState, reason: str | None = None,
             *, sha: str | None = None, tip: str | None = None, observed: str | None = None) -> MergeOutcome:
    return MergeOutcome(
        number=record.number, base_ref=record.base_ref, base_sha=record.base_sha,
        head_sha=record.head_sha, state=state, reason=reason, merge_sha=sha, target_sha=tip, observed_base_ref=observed,
    )


async def _verify(repo: Repository, record: MergeRecord, remote: Destination) -> MergeOutcome:
    """A successful HTTP response or a test merge SHA alone never proves inclusion."""
    pr = next((item for item in remote.pulls if item.number == record.number), None)
    tip = remote.target_sha
    if not pr or pr.node_id != record.node_id or pr.repo_id != record.repo_id:
        return _outcome(record, "unknown", "identity_unverified")
    if pr.base_ref != record.base_ref or not remote.default or remote.default == record.base_ref:
        return _outcome(record, "unknown", "target_mismatch", observed=pr.base_ref,
                        sha=pr.merge_sha, tip=tip)
    sha = pr.merge_sha
    if (pr.state != "MERGED" or not pr.merged_at or pr.head_sha != record.head_sha
            or pr.head_ref != record.head_ref or not sha or not is_commit_sha(sha)
            or (record.response_sha is not None and record.response_sha != sha)
            or not tip or not is_commit_sha(tip)
            or (tip != sha and not await repo.compare_commits(sha, tip))
            or (record.base_sha != sha and not await repo.compare_commits(record.base_sha, sha))):
        return _outcome(record, "unknown", "merge_unverified")
    return _outcome(record, "merged" if record.response_sha else "already_merged", sha=sha, tip=tip)


class MergeService:
    """One invocation, bound to its original session. Only claim() can authorize a PUT."""

    def __init__(self, tools: FlowToolService, call: MergeCall, worker: str, epoch: str,
                 stopping: Callable[[int], bool]) -> None:
        self.tools, self.call = tools, call
        self.worker, self.epoch, self.stopping = worker, epoch, stopping
        self.db = tools.database
        self.store = MergeStore(self.db)

    def _scope(self, tx: Database) -> Scope:
        args = self.call.arguments
        flow = self.tools._require_source(tx, self.call, self.worker, self.epoch)
        job = JobStore(tx).get_job(args.job_id)
        execution = FlowStore(tx).get_flow_execution(flow.id)
        d = AttemptStore(tx).get_current_attempt(flow).delivery
        if (not flow.installation_id or not d or not d.base_branch or not d.branch
                or d.state not in {DeliveryState.NONE, DeliveryState.OPEN}
                or not job or not job.lease_expires_at or job.lease_expires_at <= tx.now()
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
        assignment = sha256(f"{self.worker}\0{self.epoch}\0{args.assignment_token}".encode()).hexdigest()
        return Scope(flow.installation_id, flow.repo, d, assignment)

    def _check(self, expected: Scope | None = None) -> Scope:
        with self.db.read_snapshot() as tx:
            scope = self._scope(tx)
            if expected and scope != expected:
                raise _reject("assignment changed")
            return scope

    def _claim(self, scope: Scope, record: MergeRecord) -> bool:
        with self.db.transaction() as tx:
            tx.lock_workflow(record.flow_id)
            tx.lock_job(record.job_id)
            if not MergeStore(tx).claim(record, self.call.message_id):
                return False
            if self._scope(tx) != scope or record.created_at + REVIEW_WINDOW <= tx.now():
                raise _reject("assignment or snapshot expired")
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
        if isinstance(query, ListMergeCandidates):
            remote = await merges.incoming(repo, d.branch, cursor=query.cursor)
            result: MergeReply = MergePage(
                items=[_candidate(scope.repo, pr) for pr in remote.pulls
                       if _eligible(scope, remote, pr) and pr.state == "OPEN"
                       and pr.base_sha == remote.target_sha and pr.checks != "UNKNOWN"],
                next_cursor=remote.next_cursor,
            )
        else:
            if query.number == d.pr_number:
                raise _reject("cannot merge own delivery")
            if isinstance(query, MergePR):
                result = await self._merge(scope, repo, query)
            else:
                result = await self._inspect(scope, repo, query.number)
        await asyncio.to_thread(self._check, scope)
        if self.stopping(self.call.arguments.job_id):
            raise _reject("assignment stopping")
        return result

    async def _inspect(self, scope: Scope, repo: Repository, number: int) -> MergeCandidate:
        d = scope.delivery
        remote = await merges.incoming(repo, d.branch, number=number)
        pr = next((p for p in remote.pulls if p.number == number), None)
        if not pr or not _eligible(scope, remote, pr):
            raise _reject("PR outside merge scope")
        candidate = _candidate(scope.repo, pr)
        active = await asyncio.to_thread(self.store.active, pr.repo_id, number)
        if active:
            if (active.attempt_id, active.base_ref, active.installation_id) != (
                    d.attempt_id, d.branch, scope.installation):
                raise _reject("merge pending in another assignment")
            candidate.outcome = await self._recover(repo, active, remote)
        elif pr.state == "OPEN" and pr.checks != "UNKNOWN" and pr.base_sha == remote.target_sha:
            candidate.snapshot = await asyncio.to_thread(
                self.store.prepare, flow_id=d.flow_id, attempt_id=d.attempt_id, job_id=self.call.arguments.job_id,
                assignment=scope.assignment, installation_id=scope.installation, repo=scope.repo,
                repo_id=pr.repo_id, node_id=pr.node_id, number=number, base_ref=d.branch,
                base_sha=pr.base_sha, head_ref=pr.head_ref, head_sha=pr.head_sha,
            )
        else:
            raise _reject("PR closed or refs unavailable")
        return candidate

    async def _merge(self, scope: Scope, repo: Repository, query: MergePR) -> MergeOutcome:
        record = await asyncio.to_thread(self.store.get, query.snapshot)
        d = scope.delivery
        if not record or (
            record.flow_id, record.attempt_id, record.job_id, record.assignment, record.installation_id,
            record.repo, record.base_ref, record.number, record.base_sha, record.head_sha,
        ) != (
            d.flow_id, d.attempt_id, self.call.arguments.job_id, scope.assignment, scope.installation,
            scope.repo, d.branch, query.number, query.expected_base_sha, query.expected_head_sha,
        ):
            raise _reject("invalid review snapshot")
        if record.state == "rejected":
            return MergeOutcome.model_validate(record.outcome)
        active = await asyncio.to_thread(self.store.active, record.repo_id, record.number)
        if active:
            if (active.attempt_id, active.installation_id, active.base_ref, active.head_sha, active.base_sha,
                    active.node_id, active.head_ref) != (
                    record.attempt_id, record.installation_id, record.base_ref, record.head_sha, record.base_sha,
                    record.node_id, record.head_ref):
                return _outcome(record, "blocked", "other_merge_pending")
            return await self._recover(repo, active)
        remote = await merges.incoming(repo, d.branch, number=query.number)
        pr = next((p for p in remote.pulls if p.number == query.number), None)
        if (not pr or not _eligible(scope, remote, pr) or pr.node_id != record.node_id
                or pr.repo_id != record.repo_id or pr.head_sha != record.head_sha or pr.head_ref != record.head_ref):
            return _outcome(record, "stale", "review_changed")
        if pr.state == "MERGED":
            # Preserve an externally merged review as a delivery constraint too.
            if not await asyncio.to_thread(self._claim, scope, record):
                return _outcome(record, "unknown", "check_existing_request")
            return await self._recover(repo, record, remote)
        if remote.target_sha != record.base_sha or pr.base_sha != record.base_sha:
            return _outcome(record, "stale", "base_changed")
        if (not remote.method or pr.state != "OPEN" or pr.draft or pr.checks not in {"NONE", "SUCCESS"}
                or pr.mergeability != "CLEAN"):
            return _outcome(record, "blocked", f"{pr.state} draft={pr.draft} {pr.checks} {pr.mergeability}")
        if not await asyncio.to_thread(self._claim, scope, record):
            return _outcome(record, "unknown", "check_existing_request")
        if self.stopping(record.job_id):
            result = _outcome(record, "blocked", "assignment stopping")
            await asyncio.to_thread(self.store.finish, record.snapshot, result)
            return result
        try:
            sha, request_id = await merges.merge(repo, record.number, record.head_sha, remote.method)
        except GitHubError as exc:
            await asyncio.to_thread(self.store.response, record.snapshot, exc.request_id, None)
            if exc.definitely_rejected:
                result = _outcome(record, "stale" if exc.status_code == 409 else "blocked", str(exc))
                await asyncio.to_thread(self.store.finish, record.snapshot, result)
                return result
        else:
            await asyncio.to_thread(self.store.response, record.snapshot, request_id, sha)
        return await self._recover(repo, record)

    async def _recover(self, repo: Repository, record: MergeRecord,
                       remote: Destination | None = None) -> MergeOutcome:
        """Read only, including after process death between reserving and sending."""
        try:
            remote = remote or await merges.incoming(repo, record.base_ref, number=record.number)
            current = await asyncio.to_thread(self.store.get, record.snapshot)
            assert current is not None
            result = await _verify(repo, current, remote)
        except GitHubError:
            result = _outcome(record, "unknown", "verification_unavailable")
        await asyncio.to_thread(self.store.finish, record.snapshot, result)
        return result
