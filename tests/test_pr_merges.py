"""Exercise the Controller with real assignment fences and simulated GitHub reads/writes."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.contracts.protocol.common import ExecutionIdentity, call_header
from app.contracts.protocol.tools import (
    InspectMergeCandidate,
    ListMergeCandidates,
    MergeCall,
    MergePR,
)
from app.controler.workers.flow.merges import MergeService
from app.controler.workers.flow.service import FlowToolRejected
from app.domain.models import DeliveryState
from app.github import GitHubError, GitHubErrorKind, Installation, Repository
from app.persistence.flows import AttemptStore

B, H, M = "b"*40, "a"*40, "c"*40


def github_pr(name, branch, base, head):
    repo = {"mergeCommitAllowed": True, "id": "repo", "nameWithOwner": name, "isArchived": False,
            "defaultBranchRef": {"name": "main"}, "destination": {"name": branch, "target": {"oid": base}}}
    node = {"number": 31, "id": "pr", "title": "CSV", "url": "url", "state": "OPEN", "isDraft": False,
            "headRepository": {"id": "repo", "nameWithOwner": name}, "baseRefName": branch,
            "headRefName": "fix/csv", "headRefOid": head, "baseRefOid": base, "mergeable": "MERGEABLE",
            "mergeStateStatus": "CLEAN", "headRef": {"target": {"oid": head, "statusCheckRollup": {"state": "SUCCESS"}}},
            "mergedAt": None, "mergeCommit": None}
    repo["pullRequest"] = node
    repo["pullRequests"] = {"nodes": [node, node | {"headRepository": None}, node | {"baseRefName": "main"}],
                            "pageInfo": {"hasNextPage": True, "endCursor": "next"}}

    return repo, node


@pytest.fixture
async def incoming(store, prepared_initial, monkeypatch):
    flow, subject, _, request, _ = prepared_initial
    d = store.attempts.get_delivery(flow.id)
    d.state = DeliveryState.NONE
    d.head_sha = None
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        AttemptStore(tx.database).update_delivery(d)
    repo, node = github_pr(flow.repo, d.branch, B, H)

    def merged():
        node.update(state="MERGED", mergedAt="2026-12-18T10:00:00Z", mergeCommit={"oid": M}, headRef=None)
        repo["destination"]["target"]["oid"] = M

    async def write(*args, **kwargs):
        merged()
        return SimpleNamespace(raw_response=SimpleNamespace(
            status_code=200, headers={}, json=lambda: {"merged": True, "sha": M},
        ))

    put = AsyncMock(side_effect=write)
    read = AsyncMock(return_value={"repository": repo})
    client = SimpleNamespace(async_graphql=read, rest=SimpleNamespace(pulls=SimpleNamespace(async_merge=put)))
    def get_client(self, *, auto_retry):
        assert not auto_retry
        return client
    monkeypatch.setattr(Installation, "_client", get_client)
    monkeypatch.setattr(Repository, "compare_commits", AsyncMock(return_value=True))

    async def call(query, *, epoch="epoch"):
        identity = ExecutionIdentity(job_id=request.arguments.job_id, assignment_token="token")
        item = MergeCall(**call_header(), method="flow.merge_pr", arguments=identity, query=query)
        return await MergeService(subject.tools, item, "worker-a", epoch, lambda _: False).execute()

    inspect = InspectMergeCandidate(number=31)
    detail = await call(inspect)
    query = MergePR(number=31, snapshot=detail.snapshot, expected_base_sha=B, expected_head_sha=H)
    return SimpleNamespace(call=call, query=query, detail=detail, inspect=inspect, d=d, node=node,
                           flow=flow, repo=repo, put=put, read=read, merged=merged, write=write)


async def test_review_and_merge_once(incoming):
    f = incoming
    page = await f.call(ListMergeCandidates())
    assert page.next_cursor == "next" and [p.number for p in page.items] == [31]
    assert not page.items[0].snapshot
    assert (f.detail.base_ref, f.detail.head_sha, f.detail.checks) == (f.d.branch, H, "SUCCESS")
    result = await f.call(f.query)
    assert (result.state, result.merge_sha, result.target_sha) == ("merged", M, M)
    assert await f.call(f.query) == result
    assert (await f.call(f.inspect)).outcome == result
    f.put.assert_awaited_once_with("owner", "repo", 31, sha=H, merge_method="merge")


@pytest.mark.parametrize("change", ["head", "base", "owner", "deleted", "draft", "ci", "main", "conflict"])
async def test_preflight_denies_changed_pr(incoming, change):
    f = incoming
    match change:
        case "head":
            f.node["headRefOid"] = M
        case "base":
            f.node["baseRefName"] = f.d.branch.upper()
        case "owner":
            f.node["headRepository"]["id"] = "fork"
        case "deleted":
            f.repo["destination"] = None
            f.node["baseRefName"] = "main"
        case "draft":
            f.node["isDraft"] = True
        case "ci":
            f.node["headRef"]["target"]["statusCheckRollup"]["state"] = "PENDING"
        case "main":
            f.repo["defaultBranchRef"]["name"] = f.d.branch
        case "conflict":
            f.node["mergeable"] = "CONFLICTING"
    assert (await f.call(f.query)).state in {"stale", "blocked"}
    f.put.assert_not_called()


async def test_snapshot_and_live_fences(incoming, store):
    f = incoming
    with pytest.raises(ValidationError):
        MergePR.model_validate(f.query.model_dump() | {"branch": "main"})
    with pytest.raises(FlowToolRejected):
        await f.call(f.query.model_copy(update={"number": 32}))
    with pytest.raises(FlowToolRejected):
        await f.call(f.query, epoch="old")

    async def cancel(*args):
        with store.transaction() as tx:
            tx.lock_workflow(f.flow.id)
            tx.stops.request(f.flow.id)
        return {"repository": f.repo}
    f.read.side_effect = cancel
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    f.put.assert_not_called()


async def test_unknown_merge_fences_other_snapshots_until_observed(incoming):
    f = incoming
    other = f.query.model_copy(update={"snapshot": (await f.call(f.inspect)).snapshot})
    f.put.side_effect = GitHubError(GitHubErrorKind.TRANSIENT, "merge")
    results = await asyncio.gather(f.call(f.query), f.call(other))
    assert {r.state for r in results} == {"unknown"}
    assert (await f.call(other)).state == "unknown"
    f.merged()
    assert (await f.call(f.query)).state == "already_merged"
    f.put.assert_awaited_once()


async def test_retarget_while_sending_is_not_a_verified_success(incoming):
    f = incoming
    async def retarget(*args, **kwargs):
        f.node["baseRefName"] = "main"
        return await f.write()
    f.put.side_effect = retarget
    result = await f.call(f.query)
    assert (result.state, result.reason, result.observed_base_ref) == ("unknown", "target_mismatch", "main")
    assert (await f.call(f.query)).state == "unknown"
    f.put.assert_awaited_once()


@pytest.mark.parametrize("status, expected", [(405, "blocked"), (409, "stale")])
async def test_github_rejection_requires_another_review(incoming, status, expected):
    f = incoming
    f.put.side_effect = GitHubError(GitHubErrorKind.CONFLICT, "merge", status_code=status, request_rejected=True)
    assert (await f.call(f.query)).state == expected
    assert (await f.call(f.query)).state == expected
    f.put.assert_awaited_once()
    assert (await f.call(f.inspect)).snapshot != f.query.snapshot


@pytest.mark.parametrize("cause", ["lease", "shared", "snapshot"])
async def test_stale_or_ambiguous_authorization(incoming, store, cause):
    f = incoming
    if cause == "lease":
        store.database.exec("UPDATE jobs SET lease_expires_at=now()-interval '1 day' WHERE flow_id=%s", (f.flow.id,))
    elif cause == "shared":
        other = store.flows.create_flow(f.flow.repo, 333, 42)
        store.attempts.bind_delivery(other.required_attempt_id, f.d.branch, base_branch="trunk")
    else:
        store.database.exec("UPDATE pr_merges SET created_at=now()-interval '1 day'")
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    f.put.assert_not_called()


async def test_delivery_cannot_drop_an_incoming_merge(incoming, store):
    from app.controler.workflow.revisions import verify_incoming_merges

    f = incoming
    assert (await f.call(f.query)).state == "merged"
    repo = AsyncMock()
    repo.compare_commits.return_value = False
    assert await verify_incoming_merges(store.database, repo, f.d.attempt_id, B)
    assert not await verify_incoming_merges(store.database, repo, f.d.attempt_id, M)
    repo.compare_commits.assert_awaited_once_with(M, B)


@pytest.mark.parametrize("purpose", ["answer", "code"])
async def test_existing_pr_assignment_scope(store, completed_open_initial, purpose, monkeypatch):
    from app.contracts.protocol.execution import CodingTask
    from app.domain.models import JobKind
    from app.github import PullRequest, merges
    from tests.flow_fixtures import enqueue_job

    flow, subject, _, _, _ = completed_open_initial
    d = store.attempts.get_delivery(flow.id)
    job = enqueue_job(store, flow.id, JobKind.CODING, {"pr_number": 17, "purpose": purpose})
    assert store.assignments.assign_job("worker-a", "revision", "epoch").id == job.id
    store.jobs.freeze_coding(job, CodingTask(
        flow_id=flow.id, repo=flow.repo, attempt_id=d.attempt_id, branch=d.branch, pr_number=17,
        issue_number=None, purpose=purpose, task_content="Review incoming PR",
    ))
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-a", "revision", "epoch")
    own = PullRequest(number=17, state="open", merged=False, repo=flow.repo, head_repository=flow.repo, head_branch=d.branch)
    monkeypatch.setattr(PullRequest, "refetch", AsyncMock(return_value=own))
    read = AsyncMock(return_value=merges.Destination(
        method="merge", repo_id="repo", target_sha=B, default="main", pulls=[], next_cursor=None,
    ))
    monkeypatch.setattr(merges, "incoming", read)
    item = MergeCall(**call_header(), method="flow.merge_pr", query=ListMergeCandidates(),
                     arguments=ExecutionIdentity(job_id=job.id, assignment_token="revision"))
    service = MergeService(subject.tools, item, "worker-a", "epoch", lambda _: False)
    if purpose == "answer":
        with pytest.raises(FlowToolRejected):
            await service.execute()
        read.assert_not_called()
    else:
        assert (await service.execute()).items == []
        read.assert_awaited_once()


async def test_already_merged_without_a_write(incoming):
    f = incoming
    f.merged()
    assert (await f.call(f.query)).state == "already_merged"
    assert (await f.call(f.inspect)).outcome.merge_sha == M
    f.put.assert_not_called()


async def test_response_sha_must_match_merged_pr(incoming):
    f = incoming

    async def contradictory(*args, **kwargs):
        response = await f.write()
        f.node["mergeCommit"]["oid"] = H
        return response

    f.put.side_effect = contradictory
    assert (await f.call(f.query)).state == "unknown"
    assert (await f.call(f.query)).state == "unknown"
    f.put.assert_awaited_once()


def test_existing_database_adds_merge_storage_once(store):
    db = store.database
    db.exec("DROP TABLE pr_merges")
    db.init_db()
    db.init_db()
    assert db.scalar("SELECT count(*) FROM pr_merges") == 0


async def test_stop_during_write_preserves_evidence_without_returning_authority(incoming, store):
    f = incoming

    async def stop(*args, **kwargs):
        with store.transaction() as tx:
            tx.lock_workflow(f.flow.id)
            tx.stops.request(f.flow.id)
        return await f.write()

    f.put.side_effect = stop
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    assert store.database.scalar("SELECT state FROM pr_merges WHERE snapshot=%s", (f.query.snapshot,)) == "verified"
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    f.put.assert_awaited_once()
