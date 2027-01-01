"""Exercise the Controller with real assignment fences and simulated GitHub reads/writes."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.contracts.protocol.common import ExecutionIdentity, call_header
from app.contracts.protocol.tools import (
    FlowInfoCall,
    GetFlowInfo,
    MergeCall,
    MergePR,
)
from app.controler.workers.flow.info import get_flow_info
from app.controler.workers.flow.merges import MergeService
from app.controler.workers.flow.service import FlowToolRejected
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import DeliveryState
from app.github import GitHubError, GitHubErrorKind, Installation, Repository
from app.persistence.flows import AttemptStore
from tests.flow_fixtures import request_stop

B, H, M, T = "b"*40, "a"*40, "c"*40, "d"*40


def github_pr(name, branch, base, head):
    repo = {"mergeCommitAllowed": True, "id": "repo", "nameWithOwner": name, "isArchived": False,
            "defaultBranchRef": {"name": "main"}, "destination": {"name": branch, "target": {"oid": base}}}
    node = {"number": 31, "id": "pr", "title": "CSV", "url": "url", "state": "OPEN", "isDraft": False,
            "headRepository": {"id": "repo", "nameWithOwner": name}, "baseRefName": branch,
            "headRefName": "fix/csv", "headRefOid": head, "baseRefOid": base, "mergeable": "MERGEABLE",
            "mergeStateStatus": "CLEAN", "headRef": {"target": {"oid": head, "statusCheckRollup": {"state": "SUCCESS"}}},
            "mergedAt": None, "mergeCommit": None}
    repo["pullRequest"] = node
    return repo, node


def source_flow(store, flow, branch):
    other = store.flows.create_flow(flow.repo, 333, flow.installation_id)
    source = store.attempts.bind_delivery(other.required_attempt_id, "fix/csv", base_branch=branch)
    source.state, source.pr_number = DeliveryState.OPEN, 31
    store.attempts.update_delivery(source)
    return other.id


@pytest.fixture
async def incoming(store, prepared_initial, monkeypatch):
    flow, subject, _, request, _ = prepared_initial
    d = store.attempts.get_delivery(flow.id)
    d.state = DeliveryState.NONE
    d.head_sha = None
    with store.transaction() as tx:
        tx.database.lock_workflow(flow.id)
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
        if isinstance(query, GetFlowInfo):
            lookup = FlowInfoCall(**call_header(), method="flow.get_flow_info", arguments=identity, query=query)
            return await get_flow_info(subject.tools, lookup, "worker-a", epoch)
        item = MergeCall(**call_header(), method="flow.merge_pr", arguments=identity, query=query)
        return await MergeService(subject.tools, item, "worker-a", epoch, lambda _: False).execute()

    query = MergePR(pr_number=31, expected_head_sha=H)
    return SimpleNamespace(call=call, query=query, d=d, node=node, flow=flow, repo=repo,
                           put=put, read=read, merged=merged, write=write)


async def test_flow_info_is_advisory_and_same_repository_only(incoming, store):
    f = incoming
    own = await f.call(GetFlowInfo(flow_id=f.flow.id))
    assert own.branch == f.d.branch and not own.can_merge and own.reason == "no_pull_request"
    for repo, installation in [("owner/other", 42), (f.flow.repo, 43)]:
        foreign = store.flows.create_flow(repo, None, installation, task_content="other")
        with pytest.raises(FlowToolRejected):
            await f.call(GetFlowInfo(flow_id=foreign.id))
    f.read.assert_not_called()
    query = GetFlowInfo(flow_id=source_flow(store, f.flow, f.d.branch))
    # A sibling landed after GitHub recorded the PR base. The reviewed head is unchanged.
    f.repo["destination"]["target"]["oid"] = T
    info = await f.call(query)
    assert (info.repo, info.branch, info.base_branch) == (f.flow.repo, "fix/csv", f.d.branch)
    assert info.can_merge and (info.pr_number, info.head_sha, info.base_sha, info.checks) == (31, H, B, "SUCCESS")
    f.node["baseRefName"] = "main"
    assert not (await f.call(query)).can_merge
    assert (await f.call(f.query)).state == "stale"
    assert not store.database.exists("SELECT 1 FROM pr_merge_writes")
    f.put.assert_not_called()


async def test_merge_once_without_source_flow_or_snapshot(incoming):
    f = incoming
    result = await f.call(f.query)
    assert (result.state, result.merge_sha, result.target_sha) == ("merged", M, M)
    assert await f.call(f.query) == result
    f.put.assert_awaited_once_with("owner", "repo", 31, sha=H, merge_method="merge")


@pytest.mark.parametrize("preserved", [True, False])
async def test_merge_verifies_preflight_tip_even_on_retry(incoming, monkeypatch, preserved):
    # A sibling landed before preflight. A rewrite dropping it must fail even if B survives.
    f = incoming
    f.repo["destination"]["target"]["oid"] = T
    compare = AsyncMock(side_effect=lambda base, head: (base, head) != (T, M) or preserved)
    monkeypatch.setattr(Repository, "compare_commits", compare)
    result = await f.call(f.query)
    assert (result.state, result.base_sha) == ("merged" if preserved else "unknown", T)
    compare.assert_awaited_once_with(T, M)

    # Another commit can land after the PUT, before a retry verifies the original write.
    f.repo["destination"]["target"]["oid"] = "e" * 40
    again = await f.call(f.query)
    assert (again.state, again.base_sha) == (result.state, T)
    compare.assert_any_await(M, again.target_sha)
    compare.assert_awaited_with(T, M)
    f.put.assert_awaited_once()


@pytest.mark.parametrize("change", ["head", "base", "owner", "deleted", "self", "draft", "ci", "main", "conflict"])
async def test_preflight_denies_changed_pr(incoming, change):
    f = incoming
    match change:
        case "head":
            f.node["headRefOid"] = M
            f.node["headRef"]["target"]["oid"] = M
        case "base":
            f.node["baseRefName"] = f.d.branch.upper()
        case "owner":
            f.node["headRepository"]["id"] = "fork"
        case "deleted":
            f.repo["destination"] = None
        case "self":
            f.node["headRefName"] = f.d.branch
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


async def test_merge_arguments_and_live_fences(incoming, store):
    f = incoming
    with pytest.raises(ValidationError):
        MergePR.model_validate(f.query.model_dump() | {"branch": "main"})
    with pytest.raises(ValidationError):
        MergePR(pr_number=31, expected_head_sha=H[:7])
    with pytest.raises(FlowToolRejected):
        await f.call(f.query, epoch="old")

    async def cancel(*args):
        request_stop(store, f.flow.id)
        return {"repository": f.repo}
    f.read.side_effect = cancel
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    f.put.assert_not_called()


async def test_unknown_merge_fences_concurrent_calls_and_new_requests(incoming, store):
    f = incoming
    info = GetFlowInfo(flow_id=source_flow(store, f.flow, f.d.branch))
    f.put.side_effect = GitHubError(GitHubErrorKind.TRANSIENT, "merge")
    results = await asyncio.gather(f.call(f.query), f.call(f.query))
    assert {r.state for r in results} == {"unknown"}
    f.put.assert_awaited_once()
    assert (await f.call(info)).reason == "merge_pending"
    assert (await f.call(f.query)).state == "unknown"
    assert (await f.call(MergePR(pr_number=31, expected_head_sha=M))).state == "blocked"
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
    again = await f.call(f.query)
    assert again.state == "unknown" and again.reason == "target_mismatch"
    f.put.assert_awaited_once()


@pytest.mark.parametrize("status, expected", [(405, "blocked"), (409, "stale")])
async def test_explicit_rejection_releases_only_this_write(incoming, status, expected):
    f = incoming
    f.put.side_effect = GitHubError(GitHubErrorKind.CONFLICT, "merge", status_code=status, request_rejected=True)
    assert (await f.call(f.query)).state == expected
    f.put.assert_awaited_once()
    f.put.side_effect = f.write
    assert (await f.call(f.query)).state == "merged"


@pytest.mark.parametrize("cause", ["lease", "generation"])
async def test_stale_workspace_blocks_lookup_and_merge(incoming, store, cause):
    f = incoming
    if cause == "lease":
        store.database.exec("UPDATE jobs SET lease_expires_at=now()-interval '1 day' WHERE flow_id=%s", (f.flow.id,))
    else:
        store.database.exec("UPDATE flow_executions SET generation=generation+1 WHERE flow_id=%s", (f.flow.id,))
    for query in (GetFlowInfo(flow_id=f.flow.id), f.query):
        with pytest.raises(FlowToolRejected, match="inactive coding workspace"):
            await f.call(query)
    f.read.assert_not_called()
    f.put.assert_not_called()


@pytest.mark.parametrize("purpose", ["answer", "code"])
async def test_existing_pr_assignment_scope(store, completed_open_initial, purpose, monkeypatch):
    from app.contracts.protocol.execution import CodingTask
    from app.domain.models import JobKind
    from app.github import PullRequest, merges
    from tests.flow_fixtures import enqueue_job

    flow, subject, _, _, _ = completed_open_initial
    d = store.attempts.get_delivery(flow.id)
    job = enqueue_job(store, flow.id, JobKind.CODING, {"pr_number": 17, "purpose": purpose})
    assert JobSchedulingService(store.database).assign_job("worker-a", "revision", "epoch").id == job.id
    store.jobs.freeze_coding(job, CodingTask(
        flow_id=flow.id, repo=flow.repo, attempt_id=d.attempt_id, branch=d.branch, pr_number=17,
        issue_number=None, purpose=purpose, task_content="Review incoming PR",
    ))
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-a", "revision", "epoch")
    own = PullRequest(number=17, state="open", merged=False, repo=flow.repo, head_repository=flow.repo, head_branch=d.branch)
    monkeypatch.setattr(PullRequest, "refetch", AsyncMock(return_value=own))
    read = AsyncMock(return_value=merges.Destination(
        method="merge", repo_id="repo", target_sha=B, default="main", pr=None,
    ))
    monkeypatch.setattr(merges, "incoming", read)
    item = MergeCall(**call_header(), method="flow.merge_pr", query=MergePR(pr_number=31, expected_head_sha=H),
                     arguments=ExecutionIdentity(job_id=job.id, assignment_token="revision"))
    service = MergeService(subject.tools, item, "worker-a", "epoch", lambda _: False)
    if purpose == "answer":
        with pytest.raises(FlowToolRejected):
            await service.execute()
        read.assert_not_called()
    else:
        assert (await service.execute()).state == "stale"
        read.assert_awaited_once()


@pytest.mark.parametrize("missing", [None, (B, M), (M, T)])
async def test_external_merge_never_reserves_a_write(incoming, store, monkeypatch, missing):
    # Rewritten destination history can make an external merge unverifiable indefinitely.
    f = incoming
    f.merged()
    f.repo["destination"]["target"]["oid"] = T
    history = {(B, M), (M, T)} - {missing}
    compare = AsyncMock(side_effect=lambda base, head: (base, head) in history)
    monkeypatch.setattr(Repository, "compare_commits", compare)
    assert (await f.call(f.query)).state == ("unknown" if missing else "already_merged")
    assert not store.database.exists("SELECT 1 FROM pr_merge_writes")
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


@pytest.mark.parametrize("legacy", [True, False])
@pytest.mark.isolated_schema
async def test_existing_database_adds_merge_storage_once(incoming, store, legacy):
    db = store.database
    db.exec("DROP TABLE pr_merge_writes")
    if legacy:
        db.exec("CREATE TABLE pr_merges AS SELECT 'repo' AS repo_id,31 AS number,'request' AS request_id,"
                "%s::bigint AS attempt_id,'pr' AS node_id,%s::text AS base_ref,%s::text AS base_sha,"
                "%s::text AS head_sha,NULL::text AS response_sha,'sending' AS state",
                (incoming.d.attempt_id, incoming.d.branch, B, H))
    db.init_db()
    db.init_db()
    assert (await incoming.call(incoming.query)).state == ("unknown" if legacy else "merged")
    assert incoming.put.await_count == (0 if legacy else 1)


async def test_stop_during_write_preserves_evidence_without_returning_authority(incoming, store):
    f = incoming

    async def stop(*args, **kwargs):
        request_stop(store, f.flow.id)
        return await f.write()

    f.put.side_effect = stop
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    assert store.database.scalar("SELECT response_sha FROM pr_merge_writes") == M
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    f.put.assert_awaited_once()


async def test_flow_info_without_merge_authority(incoming, store):
    # An ambiguous destination disables writes but does not hide the source Flow.
    f = incoming
    query = GetFlowInfo(flow_id=source_flow(store, f.flow, f.d.branch))
    other = store.flows.create_flow(f.flow.repo, 444, f.flow.installation_id)
    store.attempts.bind_delivery(other.required_attempt_id, f.d.branch, base_branch="trunk")
    info = await f.call(query)
    assert info.branch == "fix/csv" and info.pr_number == 31 and info.head_sha == H
    assert not info.can_merge and info.reason
    with pytest.raises(FlowToolRejected):
        await f.call(f.query)
    with pytest.raises(FlowToolRejected):
        await f.call(query, epoch="old")
    f.put.assert_not_called()
