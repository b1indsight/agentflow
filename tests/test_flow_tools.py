"""Flow tools use the real assignment fences, delivery intent and PostgreSQL ledger."""

from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from githubkit import GitHub as SDK

from app.contracts.protocol.tools import FlowToolErrorKind
from app.controler.workers.flow import FlowToolService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Installation, RemoteRef
from app.github import repositories as repo_api
from app.persistence.console import ConsoleStore
from app.persistence.results import ToolCallStore
from tests.flow_fixtures import enqueue_job
from tests.github import NATIVE_FETCH_REF, github_settings
from tests.test_merge import route_merge
from tests.workspace_fixtures import register_worker


@pytest.fixture
def fresh_tool_request(prepared_initial):
    # Reuse the prepared assignment, but leave this call without a receipt so it
    # must pass the remote-read and transactional preparation boundaries again.
    _, _, _, request, _ = prepared_initial
    return request.model_copy(update={
        "message_id": uuid4().hex,
        "arguments": request.arguments.model_copy(update={"call_id": uuid4().hex}),
    })


def with_arguments(request, **changes):
    arguments = request.arguments.model_copy(update=changes)
    return request.model_copy(update={"arguments": arguments})


async def invoke(subject, request, epoch="epoch"):
    return await subject.tools.execute(request, worker_id="worker-a", connection_epoch=epoch)


@pytest.mark.parametrize("prepared_initial", ["Direct"], indirect=True)
@pytest.mark.parametrize("initial_body", ["\n## Direct result\n\nPreserve trailing whitespace.  \n"])
async def test_direct_open_pr_preserves_body_on_replay(store, prepared_initial, initial_body):
    flow, subject, _, request, result = prepared_initial
    assert flow.issue_number is None
    assert store.attempts.get_delivery(flow.id).body == initial_body
    replay = await invoke(subject, request)
    assert replay.error is None and replay.result == result.delivery_receipt


async def test_open_pr_prepares_and_replays_without_remote_delivery(
    store, prepared_initial, fresh_tool_request,
):
    flow, subject, github, _, result = prepared_initial
    invocation = fresh_tool_request
    retry = invocation.model_copy(update={"message_id": uuid4().hex})
    before = len(github.resource_calls)
    first = await invoke(subject, invocation)
    replay = await invoke(subject, retry)

    assert first.error is replay.error is None
    assert first.reply_to == invocation.message_id and replay.reply_to == retry.message_id
    assert first.method == replay.method == invocation.method
    assert first.call_id == replay.call_id == invocation.arguments.call_id
    assert first.message_id != replay.message_id
    assert UUID(first.message_id).version == UUID(replay.message_id).version == 4
    assert replay.result == first.result == result.delivery_receipt
    assert first.result == PreparedDelivery(status="prepared", head_sha="abc123", delivery_version=0)
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.state is DeliveryState.OPENING
    assert delivery.head_sha == "abc123"
    assert delivery.base_branch == "trunk"
    assert delivery.body == f"Closes #{flow.issue_number}\n\n{invocation.arguments.arguments['body']}"
    assert store.tool_calls.get(invocation.arguments.call_id).response == first.result
    assert [call["operation"] for call in github.resource_calls[before:]] == ["fetch_ref"]
    assert github.opened == github.labels == github.review_requests == []


async def test_open_pr_after_merge_cannot_restore_opening_delivery(store, completed_open_initial):
    # A still-running execution can emit a tool call after the merge webhook retires coding.
    flow, subject, github, request, _ = completed_open_initial
    job = enqueue_job(store, flow.id, JobKind.CODING)
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "later-token", "epoch")
    assert replacement is not None and replacement.id == job.id
    assert store.assignments.start_assignment(
        job.id, request.arguments.attempt_id, "worker-a", "later-token", "epoch",
    )
    invocation = with_arguments(request, job_id=job.id, assignment_token="later-token", call_id=uuid4().hex)
    await route_merge(store, flow)
    delivery = store.attempts.get_delivery(flow.id)
    assert delivery.state is DeliveryState.MERGED

    response = await invoke(subject, invocation)

    assert response.error_kind is FlowToolErrorKind.CONFLICT
    assert store.attempts.get_delivery(flow.id) == delivery
    assert store.tool_calls.get(invocation.arguments.call_id) is None
    assert github.opened == [request.arguments.branch]


async def test_prepared_delivery_and_tool_receipt_roll_back_together(
    store, prepared_initial, fresh_tool_request, monkeypatch,
):
    # A crash after both writes must preserve the previous intent and leave the
    # new call retryable; otherwise its unsaved receipt could acknowledge a new head.
    flow, subject, _, original, result = prepared_initial
    before = store.attempts.get_delivery(flow.id)
    next_sha = "b" * 40
    invocation = with_arguments(fresh_tool_request, commit_sha=next_sha, remote_sha=next_sha)

    async def next_ref(installation, full_name, branch, *, retry_transient=False):
        return RemoteRef(branch=branch, sha=next_sha)

    complete = ToolCallStore.complete

    def crash(self, call_id, response):
        assert response.head_sha == next_sha
        complete(self, call_id, response)
        raise RuntimeError("receipt commit interrupted")

    monkeypatch.setattr(repo_api, "fetch_ref", next_ref)
    monkeypatch.setattr(ToolCallStore, "complete", crash)
    with pytest.raises(RuntimeError, match="receipt commit interrupted"):
        await invoke(subject, invocation)
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(invocation.arguments.call_id).response is None
    assert store.tool_calls.get(original.arguments.call_id).response == result.delivery_receipt


async def test_cancel_during_remote_verification_cannot_prepare_delivery(
    store, service, prepared_initial, fresh_tool_request, monkeypatch,
):
    # The GitHub read yields control; cancellation wins before local intent is committed.
    flow, subject, _, _, _ = prepared_initial
    before = store.attempts.get_delivery(flow.id)

    async def cancel_and_read(installation, full_name, branch, *, retry_transient=False):
        service.cancel(flow)
        return RemoteRef(branch=branch, sha="abc123")

    monkeypatch.setattr(repo_api, "fetch_ref", cancel_and_read)
    response = await invoke(subject, fresh_tool_request)
    assert response.error_kind is FlowToolErrorKind.STALE_ASSIGNMENT
    current = store.flows.get_flow(flow.id)
    assert current.state is FlowState.ARCHIVED and current.archive_reason is ArchiveReason.ABANDONED
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(fresh_tool_request.arguments.call_id).response is None


@pytest.mark.parametrize("changes,epoch,kind", [
    ({"assignment_token": "stale-token"}, "epoch", FlowToolErrorKind.STALE_ASSIGNMENT),
    ({}, "stale-epoch", FlowToolErrorKind.STALE_ASSIGNMENT),
    ({"arguments": {"title": "", "body": "Done"}}, "epoch", FlowToolErrorKind.INVALID_REQUEST),
    ({"arguments": {"title": "Title", "body": None}}, "epoch", FlowToolErrorKind.INVALID_REQUEST),
])
async def test_invalid_tool_call_fails_before_reservation(store, prepared_initial, fresh_tool_request, changes, epoch, kind):
    _, subject, github, _, _ = prepared_initial
    invocation = with_arguments(fresh_tool_request, **changes)
    args = invocation.arguments
    before = list(github.resource_calls)
    response = await invoke(subject, invocation, epoch)
    assert response.error_kind is kind and not response.retryable
    assert store.tool_calls.get(args.call_id) is None
    assert github.resource_calls == before


# Retry status and successful ref parsing are independent stages.
@pytest.mark.parametrize(("status", "sha"), [
    pytest.param(503, "a" * 40, id="unavailable-sha1"),
    pytest.param(429, "a" * 64, id="rate-limited-sha256"),
])
async def test_open_pr_ref_recovers_within_the_same_tool_call(
    store, prepared_initial, fresh_tool_request, tmp_path, monkeypatch, status, sha,
):
    flow = prepared_initial[0]
    invocation = with_arguments(fresh_tool_request, commit_sha=sha, remote_sha=sha)
    calls = []

    def transport(incoming):
        assert incoming.method == "GET"
        assert incoming.url.path == f"/repos/{flow.repo}/git/ref/heads/{invocation.arguments.branch}"
        calls.append(incoming)
        if len(calls) == 1:
            return httpx.Response(status, json={"message": "temporarily unavailable"},
                                  headers={"Retry-After": "2"})
        return httpx.Response(200, json={
            "ref": f"refs/heads/{invocation.arguments.branch}",
            "node_id": "REF", "url": "https://api.github.com/ref",
            "object": {"type": "commit", "sha": sha, "url": "https://api.github.com/commit"},
        })

    sleep = AsyncMock()
    app = GitHubApp(github_settings(tmp_path))
    monkeypatch.setattr(Installation, "_client", lambda self, **options: SDK(
        "test-token", async_transport=httpx.MockTransport(transport), **options,
    ))
    monkeypatch.setattr("githubkit.core.anyio.sleep", sleep)
    monkeypatch.setattr(repo_api, "fetch_ref", NATIVE_FETCH_REF)
    service = FlowToolService(
        app, database=store.database, console=ConsoleStore(store.database),
    )
    response = await service.execute(invocation, worker_id="worker-a", connection_epoch="epoch")
    assert response.error_kind is None and response.result is not None
    assert len(calls) == 2
    sleep.assert_awaited_once()
    # A 40-character limit rejected successful ref reads for SHA-256 repositories.
    assert store.attempts.get_delivery(flow.id).head_sha == sha
    assert store.tool_calls.get(invocation.arguments.call_id).response == response.result
    # Retrying the tool delivery after recovery uses its existing receipt, with no new network read.
    replay = await service.execute(invocation, worker_id="worker-a", connection_epoch="epoch")
    assert replay.result == response.result
    assert replay.reply_to == response.reply_to == invocation.message_id
    assert replay.message_id != response.message_id
    assert len(calls) == 2


async def test_github_rate_limit_is_returned_as_retryable(
    store, prepared_initial, fresh_tool_request, monkeypatch,
):
    async def limited(installation, full_name, branch, *, retry_transient=False):
        raise GitHubError(GitHubErrorKind.RATE_LIMITED, "get ref", status_code=429,
                          retry_after="30")

    monkeypatch.setattr(repo_api, "fetch_ref", limited)
    flow, subject, _, _, _ = prepared_initial
    before = store.attempts.get_delivery(flow.id)
    response = await invoke(subject, fresh_tool_request)
    assert response.error_kind is FlowToolErrorKind.RATE_LIMITED
    assert response.retryable is True and response.retry_after == "30"
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(fresh_tool_request.arguments.call_id).response is None


@pytest.mark.parametrize("bound", [False, True])
async def test_open_pr_retry_reuses_prepared_or_bound_delivery(store, prepared_initial, fresh_tool_request, bound):
    # A restarted agent can describe the same push differently after its first receipt was lost.
    flow, subject, github, _, _ = prepared_initial
    before = store.attempts.get_delivery(flow.id)
    if bound:
        before.state, before.pr_number, before.url = DeliveryState.OPEN, 17, "https://github.com/owner/repo/pull/17"
        store.attempts.update_delivery(before)
    conflicting = with_arguments(fresh_tool_request, arguments={"title": "Different", "body": "Reworded"})
    response = await invoke(subject, conflicting)
    assert response.error is None and response.result.head_sha == before.head_sha
    if bound:
        assert response.result.status == "opened" and response.result.pr_number == 17 and response.result.url == before.url
    else:
        assert response.result.status == "prepared"
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(conflicting.arguments.call_id).response == response.result
    assert store.tool_calls.for_delivery(conflicting.arguments.job_id, response.result).response == response.result
    assert github.opened == []


async def test_remote_sha_mismatch_fails_before_opening_pr(store, prepared_initial, fresh_tool_request):
    flow, subject, github, _, _ = prepared_initial
    before = store.attempts.get_delivery(flow.id)
    mismatched = with_arguments(fresh_tool_request, commit_sha="different", remote_sha="different")
    response = await invoke(subject, mismatched)
    assert response.result is None and response.error_kind is FlowToolErrorKind.CONFLICT
    assert response.error == "remote branch SHA does not match the worker-verified commit"
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(mismatched.arguments.call_id).response is None
    assert github.opened == []


async def test_reconnect_during_tool_read_keeps_original_epoch(
    store, prepared_initial, fresh_tool_request, monkeypatch,
):
    # A reconnect authorizes the new connection, never the in-flight old call.
    flow, subject, _, _, _ = prepared_initial
    before = store.attempts.get_delivery(flow.id)

    async def reconnect(installation, full_name, branch, *, retry_transient=False):
        register_worker(store, "worker-a", repo=flow.repo, epoch="epoch-b")
        assert store.assignments.resume_assignment(
            fresh_tool_request.arguments.job_id, "worker-a", "token", "epoch-b",
        )
        return RemoteRef(branch=branch, sha="abc123")

    monkeypatch.setattr(repo_api, "fetch_ref", reconnect)
    response = await invoke(subject, fresh_tool_request)
    assert response.error_kind is FlowToolErrorKind.STALE_ASSIGNMENT
    assert response.reply_to == fresh_tool_request.message_id
    assert response.method == fresh_tool_request.method
    assert response.call_id == fresh_tool_request.arguments.call_id
    assert store.attempts.get_delivery(flow.id) == before
    assert store.tool_calls.get(fresh_tool_request.arguments.call_id).response is None
    assert store.assignments.assignment_active(fresh_tool_request.arguments.job_id, "worker-a", "token", "epoch-b")
    assert not store.assignments.assignment_active(fresh_tool_request.arguments.job_id, "worker-a", "token", "epoch")


async def test_unknown_tool_returns_correlated_domain_error(store, prepared_initial, fresh_tool_request):
    _, subject, github, _, _ = prepared_initial
    invocation = fresh_tool_request.model_copy(update={"method": "unregistered.method"})
    before = list(github.resource_calls)
    response = await invoke(subject, invocation)
    assert response.error_kind is FlowToolErrorKind.INVALID_REQUEST
    assert response.reply_to == invocation.message_id and response.method == invocation.method
    assert response.call_id == invocation.arguments.call_id
    assert store.tool_calls.get(invocation.arguments.call_id) is None
    assert github.resource_calls == before


async def test_tool_ledger_keeps_business_arguments_and_rejects_call_id_reuse_by_another_job(
    store, completed_open_initial,
):
    flow, subject, _, invocation, result = completed_open_initial
    call = store.tool_calls.get(invocation.arguments.call_id)
    assert (call.flow_id, call.attempt_id, call.job_id, call.name) == (
        flow.id, invocation.arguments.attempt_id, invocation.arguments.job_id, invocation.method,
    )
    assert call.arguments == invocation.arguments.arguments
    assert call.response == result.delivery_receipt
    job = enqueue_job(store, flow.id, JobKind.CODING)
    replacement = JobSchedulingService(store.database).assign_job("worker-a", "token-b", "epoch")
    assert replacement is not None and replacement.id == job.id
    # A later execution cannot claim an old call_id, even with identical business arguments.
    conflicting = invocation.model_copy(update={
        "message_id": uuid4().hex,
        "arguments": invocation.arguments.model_copy(update={
            "job_id": replacement.id, "assignment_token": "token-b",
        }),
    })
    rejected = await invoke(subject, conflicting)
    assert rejected.error_kind is FlowToolErrorKind.CONFLICT
    assert rejected.error == f"tool call {invocation.arguments.call_id} conflicts with its persisted request"
    assert rejected.reply_to == conflicting.message_id
    assert store.tool_calls.get(invocation.arguments.call_id) == call
