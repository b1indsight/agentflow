"""Review requests across two real assignments and a simulated GitHub PR."""

import asyncio
import threading
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.protocol.common import ExecutionIdentity, call_header
from app.contracts.protocol.tools import CreateFlow, FlowToolArguments, FlowToolRequest, OpenPR
from app.contracts.result_models import ResultPending
from app.controler.events.notifications import NotificationConsumer
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import FlowState, JobState, VcsKind
from app.github import GitHubError, GitHubErrorKind, merges
from tests.github import RecordingGitHub
from tests.test_coordinator import (
    apply_result,
    claim_coding,
    coordinator,
    finish_initial,
    finish_naming_and_claim,
    start_coding,
)
from tests.test_revision_delivery import revision_output, verified_result
from tests.workspace_fixtures import register_worker, report_settled


@pytest.mark.parametrize("ref", ["alice", "flow:0", "user:"])
def test_review_identity(ref):
    with pytest.raises(ValueError):
        OpenPR(title="PR", body="", review_recipients=[ref])


@pytest.fixture
async def delegated(store, service, recording_resources, request):
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    subject.results.settings.reviewer_logins = {"user:alice": "alice-gh"}
    parent = service.create_flow("owner/repo", None, 42, task_content="Export")
    for worker in ("worker-a", "worker-b"):
        register_worker(store, worker, repo=parent.repo, epoch="epoch")
    a = await claim_coding(store, subject)
    start_coding(store, subject, a, a.attempt_id, "token")
    task = subject.load_coding_task(a)
    base = "unowned" if getattr(request, "param", None) == "unowned" else task.branch
    github.refs[base] = "b" * 40
    create = CreateFlow(task_content="CSV", base_branch=base, notify=[])
    child_id = subject.tools.create_flow(
        create.to_call(ExecutionIdentity(job_id=a.id, assignment_token="token")),
        worker_id="worker-a", connection_epoch="epoch",
    )
    initial = await finish_initial(store, subject, worker="worker-b")
    b = await finish_naming_and_claim(store, subject, initial, "worker-b", "token", "epoch", branch="fix/csv")
    start_coding(store, subject, b, b.attempt_id, "token", worker="worker-b")
    child = subject.load_coding_task(b)
    github.refs[child.branch] = "abc123"
    other = store.flows.create_flow(parent.repo, 42, 42)
    assert b.flow_id == child_id
    return subject, github, a, b, other


async def prepare_delivery(store, delegated, monkeypatch, *, selection=None, default="main"):
    subject, _, _, b, _ = delegated
    child = subject.load_coding_task(b)
    child_id, base = child.flow_id, child.base_branch
    db = store.database
    args = {"title": "CSV", "body": "Quotes"}
    if selection is not None:
        args["review_recipients"] = selection
    request = FlowToolRequest(**call_header(), method="flow.open_pr", arguments=FlowToolArguments(
        job_id=b.id, flow_id=child_id, attempt_id=b.attempt_id, assignment_token="token",
        call_id="csv", arguments=args, vcs_backend=VcsKind.GIT, branch=child.branch,
        commit_sha="abc123", remote_sha="abc123",
    ))
    receipt = await subject.tools.execute(request, worker_id="worker-b", connection_epoch="epoch")
    assert receipt.result and not db.scalar("SELECT count(*) FROM notify")
    # A sibling PR moved the target before review routing, leaving the original base on this PR.
    remote = merges.Destination(
        repo_id="R", default=default, method="merge", target_sha="c" * 40,
        pr=merges.IncomingPR(node_id="PR", number=17, base_ref=base, base_sha="b" * 40, head_ref=child.branch,
                             head_sha="abc123", state="OPEN", draft=False, checks="PENDING", mergeability="UNKNOWN",
                             merged_at=None, merge_sha=None),
    )
    monkeypatch.setattr(merges, "incoming", AsyncMock(return_value=remote))
    result = verified_result(child, delivery_receipt=receipt.result, commit_sha="abc123", remote_sha="abc123")
    return remote, result


async def deliver(store, delegated, monkeypatch, *, selection=None, default="main", retry=False):
    subject, github, _, b, _ = delegated
    db = store.database
    remote, result = await prepare_delivery(store, delegated, monkeypatch, selection=selection, default=default)
    if retry:
        merges.incoming.side_effect = [GitHubError(GitHubErrorKind.TRANSIENT, "read"), remote, remote]
        with pytest.raises(ResultPending):
            await apply_result(subject, b, result)
        assert not db.scalar("SELECT count(*) FROM notify")
        db.exec("UPDATE jobs SET verify_next_at=now() WHERE id=%s", (b.id,))
    else:
        assert await apply_result(subject, b, result) == JobState.DONE
    assert await subject.results.apply(b.id) == JobState.DONE
    assert store.flows.get_flow(b.flow_id).state == FlowState.REVIEW
    assert github.labels[-1] == ["flow:in-review"]
    return remote


@pytest.mark.parametrize("selection,logins", [
    ([], []), (["user:alice"], [["alice-gh"]]), (["third"], []),
    (["third", "user:alice", "third"], [["alice-gh"]]), (["user:unknown"], []),
])
async def test_explicit_reviewers_replace_defaults(store, delegated, monkeypatch, selection, logins):
    _, github, _, _, other = delegated
    refs = [f"flow:{other.id}" if r == "third" else r for r in selection]
    await deliver(store, delegated, monkeypatch, selection=refs)
    assert github.review_requests == logins
    await NotificationConsumer(store.database, lambda: "user:alice", github).sweep_reviews()
    expected = {"user:alice": "published", "user:unknown": "failed", f"flow:{other.id}": "queued"}
    rows = store.database.all("SELECT recipient,state FROM notify")
    assert {r["recipient"]: r["state"] for r in rows} == {r: expected[r] for r in refs}


async def test_explicit_review_never_moves_to_replacement_attempt(store, service, delegated, monkeypatch):
    _, github, _, _, other = delegated
    await deliver(store, delegated, monkeypatch, selection=[f"flow:{other.id}"])
    service.cancel(other)
    service.resume(other, expected_attempt_id=other.required_attempt_id)
    await NotificationConsumer(store.database, lambda: None, github).sweep_reviews()
    assert store.database.scalar("SELECT state FROM notify") == "failed"
    assert not store.jobs.list_jobs(other.id)[-1].payload.get("notification")


@pytest.mark.parametrize("delegated", ["unowned", "ambiguous", "default"], indirect=True)
async def test_no_unique_work_branch(store, delegated, monkeypatch, request):
    subject, github, a, _, other = delegated
    branch = subject.load_coding_task(a).branch
    mode = request.node.callspec.params["delegated"]
    if mode == "ambiguous":
        store.attempts.bind_delivery(other.required_attempt_id, branch)
    await deliver(store, delegated, monkeypatch, default=branch if mode == "default" else "main")
    assert github.review_requests == [["carol"]]
    assert not store.database.scalar("SELECT count(*) FROM notify")


@pytest.mark.parametrize("mode", ["auto", "retarget", "missing", "head", "expired", "retry"])
async def test_pr_review(store, service, delegated, monkeypatch, mode):
    subject, github, a, b, _ = delegated
    task = subject.load_coding_task(a)
    child_id, base = b.flow_id, task.branch
    db = store.database
    remote = await deliver(store, delegated, monkeypatch, retry=mode == "retry")
    assert github.review_requests == [["carol"]]
    # Recheck the destination and delivered source when the queued review is consumed.
    remote.target_sha = "d" * 40
    if mode == "retarget":
        remote.pr.base_ref = "main"
    elif mode == "missing":
        remote.target_sha = None
    elif mode == "head":
        remote.pr.head_sha = "new"
    consumer = NotificationConsumer(db, lambda: None, github)
    await consumer.sweep_reviews()
    await consumer.sweep_reviews()
    rows = db.all("SELECT recipient,state FROM notify")
    if mode in {"retarget", "missing", "head"}:
        assert rows == [{"recipient": f"flow:{a.flow_id}", "state": "failed"}]
        return
    assert rows == [{"recipient": f"flow:{a.flow_id}", "state": "queued"}]
    if mode == "expired":
        delivery = store.attempts.get_delivery(child_id)
        delivery.head_sha = "new"
        store.attempts.update_delivery(delivery)
    waiting = verified_result(task, input_request="Waiting",
                              output=revision_output(finish={"message": "Waiting", "notify": []}))
    assert await apply_result(subject, a, waiting) == JobState.DONE
    report_settled(store, a.id, epoch="epoch")
    db.exec("UPDATE jobs SET payload=payload-'activate_after' WHERE payload ? 'activate_after'")
    service.dispatch_pending_inputs()
    review = JobSchedulingService(store.database).assign_job("worker-a", "review", "epoch")
    if mode == "expired":
        assert review is None and db.scalar("SELECT state FROM notify") == "failed"
        return
    activated = subject.load_coding_task(review)
    assert activated.turn.source == f"flow:{child_id}" and activated.turn.notify == []
    assert "abc123" in activated.task_content and base in activated.task_content and "pull/17" in activated.task_content
    assert db.scalar("SELECT state FROM notify") == "active"


async def test_cancel_before_pr_dispatch_retires_result(store, service, delegated, monkeypatch):
    # Cancellation can skip all effects after preparation, leaving no PR receipt to read.
    subject, github, _, job, _ = delegated
    _, result = await prepare_delivery(store, delegated, monkeypatch)
    run = subject.results.effects.run

    async def cancel_then_run(plan):
        service.cancel(store.flows.get_flow(job.flow_id))
        return await run(plan)

    monkeypatch.setattr(subject.results.effects, "run", cancel_then_run)
    assert await apply_result(subject, job, result) == JobState.DONE
    assert await subject.results.apply(job.id) == JobState.DONE
    assert store.jobs.get_job(job.id).result_applied_at is not None
    assert not github.opened and not store.database.scalar("SELECT count(*) FROM notify")
    merges.incoming.assert_not_awaited()


async def test_slow_review_does_not_block_other_claims(store, delegated, monkeypatch):
    # A slow GitHub read must not hold up a different recipient's review.
    _, github, _, _, other = delegated
    remote = await deliver(store, delegated, monkeypatch, selection=[f"flow:{other.id}", "user:alice"])
    barrier = asyncio.Barrier(2)

    async def read(*args):
        await barrier.wait()
        return remote

    monkeypatch.setattr(merges, "incoming", read)
    async with asyncio.timeout(3):
        await NotificationConsumer(store.database, lambda: "user:alice", github).sweep_reviews()
    assert store.database.scalar("SELECT count(*) FROM notify WHERE state IN ('published','queued')") == 2


async def test_shutdown_drains_review_failure_off_loop(store, delegated, monkeypatch):
    # A pending failure write must finish before runtime shutdown closes the pool.
    _, github, _, _, _ = delegated
    remote = await deliver(store, delegated, monkeypatch)
    remote.pr.state = "CLOSED"
    consumer = NotificationConsumer(store.database, lambda: None, github)
    fail = consumer._fail
    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    main_thread = threading.get_ident()

    def blocked(*args):
        loop.call_soon_threadsafe(started.set)
        assert threading.get_ident() != main_thread
        assert release.wait(5)
        fail(*args)

    monkeypatch.setattr(consumer, "_fail", blocked)
    sweep = asyncio.create_task(consumer.sweep_reviews())
    try:
        await asyncio.wait_for(started.wait(), 3)
        sweep.cancel()
        await asyncio.sleep(0)
        assert not sweep.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await sweep
    assert store.database.scalar("SELECT state FROM notify") == "failed"


async def test_cancel_during_review_backoff_retires_immediately(store, service, delegated, monkeypatch):
    # A cancelled job must not wait for GitHub's Retry-After before releasing its result.
    subject, _, _, job, _ = delegated
    _, result = await prepare_delivery(store, delegated, monkeypatch)
    merges.incoming.side_effect = GitHubError(GitHubErrorKind.TRANSIENT, "read", retry_after="60")
    with pytest.raises(ResultPending):
        await apply_result(subject, job, result)
    service.cancel(store.flows.get_flow(job.flow_id))
    assert store.jobs.get_job(job.id).verify_next_at > store.database.now()
    assert await subject.results.apply(job.id) == JobState.DONE
    assert store.jobs.get_job(job.id).result_applied_at is not None
    merges.incoming.assert_awaited_once()
    assert not store.database.scalar("SELECT count(*) FROM notify")


@pytest.mark.parametrize("prior_tries,stop", [(3, False), (4, True)])
@pytest.mark.parametrize("stage", ["read", "commit"])
async def test_review_failure_resolves_retry_before_persistence(
    store, delegated, monkeypatch, prior_tries, stop, stage,
):
    # The writer must receive the same final disposition for remote and transaction failures.
    _, github, _, _, _ = delegated
    await deliver(store, delegated, monkeypatch)
    store.database.exec("UPDATE notify SET tries=%s", (prior_tries,))
    consumer = NotificationConsumer(store.database, lambda: None, github)
    if stage == "read":
        merges.incoming.side_effect = GitHubError(GitHubErrorKind.TRANSIENT, "read")
    else:
        monkeypatch.setattr(consumer, "_apply", Mock(side_effect=RuntimeError("commit failed")))
    writer = Mock(wraps=consumer._fail)
    monkeypatch.setattr(consumer, "_fail", writer)
    await consumer.sweep_reviews()
    writer.assert_called_once()
    assert writer.call_args.args[2] is stop
    assert store.database.scalar("SELECT state FROM notify") == ("failed" if stop else "pending")


async def test_review_links_follow_the_sender_without_rewriting_the_receivers_prompt(store, delegated, monkeypatch):
    from app.persistence.activity import ActivityStore
    from app.worker.agents.history_links import link_result

    subject, github, _, job, other = delegated
    _, result = await prepare_delivery(store, delegated, monkeypatch, selection=["user:alice", f"flow:{other.id}"])
    result.output = revision_output(summary="查看 [报表](report.md)")
    link = "/api/files/" + "c" * 32
    result.last_message = await link_result(result.output, AsyncMock(return_value=link))
    assert await apply_result(subject, job, result) is JobState.DONE
    await NotificationConsumer(store.database, lambda: "user:alice", github).sweep_reviews()

    activity = ActivityStore(store.database)
    assert any(row.source == "workflow_result" and row.body.endswith(f"查看 [报表]({link}#name=report.md)")
               for row in activity.page(job.flow_id).items)
    task, = [row for row in activity.page(other.id).items if row.source == "agent_task"]
    assert task.body == store.jobs.list_jobs(other.id)[-1].payload["instruction"]
    assert task.body.endswith("查看 [报表](report.md)")
