"""CI observations on an open PR reach the existing worker revision path."""

from types import SimpleNamespace

import pytest

from app.contracts.protocol.execution import CodingTask
from app.controler.github_sync.ci import CIService, queue_ci_revision
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import ControlService
from app.domain.models import FlowState, JobKind, JobState
from app.persistence.github_sync import CI, DISCUSSIONS
from tests.github import AsyncEndpoint, install_client
from tests.sync_fixtures import due_checks
from tests.test_coordinator import apply_result, start_coding
from tests.test_revision_delivery import verified_result
from tests.webhook_fixtures import consumer
from tests.workspace_fixtures import report_settled


def checks_page(pr, nodes):
    return {"repository": {"pullRequest": {
        "state": "OPEN", "headRefName": pr.head_branch, "headRepository": {"nameWithOwner": pr.repo},
        "headRef": {"target": {"oid": pr.head_sha, "statusCheckRollup": {"state": "PENDING", "contexts": {
            "nodes": nodes, "pageInfo": {"hasNextPage": False},
        }}}},
    }}}


@pytest.mark.parametrize("new_head", [False, True], ids=["dispatch-once", "superseded"])
async def test_ci_failure_reaches_worker_only_for_current_head(
    store, completed_open_initial, monkeypatch, new_head,
):
    # A bot reports Mypy after the initial scan. A second push can race worker assignment.
    flow, subject, github, _, _ = completed_open_initial
    pr = github.pull_request
    nodes = [{"id": "ruff", "name": "Ruff", "status": "COMPLETED", "conclusion": "SUCCESS"}]
    endpoint = AsyncEndpoint(checks_page(pr, nodes))
    install_client(monkeypatch, lambda *a, **kw: SimpleNamespace(async_graphql=endpoint))
    scanner = CIService(github, database=store.database, settle_seconds=0)
    store.reconcile.discover(DISCUSSIONS + CI, 64)
    check = store.reconcile.feedback_get(flow.id, "ci")
    await scanner.handle(check)
    query, _ = endpoint.calls[0][0]
    assert "CheckRun{id status conclusion}" in query and "StatusContext{id state}" in query
    # Successful bot events can carry arbitrary text too. Only failure fields wake a scan.
    store.webhooks.receive("success-event", "status", {
        "repository": {"full_name": flow.repo}, "sha": pr.head_sha,
        "state": "success", "description": "failure", "sender": {"type": "Bot"},
    }, "success-digest")
    assert consumer(store).sweep() == 1
    assert "ci" not in {c.source for c in due_checks(store.database, DISCUSSIONS + CI)}
    assert not any(j.continues_pr for j in store.jobs.list_jobs(flow.id))

    url = "https://github.com/owner/repo/runs/42"
    nodes.extend([
        {"id": "mypy", "name": "Mypy", "status": "COMPLETED", "conclusion": "FAILURE",
         "title": "Mypy failed", "summary": "app/example.py:17: Incompatible return type", "permalink": url},
        {"id": "lint", "context": "lint", "state": "ERROR", "description": "lint failed", "targetUrl": None},
    ])
    store.webhooks.receive("check-event", "check_run", {
        "action": "completed", "repository": {"full_name": flow.repo}, "sender": {"type": "Bot"},
        "check_run": {"id": 42, "head_sha": pr.head_sha, "conclusion": "failure"},
    }, "digest")
    assert consumer(store).sweep() == 1
    due = [c for c in due_checks(store.database, DISCUSSIONS + CI) if c.source == "ci"]
    assert len(due) == 1
    await scanner.handle(due[0])
    job = JobSchedulingService(store.database).assign_job("worker-a", "revision", "epoch")
    assert job is not None and job.kind is JobKind.CODING
    if new_head:
        service = ControlService(database=store.database)
        service.append_agent_task(flow.id, "Keep the timeout test", "separate-request")
        followup = store.jobs.list_jobs(flow.id)[-1]
        github.pull_request = pr.model_copy(update={"head_sha": "changed"})
        github.refs[pr.head_branch] = "changed"
        assert await subject.prepare(job) is JobState.DONE
        assert store.flows.get_flow(flow.id).state is FlowState.REVIEW
        service.dispatch_pending_inputs()
        assigned = JobSchedulingService(store.database).assign_job("worker-a", "followup", "epoch")
        assert assigned.id == followup.id
        prepared = await subject.prepare(assigned)
        assert prepared.task_content.endswith("# Current request\nKeep the timeout test")
        return

    task = await subject.prepare(job)
    assert isinstance(task, CodingTask) and task.previous_head_sha == pr.head_sha
    assert task.purpose == "code" and "no inline items" in task.task_content
    assert (
        "CI failed on this pull request. Run the repository's CI checks locally, "
        "fix the failures, rerun the checks and push the fix."
    ) in task.task_content
    assert job.payload["ci_failure_ids"] == ["mypy", "lint"]

    ControlService(database=store.database).append_agent_task(flow.id, "Later message", "late")
    replay = await subject.prepare(store.jobs.get_job(job.id))
    assert isinstance(replay, CodingTask)
    assert replay == task
    assert store.jobs.get_job(job.id).payload["coding"] == replay.model_dump(mode="json")
    assert await subject.prepare(store.jobs.get_job(job.id)) == replay
    queued = store.jobs.list_jobs(flow.id)[-1]
    assert queued.payload["instruction"] == "Later message" and queued.id != job.id
    start_coding(store, subject, job, replay.attempt_id, "revision")
    assert await apply_result(subject, job, verified_result(replay)) is JobState.DONE
    # A controller restart can observe the very same failed run after the agent finished.
    await scanner.handle(check)
    assert [j.id for j in store.jobs.list_jobs(flow.id) if j.continues_pr] == [job.id]


async def test_manual_ci_retry_after_head_change_preserves_separate_browser_job(store, service, completed_open_initial):
    # The agent already fixed CI, but delivery failed. A retry resumes at the new branch head.
    flow, subject, github, _, _ = completed_open_initial
    pr = github.pull_request
    with store.flows.locked(flow.id) as locked:
        queue_ci_revision(locked.database, locked.flow, pr.head_sha, ["mypy"])
    job = JobSchedulingService(store.database).assign_job("worker-a", "revision", "epoch")
    task = await subject.prepare(job)
    assert isinstance(task, CodingTask)
    start_coding(store, subject, job, task.attempt_id, "revision")
    note = "Finish the push."
    service.append_agent_task(flow.id, note, "retry-note")
    failed = verified_result(task, exit_code=1, failure_stage="push", failure_detail="Push interrupted")
    assert await apply_result(subject, job, failed) is JobState.FAILED
    report_settled(store, job.id, epoch="epoch")
    github.pull_request = pr.model_copy(update={"head_sha": "changed"})
    github.refs[pr.head_branch] = "changed"
    assert service.retry(flow)
    retry = await subject.prepare(JobSchedulingService(store.database).assign_job("worker-a", "retry", "epoch"))
    assert isinstance(retry, CodingTask) and "Retry status" in retry.task_content
    assert retry.resume_session_id == task.resume_session_id
    assert note not in retry.task_content
    assert job.payload["instruction"] in retry.task_content
    assert any((j.payload or {}).get("instruction") == note and j.state is JobState.QUEUED
               for j in store.jobs.list_jobs(flow.id))


@pytest.mark.parametrize("scenario", ["webhook", "poll", "superseded", "timeout", "rerun-success"])
async def test_cancelled_check_on_current_head(store, completed_open_initial, monkeypatch, scenario):
    # PR #388 timed out in pytest but Actions reported CANCELLED. Only a live read proves ownership.
    flow, _, github, _, _ = completed_open_initial
    pr = github.pull_request
    conclusion = "TIMED_OUT" if scenario == "timeout" else "CANCELLED"
    nodes = [{"id": "run-388", "status": "COMPLETED", "conclusion": conclusion}]
    page = checks_page(pr, nodes)
    endpoint = AsyncEndpoint(page)
    install_client(monkeypatch, lambda *a, **kw: SimpleNamespace(async_graphql=endpoint))
    scanner = CIService(github, database=store.database, settle_seconds=0)
    store.reconcile.discover(DISCUSSIONS + CI, 64)
    check = store.reconcile.feedback_get(flow.id, "ci")
    if scenario != "poll":
        original = nodes.pop()
        await scanner.handle(check)
        nodes.append(original)
        payload = {"action": "completed", "repository": {"full_name": flow.repo},
                   "check_run": {"head_sha": pr.head_sha, "conclusion": conclusion.lower()}}
        for delivery in ("first", "second"):
            store.webhooks.receive(delivery, "check_run", payload, "digest")
        assert consumer(store).sweep() == 2
        assert not any(job.continues_pr for job in store.jobs.list_jobs(flow.id))
        assert "ci" in {row.source for row in due_checks(store.database, DISCUSSIONS + CI)}
    target = page["repository"]["pullRequest"]["headRef"]["target"]
    if scenario == "rerun-success":
        target["statusCheckRollup"]["state"] = "SUCCESS"
    if scenario == "superseded":
        target["oid"] = "new-head"
        nodes.clear()
    await scanner.handle(check)
    await scanner.handle(check)
    jobs = [job for job in store.jobs.list_jobs(flow.id) if job.continues_pr]
    if scenario in {"superseded", "rerun-success"}:
        assert not jobs
    else:
        assert len(jobs) == 1
        assert jobs[0].payload["ci_head_sha"] == pr.head_sha
        assert jobs[0].payload["ci_failure_ids"] == ["run-388"]


async def test_cancelled_run_discarded_when_head_moves_between_pages(store, completed_open_initial, monkeypatch):
    # A new push cancels A while GraphQL is paging. Neither page proves a complete scan of B.
    flow, _, github, _, _ = completed_open_initial
    pr = github.pull_request
    first = checks_page(pr, [{"id": "old", "status": "COMPLETED", "conclusion": "CANCELLED"}])
    contexts = first["repository"]["pullRequest"]["headRef"]["target"]["statusCheckRollup"]["contexts"]
    contexts["pageInfo"] = {"hasNextPage": True, "endCursor": "second"}
    second = checks_page(pr.model_copy(update={"head_sha": "changed"}), [{"id": "new", "state": "ERROR"}])
    cursors = []

    async def graphql(query, variables):
        cursor = variables["cursor"]
        cursors.append(cursor)
        return first if cursor is None else second

    install_client(monkeypatch, lambda *a, **kw: SimpleNamespace(async_graphql=graphql))
    scanner = CIService(github, database=store.database, settle_seconds=0)
    store.reconcile.discover(DISCUSSIONS + CI, 64)
    await scanner.handle(store.reconcile.feedback_get(flow.id, "ci"))
    assert cursors == [None, "second"]
    assert not any(job.continues_pr for job in store.jobs.list_jobs(flow.id))


def test_ci_hint_before_first_scan_and_during_read(store, completed_open_initial):
    # A run can finish before discovery, or after an in-flight query took its snapshot.
    flow, _, github, _, _ = completed_open_initial
    pr = github.pull_request
    schedule = store.reconcile
    schedule.hint_ci(flow.repo, pr.head_sha)
    first = schedule.feedback_get(flow.id, "ci")
    assert first is not None
    schedule.hint_ci(flow.repo, pr.head_sha)
    schedule.feedback_finish(first, None, 300)
    second = schedule.feedback_get(flow.id, "ci")
    assert second.next_at <= store.database.now()
    schedule.feedback_failed(second, 600, "rate_limited")
    deadline = schedule.feedback_get(flow.id, "ci").next_at
    schedule.hint_ci(flow.repo, pr.head_sha)
    assert schedule.feedback_get(flow.id, "ci").next_at == deadline
