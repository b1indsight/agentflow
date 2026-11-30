"""CI observations on an open PR reach the existing worker revision path."""

from types import SimpleNamespace

import pytest

from app.contracts.protocol import RevisionTask
from app.controler.reconciliation.feedback import FeedbackReconciler
from app.domain.models import FlowState, JobKind, JobState
from tests.test_coordinator import apply_result
from tests.test_github_client import AsyncEndpoint, install_client
from tests.test_revision_delivery import verified_result
from tests.test_webhook_inbox import consumer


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
    scanner = FeedbackReconciler(github, database=store.database, settle_seconds=0)
    store.reconcile.feedback_seed(64)
    check = store.reconcile.feedback_get(flow.id, "ci")
    await scanner._check(check)
    assert "ci" not in {c.source for c in store.reconcile.feedback_due(64)}
    assert not any(j.kind is JobKind.REVISION for j in store.jobs.list_jobs(flow.id))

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
    due = [c for c in store.reconcile.feedback_due(64) if c.source == "ci"]
    assert len(due) == 1
    await scanner._check(due[0])
    job = store.assignments.assign_job("worker-a", "revision", "epoch")
    assert job is not None and job.kind is JobKind.REVISION
    if new_head:
        github.pull_request = pr.model_copy(update={"head_sha": "changed"})
        github.refs[pr.head_branch] = "changed"
        assert await subject.prepare(job) is JobState.DONE
        assert store.flows.get_flow(flow.id).state is FlowState.REVIEW
        return

    task = await subject.prepare(job)
    assert isinstance(task, RevisionTask) and task.expected_head_sha == pr.head_sha
    assert task.purpose == "revise" and task.feedback == []
    for detail in ("Mypy", "Incompatible return type", url, "lint failed", pr.head_sha):
        assert detail in task.instruction
    assert "Ruff" not in task.instruction
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "revision", "epoch")
    subject.mark_started(job, task, "worker-a")
    assert await apply_result(subject, job, verified_result(task)) is JobState.DONE
    # A controller restart can observe the very same failed run after the agent finished.
    await scanner._check(check)
    assert [j.id for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.REVISION] == [job.id]
