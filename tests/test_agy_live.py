"""Opt-in delivery test against an installed, authenticated Antigravity CLI."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.contracts.conversation import HistoryQuery
from app.contracts.protocol import (
    FlowSearchPage,
    FlowSearchQuery,
    InitialTaskResult,
    RevisionTask,
    RevisionTaskResult,
    Succeeded,
)
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import JobState, ReviewItemKind, VcsKind, utcnow
from app.domain.review_models import ReviewFeedback
from app.worker.execution.agy import AgyAgent
from app.worker.execution.executor import InitialCodingOutput, WorkerExecutor
from app.worker.execution.vcs import VcsOutcome
from tests.test_worker_executor import assignment_secret
from tests.test_worker_executor import (
    initial_workspace as initial_workspace,  # noqa: PLC0414 -- fixture re-export
)


async def _run(cwd: Path, *command: str) -> str:
    output = await asyncio.to_thread(subprocess.check_output, command, cwd=cwd, text=True)
    return output.strip()


@pytest.mark.skipif(os.getenv("AGENTFLOW_TEST_LIVE_AGY") != "1", reason="requires an authenticated agy CLI")
async def test_agy_delivers_and_revises_with_real_cli(tmp_path: Path, initial_workspace):
    # Keep Git and Worker MCP real. Only the controller's final GitHub delivery is a stand-in.
    journal, pool = initial_workspace
    assignment = journal.assignment
    task = assignment.task
    task.task_content = (
        "Create counter.py with increment(value) returning value + 1. "
        "Test with python3 -B -c 'from counter import increment; assert increment(4) == 5'. "
        "Use only this checkout and its existing local origin for Git operations."
    )
    assignment.model = os.getenv("AGENTFLOW_TEST_AGY_MODEL")
    agent = AgyAgent(trusted_host=True)
    executor = WorkerExecutor(tmp_path, agent, worker_id=pool.worker_id, state=journal, workspaces=pool)
    calls: list[tuple[str, str]] = []

    class Delivery:
        async def search_flows(self, query: FlowSearchQuery) -> FlowSearchPage:
            return FlowSearchPage(items=[], counts={}, next_cursor=None, has_more=False)

        async def call_tool(
            self, name: str, arguments: dict[str, object], *, call_id: str | None = None, vcs_outcome: VcsOutcome,
        ) -> PreparedDelivery:
            assert name == "flow.open_pr" and arguments["title"] and arguments["body"]
            assert call_id
            calls.append((call_id, vcs_outcome.commit_sha))
            return PreparedDelivery(head_sha=vcs_outcome.commit_sha, delivery_version=1)

    delivery = Delivery()
    remote = tmp_path / "remote.git"
    seed = tmp_path / "repos/owner/repo"
    assert await _run(seed, "git", "remote", "get-url", "origin") == str(remote)

    async with asyncio.timeout(300):
        first = await executor.execute(task, assignment_secret(), tool_caller=delivery)
    assert isinstance(first, InitialTaskResult)
    assert first.exit_code == 0, (first.failure_stage, first.failure_detail)
    assert first.session_id and first.session_id.startswith("agy-")
    assert first.vcs_backend == VcsKind.GIT
    assert first.pushed and first.branch == task.branch and first.open_pr_call_id
    assert first.delivery_receipt is not None
    assert first.delivery_receipt.head_sha == first.commit_sha == first.remote_sha
    assert calls == [(first.open_pr_call_id, first.commit_sha)]
    branch_ref = f"refs/heads/{task.branch}"
    assert await _run(remote, "git", "rev-parse", branch_ref) == first.commit_sha
    checkout = pool.path(pool.lookup(task.repo, task.flow_id))
    await _run(checkout, sys.executable, "-B", "-c", "from counter import increment; assert increment(4) == 5")

    journal.record_terminal(Succeeded(job_id=assignment.job_id, assignment_token=assignment.assignment_token,
                                      result=first))
    journal.acknowledge(assignment.job_id, JobState.DONE)
    feedback = ReviewFeedback(item_id=1, version=2, github_id=17, kind=ReviewItemKind.INLINE, author="reviewer",
                              path="counter.py", updated_at=utcnow(),
                              body="Support increment(value, amount=1). Run a check for increment(4, 3) == 7.")
    revision = RevisionTask(flow_id=task.flow_id, attempt_id=task.attempt_id, batch_id=1, repo=task.repo,
                            branch=task.branch, repo_identity=task.repo_identity, base_branch=task.base_branch,
                            pr_number=1, expected_head_sha=first.commit_sha, previous_head_sha=first.commit_sha,
                            session_id=first.session_id, session_generation=0, task_content=task.task_content,
                            previous_summary=InitialCodingOutput.model_validate_json(first.last_message).summary,
                            feedback=[feedback], instruction="Apply the review.")
    journal.record_received(assignment.model_copy(update={
        "job_id": assignment.job_id + 1, "assignment_token": "revision", "task": revision,
    }))
    journal.record_started()
    async with asyncio.timeout(300):
        second = await executor.execute(revision, assignment_secret(), tool_caller=delivery)
    assert isinstance(second, RevisionTaskResult)
    assert second.exit_code == 0, (second.failure_stage, second.failure_detail)
    assert second.mode == "resume" and second.session_id == first.session_id
    assert second.baseline_sha == first.commit_sha and second.commit_sha != first.commit_sha
    assert second.clean_worktree and second.commit_sha == second.remote_sha
    assert await _run(remote, "git", "rev-parse", branch_ref) == second.commit_sha
    await _run(remote, "git", "merge-base", "--is-ancestor", first.commit_sha, second.commit_sha)
    await _run(checkout, sys.executable, "-B", "-c",
               "from counter import increment; assert increment(4) == 5 and increment(4, 3) == 7")
    assert second.output is not None
    assert [(i.item_id, i.version, i.comment_id) for i in second.output.addressed] == [(1, 2, 17)]
    assert not second.output.deferred and not second.output.needs_clarification
    assert calls == [(first.open_pr_call_id, first.commit_sha)]
    # Follow the same cursor chain the console uses, including the resumed user turn.
    cursor = None
    items = []
    while True:
        history = await asyncio.to_thread(agent.read_history, HistoryQuery(
            session_id=first.session_id, limit=8, cursor=cursor,
        ))
        assert history.status == "available"
        items.extend(history.items)
        if not history.has_more:
            break
        assert history.next_cursor and history.next_cursor != cursor
        cursor = history.next_cursor
    users = [item.content.text for item in items if item.role == "user"]
    assert "Create counter.py" in users[0] and "Apply the review." in users[-1]
    assert any(item.kind == "tool_call" for item in items)
    assert len({item.id for item in items}) == len(items)
