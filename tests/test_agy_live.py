"""Opt-in delivery test against an installed, authenticated Antigravity CLI."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.contracts.conversation import HistoryQuery
from app.contracts.protocol.execution import CodingResult, Succeeded
from app.contracts.protocol.tools import FlowSearchPage, FlowSearchQuery
from app.domain.delivery_models import PreparedDelivery
from app.domain.models import JobState, ReviewItemKind, VcsKind, utcnow
from app.domain.review_models import ReviewFeedback
from app.worker.agents.agy import AgyAgent
from app.worker.execution.executor import WorkerExecutor
from app.worker.workspace.vcs import VcsOutcome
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
        async def get_flow_info(self, query):
            raise AssertionError("unexpected Flow lookup")

        async def merge(self, query):
            raise AssertionError("unexpected merge")

        async def flow_command(self, command):
            raise AssertionError("unexpected Flow command")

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
    assert isinstance(first, CodingResult)
    assert first.exit_code == 0, (first.failure_stage, first.failure_detail)
    assert first.session_id and first.session_id.startswith("agy-")
    assert journal.coding_vcs(task.attempt_id) == VcsKind.GIT
    assert first.branch == task.branch
    assert first.delivery_receipt is not None
    assert first.delivery_receipt.head_sha == first.commit_sha == first.remote_sha
    assert len(calls) == 1 and calls[0][1] == first.commit_sha
    branch_ref = f"refs/heads/{task.branch}"
    assert await _run(remote, "git", "rev-parse", branch_ref) == first.commit_sha
    checkout = (await pool.get(journal.workspace_target(assignment))).path
    await _run(checkout, sys.executable, "-B", "-c", "from counter import increment; assert increment(4) == 5")

    journal.record_terminal(Succeeded(job_id=assignment.job_id, assignment_token=assignment.assignment_token,
                                      result=first))
    journal.acknowledge(assignment.job_id, JobState.DONE)
    feedback = ReviewFeedback(item_id=1, version=2, github_id=17, kind=ReviewItemKind.INLINE, author="reviewer",
                              path="counter.py", updated_at=utcnow(),
                              body="Support increment(value, amount=1). Run a check for increment(4, 3) == 7.")
    revision = task.model_copy(update={"pr_number": 1, "previous_head_sha": first.commit_sha,
                                      "resume_session_id": first.session_id,
                                      "task_content": f"Apply feedback {feedback.model_dump_json()}"})
    journal.record_received(assignment.model_copy(update={
        "job_id": assignment.job_id + 1, "assignment_token": "revision", "task": revision,
    }))
    journal.record_started()
    async with asyncio.timeout(300):
        second = await executor.execute(revision, assignment_secret(), tool_caller=delivery)
    assert isinstance(second, CodingResult)
    assert second.exit_code == 0, (second.failure_stage, second.failure_detail)
    assert second.session_id == first.session_id
    assert second.baseline_sha == first.commit_sha and second.commit_sha != first.commit_sha
    assert second.commit_sha == second.remote_sha
    assert await _run(remote, "git", "rev-parse", branch_ref) == second.commit_sha
    await _run(remote, "git", "merge-base", "--is-ancestor", first.commit_sha, second.commit_sha)
    await _run(checkout, sys.executable, "-B", "-c",
               "from counter import increment; assert increment(4) == 5 and increment(4, 3) == 7")
    assert second.output is not None
    assert [(i.item_id, i.version, i.comment_id) for i in second.output.addressed] == [(1, 2, 17)]
    assert not second.output.deferred and not second.output.input_request
    assert len(calls) == 1 and calls[0][1] == first.commit_sha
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
