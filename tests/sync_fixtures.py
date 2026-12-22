"""Run GitHub services against the production dispatcher and the test database."""

import asyncio
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from functools import partial

from app import github as gh
from app.controler.github_sync.dispatcher import GitHubSync
from app.controler.github_sync.feedback import FeedbackService
from app.controler.github_sync.pull_requests import PullRequestService
from app.persistence.github_sync import DISCUSSIONS, PR_SOURCE, ReconcileState


def status(flow, **updates):
    return gh.PullRequest(
        repo=flow.repo, number=17, state="closed", merged=True,
        merged_at=datetime(2026, 9, 8, 8, tzinfo=UTC), merge_commit_sha="a" * 40,
        head_branch=f"flow/{flow.id}", head_sha="b" * 40,
        base_branch="main", base_sha="c" * 40, head_repository=flow.repo,
    ).model_copy(update=updates)


async def drain_sync(service: PullRequestService | FeedbackService) -> None:
    """Wait for startup discovery and committed results without advancing the test clock."""
    batch_size = service.batch_size if isinstance(service, PullRequestService) else 64
    sync = GitHubSync(service.database, capacity=1, batch_size=batch_size)
    due: Callable[[], Sequence[ReconcileState]]
    if isinstance(service, PullRequestService):
        due = partial(sync.store.due, 1)
        sync.register(PR_SOURCE, service.handle)
        sync.discovery.append(service.recover_merges)
    else:
        due = partial(sync.store.feedback_due, 1, DISCUSSIONS)
        sync.register(DISCUSSIONS, service.handle)

    ready = asyncio.Event()

    async def discovered() -> None:
        ready.set()

    sync.discovery.append(discovered)
    task = asyncio.create_task(sync.run())
    try:
        async with asyncio.timeout(3):
            await ready.wait()
            while await asyncio.to_thread(due):
                await asyncio.sleep(0.005)
    finally:
        sync.stop()
        await asyncio.wait_for(task, 2)
