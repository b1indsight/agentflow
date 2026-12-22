"""Read bounded, installation-scoped GitHub facts without access to workflow state."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, model_validator

from app.github import threads as thread_api
from app.github.checks import failed_check_ids
from app.github.errors import GitHubError, GitHubErrorKind
from app.github.feedback import FeedbackSource, RemoteFeedback
from app.github.issues import Issue
from app.github.pagination import Batch
from app.github.pull_requests import PullRequest
from app.github.repositories import Repository
from app.github.threads import ReviewComment, ReviewThread, ReviewThreads


@dataclass(frozen=True)
class CheckSnapshot:
    head: str
    failures: list[str]


@dataclass(frozen=True)
class DiscussionPage:
    source: FeedbackSource
    comments: Batch[RemoteFeedback]


@dataclass(frozen=True)
class ThreadPage:
    snapshot: ReviewThreads
    cursor: str | None


async def read_pull_request(repo: Repository, number: int) -> PullRequest:
    remote = await PullRequest(repo, number).refetch()
    if remote.repo != repo.full_name or remote.number != number or remote.head_repository != repo.full_name:
        raise ValueError("PR observation identity mismatch")
    return remote


async def read_source(
    repo: Repository, number: int, source: FeedbackSource | Literal["ci", "threads"],
    *, branch: str, cursor: str | None, now: datetime,
) -> CheckSnapshot | DiscussionPage | ThreadPage | None:
    """Remote snapshots have no delivery, sender or command authorization."""
    if source == "issue_comments":
        return DiscussionPage(source, await Issue(repo, number).fetch_comments(cursor=cursor, limit=50))
    pr = PullRequest(repo, number)
    if source == "ci":
        checks = await failed_check_ids(pr, branch)
        return CheckSnapshot(*checks) if checks else None
    if source == "threads":
        return ThreadPage(*await _scan_threads(pr, cursor, now))
    if source == "reviews":
        return DiscussionPage(source, await pr.fetch_reviews(cursor=cursor, limit=50))
    return DiscussionPage(source, await pr.fetch_comments(cursor=cursor, limit=50))


class ThreadScanState(BaseModel):
    """Scanner-owned continuation: next thread position and an unfinished thread.

    Only metadata and the comment cursor are saved, never the already observed bodies.
    Query methods receive native cursors and do not understand this serialized state.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)
    cursor: str | None = None
    thread: ReviewThread | None = None

    @model_validator(mode="after")
    def unfinished_thread(self) -> ThreadScanState:
        if self.thread is not None:
            required = {"path", "resolved", "outdated", "comments", "complete"}
            if (not required.issubset(self.thread.model_fields_set)
                    or self.thread.comments.next_cursor is None or self.thread.comments.items
                    or self.thread.complete):
                raise ValueError("invalid unfinished thread state")
        return self

    def continuation(self) -> str | None:
        return self.model_dump_json(exclude_unset=True) if self.cursor or self.thread is not None else None


async def _scan_threads(
    pr: PullRequest, cursor: str | None, now: datetime,
) -> tuple[ReviewThreads, str | None]:
    """Observe one request and advance durable traversal separately from queries."""
    state = ThreadScanState.model_validate_json(cursor) if cursor else ThreadScanState()
    snapshot = ReviewThreads(
        repo=pr.repository.full_name, pr_number=pr.number, fetched_at=now,
    )
    if state.thread is None:
        batch = await thread_api.fetch_threads(pr, cursor=state.cursor, limit=1, include_diff_hunk=True)
        following = batch.next_cursor
        threads = batch.items
    else:
        thread = ReviewThread(pr, **state.thread.model_dump(exclude_unset=True))
        following = state.cursor
        try:
            comments = await thread.fetch_comments(
                cursor=thread.comments.next_cursor, limit=20, include_diff_hunk=True,
            )
        except GitHubError as error:
            if error.kind is not GitHubErrorKind.NOT_FOUND:
                raise
            # A removed thread cannot indefinitely block observation of later threads.
            snapshot = snapshot.model_copy(update={"limitations": ("thread:missing-node",)})
            threads = ()
        else:
            # A suffix, including its final batch, never proves coverage of the whole thread.
            threads = (thread.model_copy(update={"comments": comments, "complete": False}),)
    unfinished = next((thread for thread in threads if thread.comments.next_cursor), None)
    if unfinished is not None:
        unfinished = unfinished.model_copy(update={
            "comments": Batch[ReviewComment](next_cursor=unfinished.comments.next_cursor),
            "complete": False,
        })
    continuation = ThreadScanState(cursor=following, thread=unfinished).continuation()
    return snapshot.model_copy(update={"threads": threads}), continuation
