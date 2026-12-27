"""Shared bounded reads and checks at the unstarted assignment preparation boundary."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Literal

from app.contracts.protocol.execution import ExecutionTask
from app.domain.models import Flow, Job, JobKind, JobState, PushCapability
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Issue, Repository
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.flows import AttemptStore

if TYPE_CHECKING:
    from app.controler.config import ServerSettings

PreparationState = Literal[JobState.QUEUED, JobState.DONE, JobState.FAILED]
type FailJob = Callable[[Job, str], Awaitable[None]]


@dataclass(frozen=True)
class ExecutionInputs:
    """Transient inputs kept alongside the claimed Job until its Flow head is sent."""

    # Frozen model input comes from the authorized Job after deducting queue time.
    task: ExecutionTask | None
    secret: PushCapability | None = field(repr=False)
    model: str | None
    effort: str | None


class AttemptTaskUnavailable(Exception):
    """A required workflow input is invalid and the worker task cannot run."""


class BranchAlreadyExists(AttemptTaskUnavailable):
    """The target branch already exists on the remote and must not be taken over."""

    def __init__(self, branch: str) -> None:
        self.branch = branch
        super().__init__(f"Flow branch {branch!r} already exists on the remote; refusing to take it over")


class PreparationReadFailure(Exception):
    def __init__(self, error: GitHubError) -> None:
        self.error = error
        super().__init__(error.kind.value)


class PreparationStale(Exception):
    """The original unstarted token/epoch no longer authorizes preparation changes."""


def preparation_retired(flow: Flow, kind: JobKind, attempt_id: int | None, *, attempts: AttemptStore) -> bool:
    """Retire work no longer accepted by the Flow or its current delivery."""
    delivery = attempts.get_delivery(flow.id)
    return not flow.accepts(kind) or flow.retires(kind, attempt_id, delivery)


class PreparationReads:
    """Read GitHub facts within the persisted preparation retry window."""

    def __init__(self, database: Database, settings: ServerSettings) -> None:
        self._database = database
        self._settings = settings

    def expired(self, job: Job) -> bool:
        return (job.prepare_first_failed_at is not None and self._database.now()
                >= job.prepare_first_failed_at + timedelta(seconds=self._settings.prepare_retry_window_seconds))

    async def read[T](self, job: Job, operation: Callable[[], Awaitable[T]]) -> T:
        """Bound only GitHub reads, never failure effects or capability signing."""
        remaining = None if job.prepare_first_failed_at is None else max(0, (
            job.prepare_first_failed_at + timedelta(seconds=self._settings.prepare_retry_window_seconds)
            - self._database.now()
        ).total_seconds())
        try:
            async with asyncio.timeout(remaining):
                return await operation()
        except TimeoutError as error:
            raise PreparationReadFailure(GitHubError(
                GitHubErrorKind.TRANSIENT, "preparation read window expired",
            )) from error

    @staticmethod
    def repository(flow: Flow, github: GitHubApp) -> Repository:
        if flow.installation_id is None:
            raise AttemptTaskUnavailable("Flow 缺少 GitHub installation。")
        return Repository(github.installation(flow.installation_id), flow.repo)

    async def require_available_branch(self, job: Job, repository: Repository, branch: str) -> None:
        try:
            await self.read(job, lambda: repo_api.fetch_ref(repository.installation, repository.full_name, branch))
        except GitHubError as error:
            if error.kind is GitHubErrorKind.NOT_FOUND:
                return
            raise PreparationReadFailure(error) from error
        raise BranchAlreadyExists(branch)

    async def task_content(self, job: Job, flow: Flow, repository: Repository) -> str:
        """Preserve direct input while Issue tasks continue to observe current Issue edits."""
        if flow.task_content is not None:
            return flow.task_content
        number = flow.issue_number
        assert number is not None
        try:
            issue = await self.read(job, Issue(repository, number).refetch)
        except GitHubError as exc:
            raise PreparationReadFailure(exc) from exc
        if not issue.title.strip() and not issue.body.strip():
            raise AttemptTaskUnavailable("GitHub Issue has no readable task content")
        return f"{issue.title}\n\n{issue.body}" if issue.body else issue.title
