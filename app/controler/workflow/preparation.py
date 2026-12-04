"""Shared bounded reads and checks at the unstarted assignment preparation boundary."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Literal

from app.domain.models import Flow, FlowDelivery, Job, JobKind, JobState
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Issue, Repository
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.deliveries import DeliveryStore

if TYPE_CHECKING:
    from app.controler.config import ServerSettings

PreparationState = Literal[JobState.QUEUED, JobState.DONE, JobState.FAILED]
type FailJob = Callable[[Job, str], Awaitable[None]]


class AttemptTaskUnavailable(Exception):
    """A required workflow input is invalid and the worker task cannot run."""


class PreparationReadFailure(Exception):
    def __init__(self, error: GitHubError) -> None:
        self.error = error
        super().__init__(error.kind.value)


class PreparationStale(Exception):
    """The original unstarted token/epoch no longer authorizes preparation changes."""


def preparation_retired(flow: Flow, kind: JobKind, attempt_id: int | None, *, deliveries: DeliveryStore) -> bool:
    """Retire work no longer accepted by the Flow or its current delivery."""
    delivery = deliveries.get_delivery(flow.id)
    return not flow.accepts(kind) or flow.retires(kind, attempt_id, delivery)


def required_delivery(flow: Flow, *, deliveries: DeliveryStore) -> FlowDelivery:
    """Read the delivery required by review preparation."""
    delivery = deliveries.get_delivery(flow.id)
    if delivery is None:
        raise ValueError(f"flow {flow.id} has no delivery")
    return delivery


def required_pr_number(flow: Flow, *, deliveries: DeliveryStore) -> int:
    """Read the PR identity required by triage and revision preparation."""
    number = required_delivery(flow, deliveries=deliveries).pr_number
    if number is None:
        raise ValueError(f"flow {flow.id} has no pull request")
    return number


class PreparationReads:
    """Read GitHub facts within the persisted preparation retry window."""

    def __init__(self, database: Database, settings: ServerSettings) -> None:
        self._database = database
        self._settings = settings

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

    async def repository(self, job: Job, flow: Flow, github: GitHubApp) -> Repository:
        if flow.installation_id is None:
            raise AttemptTaskUnavailable("Flow 缺少 GitHub installation。")
        installation = github.installation(flow.installation_id)
        try:
            repository = await self.read(job, lambda: repo_api.fetch_repository(installation, flow.repo))
        except GitHubError as exc:
            raise PreparationReadFailure(exc) from exc
        if repository.full_name != flow.repo:
            raise AttemptTaskUnavailable("GitHub repository identity 不匹配。")
        return repository

    async def require_available_branch(self, job: Job, repository: Repository, branch: str) -> None:
        try:
            await self.read(job, lambda: repo_api.fetch_ref(repository.installation, repository.full_name, branch))
        except GitHubError as error:
            if error.kind is GitHubErrorKind.NOT_FOUND:
                return
            raise PreparationReadFailure(error) from error
        raise AttemptTaskUnavailable("Flow branch already exists on the remote; refusing to take it over")

    async def task_content(self, job: Job, flow: Flow, repository: Repository) -> str:
        """Preserve direct input while Issue tasks continue to observe current Issue edits."""
        if flow.task_content is not None:
            return flow.task_content
        number = flow.issue_number
        assert number is not None
        issue = await self.read(job, Issue(repository, number).refetch)
        return f"{issue.title}\n\n{issue.body}" if issue.body else issue.title
