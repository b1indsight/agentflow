"""Collect tracked repository resources and deliver typed snapshots behind an Attempt fence."""

from abc import ABC, abstractmethod
from dataclasses import dataclass

from app.domain.models import DeliveryState, Flow, JobKind
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github.models.checks import CheckSnapshot
from app.github.queries import DiscussionPage, ThreadPage, read_source
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore
from app.persistence.github_sync import (
    FeedbackCheck,
    ReconcileStore,
)
from app.persistence.reviews import ReviewStore

type Snapshot = CheckSnapshot | DiscussionPage | ThreadPage | None


@dataclass(frozen=True)
class ObservationContext:
    flow: Flow
    pr_number: int
    bot_login: str
    review_boundary: int
    activity_version: int


class ResourceService(ABC):
    """Fence each read by delivery identity and commit its cursor with the business update."""

    def __init__(
        self,
        github: GitHubApp,
        *,
        settle_seconds: float = 0,
        database: Database,
    ) -> None:
        self.database = database
        self.reconcile_store = ReconcileStore(database)
        self.github = github
        self.settle_seconds = settle_seconds

    @abstractmethod
    def _apply(
        self, tx: Database, context: ObservationContext, observation: Snapshot,
    ) -> tuple[str | None, str | None, bool]: ...

    async def handle(self, check: FeedbackCheck) -> None:
        try:
            with self.database.transaction() as tx:
                reviews_tx = ReviewStore(tx)
                flow = tx.lock_workflow(check.flow_id)
                delivery = AttemptStore(tx).get_delivery(check.flow_id)
                if (
                    flow is None
                    or not flow.accepts(JobKind.CODING)
                    or flow.current_attempt_id is None
                    or delivery is None
                    or delivery.attempt_id != check.attempt_id
                    or delivery.state is not DeliveryState.OPEN
                    or delivery.pr_number is None
                ):
                    return
                if check.source == "issue_comments" and flow.issue_number is None:
                    return
                if flow.installation_id is None:
                    raise ValueError("missing installation")
                boundary = reviews_tx.observation_boundary()
                version = ConsoleSyncStore(tx).boundary(flow.id)
            bot_login = "" if check.source == "ci" else await self.github.resolve_bot_login()
            number = flow.issue_number if check.source == "issue_comments" else delivery.pr_number
            assert number is not None
            repo = Repository(self.github.installation(flow.installation_id), flow.repo)
            observation = await read_source(
                repo, number, check.source, branch=delivery.branch, cursor=check.cursor, now=self.database.now(),
            )
            with self.database.transaction() as tx:
                reconcile_store_tx = ReconcileStore(tx)
                fresh = tx.lock_workflow(flow.id)
                current = AttemptStore(tx).get_delivery(flow.id)
                if fresh is None or fresh.current_attempt_id != check.attempt_id:
                    return  # Resume also replaced the cursor: never advance or delay the new scan.
                if (
                    current is None
                    or not fresh.accepts(JobKind.CODING)
                    or fresh.installation_id != flow.installation_id
                    or current != delivery
                ):
                    reconcile_store_tx.feedback_failed(check, 5, "Flow changed during observation")
                    return
                context = ObservationContext(fresh, delivery.pr_number, bot_login, boundary, version)
                following, diagnostic, complete = self._apply(tx, context, observation)
                reconcile_store_tx.feedback_finish(
                    check, following, 5 if following else 0,
                    diagnostic or ("scan incomplete; continuation saved" if following else None), complete=complete,
                )
        except GitHubError as error:
            delay = retry_delay(check.failures + 1, self.database.now(), error)
            if error.kind not in {GitHubErrorKind.TRANSIENT, GitHubErrorKind.RATE_LIMITED}:
                delay = max(1800, delay)
            diagnostic = error.kind.value
        except Exception as error:  # noqa: BLE001 -- persist only the error class, never SDK credentials
            delay = retry_delay(check.failures + 1, self.database.now())
            diagnostic = type(error).__name__
        else:
            return
        with self.database.transaction() as tx:
            fresh = tx.lock_workflow(check.flow_id)
            if fresh is not None and fresh.current_attempt_id == check.attempt_id:
                ReconcileStore(tx).feedback_failed(check, delay, diagnostic)
