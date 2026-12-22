"""Collect tracked repository resources and deliver typed snapshots behind an Attempt fence."""

from loguru import logger

from app.controler.reconciliation.ci import queue_ci_revision
from app.controler.reconciliation.feedback import apply_discussion, apply_threads
from app.controler.tasks import drain_bounded
from app.domain.models import DeliveryState, JobKind
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github.console import discussion_observation
from app.github.sync import CheckSnapshot, DiscussionPage, ThreadPage, read_source
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore
from app.persistence.reconciliation import (
    CI,
    DISCUSSIONS,
    FeedbackCheck,
    ReconcileSource,
    ReconcileStore,
)
from app.persistence.reviews import ReviewStore


class ResourceSync:
    def __init__(
        self,
        github: GitHubApp,
        *,
        settle_seconds: float,
        interval: float = 300,
        batch_size: int = 64,
        concurrency: int = 4,
        database: Database,
    ) -> None:
        self.database = database
        self.reconcile_store = ReconcileStore(database)
        self.github = github
        self.settle_seconds = settle_seconds
        self.interval, self.batch_size, self.concurrency = interval, batch_size, concurrency

    async def sweep(self, sources: tuple[ReconcileSource, ...] = DISCUSSIONS + CI) -> None:
        self.reconcile_store.discover(sources, self.batch_size)
        checks = self.reconcile_store.feedback_due(self.batch_size, sources)
        await drain_bounded(
            checks, self.concurrency, self.check,
            on_error=lambda check: logger.exception("resource synchronization failed for flow {}", check.flow_id),
        )

    async def check(self, check: FeedbackCheck) -> None:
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
                reviews_tx = ReviewStore(tx)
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
                following, diagnostic, complete = None, None, True
                if isinstance(observation, CheckSnapshot):
                    queue_ci_revision(tx, fresh, observation.head, observation.failures)
                elif isinstance(observation, DiscussionPage):
                    following = observation.comments.next_cursor
                    diagnostic = apply_discussion(reviews_tx, fresh, observation, bot_login, boundary, self.settle_seconds)
                    items = [
                        item for comment in observation.comments.items
                        if (item := discussion_observation(fresh.repo, observation.source, comment)) is not None
                    ]
                    ConsoleSyncStore(tx).publish_remote(fresh.id, check.attempt_id, current.pr_number, version, items)
                elif isinstance(observation, ThreadPage):
                    following = observation.cursor
                    complete = not observation.snapshot.limitations
                    diagnostic = apply_threads(reviews_tx, fresh, observation, bot_login, boundary, self.settle_seconds)
                reconcile_store_tx.feedback_finish(
                    check, following, 5 if following else self.interval,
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
