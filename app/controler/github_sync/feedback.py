"""Merge remote discussion facts without replaying commands or granting sender authority."""

from app.controler.github_sync.observation import ObservationContext, ResourceService, Snapshot
from app.controler.review.feedback import discussion_update, ignored_feedback
from app.domain.models import Flow, ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github import Batch, FeedbackSource, RemoteFeedback
from app.github.console import discussion_observation
from app.github.queries import DiscussionPage, ThreadPage
from app.github.webhooks import after_issue_cutoff
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.reviews import ReviewStore


def discussion_updates(
    page: Batch[RemoteFeedback], source: FeedbackSource, bot_login: str,
) -> tuple[list[FeedbackUpdate], str | None]:
    updates, diagnostic = [], None
    for item in page.items:
        if item.author is None or ignored_feedback(item, bot_login):
            continue
        update = discussion_update(
            ReviewItemKind.REVIEW_BODY if source == "reviews" else ReviewItemKind.CONVERSATION,
            item,
        )
        if update.inert:
            diagnostic = "historical command ignored"
        updates.append(update)
    return updates, diagnostic


def apply_discussion(
    reviews: ReviewStore, flow: Flow, page: DiscussionPage, bot_login: str, boundary: int, settle_seconds: float,
) -> str | None:
    updates, diagnostic = discussion_updates(page.comments, page.source, bot_login)
    if page.source == "issue_comments":
        cutoff = reviews.issue_comment_cutoff(flow)
        if cutoff is not None:
            current = {item.github_id for item in page.comments.items if after_issue_cutoff(item.created_at, cutoff)}
            if len(current) < len(page.comments.items):
                diagnostic = "historical or undated Issue comments ignored"
            updates = [item for item in updates if item.github_id in current]
    reviews.observe_feedback(flow.id, flow.required_attempt_id, updates, boundary, settle_seconds)
    return diagnostic


def apply_threads(
    reviews: ReviewStore, flow: Flow, page: ThreadPage, bot_login: str, boundary: int, settle_seconds: float,
) -> str | None:
    threads = []
    for thread in page.snapshot.threads:
        items = tuple(comment.model_copy(update={"is_bot": comment.automated(bot_login)})
                      for comment in thread.comments.items)
        threads.append(thread.model_copy(update={"comments": thread.comments.model_copy(update={"items": items})}))
    snapshot = page.snapshot.model_copy(update={"threads": tuple(threads)})
    reviews.observe_threads(flow.id, snapshot, [], boundary=boundary, settle_seconds=settle_seconds)
    return "; ".join(snapshot.limitations) or (
        "partial thread fragments; resolution requires a complete fresh read"
        if any(not thread.complete for thread in threads) else None
    )


class FeedbackService(ResourceService):
    def _apply(
        self, tx: Database, context: ObservationContext, observation: Snapshot,
    ) -> tuple[str | None, str | None, bool]:
        flow = context.flow
        reviews = ReviewStore(tx)
        if observation is None:
            return None, None, True
        if isinstance(observation, ThreadPage):
            diagnostic = apply_threads(reviews, flow, observation, context.bot_login, context.review_boundary, self.settle_seconds)
            return observation.cursor, diagnostic, not observation.snapshot.limitations
        assert isinstance(observation, DiscussionPage)
        diagnostic = apply_discussion(reviews, flow, observation, context.bot_login, context.review_boundary, self.settle_seconds)
        items = [
            item for comment in observation.comments.items
            if (item := discussion_observation(flow.repo, observation.source, comment)) is not None
        ]
        ConsoleSyncStore(tx).publish_remote(
            flow.id, flow.required_attempt_id, context.pr_number, context.activity_version, items,
        )
        return observation.comments.next_cursor, diagnostic, True
