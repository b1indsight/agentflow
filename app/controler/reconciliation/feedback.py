"""Merge remote discussion facts without replaying commands or granting sender authority."""

from app.controler.review.feedback import discussion_update, ignored_feedback
from app.domain.models import Flow, ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github import Batch, FeedbackSource, RemoteFeedback
from app.github.events import Actor, after_issue_cutoff
from app.github.sync import DiscussionPage, ThreadPage
from app.persistence.reviews import ReviewStore


def discussion_updates(
    page: Batch[RemoteFeedback], source: FeedbackSource, bot_login: str,
) -> tuple[list[FeedbackUpdate], str | None]:
    updates, diagnostic = [], None
    for item in page.items:
        if item.author is None or ignored_feedback(
            Actor(item.author, item.is_bot), item.state, bot_login,
        ):
            continue
        update = discussion_update(
            ReviewItemKind.REVIEW_BODY if source == "reviews" else ReviewItemKind.CONVERSATION,
            item.github_id, item.author, item.body, item.updated_at, item.state,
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
        items = tuple(comment.model_copy(update={"is_bot": Actor(comment.author, comment.is_bot).automated(bot_login)})
                      for comment in thread.comments.items)
        threads.append(thread.model_copy(update={"comments": thread.comments.model_copy(update={"items": items})}))
    snapshot = page.snapshot.model_copy(update={"threads": tuple(threads)})
    reviews.observe_threads(flow.id, snapshot, [], boundary=boundary, settle_seconds=settle_seconds)
    return "; ".join(snapshot.limitations) or (
        "partial thread fragments; resolution requires a complete fresh read"
        if any(not thread.complete for thread in threads) else None
    )
