"""Map live and historical GitHub discussion evidence to the same review policy."""

from datetime import datetime

from app.domain.models import ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github.events import Actor, Feedback


def ignored_feedback(author: Actor, state: str, app_login: str) -> bool:
    return author.automated(app_login) or state == "pending"


def discussion_update(
    kind: ReviewItemKind, github_id: int, author: str, body: str, updated_at: datetime, state: str,
    *, action: str | None = None, authorized: bool = False, inline: Feedback | None = None,
) -> FeedbackUpdate:
    """Only a live submission can authorize a strong signal. Polling never executes commands."""
    review = kind is ReviewItemKind.REVIEW_BODY
    deleted = action in {"deleted", "dismissed"} or (review and state in {"approved", "dismissed"})
    submitted = review and action == "submitted"
    return FeedbackUpdate(
        kind=kind, github_id=github_id, author=author, body="" if deleted else body, updated_at=updated_at,
        deleted=deleted, submitted=submitted, inert=action is None and body.strip().startswith("/flow"),
        signal="request_changes" if authorized and submitted and state == "changes_requested" else "discussion",
        path=inline.path if inline else None,
        original_commit_id=inline.original_commit_id if inline else None,
        diff_hunk=inline.diff_hunk if inline else None,
    )
