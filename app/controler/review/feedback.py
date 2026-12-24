"""Map live and historical GitHub discussion evidence to the same review policy."""

from datetime import datetime

from app.domain.models import ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github.models.comments import Comment, InlineComment


def ignored_feedback(comment: Comment, app_login: str) -> bool:
    return comment.automated(app_login) or comment.state == "pending"


def discussion_update(
    kind: ReviewItemKind, comment: Comment, *, observed_at: datetime | None = None,
    action: str | None = None, authorized: bool = False,
) -> FeedbackUpdate:
    """Only a live submission can authorize a strong signal. Polling never executes commands."""
    updated_at = comment.updated_at or observed_at
    if comment.github_id is None or updated_at is None:
        raise ValueError("missing feedback identity or timestamp")
    inline = comment if isinstance(comment, InlineComment) else None
    state, body = comment.state, comment.body
    review = kind is ReviewItemKind.REVIEW_BODY
    deleted = action in {"deleted", "dismissed"} or (review and state in {"approved", "dismissed"})
    submitted = review and action == "submitted"
    # A review state is independent of command-like text, including during polling.
    if review and state == "changes_requested" and body.strip() == "/flow stop":
        body = ""
    return FeedbackUpdate(
        kind=kind, github_id=comment.github_id, author=comment.author or "unknown",
        body="" if deleted else body, updated_at=updated_at,
        deleted=deleted, submitted=submitted, inert=(
            body.strip() == "/flow stop" or (action is None and body.strip().startswith("/flow"))
        ),
        signal="request_changes" if authorized and submitted and state == "changes_requested" else "discussion",
        path=inline.path if inline else None,
        original_commit_id=inline.original_commit_id if inline else None,
        diff_hunk=inline.diff_hunk if inline else None,
    )
