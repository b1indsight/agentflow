"""Shared discussion facts and bounded pages for durable feedback polling."""

from datetime import datetime
from typing import Any, Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.github.errors import translate_errors
from app.github.pagination import Batch, next_cursor, validate_limit
from app.github.text import CodeText, MarkdownText

FeedbackSource = Literal["issue_comments", "pr_comments", "reviews"]


def _created_at(value: object) -> datetime | None:
    """Unproven creation times cannot cross a shared Issue's resume boundary."""
    if not isinstance(value, str):
        return None
    try:
        created = datetime.fromisoformat(value)
    except ValueError:
        return None
    return created if created.tzinfo is not None else None


class Comment(BaseModel):
    """Discussion content independent of delivery, permission and pagination."""

    model_config = ConfigDict(frozen=True)
    github_id: int | None
    node_id: str | None = None
    author: str | None
    is_bot: bool = False
    body: MarkdownText
    updated_at: datetime | None
    created_at: AwareDatetime | None = Field(default=None, exclude_if=lambda value: value is None)
    url: str | None = Field(default=None, exclude_if=lambda value: value is None)
    state: str = Field(default="commented", exclude_if=lambda value: value == "commented")

    @classmethod
    def from_rest(cls, node: dict[str, Any], fallback_timestamp: str | None = None) -> Self:
        """Decode the resource shared by REST responses and webhook payloads."""
        user = node.get("user") or {}
        timestamp = node.get("updated_at")
        if timestamp is None:
            timestamp = fallback_timestamp
        return cls.model_validate({
            "github_id": node.get("id"), "node_id": node.get("node_id"), "url": node.get("html_url"),
            "author": user.get("login") or None, "is_bot": user.get("type") == "Bot", "body": node.get("body") or "",
            "state": (node.get("state") or "commented").lower(), "created_at": _created_at(node.get("created_at")),
            "updated_at": datetime.fromisoformat(timestamp) if timestamp else None,
            "path": node.get("path"), "original_commit_id": node.get("original_commit_id"),
            "diff_hunk": node.get("diff_hunk"), "reply_to_id": node.get("in_reply_to_id"),
        }, strict=True)

    def automated(self, app_login: str) -> bool:
        return self.is_bot or (self.author or "").casefold() == app_login.casefold()


class InlineComment(Comment):
    """Code location and reply identity when the source supplies them."""

    path: str | None = Field(default=None, exclude_if=lambda value: value is None)
    diff_hunk: CodeText | None = Field(default=None, exclude_if=lambda value: value is None)
    reply_to_id: int | None = None
    original_commit_id: str | None = None


def graphql_comment_fields(node: dict[str, Any], *, display: bool = False) -> dict[str, Any]:
    """Only display queries may omit the actor type. Workflow pages must prove bot identity."""
    author = node.get("author") if display else node["author"]
    return {
        "github_id": node.get("fullDatabaseId"), "node_id": node.get("id"), "url": node.get("url"),
        "author": author["login"] if author is not None else None,
        "is_bot": bool(author is not None and not display and author["__typename"] == "Bot"),
        "body": node["body"], "created_at": node.get("createdAt"), "updated_at": node["updatedAt"],
        "state": node.get("state", "COMMENTED").lower(),
    }


class RemoteFeedback(Comment):
    """Workflow scans require addressable, timestamped comment versions."""

    github_id: int = Field(gt=0)
    updated_at: AwareDatetime
    state: Literal["commented", "changes_requested", "approved", "dismissed", "pending"] = "commented"


def decode_feedback(connection: dict[str, Any], cursor: str | None, limit: int) -> Batch[RemoteFeedback]:
    """Decode complete comment/review bodies with their actual edit timestamps."""
    rows = connection["nodes"]
    if len(rows) > limit or any(row is None for row in rows):
        raise ValueError("invalid feedback batch")
    following = next_cursor(connection, cursor)
    if not rows and following:
        raise ValueError("empty feedback continuation")
    items = tuple(RemoteFeedback.model_validate(graphql_comment_fields(row)) for row in rows)
    if len({item.github_id for item in items}) != len(items):
        raise ValueError("duplicate feedback identity")
    return Batch[RemoteFeedback](items=items, next_cursor=following)


async def fetch_feedback_page(
    repo: Any,
    number: int,
    query: str,
    path: tuple[str, str],
    *,
    cursor: str | None,
    limit: int,
    partial_error: str,
) -> Batch[RemoteFeedback]:
    validate_limit(limit)
    client = repo.installation._client(auto_retry=False)
    with translate_errors("feedback_page"):
        data = await client.async_graphql(
            query, {"owner": repo.owner, "name": repo.name, "number": number, "cursor": cursor, "limit": limit},
        )
        if data.get("errors"):
            raise ValueError(partial_error)
        return decode_feedback(data["repository"][path[0]][path[1]], cursor, limit)
