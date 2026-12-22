"""One complete, bounded page for durable feedback polling, without prompt truncation."""

from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.github.errors import translate_errors
from app.github.pagination import Batch, next_cursor, validate_limit

FeedbackSource = Literal["issue_comments", "pr_comments", "reviews"]


class RemoteFeedback(BaseModel):
    """Full observed content; deliberately carries no webhook sender authorization."""

    model_config = ConfigDict(frozen=True)
    github_id: int = Field(gt=0)
    node_id: str | None = None
    url: str | None = None
    author: str | None
    body: str
    updated_at: AwareDatetime
    created_at: AwareDatetime | None = None
    is_bot: bool = False
    state: Literal["commented", "changes_requested", "approved", "dismissed", "pending"] = "commented"


def decode_feedback(connection: dict[str, Any], cursor: str | None, limit: int) -> Batch[RemoteFeedback]:
    """Decode complete comment/review bodies with their actual edit timestamps."""
    rows = connection["nodes"]
    if len(rows) > limit or any(row is None for row in rows):
        raise ValueError("invalid feedback batch")
    following = next_cursor(connection, cursor)
    if not rows and following:
        raise ValueError("empty feedback continuation")
    items = tuple(RemoteFeedback(
        github_id=row["fullDatabaseId"], node_id=row.get("id"), url=row.get("url"),
        author=row["author"]["login"] if row["author"] is not None else None,
        is_bot=row["author"]["__typename"] == "Bot" if row["author"] is not None else False,
        body=row["body"],
        created_at=row.get("createdAt"),
        updated_at=row["updatedAt"], state=row.get("state", "COMMENTED").lower(),
    ) for row in rows)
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
