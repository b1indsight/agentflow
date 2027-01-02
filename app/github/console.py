"""Bounded read-only GitHub activity sources, including mutable-object rescans.

REST owns Issue/PR objects; GraphQL preserves review edit clocks and thread identity.
Every call reads one page, and nested replies/reactions get durable
child sources instead of unbounded embedded connections.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from io import StringIO
from typing import Any
from urllib.parse import urlsplit

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from app.github.errors import GitHubError, GitHubErrorKind, translate_errors
from app.github.models.comments import (
    Comment,
    FeedbackSource,
    RemoteFeedback,
    graphql_comment_fields,
)
from app.github.pagination import next_cursor
from app.github.repositories import Repository
from app.github.text import visible_text


class Observation(BaseModel):
    """A safe display version; stable keys agree across webhook and API ingestion."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    key: str
    source: str
    kind: str
    attempt_id: int | None = Field(default=None, strict=True, gt=0)
    occurred_at: AwareDatetime
    updated_at: AwareDatetime
    author: str
    title: str = ""
    body: str = ""
    url: str | None = None
    parent_key: str | None = None
    deleted: bool = False
    metadata: dict[str, str | int | bool | None] = Field(default_factory=dict)


class SourcePage(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    items: list[Observation] = Field(default_factory=list, max_length=50)
    next_cursor: str | None = None
    limitations: list[str] = Field(default_factory=list)
    child_sources: list[str] = Field(default_factory=list)
    issue_labels: tuple[str, ...] | None = None


def sources(issue_number: int | None, pr_number: int | None) -> list[str]:
    """Supported top-level sources; child sources cover all collected comment reactions."""
    names = (["issue.description", "issue.comments", "issue.timeline", "issue.reactions"]
             if issue_number is not None else [])
    if pr_number is not None:
        names += [
            "pr.description",
            "pr.comments",
            "pr.timeline",
            "pr.reactions",
            "pr.reviews",
            "pr.review_threads",
            "pr.commits",
            "pr.check_runs",
            "pr.statuses",
        ]
    return names


def _date(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("missing timestamp timezone")
    return parsed.astimezone(UTC)


def _url(value: Any, repo: str) -> str | None:
    if not isinstance(value, str):
        return None
    parsed = urlsplit(value)
    return (
        value
        if (
            parsed.scheme == "https"
            and parsed.netloc == "github.com"
            and parsed.path.casefold().startswith(f"/{repo.casefold()}/")
        )
        else None
    )


def _key(repo: str, kind: str, node: dict) -> str:
    identity = node.get("node_id") or node.get("id") or node.get("sha")
    if identity is None and kind == "event" and node.get("event") == "cross-referenced":
        # GitHub omits an event ID here; source identity + occurrence survives source edits.
        source = node.get("source") or {}
        issue = source.get("issue") or {}
        reference = issue.get("node_id") or issue.get("id")
        if isinstance(reference, (str, int)) and not isinstance(reference, bool):
            identity = f"cross-referenced:{reference}:{_date(node['created_at']).isoformat()}"
    if not isinstance(identity, (str, int)) or isinstance(identity, bool):
        raise TypeError("missing source identity")
    return f"github:{repo.casefold()}:{kind}:{identity}"


def _code_excerpt(hunk: str, line: int | None, side: str | None) -> tuple[str, bool]:
    """Keep the comment and five diff rows either side, within 4000 characters.

    Coordinates belong to the comment's original diff, not the latest PR revision.
    Rebuild the hunk header so cropped additions/deletions retain correct line numbers.
    """
    if line is None or side not in {"LEFT", "RIGHT"}:
        return "", True
    before: deque[tuple[int, int, str]] = deque(maxlen=5)
    rows: list[tuple[int, int, str]] = []
    anchor: int | None = None
    old: int | None = None
    new = 0
    truncated = False
    for raw in StringIO(hunk):
        text = raw.rstrip("\r\n")
        header = re.match(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", text)
        if header:
            if anchor is not None:
                truncated = True
                break
            truncated |= old is not None
            old = int(header[1]) + (header[2] == "0")
            new = int(header[3]) + (header[4] == "0")
            before.clear()
            continue
        if old is None or not text or text[0] not in " +-":
            continue
        row = (old, new, text)
        matches = (side == "LEFT" and text[0] != "+" and old == line) or (
            side == "RIGHT" and text[0] != "-" and new == line
        )
        if anchor is None:
            if matches:
                rows = [*before, row]
                anchor = len(before)
            else:
                truncated |= len(before) == before.maxlen
                before.append(row)
        elif len(rows) - anchor <= 5:
            rows.append(row)
        else:
            truncated = True
            break
        old += text[0] != "+"
        new += text[0] != "-"
    if anchor is None:
        return "", True
    while True:
        old_count = sum(row[2][0] != "+" for row in rows)
        new_count = sum(row[2][0] != "-" for row in rows)
        old_start = rows[0][0] - (old_count == 0)
        new_start = rows[0][1] - (new_count == 0)
        excerpt = f"@@ -{old_start},{old_count} +{new_start},{new_count} @@\n"
        excerpt += "\n".join(row[2] for row in rows)
        if len(excerpt) <= 4000:
            return excerpt, truncated
        truncated = True
        if len(rows) == 1:
            return excerpt[:3999] + "…", True
        # Remove distant context before shortening the actual commented line.
        if anchor >= len(rows) - anchor - 1:
            rows.pop(0)
            anchor -= 1
        else:
            rows.pop()


def display_body(kind: str, value: str) -> str:
    """Use the same text policy for newly collected and historical GitHub activity."""
    return visible_text(value, kind="plain" if kind == "commit" else "markdown")


def _object(
    repo: str, source: str, kind: str, node: dict, *, parent: str | None = None,
    comment: Comment | None = None,
) -> Observation:
    """Whitelist display facts; never archive SDK/auth/internal request envelopes."""
    if comment is not None:
        occurred = _date(comment.created_at or node.get("created_at") or node.get("submitted_at"))
        updated = _date(comment.updated_at or occurred)
        author, body, url = comment.author, comment.body, comment.url
        key = _key(repo, kind, {"node_id": comment.node_id, "id": comment.github_id})
    else:
        occurred = _date(node.get("created_at") or node.get("submitted_at") or node.get("started_at"))
        updated = _date(node.get("updated_at") or node.get("completed_at") or occurred)
        user = node.get("user") or node.get("actor") or node.get("author") or {}
        author = user.get("login")
        body = node.get("body") or node.get("description") or ""
        url = node.get("html_url") or node.get("target_url") or node.get("details_url")
        key = _key(repo, kind, node)
    metadata: dict[str, str | int | bool | None] = {}
    for field in (
        "state",
        "state_reason",
        "path",
        "line",
        "start_line",
        "original_line",
        "side",
        "commit_id",
        "original_commit_id",
        "in_reply_to_id",
        "pull_request_review_id",
        "event",
        "status",
        "conclusion",
        "head_sha",
        "content",
        "context",
        "merged",
        "locked",
    ):
        value = node.get(field)
        if isinstance(value, (str, int, bool)) or value is None:
            metadata[field] = value
    for field in ("label", "assignee", "requested_reviewer", "requested_team", "milestone"):
        value = node.get(field)
        if isinstance(value, dict):
            metadata[field] = (
                value.get("login") or value.get("name") or value.get("slug") or value.get("title")
            )
    if kind == "description" and isinstance(node.get("labels"), list):
        names = [label["name"] for label in node["labels"] if isinstance(label, dict) and "name" in label]
        metadata["labels"] = json.dumps(sorted(names), ensure_ascii=False)
    hunk = node.get("diff_hunk")
    if isinstance(hunk, str):
        hunk = visible_text(hunk, kind="code")
        excerpt, truncated = _code_excerpt(
            hunk, node.get("original_line") or node.get("line"), node.get("side")
        )
        metadata.update(
            code_excerpt=excerpt,
            code_characters=len(hunk),
            code_summary_truncated=truncated,
        )
    if kind == "check":
        author = (node.get("app") or {}).get("name")
        output = node.get("output") or {}
        body = "\n\n".join(value for value in (output.get("summary"), output.get("text")) if value)
        metadata["workflow_name"] = node.get("workflow_name")
        metadata["workflow_name_reason"] = node.get("workflow_name_reason", "not_loaded")
    return Observation(
        key=key,
        source=source,
        kind=kind,
        occurred_at=occurred,
        updated_at=updated,
        author=author or "deleted-user",
        title=visible_text(
            node.get("title") or node.get("name") or node.get("event") or node.get("context") or "",
            kind="plain",
        ),
        body=display_body(kind, body) if isinstance(body, str) else "",
        url=_url(url, repo),
        parent_key=parent,
        metadata=metadata,
    )


def discussion_observation(repo: str, source: FeedbackSource, item: RemoteFeedback) -> Observation | None:
    """Use the same node key and edit clock as the console's own paged reads."""
    if not item.node_id or not item.created_at or item.state == "pending":
        return None
    review = source == "reviews"
    origin = {"issue_comments": "issue.comments", "pr_comments": "pr.comments", "reviews": "pr.reviews"}[source]
    return _object(repo, origin, "review" if review else "comment", {
        "state": item.state.upper() if review else None,
    }, comment=item)


def _cursor(scope: list, position: str) -> str:
    return base64.urlsafe_b64encode(json.dumps([scope, position]).encode()).decode()


def _position(cursor: str | None, scope: list) -> str | None:
    if cursor is None:
        return None
    try:
        actual, position = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        if actual != scope or not isinstance(position, str) or not position:
            raise ValueError("foreign cursor")
        return position
    except (ValueError, TypeError) as error:
        raise ValueError("source cursor invalid") from error


_THREAD_FIELDS = """
id isResolved isOutdated path line startLine diffSide
pullRequest { number repository { nameWithOwner } }
comments(first:1) { nodes { id body createdAt updatedAt url author { login } } }
"""
_THREADS = (
    """query($owner:String!,$name:String!,$number:Int!,$limit:Int!,$cursor:String) {
 repository(owner:$owner,name:$name) { pullRequest(number:$number) {
 reviewThreads(first:$limit,after:$cursor) { nodes { """
    + _THREAD_FIELDS
    + """
 } pageInfo { hasNextPage endCursor } } } } }"""
)
_REPLIES = """query($id:ID!,$limit:Int!,$cursor:String) { node(id:$id) {
 ... on PullRequestReviewThread { diffSide pullRequest { number repository { nameWithOwner } }
 comments(first:$limit,after:$cursor) { nodes { id fullDatabaseId body createdAt updatedAt url
 author { login } replyTo { id } diffHunk commit { oid } path line originalLine }
 pageInfo { hasNextPage endCursor } } } } }"""


async def _graphql_connection(
    repo: Repository,
    pr: int,
    query: str,
    variables: dict[str, Any],
    *,
    by_node: bool,
    connection_key: str,
    partial_error: str,
    foreign_error: str,
    native: str | None,
) -> tuple[dict[str, Any], list[dict[str, Any]], str | None]:
    client = repo.installation._client(auto_retry=False)
    data = await client.async_graphql(query, variables)
    if data.get("errors"):
        raise ValueError(partial_error)
    target = data["node"] if by_node else data["repository"]["pullRequest"]
    if by_node:
        _require_same_pr(target, repo, pr, foreign_error)
    connection = target[connection_key]
    return target, connection["nodes"], next_cursor(connection, native)


def _require_same_pr(node: dict[str, Any], repo: Repository, pr: int, error: str) -> None:
    if (
        node["pullRequest"]["number"] != pr
        or node["pullRequest"]["repository"]["nameWithOwner"].casefold()
        != repo.full_name.casefold()
    ):
        raise ValueError(error)


async def _threads(
    repo: Repository, pr: int, source: str, native: str | None, limit: int
) -> tuple[list[Observation], str | None, list[str]]:
    thread = source.partition(":")[2] if ":" in source else None
    target, nodes, following = await _graphql_connection(
        repo,
        pr,
        _REPLIES if thread else _THREADS,
        {"id": thread, "limit": min(limit, 2), "cursor": native}
        if thread
        else {"owner": repo.owner, "name": repo.name, "number": pr, "limit": limit, "cursor": native},
        by_node=bool(thread),
        connection_key="comments" if thread else "reviewThreads",
        partial_error="partial thread query",
        foreign_error="foreign review thread",
        native=native,
    )
    items, children = [], []
    for node in nodes:
        if thread:
            comment = Comment.model_validate(graphql_comment_fields(node, display=True))
            native_node = {
                "path": node.get("path"),
                "line": node.get("line"),
                "original_line": node.get("originalLine"),
                "side": target["diffSide"],
                "diff_hunk": node.get("diffHunk"),
                "commit_id": node.get("commit", {}).get("oid"),
            }
            parent_key = f"github:{repo.full_name.casefold()}:thread:{thread}"
            item = _object(repo.full_name, source, "inline_comment", native_node, parent=parent_key, comment=comment)
            if node.get("fullDatabaseId"):
                children.append(f"inline.reactions:{node['fullDatabaseId']}")
        else:
            _require_same_pr(node, repo, pr, "foreign review thread")
            first = node["comments"]["nodes"][0]
            item = Observation(
                key=f"github:{repo.full_name.casefold()}:thread:{node['id']}",
                source=source,
                kind="thread",
                occurred_at=_date(first["createdAt"]),
                updated_at=_date(first["updatedAt"]),
                author=(first.get("author") or {}).get("login") or "deleted-user",
                url=_url(first["url"], repo.full_name),
                metadata={
                    "path": node["path"],
                    "line": node.get("line"),
                    "resolved": node["isResolved"],
                    "outdated": node["isOutdated"],
                    "state_timestamp_unavailable": True,
                },
            )
            children.append(f"pr.review_thread_replies:{node['id']}")
        items.append(item)
    return items, following, children


_REVIEWS = """query($owner:String!,$name:String!,$number:Int!,$limit:Int!,$cursor:String) {
 repository(owner:$owner,name:$name) { pullRequest(number:$number) {
 reviews(first:$limit,after:$cursor) { nodes { id body createdAt updatedAt url state
 author { login } } pageInfo { hasNextPage endCursor } } } } }"""
_REVIEW_REACTIONS = """query($id:ID!,$limit:Int!,$cursor:String) { node(id:$id) {
 ... on PullRequestReview { pullRequest { number repository { nameWithOwner } }
 reactions(first:$limit,after:$cursor) { nodes { id content createdAt user { login } }
 pageInfo { hasNextPage endCursor } } } } }"""


async def _reviews(
    repo: Repository, pr: int, source: str, native: str | None, limit: int
) -> tuple[list[Observation], str | None, list[str]]:
    identity = source.partition(":")[2]
    _, nodes, following = await _graphql_connection(
        repo,
        pr,
        _REVIEW_REACTIONS if identity else _REVIEWS,
        {"id": identity, "limit": limit, "cursor": native}
        if identity
        else {"owner": repo.owner, "name": repo.name, "number": pr, "limit": min(limit, 2), "cursor": native},
        by_node=bool(identity),
        connection_key="reactions" if identity else "reviews",
        partial_error="partial review connection",
        foreign_error="foreign review",
        native=native,
    )
    items, children = [], []
    for node in nodes:
        if identity:
            native_node = {
                "id": node["id"],
                "content": node["content"],
                "created_at": node["createdAt"],
                "user": node.get("user"),
            }
            item = _object(repo.full_name, source, "reaction", native_node)
        else:
            item = _object(repo.full_name, source, "review", {"state": node["state"]},
                           comment=Comment.model_validate(graphql_comment_fields(node, display=True)))
            children.append(f"review.reactions:{node['id']}")
        items.append(item)
    return items, following, children


async def _check_workflows(repo: Repository, nodes: list[dict]) -> None:
    """Enrich a check page within a shared two-second budget; keep checks on lookup failure."""
    client = repo.installation._client(auto_retry=False)
    deadline = asyncio.get_running_loop().time() + 2
    workflows: dict[int, tuple[str | None, str | None]] = {}
    blocked: str | None = None
    for node in nodes:
        node["workflow_name"] = None
        if (node.get("app") or {}).get("slug") != "github-actions":
            node["workflow_name_reason"] = "not_github_actions"
            continue
        suite = (node.get("check_suite") or {}).get("id")
        if not isinstance(suite, int) or isinstance(suite, bool) or suite <= 0:
            node["workflow_name_reason"] = "missing_check_suite"
            continue
        if suite not in workflows:
            workflow, reason = None, blocked
            if blocked is None:
                try:
                    async with asyncio.timeout_at(deadline):
                        with translate_errors("console_check_workflow"):
                            response = await client.rest.actions.async_list_workflow_runs_for_repo(
                                repo.owner, repo.name, check_suite_id=suite, per_page=1,
                                exclude_pull_requests=True,
                            )
                            workflow = next((
                                run.name for run in response.parsed_data.workflow_runs
                                if run.check_suite_id == suite and run.name
                            ), None)
                    reason = None if workflow else "not_found"
                except TimeoutError:
                    blocked = reason = "query_timeout"
                except GitHubError as error:
                    reason = error.kind.value
                    if error.kind in (
                        GitHubErrorKind.AUTHENTICATION, GitHubErrorKind.PERMISSION,
                        GitHubErrorKind.RATE_LIMITED, GitHubErrorKind.TRANSIENT,
                    ):
                        blocked = reason
            workflows[suite] = workflow, reason
        node["workflow_name"], node["workflow_name_reason"] = workflows[suite]


async def read_source(
    repo: Repository,
    issue_number: int | None,
    pr_number: int | None,
    source: str,
    cursor: str | None = None,
    limit: int = 50,
) -> SourcePage:
    """Fetch one bounded connection page; cursor binds repository, target, source and size."""
    if not 1 <= limit <= 50:
        raise ValueError("invalid page size")
    child = re.fullmatch(
        r"(comment.reactions|inline.reactions):([1-9][0-9]*)|(pr.review_thread_replies|review.reactions):([A-Za-z0-9_=-]{1,256})",
        source,
    )
    if source not in sources(issue_number, pr_number) and not child:
        raise ValueError("unsupported source")
    scope = [repo.full_name.casefold(), issue_number, pr_number, source, limit]
    native = _position(cursor, scope)
    client = repo.installation._client(auto_retry=False)
    owner, name = repo.owner, repo.name
    # Two maximal GitHub discussion bodies still fit below the source-byte budget.
    size = min(limit, 2)
    limitations: list[str] = []
    children: list[str] = []
    issue_labels = None
    with translate_errors("console_source"):
        if source == "pr.review_threads" or source.startswith("pr.review_thread_replies:"):
            if pr_number is None:
                raise ValueError("missing PR")
            items, following, children = await _threads(repo, pr_number, source, native, size)
            limitations = ["thread_state_has_no_remote_change_timestamp"]
        elif source == "pr.reviews" or source.startswith("review.reactions:"):
            if pr_number is None:
                raise ValueError("missing PR")
            items, following, children = await _reviews(repo, pr_number, source, native, size)
        else:
            sha = ""
            if source in ("pr.check_runs", "pr.statuses"):
                # Pin the live PR head for one scan, without scheduling per-commit child work.
                if native is None:
                    assert pr_number is not None
                    pull = await client.rest.pulls.async_get(owner, name, pr_number)
                    sha = pull.parsed_data.head.sha
                else:
                    sha, native = native.split(":", 1)
                if not re.fullmatch(r"[0-9a-f]{40,64}", sha):
                    raise ValueError("invalid CI cursor SHA")
            page = int(native) if native else 1
            if page < 1:
                raise ValueError("invalid page")
            number = pr_number if source.startswith("pr.") or issue_number is None else issue_number
            if number is None:
                raise ValueError("missing Issue or PR")
            kind = ""
            if source.endswith("description"):
                response = await client.rest.issues.async_get(owner, name, number)
                # githubkit serializes absent fields such as pull_request as the string "<UNSET>".
                nodes = [response.parsed_data.model_dump(mode="json", exclude_unset=True)]
                if source == "issue.description":
                    node = nodes[0]
                    if node.get("number", number) != number or node.get("pull_request") is not None:
                        raise GitHubError(GitHubErrorKind.VALIDATION, "issue_identity")
                    if isinstance(node.get("labels"), list):
                        issue_labels = tuple(
                            label if isinstance(label, str) else label["name"] for label in node["labels"]
                        )
                kind = "description"
                following = None
                limitations = ["pre_ingestion_edits_and_deleted_bodies_unrecoverable"]
            elif source.endswith("comments"):
                response_comments = await client.rest.issues.async_list_comments(
                    owner, name, number, per_page=size, page=page
                )
                comments: list[BaseModel] = response_comments.parsed_data
                nodes = [n.model_dump(mode="json") for n in comments]
                kind = "comment"
            elif source.endswith("timeline"):
                response_timeline = await client.rest.issues.async_list_events_for_timeline(
                    owner, name, number, per_page=size, page=page
                )
                events: list[BaseModel] = response_timeline.parsed_data
                nodes = [n.model_dump(mode="json") for n in events]
                kind = "event"
            elif source == "pr.commits":
                response_commits = await client.rest.pulls.async_list_commits(
                    owner, name, number, per_page=size, page=page
                )
                commits: list[BaseModel] = response_commits.parsed_data
                nodes = [n.model_dump(mode="json") for n in commits]
                kind = "commit"
                limitations = ["github_pr_commit_list_maximum_250"]
            elif source.endswith("reactions") or source.startswith(
                ("comment.reactions:", "inline.reactions:")
            ):
                if source.startswith("comment.reactions:"):
                    reactions = await client.rest.reactions.async_list_for_issue_comment(
                        owner, name, int(source.partition(":")[2]), per_page=size, page=page
                    )
                elif source.startswith("inline.reactions:"):
                    reactions = (
                        await client.rest.reactions.async_list_for_pull_request_review_comment(
                            owner, name, int(source.partition(":")[2]), per_page=size, page=page
                        )
                    )
                else:
                    reactions = await client.rest.reactions.async_list_for_issue(
                        owner, name, number, per_page=size, page=page
                    )
                nodes = [n.model_dump(mode="json") for n in reactions.parsed_data]
                kind = "reaction"
            elif sha:
                if source == "pr.check_runs":
                    checks = await client.rest.checks.async_list_for_ref(
                        owner, name, sha, filter_="all", per_page=size, page=page
                    )
                    nodes = [n.model_dump(mode="json") for n in checks.parsed_data.check_runs]
                    await _check_workflows(repo, nodes)
                    kind = "check"
                else:
                    statuses = await client.rest.repos.async_list_commit_statuses_for_ref(
                        owner, name, sha, per_page=size, page=page
                    )
                    nodes = [n.model_dump(mode="json") for n in statuses.parsed_data]
                    kind = "status"
                limitations = ["expired_remote_logs_unrecoverable"]
            else:
                raise ValueError("unsupported source")
            if not source.endswith("description"):
                following = (f"{sha}:{page + 1}" if sha else str(page + 1)) if len(nodes) == size else None
            items = []
            for node in nodes:
                if kind == "event" and node.get("event") in (
                    "commented",
                    "reviewed",
                    "committed",
                    "line-commented",
                ):
                    # Canonical comment/review/commit sources own these identities and bodies.
                    continue
                if kind == "commit":
                    commit = node["commit"]
                    node = {
                        **node,
                        "created_at": commit["committer"]["date"],
                        "body": commit["message"],
                    }
                if kind == "comment":
                    children.append(f"comment.reactions:{node['id']}")
                if not (
                    node.get("created_at") or node.get("submitted_at") or node.get("started_at")
                ):
                    limitations.append("source_event_timestamp_unavailable")
                    continue
                comment = Comment.from_rest(node) if kind == "comment" else None
                item = _object(repo.full_name, source, kind, node, comment=comment)
                items.append(item)
    if "reactions" in source:
        limitations.append("reaction_removals_have_no_webhook_or_revision_clock")
    result = SourcePage(
        items=items,
        next_cursor=_cursor(scope, following) if following else None,
        limitations=sorted(set(limitations)),
        child_sources=children,
        issue_labels=issue_labels,
    )
    if len(result.model_dump_json().encode()) > 1_048_576:
        raise GitHubError(GitHubErrorKind.UNEXPECTED_RESPONSE, "console_source_bytes")
    return result


@dataclass(frozen=True)
class ConsoleObservation:
    repo: str
    issue_number: int | None
    pull_numbers: frozenset[int]
    sha: str | None
    ci_source: str | None
    versions: tuple[Observation, ...]


def console_observation(
    repo: str, event_type: str, action: str, target: dict, number: int | None, on_pr: bool,
    sha: str | None, pulls: list[dict], sender: str, attributes: dict[str, dict],
    comment: Comment | None,
) -> ConsoleObservation:
    """Preserve explicit versions even when no workflow consumer accepts the actor."""
    if type(number) is not int or number <= 0:
        number = None
    numbers = {p["number"] for p in pulls if type(p.get("number")) is int and p["number"] > 0}
    if on_pr and number is not None:
        numbers.add(number)
    ci_source = {"check_run": "pr.check_runs", "check_suite": "pr.check_runs", "status": "pr.statuses"}.get(event_type)
    version = _webhook_version(repo, event_type, action, target, on_pr, sender, attributes, comment)
    return ConsoleObservation(repo, None if on_pr else number, frozenset(numbers), sha, ci_source,
                              (version,) if version else ())


def _webhook_version(
    repo: str, event_type: str, action: str, target: dict, on_pr: bool, sender: str, attributes: dict[str, dict],
    comment: Comment | None,
) -> Observation | None:
    match event_type:
        case "issue_comment" | "pull_request_review_comment":
            kind = "comment" if event_type == "issue_comment" else "inline_comment"
            source = "pr.comments" if on_pr else "issue.comments"
        case "pull_request_review":
            kind, source = "review", "pr.reviews"
        case "issues" | "pull_request":
            kind, source = "description", "issue.description" if event_type == "issues" else "pr.description"
        case "check_run" | "status":
            kind, source = "check" if event_type == "check_run" else "status", "webhook"
        case _:
            return None
    if (
        action != "deleted"
        and kind in ("comment", "inline_comment", "review", "description")
        and "body" not in target
    ):
        return None
    try:
        item = _object(repo, source, kind, target, comment=comment)
    except (ValueError, TypeError, KeyError):
        return None
    if action == "deleted":
        # GitHub IDs cannot be resurrected. Keep its remote timestamp, with a separate
        # collection timestamp; a repeated delete delivery remains idempotent.
        item = item.model_copy(
            update={
                "deleted": True,
                "metadata": {**item.metadata, "deletion_time_unavailable": True},
            }
        )
    if event_type in ("issues", "pull_request") and action not in ("edited", "opened", "deleted"):
        actor = sender or "deleted-user"
        meta: dict[str, str | int | bool | None] = {
            **item.metadata,
            "action": str(action),
            "actor": actor,
        }
        for field, value in attributes.items():
            meta[field] = value.get("login") or value.get("name") or value.get("slug")
        # The canonical timeline source owns the action's event identity. Preserve the
        # observed payload on its resource version, not a second delivery-shaped event.
        item = item.model_copy(update={"metadata": meta})
    return item
