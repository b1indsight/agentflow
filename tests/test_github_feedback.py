"""Polling adapters return whole pages and real edit timestamps without SDK sleep/retry."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from githubkit import GitHub

from app.controler.reconciliation.feedback import FeedbackReconciler
from app.github import (
    GitHubApp,
    GitHubError,
    GitHubErrorKind,
    Issue,
    PullRequest,
    Repository,
    ReviewThread,
)
from app.github.threads import fetch_threads, list_review_threads
from tests.github import AsyncEndpoint, install_client, thread_node, thread_page
from tests.github import github_settings as settings


def adapter(tmp_path, monkeypatch, client):
    app = GitHubApp(settings(tmp_path))

    def installation(installation_id, *, auto_retry):
        assert installation_id == 42 and auto_retry is False
        return client

    install_client(monkeypatch, installation)
    return PullRequest(Repository(app.installation(42), "owner/repo"), 17)


@pytest.mark.parametrize("source", ["issue_comments", "pr_comments"])
async def test_graphql_comments_preserve_full_body_and_native_cursor(tmp_path, monkeypatch, source):
    body = "long discussion " * 500
    rows = [{"fullDatabaseId": str(2**33 + i), "body": body,
             "createdAt": "2026-09-07T12:00:00Z",
             "updatedAt": datetime.now(UTC).isoformat(),
             "author": {"login": "human", "__typename": "User"}} for i in range(2)]
    endpoint = AsyncEndpoint({"repository": {"issueOrPullRequest": {"comments": {
        "nodes": rows, "pageInfo": {"hasNextPage": False, "endCursor": "last"},
    }}}})
    app = adapter(tmp_path, monkeypatch, SimpleNamespace(async_graphql=endpoint))
    if source == "issue_comments":
        app = Issue(app.repository, app.number)
    page = await app.fetch_comments(cursor="previous", limit=2)
    assert page.next_cursor is None and len(page.items) == 2
    assert page.items[0].body == body
    assert page.items[0].github_id == 2**33
    assert page.items[0].created_at == datetime(2026, 9, 7, 12, tzinfo=UTC)
    assert page.items[0].updated_at > page.items[0].created_at
    query, variables = endpoint.calls[0][0]
    assert "comments(first:$limit,after:$cursor)" in query and "createdAt" in query
    assert variables == {"owner": "owner", "name": "repo", "number": 17, "cursor": "previous", "limit": 2}


def reviews(**changes):
    return {"repository": {"pullRequest": {"reviews": {
        "nodes": [{"fullDatabaseId": "8589934593", "body": "edited review", "state": "CHANGES_REQUESTED",
                   "updatedAt": "2026-09-09T12:00:00Z", "author": {"login": "alice", "__typename": "User"}}],
        "pageInfo": {"hasNextPage": True, "endCursor": "following"},
    }}}} | changes


async def test_graphql_review_uses_edit_time_and_64_bit_identity(tmp_path, monkeypatch):
    endpoint = AsyncEndpoint(reviews())
    app = adapter(tmp_path, monkeypatch, SimpleNamespace(async_graphql=endpoint))
    page = await app.fetch_reviews(cursor="previous", limit=1)
    assert page.next_cursor == "following"
    assert page.items[0].github_id == 8589934593
    assert page.items[0].updated_at == datetime(2026, 9, 9, 12, tzinfo=UTC)
    assert page.items[0].state == "changes_requested"
    query, variables = endpoint.calls[0][0]
    assert "updatedAt" in query and "submittedAt" not in query
    assert variables["cursor"] == "previous"


async def test_deleted_author_stays_in_batch_but_does_not_become_reviewer_input(tmp_path, monkeypatch):
    # Deleted authors still consume the context quota; durable scanning must keep
    # its previous rule of ignoring feedback without a known reviewer identity.
    data = reviews()
    data["repository"]["pullRequest"]["reviews"]["nodes"][0]["author"] = None
    pr = adapter(tmp_path, monkeypatch, SimpleNamespace(async_graphql=AsyncEndpoint(data)))
    page = await pr.fetch_reviews(limit=1)
    assert len(page.items) == 1 and page.items[0].author is None
    assert page.items[0].body == "edited review" and not page.items[0].is_bot
    scanner = FeedbackReconciler(
        pr.repository.installation.app,
        settle_seconds=0,
        database=Mock(),
    )
    assert scanner._discussion_updates(page, "reviews") == ([], None)


@pytest.mark.parametrize("malformation", ["cursor", "missing"])
async def test_incomplete_graphql_data_never_commits_a_page(tmp_path, monkeypatch, malformation):
    data = reviews()
    if malformation == "missing":
        data["repository"] = None
    else:
        data["repository"]["pullRequest"]["reviews"]["pageInfo"] = {
            "hasNextPage": True,
            "endCursor": "previous",
        }
    app = adapter(tmp_path, monkeypatch, SimpleNamespace(async_graphql=AsyncEndpoint(data)))
    with pytest.raises(GitHubError) as caught:
        await app.fetch_reviews(cursor="previous", limit=1)
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE


async def test_all_thread_reads_preserve_the_same_comment_identity(tmp_path, monkeypatch):
    # Full snapshots and durable polling see the same large IDs, including reply targets.
    thread = thread_node()
    raw = thread["comments"]["nodes"][0]
    raw["replyTo"] = {"fullDatabaseId": str(2**33)}
    raw["author"] = None
    app = GitHubApp(settings(tmp_path))
    client = ThreadClient(thread_page(thread), {"node": thread}, thread_page(thread))
    install_client(monkeypatch, lambda *args, **kwargs: client)

    pr = PullRequest(Repository(app.installation(42), "owner/repo"), 17)
    full = await list_review_threads(pr)
    single = await ReviewThread(pr, "T1").refetch()
    page = await fetch_threads(pr, limit=1)

    observations = (full.threads[0], single, page.items[0])
    assert all(type(item) is ReviewThread and item.pull_request is pr for item in observations)
    assert all(item.comments == single.comments for item in observations)
    comment = full.threads[0].comments.items[0]
    assert (comment.github_id, comment.reply_to_id) == (2**33 + 1, 2**33)
    assert comment.author == "deleted-user" and not comment.is_bot
    assert all("fullDatabaseId" in query and "databaseId" not in query for query, _ in client.calls)


class ThreadClient:
    def __init__(self, *responses):
        self.responses = iter(responses)
        self.calls = []

    async def async_graphql(self, query, variables):
        self.calls.append((query, variables))
        return next(self.responses)


def thread_error_client(errors):
    return GitHub("test-token", auto_retry=False, async_transport=httpx.MockTransport(
        lambda _: httpx.Response(200, json={"data": {"node": None}, "errors": errors}),
    ))


async def test_real_sdk_missing_thread_is_reported_as_not_found(tmp_path, monkeypatch):
    errors = [{"type": "NOT_FOUND", "message": "not accessible", "path": ["node"]}]
    app = adapter(tmp_path, monkeypatch, thread_error_client(errors))
    with pytest.raises(GitHubError) as caught:
        await ReviewThread(app, "T1").fetch_comments(cursor="c20")
    assert caught.value.kind is GitHubErrorKind.NOT_FOUND


@pytest.mark.parametrize("nested", [False, True])
async def test_other_graphql_errors_do_not_skip_unread_feedback(tmp_path, monkeypatch, nested):
    errors = [{"type": "NOT_FOUND", "message": "missing"}]
    if nested:
        errors.append({"type": "FORBIDDEN", "message": "permission"})
    app = adapter(tmp_path, monkeypatch, thread_error_client(errors))
    with pytest.raises(GitHubError):
        if nested:
            await ReviewThread(app, "T1").fetch_comments(cursor="c20")
        else:
            await fetch_threads(app, limit=1)


async def test_thread_batches_and_comment_suffixes_have_independent_cursors(tmp_path, monkeypatch):
    # Each thread keeps its own comment continuation; the outer cursor skips neither thread.
    data = thread_page(
        thread_node(following="comments-A"),
        thread_node("T2", number=2, following="comments-B"),
        following="threads-next",
    )
    client = ThreadClient(data, {"node": thread_node(number=21)}, thread_page(thread_node("T3", 22)))
    app = adapter(tmp_path, monkeypatch, client)
    first = await fetch_threads(app, cursor="threads-before", limit=2)
    assert len(client.calls) == 1
    assert [(item.comments.items[0].github_id, item.comments.next_cursor) for item in first.items] == [
        (2**33 + 1, "comments-A"), (2**33 + 2, "comments-B"),
    ]
    assert all(thread.pull_request is app and not thread.complete for thread in first.items)
    thread = first.items[0]
    second = await thread.fetch_comments(cursor=thread.comments.next_cursor, limit=20)
    third = await fetch_threads(app, cursor=first.next_cursor, limit=1)
    assert thread.comments.items[0].github_id == 2**33 + 1
    assert thread.comments.next_cursor == "comments-A"
    assert second.items[0].github_id == 2**33 + 21 and second.next_cursor is None
    assert third.items[0].thread_id == "T3" and third.items[0].complete and third.next_cursor is None
    assert client.calls[0][1] == {"owner": "owner", "name": "repo", "pr": 17,
                                "cursor": "threads-before", "limit": 2}
    assert client.calls[1][1] == {"id": "T1", "cursor": "comments-A", "limit": 20}
    assert client.calls[2][1]["cursor"] == "threads-next"


@pytest.mark.parametrize("bad", ["duplicate", "cursor", "size", "null"])
async def test_invalid_pages_do_not_masquerade_as_complete(tmp_path, monkeypatch, bad):
    thread = thread_node()
    data = thread_page(thread)
    if bad == "duplicate":
        thread["comments"]["nodes"] *= 2
    elif bad == "cursor":
        thread["comments"]["pageInfo"] = {"hasNextPage": True, "endCursor": None}
    elif bad == "size":
        # Twenty legal 60KB comments exceed the serialized budget through Unicode escapes.
        thread["comments"]["nodes"] = [
            thread_node(number=number)["comments"]["nodes"][0] | {"body": "界" * 20_000}
            for number in range(1, 21)
        ]
    else:
        thread["comments"]["nodes"] = [None]
    app = adapter(tmp_path, monkeypatch, ThreadClient(data))
    with pytest.raises(GitHubError) as caught:
        await fetch_threads(app, limit=1)
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
