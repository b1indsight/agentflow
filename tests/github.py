"""Explicit recording resources for control tests; App owns identity and remote state."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import httpx
from githubkit import AppAuthStrategy, GitHub
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from app import github
from app.controler.config import ServerSettings
from app.github import repositories as repo_api
from tests.review_memory import review_context

if TYPE_CHECKING:
    from githubkit_schemas.latest.models import DiffEntry, PullRequestReviewComment

# Mixed control/SDK cases call the particular native operation explicitly.
NATIVE_ISSUE_COMMENT = github.Issue.comment
NATIVE_ISSUE_FIND_COMMENT = github.Issue.find_comment
NATIVE_ISSUE_ADD_LABEL = github.Issue.add_label
NATIVE_ISSUE_FETCH_LABELS = github.Issue.fetch_labels
NATIVE_FETCH_REF = repo_api.fetch_ref
NATIVE_PULL_REQUEST_REFETCH = github.PullRequest.refetch
NATIVE_THREAD_REFETCH = github.ReviewThread.refetch


class RecordingGitHub(github.GitHubApp):
    """Mutable remote state shared by explicitly installed recording resource methods."""

    model_config = ConfigDict(frozen=False, extra="allow")
    app_id: int = 1
    comments: list[str] = Field(default_factory=list)
    comment_bodies: list[str] = Field(default_factory=list)
    pull_request: github.PullRequest | None = None
    opened: list[str] = Field(default_factory=list)
    review_requests: list[list[str]] = Field(default_factory=list)
    labels: list[list[str]] = Field(default_factory=list)
    refs: dict[str, str] | None = None
    threads: list[github.ReviewThread] = Field(default_factory=list)
    thread_replies: list[str] = Field(default_factory=list)
    resource_calls: list[dict[str, Any]] = Field(default_factory=list)

    def __init__(self, **extra: Any) -> None:
        BaseModel.__init__(self, app_id=1, **extra)
        self._bot_login = "agentflow[bot]"
        self._sdk = GitHub(AppAuthStrategy(1, "unused-test-key"))


def record_call(repo: github.Repository, operation: str, **identity: Any) -> RecordingGitHub:
    """Record the actual bound identity; explicitly selected tests require recording state."""
    state = repo.installation.app
    assert isinstance(state, RecordingGitHub), "recording_resources requires RecordingGitHub"
    state.resource_calls.append({
        "operation": operation, "installation_id": repo.installation.installation_id,
        "repo": repo.full_name, **identity,
    })
    return state


async def record_fetch_repository(installation: github.Installation, full_name: str) -> github.Repository:
    repo = github.Repository(installation, full_name, default_branch="trunk", archived=False)
    record_call(repo, "fetch_repository")
    return repo


async def record_create_push_capability(installation: github.Installation, full_name: str) -> github.PushCapability:
    record_call(github.Repository(installation, full_name), "create_push_capability")
    return github.PushCapability(
        token=SecretStr("push-token"), repository=full_name,
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
        bot_login=installation.app.bot_login, bot_user_id=7654321,
    )


async def record_fetch_ref(
    installation: github.Installation, full_name: str, branch: str, *, retry_transient: bool = False,
) -> github.RemoteRef:
    state = record_call(github.Repository(installation, full_name), "fetch_ref")
    if state.refs is not None:
        if branch not in state.refs:
            raise github.GitHubError(github.GitHubErrorKind.NOT_FOUND, "get_ref", status_code=404)
        return github.RemoteRef(branch=branch, sha=state.refs[branch])
    return github.RemoteRef(branch=branch, sha="abc123")


class RecordingRepository(github.Repository):
    """Repository operations with production signatures and real parent identities."""

    async def compare_commits(self, base: str, head: str) -> bool:
        record_call(self, "compare_commits")
        return True


async def record_find_pull_request_by_head(repo: github.Repository, branch: str) -> github.PullRequest | None:
    state = record_call(repo, "find_pull_request_by_head")
    if state.pull_request is None:
        return None
    return github.PullRequest(repo, **state.pull_request.model_dump(exclude_unset=True))


async def record_open_pull_request(repo: github.Repository, head: str, base: str, title: str, body: str) -> github.PullRequest:
    state = record_call(repo, "open_pull_request")
    state.opened.append(head)
    state.pull_request = github.PullRequest(
        repo, number=17, state="open", head_branch=head, head_sha="abc123", base_branch=base,
    )
    return state.pull_request


class RecordingIssue(github.Issue):
    """Issue reads and the comment/label operations shared with pull requests."""

    async def refetch(self) -> github.Issue:
        record_call(self.repository, "fetch_issue", number=self.number)
        return github.Issue(self.repository, self.number, title="Real issue", body="Real body", state="open")

    async def comment(self, body: str) -> int:
        state = record_call(self.repository, "comment", number=self.number)
        state.comment_bodies.append(body)
        state.comments.append(body.split("\n\n<!-- flowtool:effect:")[0])
        return len(state.comment_bodies)

    async def find_comment(self, marker: str) -> int | None:
        state = record_call(self.repository, "find_comment", number=self.number)
        return next((index + 1 for index, body in enumerate(state.comment_bodies)
                     if marker in body), None)

    async def fetch_labels(self) -> list[str]:
        state = record_call(self.repository, "fetch_labels", number=self.number)
        return state.labels[-1] if state.labels else []

    async def add_label(self, label: str) -> None:
        state = record_call(self.repository, "add_label", number=self.number)
        state.labels.append([*await self.fetch_labels(), label])

    async def remove_label(self, label: str) -> None:
        state = record_call(self.repository, "remove_label", number=self.number)
        state.labels.append([item for item in await self.fetch_labels()
                             if item.casefold() != label.casefold()])

    async def fetch_comments(self, *, cursor: str | None = None, limit: int = 50) -> github.Batch[github.RemoteFeedback]:
        record_call(self.repository, "list_issue_comments_page", number=self.number)
        return github.Batch[github.RemoteFeedback]()


class RecordingPullRequest(github.PullRequest):
    """PR observations and writes; ordinary Issue endpoints are installed separately."""

    async def refetch(self) -> github.PullRequest:
        state = record_call(self.repository, "fetch_pull_request", number=self.number)
        pr = review_context().pull_request
        assert pr is not None
        details = pr.model_dump(exclude_unset=True)
        if state.pull_request is not None:
            details.update(state.pull_request.model_dump(exclude_unset=True))
        return github.PullRequest(self.repository, **(details | {
            "number": self.number, "repo": self.repository.full_name,
        }))

    async def fetch_reviewers(self, *, since: datetime) -> set[str]:
        state = record_call(self.repository, "fetch_reviewers", number=self.number)
        return set(state.review_requests[-1]) if state.review_requests else set()

    async def request_reviewers(self, reviewers: list[str]) -> None:
        state = record_call(self.repository, "request_reviewers", number=self.number)
        state.review_requests.append(reviewers)

    async def fetch_comments(self, *, cursor: str | None = None, limit: int = 50) -> github.Batch[github.RemoteFeedback]:
        record_call(self.repository, "list_pr_comments_page", number=self.number)
        return github.Batch[github.RemoteFeedback]()

    async def fetch_reviews(self, *, cursor: str | None = None, limit: int = 50) -> github.Batch[github.RemoteFeedback]:
        record_call(self.repository, "fetch_reviews", number=self.number)
        return github.Batch[github.RemoteFeedback]()

    async def list_files(self) -> AsyncIterator[DiffEntry]:
        record_call(self.repository, "list_files", number=self.number)
        items: tuple[DiffEntry, ...] = ()
        for item in items:
            yield item

    async def list_review_comments(self) -> AsyncIterator[PullRequestReviewComment]:
        record_call(self.repository, "list_review_comments", number=self.number)
        items: tuple[PullRequestReviewComment, ...] = ()
        for item in items:
            yield item


async def record_list_review_threads(pr: github.PullRequest) -> github.ReviewThreads:
    state = record_call(pr.repository, "list_review_threads", number=pr.number)
    return github.ReviewThreads(
        repo=pr.repository.full_name, pr_number=pr.number, fetched_at=datetime.now(UTC),
        threads=tuple(github.ReviewThread(pr, **thread.model_dump(exclude_unset=True))
                      for thread in state.threads),
    )


async def record_fetch_threads(pr: github.PullRequest, *, cursor: str | None = None, limit: int = 100) -> github.Batch[github.ReviewThread]:
    state = record_call(pr.repository, "fetch_threads", number=pr.number)
    return github.Batch[github.ReviewThread](items=tuple(state.threads))


class RecordingReviewThread(github.ReviewThread):
    """Thread observations and confirmed writes without extra identity lookups."""

    async def fetch_comments(self, *, cursor: str | None = None, limit: int = 20) -> github.Batch[github.ReviewComment]:
        record_call(self.pull_request.repository, "fetch_thread_comments", number=self.pull_request.number,
                    thread_id=self.thread_id)
        return github.Batch[github.ReviewComment]()

    async def refetch(self) -> github.ReviewThread:
        pr = self.pull_request
        state = record_call(pr.repository, "fetch_review_thread", number=pr.number,
                            thread_id=self.thread_id)
        observed = next((thread for thread in state.threads
                         if thread.thread_id == self.thread_id), None)
        if observed is None:
            return github.ReviewThread(
                pr, self.thread_id, root_comment_id=self.root_comment_id,
                comments=github.Batch[github.ReviewComment](), complete=False, fetched_at=datetime.now(UTC),
                limitations=("thread:missing-node",),
            )
        return github.ReviewThread(
            pr, self.thread_id, root_comment_id=self.root_comment_id,
            **(observed.model_dump(exclude={"thread_id"}, exclude_unset=True) | {
                "fetched_at": datetime.now(UTC), "limitations": (),
            }),
        )

    async def find_reply(self, marker: str) -> int | None:
        pr = self.pull_request
        state = record_call(pr.repository, "find_review_reply", number=pr.number,
                            thread_id=self.thread_id)
        return next((index + 1 for index, body in enumerate(state.thread_replies)
                     if marker in body.splitlines()), None)

    async def reply(self, body: str) -> int:
        if self.root_comment_id is None:
            raise ValueError("reply requires a known root comment database ID")
        pr = self.pull_request
        state = record_call(pr.repository, "reply_review_thread", number=pr.number,
                            thread_id=self.thread_id)
        state.thread_replies.append(body)
        return len(state.thread_replies)

    async def fetch_resolution(self) -> bool:
        pr = self.pull_request
        record_call(pr.repository, "fetch_thread_resolution", number=pr.number,
                    thread_id=self.thread_id)
        return False

    async def resolve(self) -> github.ReviewThread:
        pr = self.pull_request
        state = record_call(pr.repository, "resolve_review_thread", number=pr.number,
                            thread_id=self.thread_id)
        state.threads = [thread.model_copy(update={"resolved": True})
                         if thread.thread_id == self.thread_id else thread for thread in state.threads]
        return self.model_copy(update={"resolved": True})


def thread_node(thread="T1", number=1, *, following=None):
    return {
        "id": thread, "isResolved": True, "isOutdated": False, "path": "app.py",
        "pullRequest": {"number": 17, "repository": {"nameWithOwner": "owner/repo"}},
        "comments": {
            "nodes": [{"fullDatabaseId": str(2**33 + number), "id": f"C{number}", "body": "Fix this",
                       "updatedAt": "2026-09-09T00:00:00Z", "author": {"login": "alice", "__typename": "User"},
                       "replyTo": None, "originalCommit": {"oid": "a" * 40}}],
            "pageInfo": {"hasNextPage": following is not None, "endCursor": following},
        },
    }


def thread_page(*threads, following=None):
    return {"repository": {"pullRequest": {"reviewThreads": {
        "nodes": list(threads),
        "pageInfo": {"hasNextPage": following is not None, "endCursor": following},
    }}}}


class AsyncEndpoint:
    def __init__(self, result: Any = None, error: Exception | None = None) -> None:
        self.result, self.error = result, error
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((args, kwargs))
        if self.error is not None:
            raise self.error
        return self.result


def rest_client(**resources: dict[str, Any]) -> SimpleNamespace:
    """Expose only the GitHubKit REST methods scripted by the caller."""
    return SimpleNamespace(rest=SimpleNamespace(**{
        name: SimpleNamespace(**methods) for name, methods in resources.items()
    }))


def response(data: Any) -> SimpleNamespace:
    return SimpleNamespace(parsed_data=data)


def github_settings(tmp_path: Path) -> ServerSettings:
    key = tmp_path / "app.pem"
    key.write_text("test-private-key")
    return ServerSettings(
        database_url="postgresql://localhost/agentflow",
        github_app_id=123, github_private_key_path=key,
    )


def install_client(monkeypatch: Any, factory: Any) -> None:
    def client(installation: github.Installation, *, auto_retry: bool = True) -> Any:
        return factory(installation.installation_id, auto_retry=auto_retry)
    monkeypatch.setattr(github.Installation, "_client", client)


def app_client(monkeypatch: Any, factory: Any) -> None:
    monkeypatch.setattr(github.GitHubApp, "_client", lambda self, **kwargs: factory(**kwargs))


def patch_bot_app(monkeypatch: Any, *, slug: str = "agentflow-bot", app_id: int = 123) -> AsyncEndpoint:
    get_app = AsyncEndpoint(response(SimpleNamespace(id=app_id, slug=slug)))
    app_client(monkeypatch, lambda **kwargs: rest_client(apps={"async_get_authenticated": get_app}))
    return get_app


def json_transport(handler: Callable[[httpx.Request], Any]) -> httpx.MockTransport:
    def wrapped(request: httpx.Request) -> httpx.Response:
        out = handler(request)
        if isinstance(out, httpx.Response):
            return out
        if isinstance(out, tuple) and len(out) == 2 and isinstance(out[0], int):
            return httpx.Response(out[0], json=out[1])
        return httpx.Response(200, json=out)
    return httpx.MockTransport(wrapped)


def mock_sdk(handler: Callable[[httpx.Request], Any], *, auto_retry: Any = None, **kwargs: Any) -> GitHub:
    return GitHub("test-token", auto_retry=auto_retry, async_transport=json_transport(handler), **kwargs)


def patch_sdk(
    monkeypatch: Any, handler: Callable[[httpx.Request], Any], *, auto_retry: Any = None, **kwargs: Any,
) -> GitHub:
    sdk = mock_sdk(handler, auto_retry=auto_retry, **kwargs)
    install_client(monkeypatch, lambda _, **_kw: sdk)
    return sdk


def graphql_connection(nodes: Sequence[Any] = (), cursor: str | None = None) -> dict[str, Any]:
    return {"nodes": list(nodes), "pageInfo": {"hasNextPage": cursor is not None, "endCursor": cursor}}


def graphql_comment(
    number: int | str, *, body: str = "Fix this", author: str | None = "alice",
    bot: bool | None = None, updated_at: str = "2026-09-07T10:00:00Z",
    reply_to: int | str | None = None, oid: str = "baseline",
) -> dict[str, Any]:
    is_bot = ("[bot]" in author) if (bot is None and author) else bool(bot)
    return {
        "fullDatabaseId": number, "id": f"C{number}", "body": body, "updatedAt": updated_at,
        "author": {"login": author, "__typename": "Bot" if is_bot else "User"} if author else None,
        "replyTo": {"fullDatabaseId": reply_to} if reply_to is not None else None,
        "originalCommit": {"oid": oid},
    }


def graphql_thread(
    identifier: str = "T1", comments: Sequence[Any] | None = None, cursor: str | None = None, *,
    path: str = "app.py", pr_number: int = 17, repo: str = "owner/repo",
    resolved: bool = False, outdated: bool = False,
) -> dict[str, Any]:
    return {
        "id": identifier, "path": path, "isResolved": resolved, "isOutdated": outdated,
        "pullRequest": {"number": pr_number, "repository": {"nameWithOwner": repo}},
        "comments": graphql_connection(comments or (), cursor),
    }


def graphql_router(
    *routes: tuple[str | Callable[[str, dict[str, Any]], bool], Any],
    default: Any = None,
    on_call: Callable[[str, dict[str, Any]], Any] | None = None,
) -> Callable[[str, dict[str, Any]], Awaitable[Any]]:
    async def graphql(query: str, variables: dict[str, Any]) -> Any:
        if on_call is not None:
            on_call(query, variables)
        for match, target in routes:
            hit = match(query, variables) if callable(match) else (match in query or match in variables)
            if hit:
                if isinstance(target, BaseException):
                    raise target
                return target(query, variables) if callable(target) else deepcopy(target)
        if isinstance(default, BaseException):
            raise default
        if default is not None:
            return default(query, variables) if callable(default) else deepcopy(default)
        raise AssertionError(f"unexpected graphql query: {query[:60]}")
    return graphql
