"""Immutable review-thread resources and bounded GraphQL traversal."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Annotated, Any

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, PrivateAttr

from app.github._fields import ObservedResource, unobserved_field
from app.github.errors import GitHubError, GitHubErrorKind, translate_errors
from app.github.models.comments import InlineComment, graphql_comment_fields
from app.github.models.pull_requests import PullRequest
from app.github.pagination import Batch, next_cursor, validate_limit

_RESOLVE = """mutation($threadId: ID!) {
  resolveReviewThread(input: {threadId: $threadId}) { thread { isResolved } }
}"""


class ReviewComment(InlineComment):
    """Remote comment identity and content version; node_id is never a thread ID."""

    github_id: int = Field(gt=0)
    node_id: str
    author: str
    is_bot: bool
    updated_at: AwareDatetime


class ReviewThread(ObservedResource):
    """Bind known IDs locally, or retain one query's complete thread evidence.

    `refetch()` returns a new observation. `resolve()` returns a copy with only
    confirmed resolution facts changed; it does not refresh comments or coverage.
    """

    _unobserved_message = "review thread {name} has not been observed"

    thread_id: str = Field(min_length=1)
    repo: str = Field(min_length=1)
    pr_number: int = Field(gt=0)
    path: Annotated[str, unobserved_field()]
    resolved: Annotated[bool, unobserved_field()]
    outdated: Annotated[bool, unobserved_field()]
    comments: Annotated[Batch[ReviewComment], unobserved_field()]
    complete: Annotated[bool, unobserved_field()]
    fetched_at: Annotated[AwareDatetime, unobserved_field()]
    limitations: Annotated[tuple[str, ...], unobserved_field()]
    _pull_request: PullRequest | None = PrivateAttr(default=None)
    _root_comment_id: int | None = PrivateAttr(default=None)

    def __init__(
        self, pull_request: PullRequest | None = None, thread_id: str | None = None, *,
        root_comment_id: int | None = None, **facts: Any,
    ) -> None:
        if pull_request is not None:
            if not isinstance(pull_request, PullRequest):
                raise ValueError("review thread parent must be a PullRequest")
            repo, number = pull_request.repository.full_name, pull_request.number
            observed_repo = facts.pop("repo", repo)
            observed_number = facts.pop("pr_number", number)
            if observed_repo.casefold() != repo.casefold() or observed_number != number:
                raise ValueError("review thread facts do not match the bound pull request")
            facts.update(repo=repo, pr_number=number)
        if "comments" in facts:
            # Revalidate local model copies too, so mutable input cannot enter facts.
            raw = facts["comments"]
            comments = Batch[ReviewComment].model_validate(
                raw.model_dump() if isinstance(raw, Batch) else raw,
            )
            facts["comments"] = comments
        self._validate_root_comment_id(root_comment_id, comments.items if "comments" in facts else ())
        if thread_id is not None:
            facts["thread_id"] = thread_id
        super().__init__(**facts)
        self._pull_request = pull_request
        self._root_comment_id = root_comment_id

    @staticmethod
    def _validate_root_comment_id(
        root_comment_id: int | None, comments: tuple[ReviewComment, ...],
    ) -> None:
        if root_comment_id is not None:
            if type(root_comment_id) is not int or root_comment_id <= 0:
                raise ValueError("root comment ID must be a positive database ID")
            roots = {comment.github_id for comment in comments if comment.reply_to_id is None}
            if roots and roots != {root_comment_id}:
                raise ValueError("root comment ID does not match the observed review thread")

    @property
    def pull_request(self) -> PullRequest:
        if self._pull_request is None:
            raise AttributeError("review thread has no bound pull request")
        return self._pull_request

    @property
    def root_comment_id(self) -> int | None:
        return self._root_comment_id

    async def refetch(self) -> ReviewThread:
        reader = ThreadReader(self.pull_request, auto_retry=True)
        with translate_errors("get_review_thread"):
            observed, _ = await reader.one(self.thread_id, root_comment_id=self.root_comment_id)
            return observed

    async def fetch_comments(
        self, *, cursor: str | None = None, limit: int = 20, include_diff_hunk: bool = False,
    ) -> Batch[ReviewComment]:
        """Request one comment batch from this thread using its native comment cursor.

        A thread removed during traversal raises NOT_FOUND; scanners own the decision
        to advance to the next thread rather than hiding that failure in this query.
        """
        from githubkit.exception import GraphQLFailed

        validate_limit(limit)
        pr = self.pull_request
        client = pr.repository.installation._client(auto_retry=False)
        with translate_errors("review_thread_comments"):
            try:
                data = await client.async_graphql(_comments_query(include_diff_hunk), {
                    "id": self.thread_id, "cursor": cursor, "limit": limit,
                })
            except GraphQLFailed as error:
                errors = error.response.errors or []
                if (error.response.data != {"node": None} or not errors
                        or any(item.type != "NOT_FOUND" for item in errors)):
                    raise
                data = {"node": None}
            if data.get("errors") or len(json.dumps(data).encode()) > MAX_THREAD_BYTES:
                raise ValueError("partial or oversized thread response")
            node = data["node"]
            if node is None:
                raise GitHubError(GitHubErrorKind.NOT_FOUND, "review_thread_comments", status_code=404)
            if (node["id"] != self.thread_id
                    or not belongs_to_pr(node, pr.repository.full_name, pr.number)):
                raise ValueError("thread identity changed")
            batch, valid, _ = decode_comment_batch(node["comments"], cursor, limit)
            if not valid:
                raise ValueError("missing or duplicate comment identity")
            return batch

    async def find_reply(self, marker: str) -> int | None:
        """Find an exact bot marker; incomplete coverage cannot prove absence."""
        bot_login = (await self.pull_request.repository.installation.app.resolve_bot_login()).casefold()
        reader = ThreadReader(self.pull_request, auto_retry=True)
        with translate_errors("get_review_thread"):
            observed, reply_id = await reader.one(
                self.thread_id, root_comment_id=self.root_comment_id, reply_marker=(bot_login, marker),
            )
        if reply_id is not None:
            return reply_id
        if not observed.complete:
            raise GitHubError(GitHubErrorKind.UNEXPECTED_RESPONSE, "find_review_reply")
        return None

    async def fetch_resolution(self) -> bool:
        client = self.pull_request.repository.installation._client(auto_retry=True)

        with translate_errors("review_thread_resolved"):
            data = await client.async_graphql(
                "query($id:ID!){node(id:$id){... on PullRequestReviewThread{isResolved}}}",
                {"id": self.thread_id},
            )
            value = data["node"]["isResolved"]
            if not isinstance(value, bool):
                raise TypeError("missing review thread resolution state")
            return value

    async def reply(self, body: str) -> int:
        """Reply using the known root database ID, without looking up the thread."""
        root_comment_id = self.root_comment_id
        if root_comment_id is None:
            raise ValueError("reply requires a known root comment database ID")
        repo = self.pull_request.repository
        client = repo.installation._client(auto_retry=False)

        with translate_errors("reply_review_thread"):
            response = await client.rest.pulls.async_create_reply_for_review_comment(
                repo.owner, repo.name, self.pull_request.number, root_comment_id, body=body,
            )
            return int(response.parsed_data.id)

    async def resolve(self) -> ReviewThread:
        client = self.pull_request.repository.installation._client(auto_retry=False)

        with translate_errors("resolve_review_thread"):
            data = await client.async_graphql(_RESOLVE, {"threadId": self.thread_id})
            confirmed = data["resolveReviewThread"]["thread"]["isResolved"]
            if confirmed is not True:
                raise TypeError("missing confirmed review thread resolution")
            return self.model_copy(update={"resolved": confirmed})


class ReviewThreads(BaseModel):
    """A bounded scan of thread resources; limitations prevent automated resolution."""

    model_config = ConfigDict(frozen=True)
    repo: str
    pr_number: int
    fetched_at: AwareDatetime
    threads: tuple[ReviewThread, ...] = ()
    limitations: tuple[str, ...] = ()

    @property
    def complete(self) -> bool:
        return not self.limitations and all(
            "complete" in thread.model_fields_set and thread.complete for thread in self.threads
        )


MAX_THREAD_REQUESTS = 50
MAX_THREAD_BYTES = 2_000_000

THREAD_METADATA = """
id isResolved isOutdated path
pullRequest { number repository { nameWithOwner } }
"""


def _comment_fields(include_diff_hunk: bool) -> str:
    # Wide context scans can exceed the response limit if every comment includes code.
    excerpt = "diffHunk" if include_diff_hunk else ""
    return """
  nodes { fullDatabaseId id body updatedAt author { login __typename }
          replyTo { fullDatabaseId } originalCommit { oid } """ + excerpt + """ }
  pageInfo { hasNextPage endCursor }
"""


def _comments_query(include_diff_hunk: bool = False) -> str:
    return (
        "query($id:ID!,$cursor:String,$limit:Int!){node(id:$id){... on PullRequestReviewThread{"
        + THREAD_METADATA + "comments(first:$limit,after:$cursor){" + _comment_fields(include_diff_hunk) + "}}}}"
    )


def _threads_query(include_diff_hunk: bool = False) -> str:
    fields = THREAD_METADATA + "comments(first:20){" + _comment_fields(include_diff_hunk) + "}"
    return """
query($owner:String!,$name:String!,$pr:Int!,$cursor:String,$limit:Int!){
repository(owner:$owner,name:$name){pullRequest(number:$pr){
reviewThreads(first:$limit,after:$cursor){nodes{
""" + fields + "} pageInfo {hasNextPage endCursor}}}}}"


def belongs_to_pr(node: dict[str, Any], repo: str, pr: int) -> bool:
    """Check the remote PR identity before accepting any thread fragment."""
    pull = node["pullRequest"]
    return pull["number"] == pr and pull["repository"]["nameWithOwner"].casefold() == repo.casefold()


def decode_comment_batch(
    connection: dict[str, Any], cursor: str | None, limit: int, *,
    reply_marker: tuple[str, str] | None = None,
) -> tuple[Batch[ReviewComment], bool, set[int]]:
    """Return accepted comments, page integrity and matching bot IDs before display filtering."""
    raw_comments = connection["nodes"]
    if len(raw_comments) > limit:
        raise ValueError("invalid comment page size")
    comments: list[ReviewComment] = []
    ids: set[int] = set()
    matches: set[int] = set()
    complete = True
    for raw in raw_comments:
        if raw is None:
            complete = False
            continue
        fields = graphql_comment_fields(raw)
        if fields["author"] is None:
            fields["author"] = "deleted-user"
        comment = ReviewComment(
            **fields, diff_hunk=raw.get("diffHunk"),
            reply_to_id=raw["replyTo"]["fullDatabaseId"] if raw["replyTo"] else None,
            original_commit_id=raw["originalCommit"]["oid"] if raw["originalCommit"] else None,
        )
        if comment.github_id in ids:
            complete = False
            continue
        ids.add(comment.github_id)
        comments.append(comment)
        # Only the accepted node supplies the original text. Display filtering removes HTML markers.
        if reply_marker and comment.is_bot:
            login, marker = reply_marker
            if comment.author.casefold() == login and marker in raw["body"].splitlines():
                matches.add(comment.github_id)
    following = next_cursor(connection, cursor)
    if not raw_comments and following:
        raise ValueError("empty comment continuation")
    return Batch[ReviewComment](items=tuple(comments), next_cursor=following), complete, matches


def decode_thread(
    node: dict[str, Any], pull_request: PullRequest, *, reply_marker: tuple[str, str] | None = None,
) -> tuple[ReviewThread, set[int]]:
    """Decode a thread's first comment batch; callers still establish coverage."""
    comments, valid, matches = decode_comment_batch(node["comments"], None, 20, reply_marker=reply_marker)
    return ReviewThread(
        pull_request, node["id"], path=node["path"],
        resolved=node["isResolved"], outdated=node["isOutdated"], comments=comments,
        complete=valid and bool(comments.items) and comments.next_cursor is None,
        fetched_at=datetime.now(UTC), limitations=() if valid else ("thread:invalid-comments",),
    ), matches


async def fetch_threads(
    pr: PullRequest, *, cursor: str | None = None, limit: int = 100, include_diff_hunk: bool = False,
) -> Batch[ReviewThread]:
    """Request threads with their first 20 comments and independent comment cursors."""
    validate_limit(limit)
    repo = pr.repository
    client = repo.installation._client(auto_retry=False)
    with translate_errors("review_threads"):
        data = await client.async_graphql(_threads_query(include_diff_hunk), {
            "owner": repo.owner, "name": repo.name, "pr": pr.number, "cursor": cursor, "limit": limit,
        })
        if data.get("errors") or len(json.dumps(data).encode()) > MAX_THREAD_BYTES:
            raise ValueError("partial or oversized thread batch")
        connection = data["repository"]["pullRequest"]["reviewThreads"]
        following = next_cursor(connection, cursor)
        nodes = connection["nodes"]
        if len(nodes) > limit or (not nodes and following):
            raise ValueError("invalid thread batch size")
        threads = []
        for node in nodes:
            if node is None or not belongs_to_pr(node, repo.full_name, pr.number):
                raise ValueError("missing or foreign thread")
            thread, _ = decode_thread(node, pr)
            if thread.limitations:
                raise ValueError("missing or duplicate comment identity")
            threads.append(thread)
        if len({thread.thread_id for thread in threads}) != len(threads):
            raise ValueError("duplicate thread identity")
        return Batch[ReviewThread](items=tuple(threads), next_cursor=following)


async def list_review_threads(pr: PullRequest) -> ReviewThreads:
    """Read threads and their comments within a shared traversal budget."""
    reader = ThreadReader(pr, auto_retry=False)
    with translate_errors("list_review_threads"):
        return await reader.all()


class ThreadReader:
    """One read budget shared by thread pages and each thread's independent comment pages."""

    def __init__(self, pull_request: PullRequest, *, auto_retry: bool) -> None:
        self.pull_request = pull_request
        repo = pull_request.repository
        self.client = repo.installation._client(auto_retry=auto_retry)
        self.snapshot = ReviewThreads(repo=repo.full_name, pr_number=pull_request.number,
                                      fetched_at=datetime.now(UTC))
        self._threads: list[ReviewThread] = []
        self._limitations: list[str] = []
        self.requests = 0
        self.bytes = 0

    async def _read(self, query: str, variables: dict[str, object]) -> dict[str, Any] | None:
        if self.requests >= MAX_THREAD_REQUESTS or self.bytes >= MAX_THREAD_BYTES:
            self._limitations.append("threads:budget-exhausted")
            return None
        self.requests += 1
        data = await self.client.async_graphql(query, variables)
        if data.get("errors"):
            raise GitHubError(GitHubErrorKind.UNEXPECTED_RESPONSE, "review_threads")
        self.bytes += len(json.dumps(data).encode())
        if self.bytes > MAX_THREAD_BYTES:
            self._limitations.append("threads:byte-limit")
            return None
        return data

    def _cursor(self, page: dict[str, Any], seen: set[str]) -> str | None:
        try:
            cursor = next_cursor(page, None)
        except ValueError:
            self._limitations.append("threads:invalid-cursor")
            return None
        if cursor is None:
            return None
        if cursor in seen:
            self._limitations.append("threads:invalid-cursor")
            return None
        seen.add(cursor)
        return cursor

    async def _thread(
        self, node: dict[str, Any], *, reply_marker: tuple[str, str] | None = None,
    ) -> int | None:
        pull = node["pullRequest"]
        if not belongs_to_pr(node, self.snapshot.repo, self.snapshot.pr_number):
            self._limitations.append("thread:identity-mismatch")
            return None
        thread, matches = decode_thread(node, self.pull_request, reply_marker=reply_marker)
        reply_id = None
        fragment = thread
        comments = []
        seen: set[str] = set()
        ids: set[int] = set()
        complete = not fragment.limitations
        page = node["comments"]
        while True:
            for comment in fragment.comments.items:
                if comment.github_id in ids:
                    complete = False
                    continue
                ids.add(comment.github_id)
                comments.append(comment)
                if reply_id is None and comment.github_id in matches:
                    reply_id = comment.github_id
            cursor = self._cursor(page, seen)
            if cursor is None:
                break
            data = await self._read(_comments_query(), {"id": node["id"], "cursor": cursor, "limit": 20})
            follow = data.get("node") if data else None
            if (not follow or follow["id"] != node["id"]
                    or follow["pullRequest"] != pull):
                complete = False
                break
            page = follow["comments"]
            fragment, matches = decode_thread(follow, self.pull_request, reply_marker=reply_marker)
            complete &= not fragment.limitations
        self._threads.append(thread.model_copy(update={
            "comments": Batch[ReviewComment](items=tuple(comments)), "complete": complete and bool(comments),
        }))
        return reply_id

    async def one(
        self, thread_id: str, *, root_comment_id: int | None = None, reply_marker: tuple[str, str] | None = None,
    ) -> tuple[ReviewThread, int | None]:
        """Return bounded evidence and the first matching reply ID after validating the root."""
        data = await self._read(_comments_query(), {"id": thread_id, "cursor": None, "limit": 20})
        node = data.get("node") if data else None
        reply_id = None
        if node and node["id"] == thread_id:
            reply_id = await self._thread(node, reply_marker=reply_marker)
        else:
            self._limitations.append("thread:missing-node")
        observations = {"fetched_at": self.snapshot.fetched_at,
                        "limitations": tuple(self._limitations)}
        if self._threads:
            thread = self._threads[0]
            observed = thread.model_copy(update={
                **observations, "complete": thread.complete and not self._limitations,
            })
        else:
            observed = ReviewThread(
                self.pull_request, thread_id, complete=False, comments=Batch[ReviewComment](),
                fetched_at=self.snapshot.fetched_at, limitations=tuple(self._limitations),
            )
        # The root can occur after the first comment page; bind only the final observation.
        observed._validate_root_comment_id(root_comment_id, observed.comments.items)
        observed._root_comment_id = root_comment_id
        return observed, reply_id

    async def all(self) -> ReviewThreads:
        owner, name = self.snapshot.repo.split("/")
        cursor = None
        seen: set[str] = set()
        ids: set[str] = set()
        while True:
            data = await self._read(_threads_query(), {"owner": owner, "name": name,
                "pr": self.snapshot.pr_number, "cursor": cursor, "limit": 100})
            if data is None:
                break
            pull = (data.get("repository") or {}).get("pullRequest")
            if pull is None:
                self._limitations.append("threads:missing-pr")
                break
            page = pull["reviewThreads"]
            for node in page["nodes"]:
                if node is None or node["id"] in ids:
                    self._limitations.append("thread:missing-or-duplicate")
                    continue
                ids.add(node["id"])
                await self._thread(node)
            cursor = self._cursor(page, seen)
            if cursor is None:
                break
        return self.snapshot.model_copy(update={
            "threads": tuple(self._threads), "limitations": tuple(self._limitations),
        })
