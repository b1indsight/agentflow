"""Thread identity, independent pagination and App-owned reply recovery at the SDK boundary."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from githubkit.exception import GraphQLFailed
from githubkit.graphql.models import GraphQLResponse

from app import github
from app.github.errors import translate_errors
from app.github.models import threads as github_threads
from tests import github as github_fakes
from tests.github import (
    github_settings as settings,
)
from tests.github import (
    graphql_connection as connection,
)


def test_identity_only_thread_never_proves_coverage():
    # Recovery can know a thread ID before reading its comments or resolution.
    identity = github.ReviewThread(thread_id="T1", repo="owner/repo", pr_number=17)
    scan = github.ReviewThreads(repo="owner/repo", pr_number=17, fetched_at=datetime.now(UTC),
                         threads=(identity,))
    assert not scan.complete
    restored = github.ReviewThreads.model_validate_json(scan.model_dump_json())
    assert type(restored.threads[0]) is github.ReviewThread and not restored.complete
    assert restored.threads[0].model_dump() == {
        "thread_id": "T1", "repo": "owner/repo", "pr_number": 17,
    }
    with pytest.raises(AttributeError):
        _ = restored.threads[0].resolved


def comment(number, *, author="alice", bot=False, body="Fix this", reply_to=None):
    return github_fakes.graphql_comment(str(number), author=author, bot=bot, body=body,
                           reply_to=str(reply_to) if reply_to is not None else None)


def thread(number=1, *, comments=None, cursor=None):
    return github_fakes.graphql_thread(f"T{number}", comments or [comment(number)], cursor)


@pytest.fixture
def pr(tmp_path):
    app = github.GitHubApp(settings(tmp_path))
    return github.PullRequest(github.Repository(app.installation(1), "owner/repo"), 17)


async def test_threads_and_comments_have_independent_cursors(pr, monkeypatch):
    calls = []

    async def graphql(query, variables):
        calls.append(variables)
        if "id" in variables:
            assert variables == {"id": "T1", "cursor": "comments-1", "limit": 20}
            return {"node": thread(comments=[comment(999)])}
        first = variables["cursor"] is None
        nodes = [thread(i) for i in range(1, 101)] if first else [thread(101)]
        if first:
            nodes[0] = thread(comments=[comment(i) for i in range(201, 221)],
                              cursor="comments-1")
        return {"repository": {"pullRequest": {
            "reviewThreads": connection(nodes, "threads-1" if first else None)}}}

    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    result = await github_threads.list_review_threads(pr)
    assert result.complete and len(result.threads) == 101
    assert len(result.threads[0].comments.items) == 21
    assert result.threads[0].comments.items[-1].node_id == "C999"
    assert calls[-1]["cursor"] == "threads-1"


@pytest.mark.parametrize("fault", [
    "cursor", "missing-node", "duplicate-comment", "missing-comment", "renamed-repository",
])
async def test_invalid_thread_reads_never_look_complete(pr, monkeypatch, fault):
    async def graphql(query, variables):
        if fault == "missing-node":
            return {"node": None}
        node = thread(cursor="same" if fault == "cursor" else None)
        if fault == "duplicate-comment":
            # A response can encode the same ID as either a number or a string.
            node["comments"]["nodes"].append(comment(1) | {"fullDatabaseId": 1})
        elif fault == "missing-comment":
            node["comments"]["nodes"].append(None)
        elif fault == "renamed-repository":
            # A rename changes the canonical repository name while this thread ID remains valid.
            node["pullRequest"]["repository"]["nameWithOwner"] = "owner/renamed"
        return {"node": node}

    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    result = await github.ReviewThread(pr, "T1").refetch()
    assert not result.complete
    if fault == "renamed-repository":
        assert result.limitations == ("thread:identity-mismatch",)


@pytest.mark.parametrize("gap", [None, comment(1)], ids=["missing", "duplicate"])
async def test_incomplete_page_can_prove_reply_presence_but_not_absence(pr, monkeypatch, gap):
    # A missing sibling must not hide a posted reply when retrying an interrupted write.
    marker = "<!-- MARK -->"
    reply = comment(4, author="agentflow-bot[bot]", bot=True, body=marker, reply_to=1)

    async def graphql(query, variables):
        return {"node": thread(comments=[comment(1), gap, reply])}

    github_fakes.patch_bot_app(monkeypatch)
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    resource = github.ReviewThread(pr, "T1", root_comment_id=1)
    assert await resource.find_reply(marker) == 4
    with pytest.raises(github.GitHubError) as error:
        await resource.find_reply("<!-- other -->")
    assert error.value.kind is github.GitHubErrorKind.UNEXPECTED_RESPONSE


async def test_reply_recovery_ignores_cross_page_duplicate_with_marker(pr, monkeypatch):
    # The first observation of an ID wins even if the later page claims a matching marker.
    marker = "<!-- MARK -->"

    async def graphql(query, variables):
        if variables["cursor"] is None:
            return {"node": thread(comments=[comment(1), comment(2, reply_to=1)], cursor="next")}
        return {"node": thread(comments=[
            comment(i, author="agentflow-bot[bot]", bot=True, body=marker, reply_to=1) for i in (2, 3)
        ])}

    github_fakes.patch_bot_app(monkeypatch)
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    assert await github.ReviewThread(pr, "T1", root_comment_id=1).find_reply(marker) == 3


async def test_reply_uses_root_rest_endpoint_and_exact_app_marker(pr, monkeypatch):
    writes = []

    async def reply(*args, **kwargs):
        writes.append((args, kwargs))
        return SimpleNamespace(parsed_data=SimpleNamespace(id=900))

    async def graphql(query, variables):
        return {"node": thread(comments=[comment(1), comment(2, body="<!-- MARK -->", reply_to=1),
            comment(3, author="agentflow-bot[bot]", bot=True, body="prefix <!-- MARK -->", reply_to=1),
            comment(5, author="agentflow[bot]", bot=True, body="<!-- MARK -->", reply_to=1),
            comment(4, author="AgentFlow-bot[bot]", bot=True, body="note\n<!-- MARK -->", reply_to=1)])}

    github_fakes.patch_bot_app(monkeypatch)
    client = SimpleNamespace(async_graphql=graphql, rest=SimpleNamespace(pulls=SimpleNamespace(
        async_create_reply_for_review_comment=reply)))
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: client)
    resource = github.ReviewThread(pr, "T1", root_comment_id=1)
    assert await resource.find_reply("<!-- MARK -->") == 4
    assert await resource.reply("note") == 900
    assert writes == [(("owner", "repo", 17, 1), {"body": "note"})]


async def test_resolve_returns_new_immutable_evidence_without_an_extra_read(pr, monkeypatch):
    # A confirmed mutation changes only resolved; old comments and their observation stay fixed.
    calls = []
    graphql = github_fakes.graphql_router(
        ("threadId", {"resolveReviewThread": {"thread": {"id": "T1", "isResolved": True}}}),
        default={"node": thread()},
        on_call=lambda _q, variables: calls.append(variables),
    )

    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    bound = github.ReviewThread(pr, "T1")
    before = await bound.refetch()
    after = await before.resolve()
    assert after is not before and after.resolved and not before.resolved
    assert after.fetched_at == before.fetched_at and after.complete == before.complete
    assert after.comments == before.comments
    assert len(calls) == 2 and calls[1] == {"threadId": "T1"}
    with pytest.raises(AttributeError):
        before.comments.items.append(before.comments.items[0])
    exported = before.model_dump(mode="json", exclude_unset=True)
    exported["comments"]["items"][0]["body"] = "local edit"
    assert before.comments.items[0].body == "Fix this"
    restored = github.ReviewThread.model_validate_json(before.model_dump_json(exclude_unset=True))
    assert type(restored) is type(before) and restored.comments == before.comments
    with pytest.raises(AttributeError):
        _ = restored.pull_request


# A cancelled resolve carries no confirmation; recovery must retain the observed state.
@pytest.mark.parametrize("failure", [
    pytest.param(github.GitHubError(github.GitHubErrorKind.TRANSIENT, "resolve_review_thread"), id="unknown-result"),
    pytest.param(asyncio.CancelledError(), id="cancelled"),
])
async def test_unknown_resolve_result_keeps_original_state(pr, monkeypatch, failure):
    async def graphql(query, variables):
        if "threadId" in variables:
            raise failure
        return {"node": thread()}

    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    before = await github.ReviewThread(pr, "T1").refetch()
    facts_before = before.model_dump()
    with pytest.raises(type(failure)) as caught:
        await before.resolve()
    assert caught.value is failure
    assert before.resolved is False
    assert before.model_dump() == facts_before


@pytest.mark.parametrize("limit", ["requests", "bytes"])
async def test_thread_snapshot_has_a_shared_finite_budget(pr, monkeypatch, limit):
    monkeypatch.setattr(github_threads, "MAX_THREAD_REQUESTS", 2)
    if limit == "bytes":
        monkeypatch.setattr(github_threads, "MAX_THREAD_BYTES", 10)
    calls = []

    async def graphql(query, variables):
        calls.append(variables)
        node = thread(comments=[comment(len(calls))], cursor=str(len(calls)))
        return {"node": node}

    github_fakes.install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=graphql))
    result = await github.ReviewThread(pr, "T1").refetch()
    assert not result.complete
    assert len(calls) == (1 if limit == "bytes" else 2)


@pytest.mark.parametrize("kind,expected,status", [
    ("FORBIDDEN", "permission", 403), ("RATE_LIMITED", "rate_limited", 429),
    ("NOT_FOUND", "not_found", 404), ("INTERNAL", "transient", None),
])
def test_sdk_graphql_errors_with_partial_data_are_classified(kind, expected, status):
    with pytest.raises(github.GitHubError) as error, translate_errors("thread"):
        raise GraphQLFailed(GraphQLResponse.model_validate({
            "data": {"node": None}, "errors": [{"type": kind, "message": "private details"}],
        }))
    assert error.value.kind.value == expected and error.value.status_code == status
    assert "private details" not in str(error.value)
