"""Console source contracts, with SDK HTTP and optional Actions lookup fixtures."""

import base64
import json
from types import SimpleNamespace

import httpx
import pytest
from pydantic import BaseModel, RootModel

from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository
from app.github.console import discussion_observation, read_source, sources
from app.github.models.comments import decode_feedback
from app.github.webhooks import Feedback, normalize_webhook
from tests import github as github_fakes
from tests.github import (
    github_settings as settings,
)
from tests.webhook_fixtures import consumer, payload, receive


def webhook_observations(event):
    assert event.console is not None
    return list(event.console.versions)


def comment(**changes):
    return {
        "id": 9,
        "node_id": "IC_9",
        "body": "full " * 5000,
        "user": None,
        "url": "https://api.github.com/repos/owner/repo/issues/comments/9",
        "html_url": "https://github.com/owner/repo/issues/7#issuecomment-9",
        "issue_url": "https://api.github.com/repos/owner/repo/issues/7",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        **changes,
    }


def adapter(tmp_path, monkeypatch, handler):
    app = GitHubApp(settings(tmp_path))
    github_fakes.patch_sdk(monkeypatch, handler)
    return Repository(app.installation(42), "owner/repo")


async def test_sdk_comments_full_body_paging_and_webhook_identity(tmp_path, monkeypatch):
    calls = []

    def handler(request):
        calls.append(request)
        assert request.method == "GET" and request.url.path == "/repos/owner/repo/issues/7/comments"
        return httpx.Response(200, json=[comment()] if request.url.params["page"] == "1" else [])

    repo = adapter(tmp_path, monkeypatch, handler)
    first = await read_source(repo, 7, 17, "issue.comments", limit=1)
    assert first.items[0].body == comment()["body"]
    assert first.child_sources == ["comment.reactions:9"]
    assert not (await read_source(repo, 7, 17, "issue.comments", first.next_cursor, 1)).items
    assert len(calls) == 2
    with pytest.raises(ValueError, match="cursor"):
        await read_source(repo, 7, 17, "pr.comments", first.next_cursor, 1)
    payload = {"repository": {"full_name": "owner/repo"}, "action": "edited", "comment": comment()}
    event = normalize_webhook("issue_comment", "observation", payload)
    edit = webhook_observations(event)[0]
    assert isinstance(event.fact, Feedback)
    raw = comment()
    page = decode_feedback({
        "nodes": [{"fullDatabaseId": "9", "id": "IC_9", "author": None, "body": raw["body"],
                   "createdAt": raw["created_at"], "updatedAt": raw["updated_at"], "url": raw["html_url"]}],
        "pageInfo": {"hasNextPage": False, "endCursor": None},
    }, None, 1)
    assert event.fact.comment.model_dump(exclude_defaults=True) == page.items[0].model_dump(exclude_defaults=True)
    assert discussion_observation("owner/repo", "issue_comments", page.items[0]) == edit == first.items[0]
    deleted = webhook_observations(normalize_webhook("issue_comment", "observation", payload | {"action": "deleted"}))[0]
    assert edit.key == first.items[0].key == deleted.key
    assert edit.body == deleted.body == first.items[0].body
    assert not edit.deleted and deleted.deleted
    assert webhook_observations(normalize_webhook("issue_comment", "observation", payload | {"comment": {"id": 9}})) == []


async def test_commit_archive_does_not_schedule_historical_ci(tmp_path, monkeypatch):
    # Reading the history of a busy PR must not queue a CI scan per old commit.
    listing = github_fakes.AsyncEndpoint(github_fakes.response([
        RootModel({"sha": sha * 40, "commit": {
            "committer": {"date": "2026-01-01T00:00:00Z"}, "message": message,
        }}) for sha, message in (("a", "Earlier change"), ("b", "New change"))
    ]))
    client = github_fakes.rest_client(pulls={"async_list_commits": listing})
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: client)
    repo = Repository(GitHubApp(settings(tmp_path)).installation(42), "owner/repo")

    page = await read_source(repo, 7, 17, "pr.commits")

    assert [item.body for item in page.items] == ["Earlier change", "New change"]
    assert page.next_cursor is not None
    assert page.child_sources == []


async def test_direct_sources_skip_issue_reads_but_keep_pr_comments_children_and_cursor_scope(tmp_path, monkeypatch):
    # PR comments/reactions must not depend on a parent Issue; old Issue cursors retain their scope.
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path == "/repos/owner/repo/issues/17/comments":
            return httpx.Response(200, json=[comment()])
        assert request.url.path in {
            "/repos/owner/repo/issues/comments/9/reactions",
            "/repos/owner/repo/pulls/comments/9/reactions",
        }
        return httpx.Response(200, json=[])

    repo = adapter(tmp_path, monkeypatch, handler)
    assert sources(None, None) == []
    assert all(not source.startswith("issue.") for source in sources(None, 17))
    assert sources(7, 17) == sources(7, None) + sources(None, 17)
    for source in sources(7, None):
        with pytest.raises(ValueError, match="unsupported source"):
            await read_source(repo, None, 17, source)
    first = await read_source(repo, None, 17, "pr.comments", limit=1)
    assert first.items[0].body == comment()["body"]
    assert first.child_sources == ["comment.reactions:9"] and len(calls) == 1
    scope, position = json.loads(base64.urlsafe_b64decode(first.next_cursor))
    assert scope == ["owner/repo", None, 17, "pr.comments", 1] and position == "2"
    old_cursor = base64.urlsafe_b64encode(json.dumps([
        ["owner/repo", 7, 17, "pr.comments", 1], "2",
    ]).encode()).decode()
    await read_source(repo, 7, 17, "pr.comments", old_cursor, 1)
    for source in (first.child_sources[0], "inline.reactions:9"):
        assert not (await read_source(repo, None, 17, source)).items


def test_check_run_author_is_the_producing_app_name():
    # CI check runs identify their producing app, without a user/actor/author login.
    payload = {
        "repository": {"full_name": "owner/repo"},
        "action": "completed",
        "check_run": {
            "id": 9,
            "name": "check (3.10)",
            "started_at": "2026-01-01T00:00:00Z",
            "completed_at": "2026-01-01T00:01:00Z",
            "app": {"name": "GitHub Actions", "slug": "github-actions"},
        },
    }
    item = webhook_observations(normalize_webhook("check_run", "observation", payload))[0]
    assert item.author == "GitHub Actions"
    assert item.metadata["workflow_name"] is None
    assert item.metadata["workflow_name_reason"] == "not_loaded"


class CheckNode(BaseModel):
    id: int
    name: str = "check (3.10)"
    started_at: str = "2026-01-01T00:00:00Z"
    status: str = "completed"
    conclusion: str | None = "success"
    app: dict[str, str] = {"name": "GitHub Actions", "slug": "github-actions"}
    check_suite: dict[str, int]


@pytest.mark.parametrize("suites", [(11, 11), (11, 12)])
async def test_check_workflows_use_suite_identity_and_deduplicate_reads(tmp_path, monkeypatch, suites):
    # A workflow can have many matrix jobs; another workflow on the same head has its own suite.
    checks = [CheckNode(id=index, check_suite={"id": suite}) for index, suite in enumerate(suites, 1)]
    listing = github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(check_runs=checks)))
    head = SimpleNamespace(sha="a" * 40)
    pull = github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(head=head)))
    calls = []

    async def workflows(owner, name, **kwargs):
        calls.append(kwargs)
        suite = kwargs["check_suite_id"]
        return github_fakes.response(SimpleNamespace(workflow_runs=[SimpleNamespace(
            check_suite_id=suite, name="CI" if suite == 11 else "Release",
        )]))

    client = github_fakes.rest_client(pulls={"async_get": pull}, checks={"async_list_for_ref": listing}, actions={"async_list_workflow_runs_for_repo": workflows})
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: client)
    repo = Repository(GitHubApp(settings(tmp_path)).installation(42), "owner/repo")
    page = await read_source(repo, 7, 17, "pr.check_runs")
    assert [item.metadata["workflow_name"] for item in page.items] == [
        "CI" if suite == 11 else "Release" for suite in suites
    ]
    assert all(item.title == "check (3.10)" and item.author == "GitHub Actions" for item in page.items)
    assert all(item.metadata["conclusion"] == "success" for item in page.items)
    assert [call["check_suite_id"] for call in calls] == sorted(set(suites))
    assert all(call["per_page"] == 1 for call in calls)

    assert page.next_cursor is not None and page.child_sources == []
    # A push during pagination must not mix the new HEAD's page two into this scan.
    head.sha = "b" * 40
    listing.result = github_fakes.response(SimpleNamespace(check_runs=[]))
    last = await read_source(repo, 7, 17, "pr.check_runs", page.next_cursor)
    assert last.next_cursor is None and last.items == []
    assert [(args[2], kwargs["page"]) for args, kwargs in listing.calls] == [("a" * 40, 1), ("a" * 40, 2)]
    assert len(pull.calls) == 1


@pytest.mark.parametrize("kind", [
    GitHubErrorKind.PERMISSION, GitHubErrorKind.NOT_FOUND, GitHubErrorKind.RATE_LIMITED,
    GitHubErrorKind.TRANSIENT,
])
async def test_workflow_lookup_failure_keeps_check_rows_and_their_status(tmp_path, monkeypatch, kind):
    # Optional Actions metadata must not hide checks when the App lacks Actions read.
    listing = github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(check_runs=[
        CheckNode(id=1, check_suite={"id": 11}, status="in_progress", conclusion=None),
        CheckNode(id=2, check_suite={"id": 12}, status="in_progress", conclusion=None),
    ])))
    workflows = github_fakes.AsyncEndpoint(error=GitHubError(kind, "console_check_workflow"))
    client = github_fakes.rest_client(pulls={
                 "async_get": github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(head=SimpleNamespace(sha="a" * 40)))),
             }, checks={"async_list_for_ref": listing}, actions={"async_list_workflow_runs_for_repo": workflows})
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: client)
    repo = Repository(GitHubApp(settings(tmp_path)).installation(42), "owner/repo")
    page = await read_source(repo, 7, 17, "pr.check_runs")
    assert len(page.items) == 2
    for item in page.items:
        assert item.metadata["workflow_name"] is None
        assert item.metadata["workflow_name_reason"] == kind.value
        assert item.metadata["status"] == "in_progress" and item.metadata["conclusion"] is None
    assert len(workflows.calls) == (2 if kind == GitHubErrorKind.NOT_FOUND else 1)
    assert page.limitations == ["expired_remote_logs_unrecoverable"]


async def test_legacy_status_list_only_reads_the_pr_head(tmp_path, monkeypatch):
    head = "b" * 40
    status = RootModel({"id": 4, "context": "legacy-ci", "state": "failure", "created_at": "2026-01-01T00:00:00Z"})
    listing = github_fakes.AsyncEndpoint(github_fakes.response([status]))
    pull = github_fakes.AsyncEndpoint(github_fakes.response(SimpleNamespace(head=SimpleNamespace(sha=head))))
    client = github_fakes.rest_client(pulls={"async_get": pull}, repos={"async_list_commit_statuses_for_ref": listing})
    github_fakes.install_client(monkeypatch, lambda _, **kwargs: client)
    repo = Repository(GitHubApp(settings(tmp_path)).installation(42), "owner/repo")

    result = await read_source(repo, None, 17, "pr.statuses")

    item, = result.items
    assert item.title == "legacy-ci" and item.metadata["state"] == "failure"
    assert [args for args, _ in listing.calls] == [("owner", "repo", head)]


def issue_response(**changes):
    return comment(body="referencing PR") | {
        "number": 17, "state": "closed", "title": "PR", "labels": [], "user": None,
        "milestone": None, "locked": False, "comments": 0, "closed_at": None,
        "repository_url": "https://api.github.com/repos/owner/repo",
        "labels_url": "https://api.github.com/repos/owner/repo/issues/17/labels",
        "comments_url": "https://api.github.com/repos/owner/repo/issues/17/comments",
        "events_url": "https://api.github.com/repos/owner/repo/issues/17/events",
        **changes,
    }


async def test_issue_labels_when_sdk_pull_request_field_is_unset(tmp_path, monkeypatch):
    issue = issue_response(state="open", labels=[{"name": "flow"}])
    repo = adapter(tmp_path, monkeypatch, lambda request: httpx.Response(200, json=issue))
    page = await read_source(repo, 17, None, "issue.description")
    assert page.issue_labels == ("flow",)


def test_ordinary_issue_response_starts_flow_from_webhook(store, monkeypatch):
    issue = issue_response(state="open", labels=[{"name": "flow"}])
    github_fakes.patch_sdk(monkeypatch, lambda request: httpx.Response(200, json=issue))
    receive(store.webhooks, "trigger", payload(17))
    assert consumer(store).sweep() == 1
    assert store.flows.get_active_flow("owner/repo", 17) is not None


@pytest.mark.parametrize("changes", [
    {"number": 18},
    {"pull_request": dict.fromkeys(("url", "html_url", "diff_url", "patch_url"), "https://example.org/17")},
])
async def test_issue_labels_reject_wrong_identity(tmp_path, monkeypatch, changes):
    repo = adapter(tmp_path, monkeypatch, lambda request: httpx.Response(200, json=issue_response(**changes)))
    with pytest.raises(GitHubError, match="issue_identity"):
        await read_source(repo, 17, None, "issue.description")


async def test_cross_referenced_timeline_events_without_ids_have_stable_distinct_keys(tmp_path, monkeypatch):
    # GitHub's cross-reference event has no id/node_id, unlike other timeline events.
    issue = issue_response()
    events = [
        {"event": "cross-referenced", "actor": None, "source": {"type": "issue", "issue": issue},
         "created_at": f"2026-01-02T00:00:0{index}Z", "updated_at": "2026-01-02T00:00:02Z"}
        for index in range(2)
    ]
    repo = adapter(tmp_path, monkeypatch, lambda request: httpx.Response(200, json=events))
    first = await read_source(repo, 7, 17, "issue.timeline")
    assert len(first.items) == 2 and len({item.key for item in first.items}) == 2
    assert all(item.metadata["event"] == "cross-referenced" for item in first.items)
    issue["title"] = "edited source PR"
    events[0]["updated_at"] = "2026-01-03T00:00:00Z"
    again = await read_source(repo, 7, 17, "issue.timeline")
    assert [item.key for item in first.items] == [item.key for item in again.items]


@pytest.mark.parametrize("issue_number", [7, None])
@pytest.mark.parametrize("side", ["LEFT", "RIGHT"])
async def test_threads_use_separate_bounded_reply_connection(tmp_path, monkeypatch, issue_number, side):
    # A comment near a large hunk's end must survive the display budget, even after lines move.
    hunk = "@@ -101,41 +501,41 @@\n" + "\n".join([
        *(f" context_before_{index} " + "x" * 80 for index in range(30)),
        "-removed_target",
        "+added_target",
        *(f" context_after_{index}" for index in range(10)),
    ])

    def handler(request):
        import json

        payload = json.loads(request.content)
        pull = {"number": 17, "repository": {"nameWithOwner": "owner/repo"}}
        node = {
            "id": "IC_9",
            "fullDatabaseId": 9,
            "body": "reply body",
            "createdAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-02T00:00:00Z",
            "url": "https://github.com/owner/repo/pull/17#discussion_r9",
            "author": None,
            "commit": {"oid": "a" * 40},
            "path": "a.py",
            "line": 731 if side == "RIGHT" else 331,
            "originalLine": 531 if side == "RIGHT" else 131,
            "diffHunk": hunk,
        }
        if "reviewThreads" in payload["query"]:
            thread = {
                "id": "T_1",
                "isResolved": False,
                "isOutdated": False,
                "path": "a.py",
                "line": 5,
                "pullRequest": pull,
                "comments": {"nodes": [node]},
            }
            return httpx.Response(
                200,
                json={
                    "data": {
                        "repository": {
                            "pullRequest": {
                                "reviewThreads": {
                                    "nodes": [thread],
                                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                                }
                            }
                        }
                    }
                },
            )
        assert payload["variables"]["id"] == "T_1"
        return httpx.Response(
            200,
            json={
                "data": {
                    "node": {
                        "pullRequest": pull,
                        "diffSide": side,
                        "comments": {
                            "nodes": [node],
                            "pageInfo": {"hasNextPage": True, "endCursor": "after"},
                        },
                    }
                }
            },
        )

    repo = adapter(tmp_path, monkeypatch, handler)
    threads = await read_source(repo, issue_number, 17, "pr.review_threads")
    assert threads.child_sources == ["pr.review_thread_replies:T_1"]
    replies = await read_source(repo, issue_number, 17, threads.child_sources[0])
    assert replies.items[0].parent_key == threads.items[0].key
    assert replies.items[0].body == "reply body" and replies.next_cursor
    assert replies.child_sources == ["inline.reactions:9"]
    metadata = replies.items[0].metadata
    excerpt = metadata["code_excerpt"]
    assert isinstance(excerpt, str)
    assert excerpt.startswith("@@ -127,10 +527,10 @@" if side == "RIGHT"
                              else "@@ -126,10 +526,10 @@")
    assert len(excerpt.splitlines()) == 12 and len(excerpt) <= 4000
    assert "-removed_target\n+added_target" in excerpt
    assert "context_before_0 " not in excerpt
    assert metadata["code_summary_truncated"] is True
    assert metadata["code_characters"] == len(hunk)
    assert metadata["original_line"] == (531 if side == "RIGHT" else 131)
    assert metadata["side"] == side


@pytest.mark.parametrize(
    "hunk,line,original_line,side,expected",
    [
        ("@@ -3 +8 @@\n-old\n+new", 8, None, "RIGHT", "@@ -3,1 +8,1 @@\n-old\n+new"),
        ("@@ -0,0 +1,2 @@\n+first\n+second", 2, None, "RIGHT",
         "@@ -0,0 +1,2 @@\n+first\n+second"),
        ("@@ -8,2 +0,0 @@\n-first\n-second", None, 9, "LEFT",
         "@@ -8,2 +0,0 @@\n-first\n-second"),
        ("@@ -3 +8 @@\n-old\n+new", 3, None, "RIGHT", ""),
        ("@@ -3 +8 @@\n-old\n+new", None, None, "LEFT", ""),
        ("@@ -3 +8 @@\n-old\n+" + "x" * 8000, 8, None, "RIGHT",
         "@@ -3,0 +8,1 @@\n+" + "x" * 3982 + "…"),
    ],
    ids=["replacement", "new-file", "deleted-file", "wrong-side", "missing-line", "long-line"],
)
def test_inline_webhook_code_context_is_bounded_and_keeps_patch_coordinates(
    hunk, line, original_line, side, expected,
):
    payload = {
        "repository": {"full_name": "owner/repo"},
        "action": "created",
        "comment": comment(diff_hunk=hunk, line=line, original_line=original_line, side=side),
    }
    metadata = webhook_observations(normalize_webhook("pull_request_review_comment", "observation", payload))[0].metadata
    assert metadata["code_excerpt"] == expected
    assert len(expected) <= 4000
    assert metadata["code_summary_truncated"] is (not expected or len(hunk) > 4000)


@pytest.mark.parametrize(
    "status,headers,kind",
    [
        (404, {}, GitHubErrorKind.NOT_FOUND),
        (403, {}, GitHubErrorKind.PERMISSION),
        (429, {"Retry-After": "600"}, GitHubErrorKind.RATE_LIMITED),
    ],
)
async def test_source_errors_are_not_remote_deletions(tmp_path, monkeypatch, status, headers, kind):
    repo = adapter(
        tmp_path,
        monkeypatch,
        lambda request: httpx.Response(status, headers=headers, json={"message": "unavailable"}),
    )
    with pytest.raises(GitHubError) as error:
        await read_source(repo, 7, None, "issue.description")
    assert error.value.kind == kind
    if status == 429:
        assert error.value.retry_after == "600"
