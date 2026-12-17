import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from githubkit.exception import RequestFailed
from githubkit.response import Response
from githubkit_schemas.latest.models import Issue as SDKIssue
from loguru import logger
from pydantic import BaseModel, SecretStr, ValidationError

from app.github import (
    GitHubApp,
    GitHubError,
    GitHubErrorKind,
    Issue,
    PullRequest,
    PushCapability,
    Repository,
)
from app.github import pull_requests as pr_api
from app.github import repositories as repo_api
from tests.github import (
    AsyncEndpoint as AsyncEndpoint,  # noqa: PLC0414
)
from tests.github import (
    app_client as app_client,  # noqa: PLC0414
)
from tests.github import (
    github_settings as settings,
)
from tests.github import (
    install_client as install_client,  # noqa: PLC0414
)
from tests.github import (
    mock_sdk,
    patch_bot_app,
    patch_sdk,
)
from tests.github import (
    response as response,  # noqa: PLC0414
)


@pytest.mark.parametrize("identity", [
    None, SimpleNamespace(id=124, slug="agentflow-bot"),
    SimpleNamespace(id=123, slug=None), SimpleNamespace(id=123, slug=""),
])
async def test_app_bot_identity_retries_failures_and_shares_success(tmp_path, monkeypatch, identity):
    # A fresh process resolves its own App slug; failed lookups must not poison later work.
    calls = []

    async def get_app():
        calls.append(identity)
        await asyncio.sleep(0)
        return response(identity)

    client = SimpleNamespace(rest=SimpleNamespace(apps=SimpleNamespace(async_get_authenticated=get_app)))
    app_client(monkeypatch, lambda **kwargs: client)
    github = GitHubApp(settings(tmp_path))
    with pytest.raises(RuntimeError):
        _ = github.bot_login
    with pytest.raises(GitHubError) as caught:
        await github.resolve_bot_login()
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
    with pytest.raises(RuntimeError):
        _ = github.bot_login

    identity = SimpleNamespace(id=123, slug="agentflow-bot")
    assert await asyncio.gather(*(github.resolve_bot_login() for _ in range(3))) == [
        "agentflow-bot[bot]",
    ] * 3
    assert await github.resolve_bot_login() == github.bot_login == "agentflow-bot[bot]"
    assert len(calls) == 2


@pytest.mark.parametrize("method", ["fetch_issue", "fetch_ref"])
async def test_preparation_rate_limit_is_returned_without_sdk_sleep(tmp_path, monkeypatch, method):
    requests = []

    def limited(request):
        requests.append(request)
        return httpx.Response(403, json={"message": "API rate limit exceeded"},
                              headers={"X-RateLimit-Remaining": "0", "Retry-After": "600"}, request=request)

    app = GitHubApp(settings(tmp_path))

    def installation(installation_id, *, auto_retry):
        assert auto_retry is False
        return mock_sdk(limited, auto_retry=auto_retry)

    install_client(monkeypatch, installation)
    identity = app.installation(42)
    read = (Issue(Repository(identity, "owner/repo"), 7).refetch() if method == "fetch_issue"
            else repo_api.fetch_ref(identity, "owner/repo", "flow/7"))
    with pytest.raises(GitHubError) as caught:
        await asyncio.wait_for(read, 1)
    assert caught.value.kind is GitHubErrorKind.RATE_LIMITED
    assert caught.value.retry_after == "600" and len(requests) == 1


@pytest.mark.parametrize("status,ancestor,behind,expected", [
    ("ahead", "base", 0, True), ("behind", "head", 2, False),
])
async def test_revision_lineage_requires_github_fast_forward(
    tmp_path, monkeypatch, status, ancestor, behind, expected,
):
    endpoint = AsyncEndpoint(SimpleNamespace(parsed_data=SimpleNamespace(
        status=status, merge_base_commit=SimpleNamespace(sha=ancestor),
        base_commit=SimpleNamespace(sha="base"), behind_by=behind,
    )))
    client = SimpleNamespace(rest=SimpleNamespace(repos=SimpleNamespace(async_compare_commits=endpoint)))
    app = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, lambda _, **kwargs: client)
    assert await Repository(app.installation(1), "owner/repo").compare_commits("base", "head") is expected
    assert endpoint.calls == [(("owner", "repo", "base...head"), {"per_page": 1})]


async def test_review_files_preserve_facts_and_page_requests(tmp_path, monkeypatch):
    calls = []

    async def files(*args, **kwargs):
        calls.append((args, kwargs))
        count = 20 if kwargs["page"] == 1 else 1
        return response([SimpleNamespace(filename=f"{kwargs['page']}-{i}.py", status="modified",
            patch=None if i == 0 else "+line", previous_filename=None) for i in range(count)])

    client = SimpleNamespace(rest=SimpleNamespace(pulls=SimpleNamespace(async_list_files=files)))

    def installed(installation_id, *, auto_retry):
        assert installation_id == 1 and auto_retry is False
        return client

    app = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, installed)
    pr = PullRequest(Repository(app.installation(1), "owner/repo"), 17)
    result = [item async for item in pr.list_files()]
    assert calls == [
        (("owner", "repo", 17), {"per_page": 20, "page": 1}),
        (("owner", "repo", 17), {"per_page": 20, "page": 2}),
    ]
    assert len(result) == 21
    assert result[0].patch is None
    assert result[20].filename == "2-0.py"


async def test_inline_comments_preserve_bodies_and_page_requests(tmp_path, monkeypatch):
    calls = []

    def discussion(kind):
        async def endpoint(*args, **kwargs):
            calls.append((kind, args, kwargs))
            count = 10 if kwargs["page"] == 1 else 1
            return response([SimpleNamespace(id=i + kwargs["page"] * 10, body="x" * 5000,
                user=SimpleNamespace(login="reviewer"), updated_at=datetime.now(UTC),
                submitted_at=datetime.now(UTC), path="app.py", original_commit_id="old",
                diff_hunk="+x") for i in range(count)])

        return endpoint

    client = SimpleNamespace(rest=SimpleNamespace(
        pulls=SimpleNamespace(async_list_review_comments=discussion("inline")),
    ))

    def installed(installation_id, *, auto_retry):
        assert installation_id == 1 and auto_retry is False
        return client

    app = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, installed)
    pr = PullRequest(Repository(app.installation(1), "owner/repo"), 17)
    result = [item async for item in pr.list_review_comments()]
    assert calls == [
        ("inline", ("owner", "repo", 17), {"per_page": 10, "page": 1}),
        ("inline", ("owner", "repo", 17), {"per_page": 10, "page": 2}),
    ]
    assert len(result) == 11
    assert all(len(item.body) == 5000 for item in result)


def test_push_capability_never_represents_or_serializes_secret() -> None:
    token = "ghs_this-must-stay-secret"
    capability = PushCapability(
        token=SecretStr(token),
        repository="octo/repo",
        expires_at=datetime(2026, 9, 5, 10, tzinfo=UTC),
        bot_login="agentflow[bot]", bot_user_id=7654321,
    )

    assert capability.token.get_secret_value() == token
    assert token not in repr(capability)
    assert token not in capability.model_dump_json()


def test_github_app_requires_positive_app_id_and_readable_nonempty_key(tmp_path: Path) -> None:
    configured = settings(tmp_path)

    with pytest.raises(ValueError, match="positive integer"):
        GitHubApp(configured.model_copy(update={"github_app_id": 0}))
    with pytest.raises(FileNotFoundError):
        GitHubApp(
            configured.model_copy(update={"github_private_key_path": tmp_path / "missing.pem"})
        )
    empty_key = tmp_path / "empty.pem"
    empty_key.write_text("")
    with pytest.raises(ValueError, match="empty file"):
        GitHubApp(configured.model_copy(update={"github_private_key_path": empty_key}))


@pytest.mark.parametrize("configured_timeout", [None, "12.5"])
def test_both_github_auth_clients_use_finite_timeouts(
    configured_timeout: str | None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    # A client left at githubkit's timeout=None can hold result recovery indefinitely.
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("AGENTFLOW_GITHUB_REQUEST_TIMEOUT_SECONDS", raising=False)
    if configured_timeout is not None:
        monkeypatch.setenv("AGENTFLOW_GITHUB_REQUEST_TIMEOUT_SECONDS", configured_timeout)
    github = GitHubApp(settings(tmp_path))
    expected = float(configured_timeout) if configured_timeout is not None else 30.0
    transport = httpx.MockTransport(lambda _: httpx.Response(200))
    github._sdk.config = replace(github._sdk.config, transport=transport, async_transport=transport)

    for binding in (github, github.installation(42)):
        original = binding._sdk.config
        original_retry = original.auto_retry
        read = binding._client()
        write = binding._client(auto_retry=False)
        later_read = binding._client()
        for client in (read, write, later_read):
            assert client.auth is binding._sdk.auth
            timeout = client.config.timeout
            assert (timeout.connect, timeout.read, timeout.write, timeout.pool) == (expected,) * 4
            assert client.config.transport is transport and client.config.async_transport is transport
        assert write.config.auto_retry is None
        assert read.config.auto_retry is not None and later_read.config.auto_retry is not None
        assert binding._sdk.config is original and binding._sdk.config.auto_retry is original_retry


@pytest.mark.asyncio
@pytest.mark.parametrize("issue_fields", [{}, {"pull_request": None}])
async def test_fetches_issue_and_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, issue_fields
) -> None:
    issue = AsyncEndpoint(
        response(SDKIssue.model_construct(number=7, title="Ship it", body=None, state="open", **issue_fields))
    )
    repository = AsyncEndpoint(
        response(SimpleNamespace(full_name="octo/repo", default_branch="trunk", archived=False))
    )
    client = SimpleNamespace(
        rest=SimpleNamespace(
            issues=SimpleNamespace(async_get=issue),
            repos=SimpleNamespace(async_get=repository),
        )
    )
    github = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, lambda installation_id, **kwargs: client)

    observed_issue = await Issue(Repository(github.installation(42), "octo/repo"), 7).refetch()
    observed_repository = await repo_api.fetch_repository(github.installation(42), "octo/repo")

    assert observed_issue.model_dump() == {
        "number": 7,
        "title": "Ship it",
        "body": "",
        "state": "open",
    }
    assert observed_repository.model_dump() == {
        "full_name": "octo/repo",
        "default_branch": "trunk",
        "archived": False,
    }
    assert issue.calls == [(("octo", "repo", 7), {})]
    assert repository.calls == [(("octo", "repo"), {})]


async def test_fetch_ref_needs_only_branch_and_commit(tmp_path, monkeypatch):
    # Missing node IDs or URLs in a successful ref read used to block flow.open_pr
    # because GitHubKit validates the entire GitRef before exposing the commit.
    def read_ref(request):
        assert request.url.path == "/repos/octo/repo/git/ref/heads/fix/topic"
        return {"ref": "refs/heads/fix/topic", "object": {"type": "commit", "sha": "a" * 40}}

    patch_sdk(monkeypatch, read_ref)
    installation = GitHubApp(settings(tmp_path)).installation(42)
    remote = await repo_api.fetch_ref(installation, "octo/repo", "refs/heads/fix/topic", retry_transient=True)
    assert remote == repo_api.RemoteRef(branch="fix/topic", sha="a" * 40)


@pytest.mark.parametrize(("ref", "kind", "sha"), [
    ("refs/heads/other", "commit", "a" * 40),
    ("refs/heads/topic", "tag", "a" * 40),
    ("refs/heads/topic", "commit", None),
    ("refs/heads/topic", "commit", "a" * 63),
    ("refs/heads/topic", "commit", "a" * 63 + "z"),
])
async def test_fetch_ref_rejects_unverified_branch_or_commit(tmp_path, monkeypatch, ref, kind, sha):
    # A matching SHA on another branch must not authorize a Flow delivery.
    patch_sdk(monkeypatch, lambda _: httpx.Response(200, headers={"X-GitHub-Request-Id": "req-1"}, json={
        "ref": ref, "node_id": "REF", "url": "https://api.github.com/ref",
        "object": {"type": kind, "sha": sha, "url": "https://api.github.com/commit"},
    }))
    installation = GitHubApp(settings(tmp_path)).installation(42)
    with pytest.raises(GitHubError) as caught:
        await repo_api.fetch_ref(installation, "octo/repo", "topic")
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
    assert caught.value.request_id == "req-1"


@pytest.mark.parametrize("full_name", ["other/repo", "OCTO/REPO"])
async def test_fetch_repository_keeps_identity_and_observed_casing(tmp_path, monkeypatch, full_name):
    # A redirected response must not retarget a resource; casing remains an observed fact.
    endpoint = AsyncEndpoint(response(SimpleNamespace(full_name=full_name, default_branch="trunk", archived=False)))
    sdk = SimpleNamespace(rest=SimpleNamespace(repos=SimpleNamespace(async_get=endpoint)))
    install_client(monkeypatch, lambda _, **kwargs: sdk)
    installation = GitHubApp(settings(tmp_path)).installation(42)
    if full_name == "other/repo":
        with pytest.raises(GitHubError) as caught:
            await repo_api.fetch_repository(installation, "octo/repo")
        assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
        assert caught.value.endpoint == "get_repository"
    else:
        observed = await repo_api.fetch_repository(installation, "octo/repo")
        assert observed.installation is installation
        endpoint.result.parsed_data.default_branch = "next"
        latest = await repo_api.fetch_repository(installation, observed.full_name)
        assert latest.default_branch == "next"
        assert observed.full_name == full_name and observed.default_branch == "trunk"


@pytest.mark.parametrize("state,merged", [("open", False), ("closed", False), ("closed", True)])
async def test_full_pr_read_preserves_merge_sha_even_when_sdk_schema_omits_it(tmp_path, monkeypatch, state, merged):
    # A closed unmerged PR still has a merge SHA in GitHub's JSON; dropping it stalls reconciliation.
    payload = {
        "number": 17, "state": state, "title": "PR", "body": None,
        "head": {"ref": "flow/7", "sha": "b" * 40, "repo": {"full_name": "octo/repo"}},
        "base": {"ref": "main", "sha": "a" * 40, "repo": {"full_name": "octo/repo"}},
        "merged": merged, "merged_at": "2026-01-02T00:00:00Z" if merged else None,
        "merge_commit_sha": "c" * 40,
    }
    calls = []

    def handler(request):
        calls.append(request)
        assert request.method == "GET" and request.url.path == "/repos/octo/repo/pulls/17"
        return httpx.Response(200, json=payload)

    patch_sdk(monkeypatch, handler)
    repo = Repository(GitHubApp(settings(tmp_path)).installation(42), "octo/repo")
    pr = PullRequest(repo, 17)
    observed = await pr.refetch()
    assert observed.state == state and observed.merged is merged
    assert observed.merge_commit_sha == "c" * 40
    assert observed.head_repository == "octo/repo" and observed.body == ""
    assert len(calls) == 1
    # GitHub may omit a test-merge SHA for an unmerged PR (for example with conflicts).
    del payload["merge_commit_sha"]
    if merged:
        with pytest.raises(GitHubError) as error:
            await pr.refetch()
        assert error.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
    else:
        assert (await pr.refetch()).merge_commit_sha is None


def test_partial_pull_request_distinguishes_unobserved_nullable_facts_from_null():
    # Old short receipts omit repo and merge details; absence cannot become a known null.
    short = {"number": 17, "state": "open", "head_branch": "topic",
             "head_sha": "abc", "base_branch": "main"}
    pr = PullRequest.model_validate(short)
    assert pr.model_dump() == short
    for name in ("repo", "head_repository", "merged_at", "merge_commit_sha"):
        with pytest.raises(AttributeError):
            getattr(pr, name)
    explicit = PullRequest.model_validate(short | {
        "head_repository": None, "merged_at": None, "merge_commit_sha": None,
    })
    assert explicit.head_repository is explicit.merged_at is explicit.merge_commit_sha is None
    assert explicit.model_dump() == short | {
        "head_repository": None, "merged_at": None, "merge_commit_sha": None,
    }
    with pytest.raises(ValidationError):
        PullRequest.model_validate(short | {"merged": True})


def test_pull_request_preserves_persisted_json_field_order():
    # Frozen context digests use this JSON, including the historical order of its fields.
    original = (
        '{"number":17,"state":"open","head_branch":"topic","head_sha":"abc",'
        '"base_branch":"main","repo":"octo/repo","title":"PR","body":"",'
        '"base_sha":"def","head_repository":null,"merged":false,"merged_at":null,'
        '"merge_commit_sha":null}'
    )
    assert PullRequest.model_validate_json(original).model_dump_json() == original


def test_bound_resources_serialize_and_restore_inside_standard_container(tmp_path):
    class Document(BaseModel):
        repository: Repository
        issue: Issue
        pull_request: PullRequest

    # Default nested serialization must omit unknown sentinels and all authentication references.
    repository = Repository(GitHubApp(settings(tmp_path)).installation(42), "octo/repo")
    document = Document(
        repository=repository, issue=Issue(repository, 7), pull_request=PullRequest(repository, 17),
    )
    expected = {"repository": {"full_name": "octo/repo"}, "issue": {"number": 7},
                "pull_request": {"number": 17, "repo": "octo/repo"}}
    assert document.model_dump() == expected
    with pytest.raises(AttributeError):
        _ = document.issue.state
    restored = Document.model_validate_json(document.model_dump_json())
    assert restored.model_dump() == expected
    assert type(restored.repository) is Repository and type(restored.issue) is Issue
    assert type(restored.pull_request) is PullRequest
    for resource, parent in ((restored.repository, "installation"),
                             (restored.issue, "repository"), (restored.pull_request, "repository")):
        with pytest.raises(AttributeError, match="not bound"):
            getattr(resource, parent)


@pytest.fixture
async def push_signer(tmp_path, monkeypatch):
    github = GitHubApp(settings(tmp_path))
    patch_bot_app(monkeypatch)
    await github.resolve_bot_login()
    requests = []
    replies = []

    def mint(request):
        assert request.url.path == "/app/installations/42/access_tokens"
        requests.append(json.loads(request.content))
        return replies.pop(0)

    client = mock_sdk(mint)
    app_client(monkeypatch, lambda **kwargs: client)
    bot = {
        "login": "AgentFlow-bot[bot]", "type": "Bot", "id": 7654321, "node_id": "bot-node",
        "avatar_url": "", "url": "", "html_url": "", "followers_url": "", "following_url": "",
        "gists_url": "", "starred_url": "", "subscriptions_url": "", "organizations_url": "",
        "repos_url": "", "events_url": "", "received_events_url": "", "site_admin": False,
        "gravatar_id": None, "name": None, "company": None, "blog": None, "location": None,
        "email": None, "hireable": None, "bio": None, "public_repos": 0, "public_gists": 0,
        "followers": 0, "following": 0,
        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
    }
    # Job preparation uses fresh clones; SDK namespaces only weakly reference their client.
    patch_sdk(monkeypatch, lambda _: httpx.Response(200, json=bot), auto_retry=False)
    return github.installation(42), requests, replies, bot


def push_response(permissions, *repositories, **fields):
    return httpx.Response(201, json={
        "token": "ghs_scoped", "expires_at": "2026-09-05T11:30:00Z", "permissions": permissions,
        "repositories": [{"full_name": name} for name in repositories],
        **fields,
    })


CONTENTS = {"contents": "write"}
WORKFLOWS = {**CONTENTS, "workflows": "write"}


async def test_creates_repository_scoped_workflow_push_capability(push_signer):
    # Updating the installation alone left Git/jj unable to push .github/workflows files.
    installation, requests, replies, bot = push_signer
    replies.append(push_response(WORKFLOWS | {"metadata": "read"}, "octo/repo"))
    capability = await installation.create_push_capability("octo/repo")
    assert requests == [{"repositories": ["repo"], "permissions": WORKFLOWS}]
    assert capability.repository == "octo/repo"
    assert capability.expires_at == datetime(2026, 9, 5, 11, 30, tzinfo=UTC)
    assert capability.token.get_secret_value() == "ghs_scoped"
    assert (capability.bot_login, capability.bot_user_id) == ("agentflow-bot[bot]", 7654321)
    # A valid scoped token must never authorize guessing a missing or different bot identity.
    for login, kind, user_id in (("other[bot]", "Bot", 7654321),
                                ("agentflow-bot[bot]", "User", 7654321),
                                ("agentflow-bot[bot]", "Bot", 0)):
        bot.update(login=login, type=kind, id=user_id)
        replies.append(push_response(WORKFLOWS, "octo/repo"))
        with pytest.raises(GitHubError) as caught:
            await installation.create_push_capability("octo/repo")
        assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE


@pytest.mark.parametrize("permissions,repositories", [
    (CONTENTS, ["octo/repo"]),
    (WORKFLOWS | {"contents": "read"}, ["octo/repo"]),
    (WORKFLOWS | {"workflows": "read"}, ["octo/repo"]),
    (WORKFLOWS | {"metadata": "write"}, ["octo/repo"]),
    (WORKFLOWS | {"issues": "write"}, ["octo/repo"]),
    (WORKFLOWS | {"unknown_grant": "admin"}, ["octo/repo"]),
    (WORKFLOWS, ["other/repo"]),
    (WORKFLOWS, ["octo/repo", "octo/extra"]),
    (WORKFLOWS, []),
])
async def test_push_rejects_unexpected_grant_without_retry(push_signer, permissions, repositories):
    installation, requests, replies, _ = push_signer
    replies.append(push_response(permissions, *repositories))
    with pytest.raises(GitHubError) as caught:
        await installation.create_push_capability("octo/repo")
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE
    assert len(requests) == 1


@pytest.mark.parametrize("fields", [{"repository_selection": "all"}, {"token": ["malformed"]}])
async def test_push_rejects_malformed_or_unscoped_token(push_signer, fields):
    installation, _, replies, _ = push_signer
    replies.append(push_response(WORKFLOWS, "octo/repo", **fields))
    with pytest.raises(GitHubError) as caught:
        await installation.create_push_capability("octo/repo")
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE


@pytest.mark.parametrize("status", [403, 422])
async def test_push_grant_rechecks_workflows_after_installation_approval(push_signer, status):
    # An installation may approve Workflows between dispatch and renewal.
    installation, requests, replies, _ = push_signer
    replies.extend([httpx.Response(status, json={"message": "private error body"}),
                    push_response(CONTENTS, "octo/repo"), push_response(WORKFLOWS, "octo/repo", token="ghs_renewed")])
    messages = []
    sink = logger.add(messages.append, format="{message}", filter="app.github.apps")
    try:
        first = await installation.create_push_capability("octo/repo")
        renewed = await installation.create_push_capability("octo/repo")
    finally:
        logger.remove(sink)
    assert first.token != renewed.token
    assert len(messages) == 1 and "Workflows write" in messages[0] and "Contents write only" in messages[0]
    assert "private error body" not in messages[0] and "ghs_" not in messages[0]
    assert requests == [{"repositories": ["repo"], "permissions": p} for p in (WORKFLOWS, CONTENTS, WORKFLOWS)]


@pytest.mark.parametrize("status,headers,kind", [
    (401, {}, GitHubErrorKind.AUTHENTICATION),
    (403, {"X-RateLimit-Remaining": "0"}, GitHubErrorKind.RATE_LIMITED),
    (422, {"Retry-After": "60"}, GitHubErrorKind.VALIDATION),
    (503, {}, GitHubErrorKind.TRANSIENT),
])
async def test_push_does_not_downgrade_on_other_errors(push_signer, status, headers, kind):
    installation, requests, replies, _ = push_signer
    replies.append(httpx.Response(status, headers=headers, json={"message": "failed"}))
    with pytest.raises(GitHubError) as caught:
        await installation.create_push_capability("octo/repo")
    assert caught.value.kind is kind
    assert len(requests) == 1


async def test_push_rejects_workflows_in_contents_only_fallback(push_signer):
    installation, _, replies, _ = push_signer
    replies.extend([httpx.Response(422, json={"message": "denied"}), push_response(WORKFLOWS, "octo/repo")])
    with pytest.raises(GitHubError) as caught:
        await installation.create_push_capability("octo/repo")
    assert caught.value.kind is GitHubErrorKind.UNEXPECTED_RESPONSE


@pytest.mark.asyncio
async def test_finds_and_opens_pull_requests_and_skips_empty_reviewers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    existing = SimpleNamespace(
        number=9,
        state="open",
        head=SimpleNamespace(ref="topic", sha="abc123"),
        base=SimpleNamespace(ref="trunk"),
    )
    created = SimpleNamespace(
        number=10,
        state="open",
        head=SimpleNamespace(ref="new-topic", sha="def456"),
        base=SimpleNamespace(ref="trunk"),
    )
    list_pulls = AsyncEndpoint(response([existing]))
    create_pull = AsyncEndpoint(response(created))
    reviewers = AsyncEndpoint(response(None))
    client = SimpleNamespace(
        rest=SimpleNamespace(
            pulls=SimpleNamespace(
                async_list=list_pulls,
                async_create=create_pull,
                async_request_reviewers=reviewers,
            )
        )
    )
    github = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, lambda installation_id, **kwargs: client)

    repo = Repository(github.installation(42), "octo/repo")
    found = await pr_api.find_pull_request_by_head(repo, "topic")
    opened = await pr_api.open_pull_request(repo, "new-topic", "trunk", "Title", "Body")
    await PullRequest(repo, 10).request_reviewers([])

    assert found is not None and found.number == 9
    assert found.head_branch == "topic"
    assert opened.number == 10
    assert opened.head_sha == "def456"
    assert list_pulls.calls == [
        (("octo", "repo"), {"state": "all", "head": "octo:topic", "per_page": 2})
    ]
    assert create_pull.calls == [
        (
            ("octo", "repo"),
            {"title": "Title", "head": "new-topic", "base": "trunk", "body": "Body"},
        )
    ]
    assert reviewers.calls == []


def request_failed(status: int, **headers: str) -> RequestFailed:
    request = httpx.Request("GET", "https://api.github.com/repos/octo/repo")
    raw = httpx.Response(status, request=request, headers=headers, json={"message": "secret"})
    return RequestFailed(Response(raw, dict))


@pytest.mark.asyncio
async def test_comment_recovery_checks_author_and_paginates(tmp_path, monkeypatch) -> None:
    # A copied marker in a user's comment must not acknowledge an unperformed bot effect.
    marker = "<!-- flowtool:effect:stable -->"
    pages = []

    async def list_comments(*args, page, **kwargs):
        pages.append(page)
        if page == 1:
            return response(
                [
                    SimpleNamespace(
                        id=n,
                        body=marker,
                        user=SimpleNamespace(login="alice", type="User"),
                    )
                    for n in range(100)
                ]
            )
        return response(
            [
                SimpleNamespace(
                    id=700,
                    body=f"Done.\n\n{marker}",
                    user=SimpleNamespace(login="AgentFlow-bot[bot]", type="Bot"),
                )
            ]
        )

    client = SimpleNamespace(
        rest=SimpleNamespace(
            issues=SimpleNamespace(
                async_list_comments=list_comments,
                async_create_comment=AsyncEndpoint(response(SimpleNamespace(id=701))),
            )
        )
    )
    github = GitHubApp(settings(tmp_path))
    get_app = AsyncEndpoint(response(SimpleNamespace(id=123, slug="agentflow-bot")))
    app_client(monkeypatch, lambda **kwargs: SimpleNamespace(
        rest=SimpleNamespace(apps=SimpleNamespace(async_get_authenticated=get_app)),
    ))
    install_client(monkeypatch, lambda _, **kwargs: client)
    assert await PullRequest(Repository(github.installation(42), "octo/repo"), 10).find_comment(marker) == 700
    assert pages == [1, 2]
    assert await PullRequest(Repository(github.installation(42), "octo/repo"), 10).comment("Another comment") == 701


@pytest.mark.asyncio
async def test_reviewer_reconciliation_includes_completed_reviews_across_pages(
    tmp_path, monkeypatch
):
    # A reviewer may finish before an interrupted request is reconciled; do not request it twice.
    since = datetime(2026, 9, 6, tzinfo=UTC)
    pages = []

    def review(login, submitted_at, state="APPROVED"):
        return SimpleNamespace(
            user=SimpleNamespace(login=login),
            submitted_at=submitted_at,
            state=state,
        )

    async def list_reviews(*args, page, **kwargs):
        pages.append(page)
        if page == 1:
            return response([review("old", since - timedelta(days=1)) for _ in range(100)])
        return response([review("finished", since), review("draft", since, "PENDING")])

    client = SimpleNamespace(
        rest=SimpleNamespace(
            pulls=SimpleNamespace(
                async_get=AsyncEndpoint(
                    response(
                        SimpleNamespace(
                            requested_reviewers=[SimpleNamespace(login="requested")],
                        )
                    )
                ),
                async_list_reviews=list_reviews,
            )
        )
    )
    github = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, lambda _, **kwargs: client)
    assert await PullRequest(Repository(github.installation(42), "octo/repo"), 10).fetch_reviewers(since=since) == {"requested", "finished"}
    assert pages == [1, 2]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "headers", "kind", "retryable"),
    [
        (401, {}, GitHubErrorKind.AUTHENTICATION, False),
        (403, {}, GitHubErrorKind.PERMISSION, False),
        (404, {}, GitHubErrorKind.NOT_FOUND, False),
        (408, {}, GitHubErrorKind.UNEXPECTED_RESPONSE, False),
        (409, {}, GitHubErrorKind.CONFLICT, False),
        (422, {}, GitHubErrorKind.VALIDATION, False),
        (429, {"Retry-After": "30"}, GitHubErrorKind.RATE_LIMITED, True),
        (503, {}, GitHubErrorKind.TRANSIENT, True),
    ],
)
async def test_maps_github_failures_without_response_bodies(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    headers: dict[str, str],
    kind: GitHubErrorKind,
    retryable: bool,
) -> None:
    headers["X-GitHub-Request-Id"] = "request-123"
    get_issue = AsyncEndpoint(error=request_failed(status, **headers))
    client = SimpleNamespace(rest=SimpleNamespace(issues=SimpleNamespace(async_get=get_issue)))
    github = GitHubApp(settings(tmp_path))
    install_client(monkeypatch, lambda installation_id, **kwargs: client)

    with pytest.raises(GitHubError) as captured:
        await Issue(Repository(github.installation(42), "octo/repo"), 7).refetch()

    error = captured.value
    assert error.kind is kind
    assert error.retryable is retryable
    assert error.definitely_rejected is (400 <= status < 500 and status != 408)
    assert error.request_id == "request-123"
    assert "secret" not in str(error)


@pytest.mark.asyncio
@pytest.mark.parametrize("transport_error", [httpx.ConnectError, httpx.ReadTimeout])
async def test_maps_real_githubkit_transport_wrappers_as_transient(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    transport_error: type[httpx.RequestError],
) -> None:
    # githubkit wraps failures raised by httpx.send; production outages therefore do not expose
    # the raw HTTPX types used by simpler endpoint fakes.
    def fail(request: httpx.Request) -> httpx.Response:
        raise transport_error("GitHub transport unavailable", request=request)

    github = GitHubApp(settings(tmp_path))
    patch_sdk(monkeypatch, fail)

    with pytest.raises(GitHubError) as captured:
        await Issue(Repository(github.installation(42), "octo/repo"), 7).refetch()

    assert captured.value.kind is GitHubErrorKind.TRANSIENT
    assert captured.value.retryable is True
