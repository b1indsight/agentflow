"""Result verification keeps server deadlines durable without consuming preparation budget."""

import asyncio
from contextlib import closing
from datetime import timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from githubkit import GitHub as SDK

from app.contracts.result_models import ResultPending
from app.domain.models import JobState
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Installation, Issue, PullRequest
from app.github import repositories as repo_api
from app.persistence.console import ConsoleStore
from app.persistence.store import Store
from tests.github import NATIVE_FETCH_REF, NATIVE_PULL_REQUEST_REFETCH
from tests.github import github_settings as settings
from tests.test_coordinator import coordinator
from tests.test_revision_delivery import verified_result
from tests.test_revision_recovery import accept
from tests.test_revision_recovery import (
    pending_revision as pending_revision,  # noqa: PLC0414 - fixture re-export
)
from tests.test_revision_recovery import (
    revision_resources as revision_resources,  # noqa: PLC0414 - fixture re-export
)


async def test_result_verification_honors_retry_after_across_restart(store, pending_revision, tmp_path, monkeypatch):
    _, job, task, github, subject = pending_revision
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    calls = []

    def limited(request):
        calls.append(request)
        return httpx.Response(429, json={"message": "rate limited"}, headers={"Retry-After": "600"})

    app = GitHubApp(settings(tmp_path))
    monkeypatch.setattr(Installation, "_client", lambda _, **options: SDK(
        "test-token", async_transport=httpx.MockTransport(limited), **options,
    ))
    subject.results.effects.github = app
    before = store.now()
    with monkeypatch.context() as native:
        native.setattr(PullRequest, "refetch", NATIVE_PULL_REQUEST_REFETCH)
        native.setattr(repo_api, "fetch_ref", NATIVE_FETCH_REF)
        with pytest.raises(ResultPending):
            await asyncio.wait_for(subject.results.apply(job.id), 1)
    pending = store.jobs.get_job(job.id)
    assert pending.verify_next_at >= before + timedelta(seconds=600)
    assert pending.verify_failures == 1 and pending.prepare_failures == 0
    assert len(calls) == 1
    with closing(Store(store.database_url, clock=lambda: before + timedelta(seconds=599))) as restarted:
        with pytest.raises(ResultPending):
            await coordinator(restarted, app).results.apply(job.id)
        assert len(calls) == 1
        # At the deadline the original accepted result can finish without running a worker again.
        monkeypatch.setattr(restarted._db, "_clock", lambda: pending.verify_next_at)
        github.sha = "revision"
        assert await coordinator(restarted, github).results.apply(job.id) is JobState.DONE
        assert restarted.jobs.get_job(job.id).verify_next_at is None


async def test_verification_recovery_publishes_before_github_write_backoff(store, pending_revision, monkeypatch):
    # A delayed write leaves the result pending, so no job-finished event can clear the verification warning.
    flow, job, task, github, subject = pending_revision
    github.sha = "revision"
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    console = ConsoleStore(store.database)
    pending = console.detail(flow.id)
    with monkeypatch.context() as patch:
        error = GitHubError(GitHubErrorKind.TRANSIENT, "verify")
        patch.setattr(PullRequest, "refetch", AsyncMock(side_effect=error))
        with pytest.raises(ResultPending, match="verify"):
            await subject.results.apply(job.id)
    backoff = console.detail(flow.id)
    assert backoff.state_version > pending.state_version and "结果校验暂时失败" in backoff.reason
    # A new deadline while already backing off doesn't change the projection.
    store.results.defer_verification(store.jobs.get_job(job.id), error)
    assert console.detail(flow.id).state_version == backoff.state_version
    deadline = store.jobs.get_job(job.id).verify_next_at
    assert deadline is not None
    monkeypatch.setattr(store.database, "_clock", lambda: deadline)

    async def limited_comment(issue, body):
        resumed = console.detail(flow.id)
        assert resumed.state_version > backoff.state_version and "尚未完成校验与应用" in resumed.reason
        raise GitHubError(GitHubErrorKind.RATE_LIMITED, "comment", request_rejected=True)

    monkeypatch.setattr(Issue, "comment", limited_comment)
    with pytest.raises(ResultPending, match="comment"):
        await subject.results.apply(job.id)
    resumed_version = console.detail(flow.id).state_version
    # Replaying the frozen plan while the write is deferred must not publish another transition.
    with pytest.raises(ResultPending):
        await subject.results.apply(job.id)
    assert console.detail(flow.id).state_version == resumed_version


async def test_permanent_verification_failure_is_applied_without_backoff(store, pending_revision, monkeypatch):
    _, job, task, _, subject = pending_revision
    accept(store, job, verified_result(task, commit_sha="revision", remote_sha="revision"))
    error = GitHubError(GitHubErrorKind.PERMISSION, "verify", status_code=403)
    monkeypatch.setattr(PullRequest, "refetch", AsyncMock(side_effect=error))
    assert await subject.results.apply(job.id) is JobState.FAILED
    assert store.results.get_plan(job.id).error == str(error)
    assert store.jobs.get_job(job.id).verify_next_at is None
