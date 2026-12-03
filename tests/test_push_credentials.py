"""Offline coverage for the task-local signer boundary and inherited CLI credentials."""

import asyncio
import os
import shutil
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import SecretStr

from app.domain.models import GitHubCapability
from app.worker.execution.credentials import git_credential_environment, inherited_agent_environment
from app.worker.execution.gh import github_environment
from app.worker.execution.push_credentials import PushCredentialBroker
from app.worker.execution.vcs import VcsVerificationError

NOW = datetime(2030, 1, 1, tzinfo=UTC)
INITIAL = GitHubCapability(SecretStr("first-token"), "owner/repo", NOW + timedelta(hours=1), "app[bot]", 123)


def renewed(now):
    return replace(INITIAL, token=SecretStr("next-token"), expires_at=now + timedelta(hours=1))


async def test_concurrent_renewal_exactly_at_margin_survives_one_waiter_cancelling(monkeypatch):
    now = NOW
    monkeypatch.setattr("app.worker.execution.push_credentials.utcnow", lambda: now)
    started, release = asyncio.Event(), asyncio.Event()

    async def issue():
        started.set()
        await release.wait()
        return renewed(now)

    renew = AsyncMock(side_effect=issue)
    async with PushCredentialBroker(INITIAL, renew, set()) as broker:
        now = INITIAL.expires_at - timedelta(minutes=5, microseconds=1)
        assert await broker.current() is INITIAL
        now += timedelta(microseconds=1)
        first = asyncio.create_task(broker.current())
        await started.wait()
        others = asyncio.gather(*(broker.current() for _ in range(6)))
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        release.set()
        for cap in await others:
            assert cap is await broker.current() and cap.token == SecretStr("next-token")
        renew.assert_awaited_once()
    assert not Path(broker.access.endpoint).parent.exists()
    with pytest.raises(VcsVerificationError, match="closed"):
        await broker.current()


async def test_shutdown_with_inflight_renewal_never_releases_secret(monkeypatch):
    monkeypatch.setattr("app.worker.execution.push_credentials.utcnow", lambda: INITIAL.expires_at)
    started = asyncio.Event()

    async def slow_signer():
        started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            return renewed(INITIAL.expires_at)  # A reply raced with the stop.

    async with PushCredentialBroker(INITIAL, slow_signer, set()) as broker:
        reader, writer = await asyncio.open_unix_connection(broker.access.endpoint)
        writer.write(f"{broker.access.client_key.get_secret_value()}\nowner/repo\n".encode())
        await writer.drain()
        await asyncio.wait_for(started.wait(), 2)
    assert await reader.read() == b""
    writer.close()
    await writer.wait_closed()


async def test_live_git_helper_fails_closed_for_wrong_binding_or_unavailable_signer(tmp_path, monkeypatch):
    now = NOW
    monkeypatch.setattr("app.worker.execution.push_credentials.utcnow", lambda: now)
    renew = AsyncMock(side_effect=ConnectionError("sensitive details"))
    global_config = tmp_path / "gitconfig"
    global_config.write_text('[credential]\nhelper = "!echo password=personal-password"\nusername = personal\n'
                             '[http "https://github.com/owner/repo.git"]\nextraHeader = Authorization: personal\n')
    async with PushCredentialBroker(INITIAL, renew, set()) as broker:
        env = inherited_agent_environment(os.environ) | git_credential_environment(broker.access) | {
            "GIT_CONFIG_GLOBAL": str(global_config), "GIT_CONFIG_NOSYSTEM": "1",
        }

        async def fill(url, **overrides):
            return await asyncio.to_thread(subprocess.run, ["git", "credential", "fill"], env=env | overrides,
                                           cwd=tmp_path, input=f"url={url}\n\n", text=True, capture_output=True)

        url = "https://github.com/owner/repo.git"
        headers = await asyncio.to_thread(subprocess.check_output,
            ["git", "config", "--get-urlmatch", "http.extraHeader", url], env=env, cwd=tmp_path)
        assert not headers.strip()
        assert "password=first-token" in (await fill(url)).stdout
        for equivalent in ("https://GiTHuB.com/OWNER/Repo.git", "https://github.com:443/Owner/REPO"):
            assert "password=first-token" in (await fill(equivalent)).stdout
        for result in [await fill(url + "-typo"), await fill(url.replace("https:", "http:")),
                       await fill(url.replace("github.com", "github.com:444")),
                       await fill(url.replace("github.com", "other.example")),
                       await fill(url, AGENTFLOW_PUSH_KEY="another-task"),
                       await fill("https://github.com/other/repo", AGENTFLOW_PUSH_REPO="other/repo")]:
            assert result.returncode and not result.stdout and "unavailable" in result.stderr
        renew.assert_not_awaited()
        now += timedelta(hours=25)
        denied = await fill(url)
        assert denied.returncode and not denied.stdout and "sensitive details" not in denied.stderr
    assert (await fill(url)).returncode  # No fallback to a personal helper after teardown either.


@pytest.mark.parametrize("overrides", [{"repository": "other/repo"}, {"bot_user_id": 456}, {"expires_at": NOW}])
async def test_renewed_secret_must_match_original_binding_and_be_usable(monkeypatch, overrides):
    monkeypatch.setattr("app.worker.execution.push_credentials.utcnow", lambda: INITIAL.expires_at)
    wrong = replace(renewed(INITIAL.expires_at), **overrides)
    async with PushCredentialBroker(INITIAL, AsyncMock(return_value=wrong), set()) as broker:
        with pytest.raises(VcsVerificationError, match="renewal unavailable"):
            await broker.current()


@pytest.mark.parametrize("tool", ["git", "jj", "gh"])
async def test_original_process_can_publish_after_25_hours(tmp_path, monkeypatch, tool):
    if tool == "jj" and not shutil.which(tool):
        pytest.skip(f"{tool} not installed")
    now = NOW
    monkeypatch.setattr("app.worker.execution.push_credentials.utcnow", lambda: now)
    repo, remote = tmp_path / "checkout", tmp_path / "remote.git"
    repo.mkdir()
    env = inherited_agent_environment(os.environ) | {
        "PATH": f"{tmp_path}:{os.environ['PATH']}", "HOME": str(tmp_path), "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull, "GIT_ALLOW_PROTOCOL": "ext", "JJ_CONFIG": os.devnull,
        "JJ_USER": "Test", "JJ_EMAIL": "test@example.invalid", "LOCAL_REMOTE": str(remote),
    }

    def run(*args):
        return subprocess.run(args, env=env, cwd=repo, capture_output=True, text=True, check=True).stdout.strip()

    renew = AsyncMock(side_effect=lambda: renewed(now))
    async with PushCredentialBroker(INITIAL, renew, set()) as broker:
        env.update(git_credential_environment(broker.access))
        if tool == "gh":
            stub = tmp_path / "gh"
            stub.write_text('''#!/bin/sh
set -eu
test "$GH_TOKEN" = next-token
test "$GH_REPO" = owner/repo
test "$GH_HOST" = github.com
test "$GH_CONFIG_DIR" = "$HOME/config"
echo ok
''')
            stub.chmod(0o700)
            env.update(github_environment(broker.access, tmp_path, env))
            command = "gh pr view"
        else:
            # Git's ext transport substitutes a local authenticated receive/upload-pack for HTTPS.
            # It rejects the old token; no network protocol is allowed, even if URL rewriting fails.
            gate = tmp_path / "test-remote"
            gate.write_text('''#!/bin/sh
set -eu
printf 'url=https://github.com/owner/repo.git\\n\\n' | git credential fill | grep -qx password=next-token
exec "$1" "$LOCAL_REMOTE"
''')
            gate.chmod(0o700)
            run("git", "init", "--bare", str(remote))
            run("git", "init", "-b", "main")
            run("git", "config", "user.name", "Test")
            run("git", "config", "user.email", "test@example.invalid")
            run("git", "commit", "--allow-empty", "-m", "original local commit")
            sha = run("git", "rev-parse", "HEAD")
            run("git", "remote", "add", "origin", "https://github.com/owner/repo.git")
            run("git", "config", "url.ext::test-remote %S.insteadOf", "https://github.com/owner/repo.git")
            command = "git push origin HEAD:refs/heads/fix/late"
            if tool == "jj":
                run("jj", "git", "init", "--colocate")
                run("jj", "bookmark", "set", "fix/late", "-r", sha)
                command = "jj git push --remote origin --bookmark fix/late --allow-new"
        proc = await asyncio.create_subprocess_exec("/bin/sh", "-c", f"echo ready; read go; exec {command}",
            cwd=repo, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        assert await proc.stdout.readline() == b"ready\n"
        renew.assert_not_awaited()
        now += timedelta(hours=25)
        out, err = await asyncio.wait_for(proc.communicate(b"go\n"), 15)
        assert proc.returncode == 0, err.decode()
        renew.assert_awaited_once()
        if tool == "gh":
            assert out.strip() == b"ok"
        else:
            assert run("git", "--git-dir", str(remote), "rev-parse", "refs/heads/fix/late") == sha
