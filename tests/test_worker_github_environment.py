"""Offline subprocess contracts for bot-only Git/gh credentials and wrapper lifecycle."""

import asyncio
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import SecretStr

from app.domain.models import PushCapability
from app.worker.agent_models import CodingExecutionContext
from app.worker.agents.codex import CodexAgent
from app.worker.workspace.credentials import (
    git_credential_environment,
    github_environment,
    push_redactions,
)
from app.worker.workspace.vcs import VcsVerificationError
from tests.async_helpers import managed_tasks, wait_signal
from tests.fakes import FakeProcess
from tests.test_conversation_history import SESSION


def capability(token: str = "current-bot-secret") -> PushCapability:
    return PushCapability(
        token=SecretStr(token), repository="owner/repo",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
        bot_login="agentflow[bot]", bot_user_id=7654321,
    )


def test_git_uses_assignment_even_with_a_personal_helper(tmp_path):
    # macOS/keychain or a preconfigured gh helper otherwise wins before the appended bot helper.
    config = tmp_path / "global.gitconfig"
    config.write_text('[credential]\nhelper = "!echo password=inherited-secret"\nusername = personal\n'
                      '[http "https://github.com/owner/repo.git"]\nextraHeader = Authorization: personal\n')
    env = os.environ | git_credential_environment(capability()) | {
        "GIT_CONFIG_GLOBAL": str(config), "GIT_CONFIG_NOSYSTEM": "1",
    }
    headers = subprocess.check_output(["git", "config", "--get-urlmatch", "http.extraHeader",
                                       "https://github.com/owner/repo.git"], env=env, cwd=tmp_path)
    assert not headers.strip()

    def fill(url):
        return subprocess.run(["git", "credential", "fill"], input=f"url={url}\n\n",
                              env=env, cwd=tmp_path, text=True, capture_output=True, check=False)

    for url in ("https://github.com/owner/repo.git", "https://GiTHuB.com/OWNER/Repo.GIT",
                "https://github.com:443/Owner/REPO"):
        result = fill(url)
        assert result.returncode == 0 and "username=x-access-token" in result.stdout
        assert "password=current-bot-secret" in result.stdout

    for url in ("http://github.com/owner/repo", "https://github.com:444/owner/repo",
                "https://github.com.example/owner/repo", "https://other@github.com/owner/repo",
                "https://github.com/other/repo", "https://github.com/owner/repo.git/subdir",
                "https://github.com/owner/repö", "https://github.com/owner/repo-typo"):
        result = fill(url)
        assert result.returncode != 0 and not result.stdout, url


@pytest.mark.parametrize("resume", [False, True])
async def test_real_agent_process_inherits_bot_gh_and_discards_invocation_environment(
    tmp_path, monkeypatch, resume,
):
    binaries = tmp_path / "tools with spaces"
    binaries.mkdir()
    issued = "renewed-bot-secret" if resume else "current-bot-secret"
    gh = binaries / "gh"
    gh.write_text(f"#!{sys.executable}\n" + f'''import json, os, sys
assert os.environ['GH_TOKEN'] == {issued!r}
assert os.environ['GH_REPO'] == 'owner/repo'
assert os.environ['GH_HOST'] == 'github.com'
assert 'GITHUB_TOKEN' not in os.environ and 'GH_ENTERPRISE_TOKEN' not in os.environ
assert 'GH_DEBUG' not in os.environ
assert not list(__import__('pathlib').Path(os.environ['GH_CONFIG_DIR']).iterdir())
print(json.dumps({{'args':sys.argv[1:], 'stdin':sys.stdin.read()}}))
print('fake error', file=sys.stderr)
sys.exit(7)
''')
    gh.chmod(0o700)
    codex = binaries / "codex"
    codex.write_text(f"#!{sys.executable}\n" + f'''import json, os, pathlib, subprocess, sys
def read(method):
    msg = json.loads(input())
    assert msg['method'] == method
def send(**msg):
    print(json.dumps(msg), flush=True)
read('initialize'); send(id=1, result={{}})
read('initialized')
read('thread/resume' if {resume!r} else 'thread/start')
send(id=2, result={{'thread': {{'id': {SESSION!r}}}}})
read('turn/start'); send(id=3, result={{'turn': {{'id': 't'}}}})
args = ['api', 'value with spaces', '"quoted"', '$(touch forbidden)']
config = pathlib.Path(os.environ['GH_CONFIG_DIR'])
wrapper = pathlib.Path(os.environ['PATH'].split(os.pathsep)[0]) / 'gh'
assert {issued!r} not in wrapper.read_text()
assert os.environ['AGENTFLOW_PUSH_TOKEN'] == {issued!r}
for command in ('gh', {str(gh)!r}):
    result = subprocess.run([command, *args], input='request body', text=True, capture_output=True)
    assert result.returncode == 7 and result.stderr == 'fake error\\n'
    assert json.loads(result.stdout) == {{'args':args, 'stdin':'request body'}}
answer = str(config) + '\\ncurrent-bot-secret ' + {issued!r}
send(method='item/completed', params={{'threadId': {SESSION!r}, 'turnId': 't',
     'item': {{'type': 'agentMessage', 'text': answer, 'phase': 'final_answer'}}}})
send(method='turn/completed', params={{'threadId': {SESSION!r}, 'turn': {{'id': 't', 'status': 'completed'}}}})
assert not sys.stdin.read()
''')
    codex.chmod(0o700)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-home"))
    monkeypatch.setenv("PATH", f"{binaries}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("GH_TOKEN", "personal")
    monkeypatch.setenv("GITHUB_TOKEN", "personal")
    monkeypatch.setenv("GH_ENTERPRISE_TOKEN", "personal-enterprise")
    monkeypatch.setenv("GH_CONFIG_DIR", str(tmp_path / "personal"))
    monkeypatch.setenv("GH_DEBUG", "api")
    agent = CodexAgent(trusted_host=True)
    context = CodingExecutionContext(github=capability(issued))
    # A resumed agent may quote an earlier turn even though its process only got the new token.
    scope = push_redactions.set({SecretStr("current-bot-secret"), SecretStr(issued)})
    try:
        result = (await agent.resume(SESSION, "task", cwd=tmp_path, context=context) if resume
                  else await agent.start("task", tmp_path, context=context))
    finally:
        push_redactions.reset(scope)
    assert result.exit_code == 0, result.failure_detail
    config, redacted = result.last_message.splitlines()
    assert redacted == "[REDACTED] [REDACTED]" and not Path(config).parent.exists()
    assert not (tmp_path / "forbidden").exists()


async def test_expired_wrapper_refuses_to_exec_and_cancel_reaps_before_cleanup(tmp_path, monkeypatch):
    binaries = tmp_path / "tools"
    binaries.mkdir()
    gh = binaries / "gh"
    gh.write_text("#!/bin/sh\nprintf 'must not execute'\n")
    gh.chmod(0o700)
    monkeypatch.setenv("PATH", f"{binaries}{os.pathsep}{os.environ['PATH']}")
    expired = capability().model_copy(update={"expires_at": datetime.now(UTC) - timedelta(seconds=1)})
    with pytest.raises(VcsVerificationError, match="expired"):
        github_environment(expired, tmp_path, os.environ)
    env = github_environment(capability(), tmp_path, os.environ)
    wrapper = Path(env["PATH"].split(os.pathsep)[0]) / "gh"
    # Advance the wrapper clock without a sleep or changing the prepared capability.
    wrapper.write_text(wrapper.read_text().replace("$(/bin/date +%s)", "9999999999"))
    result = await asyncio.to_thread(subprocess.run, [str(wrapper)], env=env, text=True,
                                    capture_output=True, check=False)
    assert result.returncode != 0 and result.stdout == "" and "expired" in result.stderr

    entered, seen = asyncio.Event(), []

    def check_private_files():
        assert seen[0].exists()  # Private files survive until the process group is reaped.

    async def spawn(*args, **kwargs):
        seen.append(Path(kwargs["env"]["GH_CONFIG_DIR"]))
        return FakeProcess(returncode=None, block_on=entered, on_wait=check_private_files)

    monkeypatch.setattr("app.worker.agents.cli_process.asyncio.create_subprocess_exec", spawn)
    monkeypatch.setattr("app.worker.agents.cli_process.os.killpg", lambda *_: None)
    async with managed_tasks(CodexAgent(trusted_host=True).start(
        "task", tmp_path, context=CodingExecutionContext(github=capability()),
    )) as (run,):
        await wait_signal(entered, run)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, 5)
    assert not seen[0].parent.exists()
