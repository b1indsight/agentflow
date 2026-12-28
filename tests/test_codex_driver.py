"""Verify CodexAgent (App Server transport) maintains full parity with the former CLI contract."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import SecretStr

from app.contracts.protocol.tools import flow_tool_names
from app.domain.models import PushCapability
from app.worker.agent_models import CodingExecutionContext, SessionUnavailable
from app.worker.agents.codex import CodexAgent, _app_server_args
from tests.flow_fixtures import PNG_IMAGE
from tests.test_conversation_history import SESSION


def _write_fake_codex(tmp_path: Path, body: str) -> Path:
    binary = tmp_path / "codex"
    binary.write_text(f"#!{sys.executable}\n{body}")
    binary.chmod(0o700)
    return binary


@pytest.fixture
def fake_codex(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> CodexAgent:
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    monkeypatch.setattr("app.worker.agents.codex.app_server.STARTUP_RETRY_DELAY", 0.0)
    binary = _write_fake_codex(
        tmp_path,
        f"SID = {SESSION!r}\n" + r'''
import json, os, pathlib, sys, time

def read(method):
    msg = json.loads(input())
    assert msg["method"] == method, f"expected {method}, got {msg}"
    return msg["params"]

def send(**msg):
    print(json.dumps(msg), flush=True)

assert sys.argv[1] == "app-server"
mode = os.environ.get("MODE", "start")
record = os.environ.get("RECORD_PATH")

if mode == "early_stderr":
    sys.stderr.write("failed before handshake with " + os.environ.get("ECHO_SECRET", "") + "\n")
    sys.stderr.flush()
    sys.exit(1)

init = read("initialize")
assert init["clientInfo"]["name"] == "agentflow"
opt_out = set(init["capabilities"]["optOutNotificationMethods"])
assert {
    "item/agentMessage/delta",
    "item/commandExecution/outputDelta",
    "item/fileChange/outputDelta",
    "item/reasoning/textDelta",
    "item/reasoning/summaryTextDelta",
    "item/plan/delta",
} <= opt_out
send(id=1, result={})
read("initialized")

is_resume = mode.startswith("resume")
thread = read("thread/resume" if is_resume else "thread/start")
assert thread["cwd"] == os.getcwd()
assert thread["approvalPolicy"] == "never" and thread["sandbox"] == "danger-full-access"

if record:
    pathlib.Path(record).write_text(json.dumps({
        "argv": sys.argv,
        "env": {k: os.environ.get(k) for k in ("EXAMPLE_MCP_TOKEN", "AGENTFLOW_MCP_TOKEN", "AGENTFLOW_PUSH_TOKEN")},
        "thread": thread,
    }))

if mode == "resume_missing":
    send(id=2, error={"code": -32600, "message": "no rollout found for thread id " + thread["threadId"]})
    sys.exit(0)
if mode == "resume_other_error":
    send(id=2, error={"code": -32600, "message": "network timeout"})
    sys.exit(0)

sid = thread["threadId"] if is_resume else SID
send(id=2, result={"thread": {"id": sid}})

turn = read("turn/start")
assert turn["threadId"] == sid
if record:
    saved = json.loads(pathlib.Path(record).read_text())
    saved["turn"] = turn
    if len(turn["input"]) > 1 and turn["input"][1]["type"] == "localImage":
        saved["image_bytes"] = pathlib.Path(turn["input"][1]["path"]).read_bytes().hex()
    pathlib.Path(record).write_text(json.dumps(saved))

if mode == "resume_post_error":
    send(id=3, error={"code": -32600, "message": "no rollout found for thread id " + sid})
    sys.exit(0)

send(id=3, result={"turn": {"id": "turn-1"}})

if mode == "block":
    ready = os.environ["READY_PATH"]
    image_path = turn["input"][1]["path"] if len(turn["input"]) > 1 else ""
    import subprocess
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    pathlib.Path(ready).write_text(json.dumps({"pid": os.getpid(), "child": child.pid, "image": image_path}))
    time.sleep(60)

if mode == "overflow_stdout":
    os.write(1, b"x" * (8 * 1024 * 1024 + 1))
    sys.exit(0)

if mode == "overflow_stderr":
    os.write(2, b"x" * (8 * 1024 * 1024 + 1))
    sys.exit(0)

secret = os.environ.get("ECHO_SECRET", "")
if mode == "turn_error":
    send(method="turn/completed", params={"threadId": sid, "turn": {
        "id": "turn-1", "status": "failed",
        "error": {"message": f"failed with {secret}"},
    }})
    sys.exit(0)

if mode == "stderr_exit":
    sys.stderr.write(f"crashed with {secret}\n")
    sys.stderr.flush()
    sys.exit(2)

answer = os.environ.get("ANSWER", '{"caller_owned":"result"}')
if secret:
    answer = f"echoed {secret}"
for tid, phase, text in [("turn-1", "final_answer", answer), ("other", None, "wrong"),
                         ("turn-1", "commentary", "progress")]:
    send(method="item/completed", params={"threadId": sid, "turnId": tid,
         "item": {"type": "agentMessage", "text": text, "phase": phase}})
send(method="turn/completed", params={"threadId": sid, "turn": {"id": "turn-1", "status": "completed"}})
assert not sys.stdin.read()
''',
    )
    monkeypatch.setattr("app.worker.agents.codex.CODEX_BIN", str(binary))
    return CodexAgent(trusted_host=True)


@pytest.mark.parametrize("model,effort", [
    (None, None), ("custom-codex-model", None), (None, "high"), ("custom-codex-model", "ultra"),
])
async def test_adapter_returns_raw_output_without_interpreting_business_schema(
    fake_codex, monkeypatch, tmp_path, model, effort,
):
    # A caller-owned schema need not contain INITIAL/REVISION fields. The adapter
    # must forward the App Server output; only the task executor knows its business type.
    monkeypatch.setenv("EXAMPLE_MCP_TOKEN", "custom-mcp-token")
    record = tmp_path / "record.json"
    monkeypatch.setenv("RECORD_PATH", str(record))
    schema = tmp_path / "schema.json"
    schema.write_text('{"type":"object"}')
    raw = '{"caller_owned":"result"}'
    observed: list[str] = []

    run = await fake_codex.start(
        "task", tmp_path, output_schema=schema, model=model, effort=effort,
        context=CodingExecutionContext(images=(PNG_IMAGE,), on_session_started=observed.append),
    )

    assert (run.session_id, run.last_message, run.exit_code) == (SESSION, raw, 0)
    assert run.backend == "codex" and run.model == model
    assert observed == [SESSION]
    captured = json.loads(record.read_text())
    assert 'mcp_servers.flow={url="http://127.0.0.1", enabled=false}' in captured["argv"]
    assert 'shell_environment_policy.inherit="all"' in captured["argv"]
    assert captured["env"]["EXAMPLE_MCP_TOKEN"] == "custom-mcp-token"
    assert bytes.fromhex(captured["image_bytes"]) == base64.b64decode(PNG_IMAGE.split(",")[1])
    assert captured["turn"]["outputSchema"] == {"type": "object"}
    assert captured["thread"].get("model") == model
    assert captured["turn"].get("effort") == effort


async def test_full_access_requires_explicit_trusted_host_mode(tmp_path) -> None:
    agent = CodexAgent(trusted_host=False)
    with pytest.raises(RuntimeError, match="trusted-host"):
        await agent.start("do the task", tmp_path)
    with pytest.raises(RuntimeError, match="trusted-host"):
        await agent.resume(SESSION, "continue", cwd=tmp_path)


def test_codex_environment_removes_worker_and_github_credentials() -> None:
    environment = CodexAgent._environment(
        {
            "PATH": "/usr/bin",
            "HOME": "/home/worker",
            "CODEX_HOME": "/home/worker/.codex",
            "OPENAI_API_KEY": "codex-secret",
            "HTTPS_PROXY": "https://proxy.example",
            "SSL_CERT_FILE": "/etc/ssl/corp.pem",
            "AGENTFLOW_WORKER_TOKEN": "worker-secret",
            "AGENTFLOW_DATABASE_URL": "database-secret",
            "GH_TOKEN": "github-secret",
            "GITHUB_TOKEN": "github-secret",
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "credential.helper",
            "GIT_CONFIG_VALUE_0": "personal-helper",
            "GIT_DIR": "/parent/repo/.git",
            "SSH_ASKPASS": "/personal/askpass",
            "CODEX_THREAD_ID": "parent-thread",
            "EXAMPLE_MCP_TOKEN": "custom-mcp-token",
        }
    )

    assert environment == {
        "PATH": "/usr/bin",
        "HOME": "/home/worker",
        "CODEX_HOME": "/home/worker/.codex",
        "OPENAI_API_KEY": "codex-secret",
        "HTTPS_PROXY": "https://proxy.example",
        "SSL_CERT_FILE": "/etc/ssl/corp.pem",
        "EXAMPLE_MCP_TOKEN": "custom-mcp-token",
    }


def test_run_context_injects_only_scoped_push_and_mcp_capabilities() -> None:
    context = CodingExecutionContext(
        github=PushCapability(
            token=SecretStr("push-secret"), repository="owner/repo",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            bot_login="agentflow[bot]", bot_user_id=7654321,
        ),
        mcp_url="http://127.0.0.1:12345/mcp",
        mcp_token=SecretStr("mcp-secret"),
    )

    environment = CodexAgent._environment({"PATH": "/usr/bin"}, context)
    args = _app_server_args(context)

    assert environment["AGENTFLOW_PUSH_TOKEN"] == "push-secret"
    assert environment["GIT_CONFIG_KEY_1"].endswith("helper")
    assert "push-secret" not in " ".join(args)
    assert environment["AGENTFLOW_MCP_TOKEN"] == "mcp-secret"
    assert "mcp-secret" not in " ".join(args)
    assert args[:2] == ["codex", "app-server"]
    assert any('url="http://127.0.0.1:12345/mcp"' in item for item in args)
    assert any('bearer_token_env_var="AGENTFLOW_MCP_TOKEN"' in item for item in args)
    config = tomllib.loads(next(item for item in args if item.startswith("mcp_servers.flow=")))
    assert config["mcp_servers"]["flow"]["default_tools_approval_mode"] == "approve"
    assert config["mcp_servers"]["flow"]["enabled_tools"] == flow_tool_names()
    assert not any("mcp_servers.flow.command" in item for item in args)


@pytest.mark.parametrize("model,effort", [(None, None), ("custom-codex-model", "high")])
async def test_resume_uses_current_directory_and_disables_saved_broker(
    fake_codex, monkeypatch, tmp_path, model, effort,
):
    record = tmp_path / "record.json"
    monkeypatch.setenv("MODE", "resume")
    monkeypatch.setenv("RECORD_PATH", str(record))

    result = await fake_codex.resume(SESSION, "revise", cwd=tmp_path, model=model, effort=effort)

    assert result.exit_code == 0 and result.session_id == SESSION and result.model == model
    captured = json.loads(record.read_text())
    assert captured["thread"]["threadId"] == SESSION
    assert captured["thread"]["excludeTurns"] is True
    assert captured["thread"].get("model") == model
    assert captured["turn"].get("effort") == effort
    assert captured["env"]["AGENTFLOW_MCP_TOKEN"] is None
    assert 'mcp_servers.flow={url="http://127.0.0.1", enabled=false}' in captured["argv"]


async def test_resume_restores_first_turn_model_after_default_changed(fake_codex, monkeypatch, tmp_path):
    # A revision can resume in a fresh worker after an earlier resume used the host default.
    session = "12345678-1234-1234-1234-123456789abc"
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    monkeypatch.setenv("MODE", "resume")
    record = tmp_path / "record.json"
    monkeypatch.setenv("RECORD_PATH", str(record))
    (tmp_path / "config.toml").write_text('model = "host-default"\nmodel_reasoning_effort = "high"\n')
    directory = tmp_path / "sessions"
    directory.mkdir()
    rows = [
        {"type": "session_meta", "payload": {"id": session}},
        {"type": "turn_context", "payload": {"model": "original", "effort": "medium"}},
        {"type": "turn_context", "payload": {"model": "host-default", "effort": "high"}},
    ]
    (directory / f"rollout-test-{session}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    agent = CodexAgent(trusted_host=True)

    result = await agent.resume(session, "revise", cwd=tmp_path)

    assert result.exit_code == 0 and result.model == "original"
    captured = json.loads(record.read_text())
    assert captured["thread"]["threadId"] == session
    assert captured["thread"]["model"] == "original"
    assert captured["turn"]["effort"] == "medium"


@pytest.mark.parametrize("mode,unavailable", [
    ("resume_missing", True),
    ("resume_other_error", False),
    ("resume_post_error", False),
])
async def test_session_rejection_is_classified_only_on_missing_rollout_at_resume(
    fake_codex, monkeypatch, tmp_path, mode, unavailable,
):
    monkeypatch.setenv("MODE", mode)
    if unavailable:
        with pytest.raises(SessionUnavailable):
            await fake_codex.resume(SESSION, "fix", cwd=tmp_path)
    else:
        run = await fake_codex.resume(SESSION, "fix", cwd=tmp_path)
        assert run.exit_code == 1


async def test_cancellation_reaps_codex_group_before_removing_temp_files(fake_codex, monkeypatch, tmp_path):
    existing = asyncio.all_tasks()
    ready = tmp_path / "ready.json"
    monkeypatch.setenv("MODE", "block")
    monkeypatch.setenv("READY_PATH", str(ready))

    running = asyncio.create_task(fake_codex.start(
        "fix", tmp_path, context=CodingExecutionContext(images=(PNG_IMAGE,)),
    ))
    for _ in range(100):
        if ready.exists():
            break
        await asyncio.sleep(0.05)
    assert ready.exists()
    info = json.loads(ready.read_text())
    image_path = Path(info["image"])
    assert image_path.is_file()

    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    for pid in (info["pid"], info["child"]):
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
    assert not image_path.exists()
    assert not (asyncio.all_tasks() - existing)


@pytest.mark.parametrize("mode", ["overflow_stdout", "overflow_stderr"])
async def test_pipe_overflow_keeps_initialized_codex_session(fake_codex, monkeypatch, tmp_path, mode):
    # A verbose tool can overflow either pipe after the new rollout already exists.
    monkeypatch.setenv("MODE", mode)
    result = await fake_codex.start("task", tmp_path)
    assert (result.session_id, result.exit_code, result.failure_kind, result.last_message) == (
        SESSION, 1, "output_limit", "",
    )


@pytest.mark.parametrize("with_broker", [False, True])
@pytest.mark.parametrize("mode", ["start", "turn_error", "stderr_exit", "early_stderr"])
async def test_run_credentials_are_redacted_before_results_leave_driver(
    fake_codex, monkeypatch, tmp_path, with_broker, mode,
):
    # Inference has no assignment context, but Codex can still echo its own login key.
    monkeypatch.setenv("OPENAI_API_KEY", "provider-test-key")
    echoed = "provider-test-key" + (" and mcp-secret" if with_broker else "")
    expected = "[REDACTED]" + (" and [REDACTED]" if with_broker else "")
    monkeypatch.setenv("MODE", mode)
    monkeypatch.setenv("ECHO_SECRET", echoed)

    result = await fake_codex.start(
        "task", tmp_path, context=CodingExecutionContext(
            mcp_url="http://127.0.0.1:12345/mcp", mcp_token=SecretStr("mcp-secret"),
        ) if with_broker else None,
    )
    if mode == "start":
        assert result.exit_code == 0
        assert result.last_message == f"echoed {expected}"
    else:
        assert result.exit_code != 0
        assert "provider-test-key" not in (result.failure_detail or "")
        assert "mcp-secret" not in (result.failure_detail or "")
        assert expected in (result.failure_detail or "")
