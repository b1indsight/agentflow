"""Exercise real pipes with a deterministic App Server peer."""

import sys

import pytest
from pydantic import SecretStr

from app.domain.models import CodingExecutionContext, SessionUnavailable
from app.worker.agents.codex.app_server import CodexAppServerAgent
from tests.flow_fixtures import PNG_IMAGE
from tests.test_conversation_history import SESSION


@pytest.fixture
def server(tmp_path, monkeypatch):
    binary = tmp_path / "codex"
    binary.write_text(f"#!{sys.executable}\nSID = {SESSION!r}\n" + r'''
import json, os, pathlib, sys, time

def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
    return msg["params"]

def send(**msg):
    print(json.dumps(msg), flush=True)

assert sys.argv[1] == "app-server"
assert read("initialize")["clientInfo"]["name"] == "agentflow"
send(id=1, result={})
read("initialized")
case = os.environ["CASE"]
thread = read("thread/resume" if case in ("resume", "missing") else "thread/start")
assert thread["cwd"] == os.getcwd()
assert thread["approvalPolicy"] == "never" and thread["sandbox"] == "danger-full-access"
if case == "missing":
    send(id=2, error={"code": -32600, "message": "no rollout found for thread id " + SID})
    sys.exit()
if case == "resume":
    assert thread["threadId"] == SID and thread["excludeTurns"]
    assert any("enabled=false" in arg for arg in sys.argv)
    assert "AGENTFLOW_MCP_TOKEN" not in os.environ
send(id=2, result={"thread": {"id": SID}})
turn = read("turn/start")
assert turn["threadId"] == SID and turn["input"][0]["text"] == "task"
if case == "start":
    assert thread["model"] == "custom" and turn["effort"] == "high"
    assert turn["outputSchema"] == {"type": "object"}
    image = turn["input"][1]
    assert image["type"] == "localImage" and pathlib.Path(image["path"]).is_file()
    assert os.environ["AGENTFLOW_MCP_TOKEN"] == "current-token"
    assert any("http://localhost:5000" in arg for arg in sys.argv)
send(id=3, result={"turn": {"id": "t"}})
if case == "timeout":
    time.sleep(30)
if case == "error":
    send(method="turn/completed", params={"threadId":SID, "turn":{
        "id":"t", "status":"failed", "error":{"message":"bad key " + os.environ["CODEX_API_KEY"]}}})
    sys.exit()
for tid, phase, text in [("t", "final_answer", '{"ok":true}'), ("other", None, "wrong"),
                         ("t", "commentary", "progress")]:
    send(method="item/completed", params={"threadId":SID, "turnId":tid,
         "item":{"type":"agentMessage", "text":text, "phase":phase}})
if case == "eof":
    sys.exit()
send(method="turn/completed", params={"threadId":SID,
     "turn":{"id":"t", "status":"failed" if case == "failed" else "completed"}})
assert not sys.stdin.read()
''')
    binary.chmod(0o700)
    monkeypatch.setattr("app.worker.agents.codex.app_server.CODEX_BIN", str(binary))
    return CodexAppServerAgent(trusted_host=True)


async def test_app_server_start_and_resume(server, tmp_path, monkeypatch):
    observed = []
    monkeypatch.setenv("CASE", "start")
    context = CodingExecutionContext(
        mcp_url="http://localhost:5000", mcp_token=SecretStr("current-token"),
        images=(PNG_IMAGE,), on_session_started=observed.append,
    )
    result = await server.start("task", tmp_path, context=context, model="custom", effort="high",
                                output_schema={"type": "object"})
    assert result.exit_code == 0 and result.backend == "codex-app-server"
    assert observed == [SESSION] and result.session_id == SESSION
    assert result.last_message == '{"ok":true}'
    monkeypatch.setenv("CASE", "resume")
    result = await server.resume(SESSION, "task", cwd=tmp_path, model="custom")
    assert result.exit_code == 0 and result.session_id == SESSION
    monkeypatch.setenv("CASE", "missing")
    with pytest.raises(SessionUnavailable):
        await server.resume(SESSION, "task", cwd=tmp_path, model="custom")


@pytest.mark.parametrize("case", ["failed", "eof", "timeout", "limit"])
async def test_app_server_rejects_incomplete_or_oversized_answers(server, tmp_path, monkeypatch, case):
    monkeypatch.setenv("CASE", case)
    server.timeout = 1 if case == "timeout" else 5
    result = await server.start("task", tmp_path, max_output_bytes=2 if case == "limit" else 100)
    assert result.exit_code != 0 and not result.last_message
    assert result.session_id == SESSION
    if case in ("timeout", "limit"):
        assert result.failure_kind == ("timeout" if case == "timeout" else "output_limit")


async def test_app_server_requires_trusted_host(tmp_path):
    with pytest.raises(RuntimeError, match="TRUSTED_HOST"):
        await CodexAppServerAgent().start("task", tmp_path)


async def test_app_server_redacts_turn_error(server, tmp_path, monkeypatch):
    monkeypatch.setenv("CASE", "error")
    monkeypatch.setenv("CODEX_API_KEY", "test-secret-key")
    result = await server.start("task", tmp_path)
    assert result.exit_code and result.session_id == SESSION
    assert "bad key" in result.failure_detail and "test-secret-key" not in result.failure_detail
