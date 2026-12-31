"""Antigravity print-mode contract fixtures, runnable without the vendor binary."""

import base64
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryQuery
from app.contracts.protocol.common import PROTOCOL_VERSION
from app.domain.models import PushCapability
from app.worker.agent_models import CodingExecutionContext, SessionUnavailable
from app.worker.agents.agy import AgyAgent, _result
from app.worker.agents.cli_process import ProcessResult
from app.worker.config import WorkerSettings
from app.worker.execution.prompts import build_initial_prompt
from app.worker.runtime import WorkerRuntime
from app.worker.state.sessions import bind_session
from tests.flow_fixtures import PNG_IMAGE

NATIVE_ID = "055a398f-db14-4c5f-abbb-1bf03f8120a7"


async def test_agy_worker_starts_and_resumes_in_checkout(tmp_path, monkeypatch):
    # The same native UUID can also name a Codex thread. Exercise both sides of the namespace.
    skill = tmp_path / "linked-skill"
    skill.mkdir()
    binary = tmp_path / "agy"
    binary.write_text(f"""#!{sys.executable}
import json, os, pathlib, sys
args = sys.argv[1:]
def arg(key):
    return args[args.index(key) + 1]
native = {NATIVE_ID!r}
assert arg('--output-format') == 'stream-json'
assert '--dangerously-skip-permissions' in args
assert json.loads(pathlib.Path(arg('--json-schema')).read_text())['type'] == 'object'
token = 'next' if '--conversation' in args else 'first'
if token == 'next':
    assert arg('--conversation') == native and '--model' not in args and '--effort' not in args
else:
    assert arg('--model') == 'gemini-4-neon' and arg('--effort') == 'high'
add_dirs = [args[i + 1] for i, flag in enumerate(args) if flag == '--add-dir']
root = pathlib.Path(add_dirs[0])
assert add_dirs[1:] == [{str(skill)!r}]
config = json.loads((root / '.agents/mcp_config.json').read_text())
assert config['mcpServers']['flow'] == {{'serverUrl':'http://localhost/mcp','headers':{{'Authorization':'Bearer ' + token}}}}
assert not (pathlib.Path.cwd() / '.agents').exists()
assert arg('-p') == 'task'
pathlib.Path('config-location').write_text(str(root))
log = pathlib.Path(os.environ['ANTIGRAVITY_APP_DATA_DIR']) / 'brain' / native / '.system_generated/logs/transcript.jsonl'
log.parent.mkdir(parents=True, exist_ok=True)
with log.open('a') as transcript:
    for step, content in [('USER_INPUT', arg('-p')), ('PLANNER_RESPONSE', token)]:
        print(json.dumps({{'type':step,'content':content}}), file=transcript)
print(json.dumps({{'event':'init','conversation_id':native}}))
print(json.dumps({{'event':'step_update','step_update':{{'conversation_id':native}}}}))
print(json.dumps({{'event':'result','result':{{'conversation_id':native,'status':'SUCCESS',
    'structured_output':{{'done':True}},'response':'{{"done":true}}'}}}}))
""")
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path / "data"))
    runtime = WorkerRuntime(WorkerSettings(
        worker_id="test", serve_ws_url=None, worker_root=tmp_path, allowed_coding_agents=("agy",),
    ))
    agent = runtime.coding_agent
    context = CodingExecutionContext(
        mcp_url="http://localhost/mcp", mcp_token=SecretStr("first"), skill_dirs=(skill, skill),
    )
    result = await agent.start("task", tmp_path, output_schema={"type": "object"}, context=context,
                               model="gemini-4-neon", effort="high")
    assert result.exit_code == 0 and result.session_id == f"agy-{NATIVE_ID}"
    assert json.loads(result.last_message) == {"done": True}
    assert not Path((tmp_path / "config-location").read_text()).exists()
    revised = await agent.resume(
        result.session_id, "task", cwd=tmp_path, output_schema={"type": "object"}, model="changed", effort="low",
        context=CodingExecutionContext(
            mcp_url=context.mcp_url, mcp_token=SecretStr("next"), skill_dirs=(skill,),
        ),
    )
    assert revised.exit_code == 0 and revised.session_id == result.session_id
    bind_session(runtime.settings.worker_root, 1, result.session_id)
    history = await runtime.read_history(HistoryQuery(attempt_id=1))
    assert history.status == "available"
    assert [item.content.text for item in history.items] == ["task", "first", "task", "next"]


@pytest.mark.parametrize("case", ["wrong_session", "missing_result", "error", "extra", "no_schema_result", "exit"])
def test_agy_rejects_incomplete_or_mismatched_results(case):
    final = {"event": "result", "result": {"conversation_id": NATIVE_ID, "status": "SUCCESS",
                                          "response": "fallback", "structured_output": {"done": True}}}
    events = [{"event": "init", "conversation_id": NATIVE_ID}, final]
    if case == "wrong_session":
        final["result"]["conversation_id"] = str(uuid4())
    elif case == "missing_result":
        events.pop()
    elif case == "error":
        final["result"]["status"] = "ERROR"
    elif case == "extra":
        events.append(final)
    elif case == "no_schema_result":
        del final["result"]["structured_output"]
    output = "\n".join(map(json.dumps, events)).encode()
    result = _result(ProcessResult(output, b"", int(case == "exit")), f"agy-{NATIVE_ID}", schema=True, timeout=10)
    assert result.exit_code != 0 and result.last_message == ""


async def test_missing_agy_and_untrusted_host(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(RuntimeError, match="trusted-host"):
        await AgyAgent().start("task", tmp_path)
    failed = await AgyAgent(trusted_host=True).start("task", tmp_path)
    assert failed.failure_kind == "configuration" and "agy" in failed.failure_detail


async def test_failed_turn_keeps_confirmed_id_and_redacts_job_credentials(tmp_path, monkeypatch):
    # A tool may already have changed the worktree before the CLI writes a diagnostic.
    token = "job-secret"
    config_root = None

    async def fail(command, **_kwargs):
        nonlocal config_root
        config_root = Path(command[command.index("--add-dir") + 1])
        init = json.dumps({"event": "init", "conversation_id": NATIVE_ID}).encode()
        return ProcessResult(init + b"\n", f"rejected {token}".encode(), 1)

    monkeypatch.setattr("app.worker.agents.cli_launcher.run_cli_process", fail)
    result = await AgyAgent(trusted_host=True).start(
        "task", tmp_path, context=CodingExecutionContext(mcp_url="http://localhost/mcp", mcp_token=SecretStr(token)),
    )
    assert result.exit_code == 1 and result.session_id == f"agy-{NATIVE_ID}"
    assert result.failure_detail == "rejected [REDACTED]"
    assert config_root is not None and not config_root.exists()


@pytest.mark.isolated_schema
def test_existing_workers_can_register_agy_after_upgrade(store, postgresql_url):
    # Simulate a v3 installation from before agy, including an already registered worker.
    with psycopg.connect(postgresql_url) as conn:
        conn.execute("ALTER TABLE workers DROP CONSTRAINT workers_coding_agent_check,"
                     " ADD CHECK (coding_agent IN ('codex','amp'))")
    slot = uuid4().hex
    store.workers.worker_connected("test", PROTOCOL_VERSION, "before", workspace=slot,
                                   repo_workspace_limit=1, execution_limit=10, coding_agent="codex")
    store.init_db()
    store.init_db()
    worker = store.workers.worker_connected("test", PROTOCOL_VERSION, "after", workspace=slot,
                                            repo_workspace_limit=1, execution_limit=10, coding_agent="agy")
    assert worker.coding_agent == "agy"


@pytest.mark.parametrize("case", ["missing", "wrong_id", "executed", "initialized", "timeout", "overflow"])
def test_missing_session_fallback_requires_proof_of_no_execution(case):
    # Replaying a revision after a push would duplicate work. Agy 1.5.20 returns only this
    # zero-turn result (without init) when it rejects a saved conversation before execution.
    missing = f'conversation "{NATIVE_ID}" not found'
    result = {"conversation_id": str(uuid4()) if case == "wrong_id" else NATIVE_ID,
              "status": "ERROR", "error": missing, "num_turns": int(case == "executed")}
    stdout = json.dumps({"event": "result", "result": result}).encode()
    if case == "initialized":
        stdout = json.dumps({"event": "init", "conversation_id": NATIVE_ID}).encode() + b"\n" + stdout
    process = ProcessResult(stdout, f"error: {missing}".encode(), 1, case == "timeout", case == "overflow")
    if case == "missing":
        with pytest.raises(SessionUnavailable):
            _result(process, f"agy-{NATIVE_ID}", schema=False, timeout=10)
    else:
        failure = _result(process, f"agy-{NATIVE_ID}", schema=False, timeout=10)
        assert failure.exit_code != 0


async def test_task_images_and_git_capability_are_scoped_to_the_turn(tmp_path, monkeypatch):
    # An image and the bot's Git credentials travel through separate CLI channels.
    # Neither the image nor the credential wrapper should survive the job.
    monkeypatch.setenv("GH_TOKEN", "ambient")
    gh = tmp_path / "gh"
    gh.touch(mode=0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    context = CodingExecutionContext(images=(PNG_IMAGE,), github=PushCapability(
        token=SecretStr("job-token"), repository="owner/repo",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        bot_login="agentflow[bot]", bot_user_id=123,
    ))
    owned = []

    async def cli(command, *, env, cwd, **kwargs):
        instructions, _, task = command[command.index("-p") + 1].partition("\n\n# Task\n")
        assert task == "Read image"
        image = Path(instructions.splitlines()[-1])
        assert image.read_bytes() == base64.b64decode(PNG_IMAGE.split(",")[1])
        assert str(image.parent) in command and not image.is_relative_to(cwd)
        assert env["AGENTFLOW_PUSH_TOKEN"] == env["GH_TOKEN"] == "job-token"
        assert env["GH_REPO"] == "owner/repo" and "job-token" not in " ".join(command)
        wrapper = Path(env["PATH"].split(os.pathsep)[0]) / "gh"
        assert wrapper.is_file() and wrapper != gh
        owned.extend([image, wrapper])
        return ProcessResult(b"", b"rejected: job-token", 1)

    monkeypatch.setattr("app.worker.agents.cli_launcher.run_cli_process", cli)
    prompt = build_initial_prompt("Read image", "Use Git")
    result = await AgyAgent(trusted_host=True).start(prompt, tmp_path, context=context)
    assert result.failure_detail == "rejected: [REDACTED]"
    assert all(not path.exists() for path in owned)


async def test_agy_rejects_invalid_session_id_and_redacts_mcp_token_in_read_only_mode(tmp_path, monkeypatch):
    for bad in ("agy-not-a-uuid", NATIVE_ID, f"agy-{NATIVE_ID.upper()}"):
        rejected = await AgyAgent(trusted_host=True).resume(bad, "continue", cwd=tmp_path)
        assert rejected.exit_code == 1 and rejected.failure_kind == "configuration"
        assert rejected.failure_detail == "Expected an agy session ID"

    token = "readonly-mcp-secret"

    async def run(command, *, env, **_kwargs):
        assert "--sandbox" in command and "--dangerously-skip-permissions" not in command
        assert "AGENTFLOW_MCP_TOKEN" not in env
        out = "\n".join(map(json.dumps, [
            {"event": "init", "conversation_id": NATIVE_ID},
            {"event": "result", "result": {"conversation_id": NATIVE_ID, "status": "SUCCESS",
                                           "response": f"leaked {token}"}},
        ])).encode()
        return ProcessResult(out, b"", 0)

    monkeypatch.setattr("app.worker.agents.cli_launcher.run_cli_process", run)
    result = await AgyAgent(trusted_host=True).start(
        "inspect", tmp_path,
        context=CodingExecutionContext(read_only=True, mcp_url="http://127.0.0.1:9/mcp", mcp_token=SecretStr(token)),
    )
    assert result.exit_code == 0 and result.last_message == "leaked [REDACTED]"
