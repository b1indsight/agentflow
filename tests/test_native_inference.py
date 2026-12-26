"""Public CodingAgent lifecycle, using controlled native children and no provider calls."""

import asyncio
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.domain.inference_models import InferenceMessage
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents import base
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.codex import CodexAgent
from tests.async_helpers import wait_signal
from tests.test_amp_driver import THREAD, stream

DRIVERS = {"codex": CodexAgent, "amp": AmpCodingAgent, "agy": AgyAgent}
NATIVE = THREAD.removeprefix("T-")
SESSIONS = {"codex": NATIVE, "amp": THREAD, "agy": f"agy-{NATIVE}"}


def agy_stream(answer):
    events = [
        {"event": "init", "conversation_id": NATIVE},
        {"event": "step_update", "step_update": {"conversation_id": NATIVE, "text_delta": "x" * 4096}},
        {"event": "result", "result": {"conversation_id": NATIVE, "status": "SUCCESS",
                                      "response": answer, "structured_output": json.loads(answer)}},
    ]
    return b"\n".join(json.dumps(entry).encode() for entry in events)


@pytest.mark.parametrize("backend", DRIVERS)
@pytest.mark.parametrize("resume", [False, True])
async def test_schema_calls_use_existing_cwd_and_clean_only_owned_files(monkeypatch, tmp_path, backend, resume):
    spawn = asyncio.create_subprocess_exec
    schemas = []
    existing = tmp_path / "output-schema.json"
    existing.write_text("caller-owned file")
    native = tmp_path / "native"
    native.mkdir()
    (native / "settings.json").write_text("caller-owned settings")
    messages = [InferenceMessage(role="system", content="Summarize"), InferenceMessage(role="user", content="例")]
    evidence = '[{"role":"system","content":"Summarize"},{"role":"user","content":"例"}]'

    async def cli(*args, **kwargs):
        directory = Path(kwargs["cwd"])
        assert directory == tmp_path
        assert {entry for entry in directory.iterdir() if entry.is_dir()} == {native}
        assert not any(key.startswith(("AGENTFLOW_", "GIT_CONFIG_")) for key in kwargs["env"])
        schema, = directory.glob("output-schema-*.json")
        schemas.append(schema)
        assert json.loads(schema.read_text())["type"] == "object"
        if backend == "codex":
            assert args[1] == "app-server"
            assert "enabled=false" in " ".join(args)
            script = f"""
import json, sys
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
    return msg["params"]
def send(**msg):
    print(json.dumps(msg), flush=True)
read("initialize"); send(id=1, result={{}})
read("initialized")
thread = read("thread/resume" if {resume!r} else "thread/start")
assert thread["approvalPolicy"] == "never"
assert thread["sandbox"] == ("danger-full-access" if {resume!r} else "read-only")
send(id=2, result={{"thread": {{"id": {NATIVE!r}}}}})
turn = read("turn/start")
assert turn["outputSchema"] == {{"type": "object"}}
if not {resume!r}:
    text = turn["input"][0]["text"]
    assert text.startswith("Return only the requested result") and {evidence!r} in text
send(id=3, result={{"turn": {{"id": "t"}}}})
send(method="item/completed", params={{"threadId": {NATIVE!r}, "turnId": "t",
     "item": {{"type": "agentMessage", "text": '{{"caller_owned":true}}', "phase": "final_answer"}}}})
send(method="turn/completed", params={{"threadId": {NATIVE!r}, "turn": {{"id": "t", "status": "completed"}}}})
assert not sys.stdin.read()
"""
        elif backend == "agy":
            assert ("--conversation" in args) == resume
            assert ("--dangerously-skip-permissions" in args) == resume
            if not resume:
                assert "--sandbox" in args
                settings = json.loads(Path(args[args.index("--settings") + 1]).read_text())
                assert settings["toolPermission"] == "request-review"
                assert "read_file(*)" in settings["permissions"]["deny"]
                assert "write_file(*)" in settings["permissions"]["deny"]
            assert Path(args[args.index("--json-schema") + 1]) == schema
            config = Path(args[args.index("--add-dir") + 1]) / ".agents/mcp_config.json"
            assert json.loads(config.read_text())["mcpServers"]["flow"]["disabled"]
            if not resume:
                assert evidence in args[args.index("-p") + 1]
            script = f"import sys; sys.stdout.buffer.write({agy_stream('{"caller_owned":true}')!r})"
        else:
            assert ("continue" in args) == resume
            if resume:
                assert {"--mode", "--model", "--effort", "--settings-file"}.isdisjoint(args)
            else:
                settings = json.loads(Path(args[args.index("--settings-file") + 1]).read_text())
                assert settings["amp.dangerouslyAllowAll"] is False
                assert settings["amp.permissions"] == [{"tool": "*", "action": "reject"}]
            assert "127.0.0.1:0/mcp" in " ".join(args)
            script = "import sys; prompt = sys.stdin.read(); "
            if not resume:
                script += f"assert prompt.startswith('Return only the requested result') and {evidence!r} in prompt; "
            script += f"sys.stdout.buffer.write({stream()!r})"
        return await spawn(sys.executable, "-c", script, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", cli)
    agent = DRIVERS[backend](trusted_host=True)
    options = {"output_schema": {"type": "object"}, "max_output_bytes": 64, "timeout_seconds": 10}
    for _ in range(2):
        result = (await agent.resume(SESSIONS[backend], "Answer", cwd=tmp_path, **options)
                  if resume else await agent.start(messages, tmp_path, **options))
        assert result.exit_code == 0 and json.loads(result.last_message) == {"caller_owned": True}
        assert result.backend == backend
        assert result.model is None
    assert len(schemas) == 2 and schemas[0] != schemas[1]
    assert all(not schema.exists() for schema in schemas)
    assert set(tmp_path.iterdir()) == {existing, native}
    assert existing.read_text() == "caller-owned file"
    assert (native / "settings.json").read_text() == "caller-owned settings"


@pytest.mark.parametrize("backend", DRIVERS)
@pytest.mark.parametrize("stop", ["timeout", "cancel"])
async def test_total_budget_joins_child_cleanup_before_deleting_schema(monkeypatch, tmp_path, backend, stop):
    # An active CLI continually renews its idle timer; the caller's total deadline must still win.
    spawn = asyncio.create_subprocess_exec
    children = []
    schemas = []
    entered = asyncio.Event()
    active = asyncio.Event()
    budget = asyncio.timeout(30)

    def total_timeout(seconds):
        assert seconds == 30
        return budget

    monkeypatch.setattr(base, "asyncio", SimpleNamespace(timeout=total_timeout))
    existing = tmp_path / "existing"
    existing.write_text("keep")

    async def cli(*args, **kwargs):
        assert Path(kwargs["cwd"]) == tmp_path
        schema, = tmp_path.glob("output-schema-*.json")
        schemas.append(schema)
        child = await spawn(sys.executable, "-c",
                            ("import os,time\nfrom pathlib import Path\nwhile True: "
                             f"assert Path({str(schema)!r}).is_file(); "
                             "os.write(2,b'.'); time.sleep(.01)"), **kwargs)
        children.append(child)
        read = child.stderr.read
        received = 0

        async def observe(size):
            nonlocal received
            chunk = await read(size)
            received += len(chunk)
            if received >= 2:
                active.set()
            return chunk

        monkeypatch.setattr(child.stderr, "read", observe)
        entered.set()
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", cli)
    agent = DRIVERS[backend](trusted_host=True, timeout=10)
    options = {"output_schema": {"type": "object"}, "timeout_seconds": 30}
    running = asyncio.create_task(agent.start("Answer", tmp_path, **options))
    try:
        if stop == "cancel":
            await wait_signal(entered, running)
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        else:
            deadline = budget.when()
            await wait_signal(active, running)
            assert budget.when() == deadline
            budget.reschedule(asyncio.get_running_loop().time())
            result = await asyncio.wait_for(running, 5)
            assert budget.expired()
            assert result.exit_code == 124 and result.failure_kind == "timeout"
    finally:
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
    assert children and children[0].returncode is not None
    assert all(not schema.exists() for schema in schemas)
    assert set(tmp_path.iterdir()) == {existing} and existing.read_text() == "keep"
    with pytest.raises(ProcessLookupError):
        os.kill(children[0].pid, 0)


@pytest.mark.parametrize("backend", DRIVERS)
async def test_flooded_native_pipe_is_drained_before_output_limit_is_reported(monkeypatch, tmp_path, backend):
    spawn = asyncio.create_subprocess_exec
    children = []

    async def cli(*args, **kwargs):
        child = await spawn(sys.executable, "-c",
                            "import os\nwhile True: os.write(2,b'x'*65536)", limit=1024, **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", cli)
    agent = DRIVERS[backend](trusted_host=True)
    try:
        result = await asyncio.wait_for(agent.start(
            "Answer", tmp_path, output_schema={"type": "object"}, timeout_seconds=10,
        ), 15)
        assert result.failure_kind == "output_limit"
    finally:
        for child in children:
            await asyncio.gather(child.stdout.read(), child.stderr.read(), child.wait())
    assert children and children[0].returncode is not None
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("backend", DRIVERS)
async def test_final_budget_is_call_local_and_separate_from_native_streams(monkeypatch, tmp_path, backend):
    spawn = asyncio.create_subprocess_exec
    answer = json.dumps("答" * 16, ensure_ascii=False)  # 50 UTF-8 bytes, not 18 characters.

    async def cli(*args, **kwargs):
        if backend == "codex":
            script = f"""
import json, sys
def read():
    return json.loads(input())
def send(**msg):
    print(json.dumps(msg), flush=True)
assert read()["method"] == "initialize"; send(id=1, result={{}})
assert read()["method"] == "initialized"
assert read()["method"] in ("thread/start", "thread/resume")
send(id=2, result={{"thread": {{"id": {NATIVE!r}}}}})
assert read()["method"] == "turn/start"; send(id=3, result={{"turn": {{"id": "t"}}}})
send(method="item/completed", params={{"threadId": {NATIVE!r}, "turnId": "t",
     "item": {{"type": "agentMessage", "text": "x" * 4096, "phase": "commentary"}}}})
send(method="item/completed", params={{"threadId": {NATIVE!r}, "turnId": "t",
     "item": {{"type": "agentMessage", "text": {answer!r}, "phase": "final_answer"}}}})
send(method="turn/completed", params={{"threadId": {NATIVE!r}, "turn": {{"id": "t", "status": "completed"}}}})
assert not sys.stdin.read()
"""
        elif backend == "agy":
            script = f"import sys; sys.stdout.buffer.write({agy_stream(answer)!r})"
        else:
            events = stream(result=answer).split(b"\n")
            events.insert(1, json.dumps({"type": "assistant", "content": "x" * 4096}).encode())
            script = f"import sys; sys.stdin.read(); sys.stdout.buffer.write({b'\n'.join(events)!r})"
        return await spawn(sys.executable, "-c", script, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", cli)
    agent = DRIVERS[backend](trusted_host=True, max_output_bytes=32)
    output, small = await asyncio.gather(
        agent.start("Answer", tmp_path, output_schema={"type": "string"}, max_output_bytes=64),
        agent.start("Small coding answer", tmp_path, max_output_bytes=16),
    )
    assert output.last_message == answer and output.exit_code == 0
    assert small.failure_kind == "output_limit"
    default = await agent.start("Default budget", tmp_path)
    session = SESSIONS[backend]
    resumed = await agent.resume(session, "Resume budget", cwd=tmp_path)
    larger = await agent.resume(session, "Larger budget", cwd=tmp_path, max_output_bytes=64)
    assert default.failure_kind == resumed.failure_kind == "output_limit"
    assert larger.exit_code == 0 and larger.last_message == answer
    assert agent.max_output_bytes == 32
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("as_path,answer,valid", [
    (True, "", False), (False, " ", False), (True, "not JSON", False),
    (False, '{"duplicate":1,"duplicate":2}', False), (True, "NaN", False),
    (False, "{} trailing", False), (True, '{"other":true}', True), (False, "null", True),
])
async def test_schema_calls_require_only_strict_json(monkeypatch, tmp_path, as_path, answer, valid):
    agent = CodexAgent(trusted_host=True)
    schema = {"type": "object", "required": ["caller_owned"]}
    existing = tmp_path / "caller-schema.json"
    existing.write_text(json.dumps(schema))
    seen = []

    async def run(*args, output_schema, **kwargs):
        seen.append(output_schema)
        assert output_schema.parent == tmp_path and json.loads(output_schema.read_text()) == schema
        return CodingExecutionResult(None, answer, 0)

    monkeypatch.setattr(agent, "_run", run)
    options = {"output_schema": existing if as_path else schema}
    result = await agent.start("Answer", tmp_path, **options)
    assert (result.exit_code == 0) == valid
    assert result.failure_kind == (None if valid else "invalid_response")
    if valid:
        assert result.last_message == answer  # Business schema interpretation belongs to the caller.
    else:
        assert result.last_message == "" and result.failure_detail == "Invalid final JSON response"
    assert existing.read_text() == json.dumps(schema)
    if as_path:
        assert seen == [existing]
    else:
        assert len(seen) == 1 and not seen[0].exists()
    assert list(tmp_path.iterdir()) == [existing]


@pytest.mark.parametrize("failure", ["backend", "oserror", "timeout_error", "cancel"])
async def test_failure_cleanup_and_safe_operational_errors(monkeypatch, tmp_path, failure):
    agent = CodexAgent(trusted_host=True)
    seen = []

    async def run(*args, output_schema, **kwargs):
        seen.append(output_schema)
        assert output_schema.is_file()
        if failure == "oserror":
            raise OSError("private credential from backend")
        if failure == "timeout_error":
            raise TimeoutError("private credential from backend")
        if failure == "cancel":
            raise asyncio.CancelledError
        return CodingExecutionResult(None, "", 1, failure_kind="backend_error")

    monkeypatch.setattr(agent, "_run", run)
    call = agent.start("Answer", tmp_path, output_schema={"type": "object"}, timeout_seconds=10)
    if failure == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await call
    else:
        result = await call
        assert result.exit_code != 0
        assert result.failure_kind == ("configuration" if failure == "oserror" else "backend_error")
        assert "private" not in (result.failure_detail or "")
    assert seen and not seen[0].exists() and not list(tmp_path.iterdir())


@pytest.mark.parametrize("resume", [False, True])
async def test_generic_lifecycle_preserves_native_model_metadata(monkeypatch, tmp_path, resume):
    agent = CodexAgent(trusted_host=True)
    result = CodingExecutionResult("session-1", "answer", 0, model="observed-model")
    run = AsyncMock(return_value=result)
    monkeypatch.setattr(agent, "_run", run)
    actual = (await agent.resume("session-1", "Answer", cwd=tmp_path, model="requested-model", effort="high")
              if resume else await agent.start("Answer", tmp_path, model="requested-model", effort="high"))
    assert actual.backend == "codex" and actual.model == "observed-model"
    assert run.await_args.kwargs["model"] == "requested-model"
    assert run.await_args.kwargs["effort"] == "high"


@pytest.mark.parametrize("backend", DRIVERS)
async def test_read_only_ask_restricts_all_cli_backends(monkeypatch, tmp_path, backend):
    spawn = asyncio.create_subprocess_exec
    settings_files: list[Path] = []
    user_amp_settings = tmp_path / "amp-user-settings.json"
    user_amp_settings.write_text(json.dumps({
        "amp.proxy": "http://127.0.0.1:8888",
        "amp.dangerouslyAllowAll": True,
        "amp.permissions": [{"tool": "create_file", "action": "allow"}],
        "amp.mcpServers": {"secret": {"url": "http://127.0.0.1:9999"}},
    }), encoding="utf-8")
    monkeypatch.setenv("AMP_SETTINGS_FILE", str(user_amp_settings))
    workspace = tmp_path / "repo"
    workspace.mkdir()

    async def cli(*args, **kwargs):
        if backend == "codex":
            script = f"""
import json, sys
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
    return msg["params"]
def send(**msg):
    print(json.dumps(msg), flush=True)
read("initialize"); send(id=1, result={{}})
read("initialized")
thread = read("thread/start")
assert thread["approvalPolicy"] == "never" and thread["sandbox"] == "read-only"
send(id=2, result={{"thread": {{"id": {NATIVE!r}}}}})
read("turn/start")
send(id=3, result={{"turn": {{"id": "t"}}}})
send(method="item/completed", params={{"threadId": {NATIVE!r}, "turnId": "t",
     "item": {{"type": "agentMessage", "text": '{{"ok":true}}', "phase": "final_answer"}}}})
send(method="turn/completed", params={{"threadId": {NATIVE!r}, "turn": {{"id": "t", "status": "completed"}}}})
"""
        elif backend == "agy":
            assert "--dangerously-skip-permissions" not in args
            assert "--sandbox" in args
            settings_path = Path(args[args.index("--settings") + 1])
            settings_files.append(settings_path)
            settings = json.loads(settings_path.read_text())
            assert settings == {
                "agentMode": "",
                "toolPermission": "request-review",
                "allowNonWorkspaceAccess": False,
                "enableTerminalSandbox": True,
                "permissions": {
                    "allow": [],
                    "ask": [],
                    "deny": [
                        "write_file(*)",
                        "command(*)",
                        "read_url(*)",
                        "execute_url(*)",
                        "mcp(*)",
                    ],
                },
            }
            script = f"import sys; sys.stdout.buffer.write({agy_stream('{"ok":true}')!r})"
        else:
            settings_path = Path(args[args.index("--settings-file") + 1])
            settings_files.append(settings_path)
            settings = json.loads(settings_path.read_text())
            assert settings["amp.proxy"] == "http://127.0.0.1:8888"
            assert settings["amp.dangerouslyAllowAll"] is False
            assert "amp.mcpServers" not in settings
            assert settings["amp.permissions"] == [
                {"tool": "Read", "action": "allow"},
                {"tool": "Grep", "action": "allow"},
                {"tool": "glob", "action": "allow"},
                {"tool": "Glob", "action": "allow"},
                {"tool": "view_media", "action": "allow"},
                {"tool": "*", "action": "reject"},
            ]
            # Read-only Amp runs do not require shell_command in init.tools.
            payload = b"\n".join([
                json.dumps({"type": "system", "subtype": "init", "session_id": THREAD, "tools": ["Read"]}).encode(),
                json.dumps({"type": "result", "subtype": "success", "session_id": THREAD,
                            "is_error": False, "result": '{"ok":true}'}).encode(),
            ]) + b"\n"
            script = f"import sys; sys.stdin.read(); sys.stdout.buffer.write({payload!r})"
        return await spawn(sys.executable, "-c", script, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", cli)
    agent = DRIVERS[backend](trusted_host=True)
    result = await agent.start(
        "Inspect repo", workspace,
        context=CodingExecutionContext(keep_session=False, read_only=True),
    )
    assert result.exit_code == 0 and json.loads(result.last_message) == {"ok": True}
    assert all(not path.exists() for path in settings_files)
    assert not list(workspace.iterdir())
