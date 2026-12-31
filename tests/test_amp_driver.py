"""Amp's public CodingAgent contract, without network or model calls."""

import asyncio
import base64
import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import SecretStr

from app.contracts.conversation import (
    ConversationFailure,
)
from app.contracts.turn_content import render_turn_message
from app.domain.models import PushCapability
from app.worker.agent_models import CodingExecutionContext
from app.worker.agents.amp import AmpCodingAgent, AmpProcessResult, amp_environment
from app.worker.execution.prompts import build_initial_prompt
from app.worker.native_history import HistoryQuery
from app.worker.workspace.git_identity import configure_git_identity
from tests.fakes import python_cli
from tests.flow_fixtures import PNG_IMAGE

THREAD = "T-01a15d70-eb3d-722c-9f6d-563dd65eb0a8"


def _mock_amp_process(monkeypatch, process):
    # Coding and thread maintenance share a binary but use different launch paths.
    async def launch(command, **kwargs):
        assert command[0] == "amp"
        return await process(command[1:], **kwargs)

    monkeypatch.setattr("app.worker.agents.cli_launcher.run_cli_process", launch)
    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(process))


async def test_worker_pages_captured_turns_and_repairs_only_from_a_covering_export(tmp_path, monkeypatch):
    # The CLI echoes stdin and repeats the final assistant text in result. Neither is a new message.
    root = tmp_path / "history"
    agent = AmpCodingAgent(trusted_host=True, history_root=root)
    query = HistoryQuery(session_id=THREAD, limit=1)
    native: list[dict] = []
    exports: list[dict] | None = None

    async def run(args, **kw):
        if args[:2] == ['threads', 'export']:
            assert exports is not None, 'a healthy local history must not export'
            kw['stream_stdout'](json.dumps({'id': THREAD, 'messages': exports}).encode())
            return AmpProcessResult(b'', b'', 0)
        prompt = kw['input_data']
        answer = 'same reply'
        init, final = stream(result=answer).splitlines()
        rows = [init]
        for role, text in [('user', prompt), ('assistant', answer)]:
            blocks = [{'type': 'text', 'text': text}]
            rows.append(json.dumps({'type': role, 'message': {'content': blocks}}).encode())
            native.append({'role': role, 'protocolMessageID': str(len(native)), 'content': blocks})
        rows.append(final)
        data = b'\n'.join(rows) + b'\n'
        for offset in range(0, len(data), 71):
            kw['stream_stdout'](data[offset:offset+71])
        return AmpProcessResult(b'', b'', 0)

    _mock_amp_process(monkeypatch, run)
    await agent.start('first', tmp_path, context=CodingExecutionContext())
    cursor = (await asyncio.to_thread(agent.read_history, query)).next_cursor
    await agent.resume(THREAD, 'second', cwd=tmp_path)
    await agent.resume(THREAD, 'third', cwd=tmp_path)
    reader = AmpCodingAgent(history_root=root)
    full = query.model_copy(update={'limit': 100})
    page = await asyncio.to_thread(reader.read_history, full)
    assert [item.role for item in page.items] == ['user', 'assistant'] * 3
    assert [item.content.text for item in page.items[1::2]] == ['same reply'] * 3

    path = root / f'{THREAD}.jsonl'
    lines = path.read_bytes().splitlines(keepends=True)
    damaged = b''.join(lines[:2] + lines[4:])
    path.write_bytes(damaged)
    exports = native[:2] + native[4:]
    with pytest.raises(ConversationFailure, match='history_unreadable'):
        await asyncio.to_thread(reader.read_history, full)
    assert path.read_bytes() == damaged
    exports = native
    with pytest.raises(ConversationFailure, match='cursor_invalid'):
        await asyncio.to_thread(reader.read_history, HistoryQuery(session_id=THREAD, cursor=cursor))
    exports = None
    repaired = await asyncio.to_thread(reader.read_history, full)
    assert [(i.id, i.content) for i in repaired.items] == [(i.id, i.content) for i in page.items]


async def test_amp_backfill_matches_call_and_result_before_assigning_text_offsets(tmp_path, monkeypatch):
    # Recovery no longer has the capture-time credential. The public tool result must stay redacted.
    agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path)
    secret = 'ephemeral-fixture-value'
    query = HistoryQuery(session_id=THREAD)
    rows: list[dict] = []

    async def run(args, **kw):
        if args[:2] == ['threads', 'export']:
            kw['stream_stdout'](json.dumps({'id': THREAD, 'messages': rows}).encode())
            return AmpProcessResult(b'', b'', 0)
        init, final = stream(result='C').splitlines()
        events = []
        for role, block in [
            ('user', {'type': 'text', 'text': kw['input_data']}),
            ('assistant', {'type': 'tool_use', 'id': 'TU-X', 'name': 'shell', 'input': {}}),
            ('user', {'type': 'tool_result', 'tool_use_id': 'TU-X', 'content': json.dumps(secret)}),
            ('assistant', {'type': 'text', 'text': 'A'}),
            ('assistant', {'type': 'text', 'text': 'C'}),
        ]:
            events.append(json.dumps({'type': role, 'message': {'content': [block]}}).encode())
            if block['type'] == 'tool_result':
                block = {'type': 'tool_result', 'toolUseID': 'TU-X', 'run': {'result': secret}}
            rows.append({'role': role, 'protocolMessageID': str(len(rows)), 'content': [block]})
        data = b'\n'.join([init, *events, final, b''])
        kw['stream_stdout'](data)
        return AmpProcessResult(b'', b'', 0)

    monkeypatch.setenv('AMP_API_KEY', secret)
    _mock_amp_process(monkeypatch, run)
    await agent.start('begin', tmp_path, context=CodingExecutionContext())
    original = (await asyncio.to_thread(agent.read_history, query)).items
    monkeypatch.delenv('AMP_API_KEY')
    path = tmp_path / f'{THREAD}.jsonl'
    damaged = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b''.join(damaged[:-1]))
    call = rows.pop(1)  # A result alone cannot cover the missing call with the same TU ID.
    with pytest.raises(ConversationFailure, match='history_unreadable'):
        await asyncio.to_thread(agent.read_history, query)
    rows.insert(1, call)
    rows.insert(-1, dict(rows[-1], protocolMessageID='extra'))  # two equally plausible C's
    with pytest.raises(ConversationFailure, match='history_unreadable'):
        await asyncio.to_thread(agent.read_history, query)
    assert path.read_bytes() == b''.join(damaged[:-1])
    rows[-2]['content'] = [{'type': 'text', 'text': 'B'}]
    repaired = (await asyncio.to_thread(agent.read_history, query)).items
    assert [i.id for i in repaired[:4] + repaired[-1:]] == [i.id for i in original]
    assert [i.content.text for i in repaired[3:]] == ['A', 'B', 'C']
    assert [i.id for i in repaired[3:]] == [f'{THREAD}:r-TU-X/{n}' for n in (0, 2, 1)]
    assert repaired[1].id == f'{THREAD}:c-TU-X' and repaired[2].id == f'{THREAD}:r-TU-X'
    assert secret.encode() not in path.read_bytes()
    assert repaired[2].content == original[2].content


def stream(*, result=None, session=THREAD, tools=None, **overrides):
    final = {"type": "result", "subtype": "success", "is_error": False,
             "session_id": session,
             "result": '{"caller_owned":true}' if result is None else result} | overrides
    return "\n".join(json.dumps(event, ensure_ascii=False) for event in [
        {"type": "system", "subtype": "init", "session_id": THREAD,
         "tools": ["shell_command"] if tools is None else tools}, final,
    ]).encode()


@pytest.mark.parametrize("resume", [False, True], ids=["start", "resume"])
async def test_amp_uses_current_capabilities_and_raw_caller_schema(monkeypatch, tmp_path, resume):
    # Native workspace/user config and custom MCP credentials must survive every round.
    settings = tmp_path / ".amp" / "settings.jsonc"
    settings.parent.mkdir()
    native_settings = '{// repository policy\n"amp.mcpPermissions":[]}'
    settings.write_text(native_settings)
    await asyncio.to_thread(subprocess.run, ["git", "init", "-q"], cwd=tmp_path, check=True)
    await configure_git_identity(tmp_path, "agentflow[bot]", 7654321)
    monkeypatch.delenv("AMP_DISABLE_AMP_COAUTHOR_TRAILER", raising=False)
    monkeypatch.setenv("AMP_SETTINGS_FILE", str(tmp_path / "user.jsonc"))
    monkeypatch.setenv("EXAMPLE_MCP_TOKEN", "custom-mcp-token")
    monkeypatch.setenv("AGENTFLOW_MCP_TOKEN", "stale-broker-token")
    schema = tmp_path / "schema.json"
    schema.write_text('{"type":"object","required":["caller_owned"]}')
    context = CodingExecutionContext(
        github=PushCapability(
            token=SecretStr("bot-secret"), repository="owner/repo",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            bot_login="agentflow[bot]", bot_user_id=7654321,
        ),
        mcp_url=None if resume else "http://127.0.0.1:12345/mcp",
        mcp_token=None if resume else SecretStr("broker-secret"),
        images=(PNG_IMAGE,),
    )
    directories = []
    model = "anthropic/claude-opus-5-5"
    effort = "xhigh"

    def github(capability, directory, source):
        directories.append(directory)
        assert capability == context.github
        return {"GH_TOKEN": "bot-secret", "GH_CONFIG_DIR": str(directory / "config")}

    async def execute(args, *, cwd, env, input_data, **kwargs):
        assert cwd == tmp_path
        assert "--no-archive-after-execute" in args
        assert "bot-secret" not in " ".join(args) and "broker-secret" not in input_data
        assert "caller_owned" in input_data and "task" in input_data
        assert "opt out of automatic GitHub follow-ups" in input_data
        boundary = "\n]]>\n</agentflow_context>\n\n# Current request\n" if resume else "\n\n# Task\n"
        instructions, _, request = input_data.partition(boundary)
        assert request == "task"
        assert Path(instructions.splitlines()[-1]).read_bytes() == base64.b64decode(PNG_IMAGE.split(",")[1])
        assert env["GH_TOKEN"] == env["AGENTFLOW_PUSH_TOKEN"] == "bot-secret"
        assert env["EXAMPLE_MCP_TOKEN"] == "custom-mcp-token"
        assert env["AMP_SETTINGS_FILE"] == str(tmp_path / "user.jsonc")
        assert env["AMP_DISABLE_AMP_COAUTHOR_TRAILER"] == "1"
        assert "--settings-file" not in args
        servers = json.loads(args[args.index("--mcp-config") + 1])
        assert set(servers) == {"flow"}
        broker = servers["flow"]
        if resume:
            assert args[:3] == ["threads", "continue", THREAD]
            assert "--mode" not in args and "--model" not in args and "--effort" not in args
            assert broker == {"url": "http://127.0.0.1:0/mcp"}
            assert "AGENTFLOW_MCP_TOKEN" not in env
        else:
            assert args[args.index("--model") + 1] == model
            assert "--mode" not in args
            assert args[args.index("--effort") + 1] == effort
            assert broker["url"] == context.mcp_url
            assert broker["headers"]["Authorization"] == "Bearer ${AGENTFLOW_MCP_TOKEN}"
            assert env["AGENTFLOW_MCP_TOKEN"] == "broker-secret"
        kwargs["stream_stdout"](stream(result='{"caller_owned":"bot-secret"}', tools=[
            "shell_command", "skill", "tool_search", "code_exec", "mcp__example__lookup",
        ]))
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr("app.worker.agents.base.github_environment", github)
    _mock_amp_process(monkeypatch, execute)
    agent = AmpCodingAgent(trusted_host=True)
    result = (await agent.resume(THREAD, render_turn_message("retry", "task"), cwd=tmp_path, output_schema=schema, context=context,
                                 model=model, effort=effort)
              if resume else await agent.start(build_initial_prompt("task", "Use Git"), tmp_path,
                                              output_schema=schema, context=context,
                                              model=model, effort=effort))
    assert result.session_id == THREAD and result.exit_code == 0
    assert result.backend == "amp" and result.model == (None if resume else model)
    assert result.last_message == '{"caller_owned":"[REDACTED]"}'
    assert settings.read_text() == native_settings
    assert all(not directory.exists() for directory in directories)


@pytest.mark.parametrize("model,expected", [
    (None, {"--mode": "low"}),
    ("anthropic/claude-opus-5-5", {"--model": "anthropic/claude-opus-5-5"}),
])
async def test_start_model_flags_without_effort(monkeypatch, tmp_path, model, expected):
    async def execute(args, **kwargs):
        flags = {arg: args[i + 1] for i, arg in enumerate(args) if arg in {"--mode", "--model", "--effort"}}
        assert flags == expected
        kwargs["stream_stdout"](stream())
        return AmpProcessResult(b"", b"", 0)

    _mock_amp_process(monkeypatch, execute)
    agent = AmpCodingAgent(trusted_host=True)
    result = await agent.start("task", tmp_path, model=model)
    assert result.exit_code == 0 and result.model == model


def _patch_run(monkeypatch, stdout=b"", stderr=b"", exit_code=0):
    async def execute(*args, **kwargs):
        data = stdout() if callable(stdout) else stdout
        if data and kwargs.get("stream_stdout") is not None:
            kwargs["stream_stdout"](data)
        return AmpProcessResult(b"", stderr, exit_code)
    _mock_amp_process(monkeypatch, execute)


async def test_amp_capture_masks_unknown_blocks_without_losing_the_final_reply(monkeypatch, tmp_path):
    async def run(args, **kw):
        init, final = stream(result="done").splitlines()
        row = {"type": "assistant", "message": {"content": [
            {"type": "private", "text": "private"}, None, {"type": "text", "text": "done"},
        ]}}
        output = b"\n".join([init, json.dumps(row).encode(), final]) + b"\n"
        kw["stream_stdout"](output)
        return AmpProcessResult(b"", b"", 0)

    _mock_amp_process(monkeypatch, run)
    agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path / "history")
    result = await agent.start("start", tmp_path, context=CodingExecutionContext())
    assert result.exit_code == 0
    page = await asyncio.to_thread(agent.read_history, HistoryQuery(session_id=THREAD))
    assert page.status == "available" and "private" not in page.model_dump_json()
    assert [i.content.text for i in page.items[1:]] == ["[masked]", "[masked]", "done"]


async def test_jsonl_keeps_unicode_separators_inside_the_final_answer(monkeypatch, tmp_path):
    # These are valid JSON string characters, not JSONL record delimiters.
    answer = json.dumps({"caller_owned": "a\u0085b\u2028c\u2029d"}, ensure_ascii=False)
    _patch_run(monkeypatch, stream(result=answer))
    result = await AmpCodingAgent(trusted_host=True).start("task", tmp_path)
    assert result.exit_code == 0 and result.last_message == answer


async def test_final_json_redacts_credentials_after_escaped_separators(monkeypatch, tmp_path):
    # JSON encodes the newline as \\n; redaction must still see the token's real boundary.
    monkeypatch.setenv("AMP_API_KEY", "current-private-key")
    payload = {"summary": "line\nsgamp_external-client_123456789",
               "nested": [{"key": "line\tghp_external_client_123456789"},
                          "line\rcurrent-private-key"],
               "path": "task-abcdefghijklmnop", "count": 2, "ok": True}
    _patch_run(monkeypatch, stream(result=json.dumps(payload)))
    result = await AmpCodingAgent(trusted_host=True).start("task", tmp_path)
    assert result.exit_code == 0
    assert json.loads(result.last_message) == {
        "summary": "line\n[REDACTED]",
        "nested": [{"key": "line\t[REDACTED]"}, "line\r[REDACTED]"],
        "path": "task-abcdefghijklmnop", "count": 2, "ok": True,
    }


@pytest.mark.parametrize("text", ["7" * 5000, "[" * 1200 + "0" + "]" * 1200],
                         ids=["long-number", "deep-bracket-text"])
async def test_final_answer_keeps_text_that_exceeds_json_decoder_limits(monkeypatch, tmp_path, text):
    # A successful answer can quote long numbers or bracket text without being a JSON document.
    _patch_run(monkeypatch, stream(result=json.dumps({"summary": text})))
    result = await AmpCodingAgent(trusted_host=True).start("task", tmp_path)
    assert result.exit_code == 0 and json.loads(result.last_message) == {"summary": text}


async def test_empty_success_and_failed_result_without_answer_keep_native_contract(monkeypatch, tmp_path):
    output = stream(result="")
    _patch_run(monkeypatch, lambda: output)
    agent = AmpCodingAgent(trusted_host=True)
    result = await agent.start("task", tmp_path)
    assert result.exit_code == 0 and result.last_message == ""

    events = [json.loads(line) for line in stream(is_error=True, error="User cancelled").split(b"\n")]
    events[-1].pop("result")
    output = "\n".join(json.dumps(event) for event in events).encode()
    result = await agent.resume(THREAD, "task", cwd=tmp_path)
    assert result.exit_code != 0 and result.failure_detail == "User cancelled"


@pytest.mark.parametrize("stdout,exit_code", [
    (stream(is_error=True, subtype="error_during_execution", error="User cancelled"), 0),
    (stream(is_error="false"), 0),
    (stream(is_error=0), 0),
    (stream(tools=["shell_command", 1]), 0),
    (stream(tools="shell_command"), 0),
    (stream(error=None), 0),
    (stream(result=1), 0),
    (stream(result={"caller_owned": True}), 0),
    (stream(subtype=1), 0),
    (stream(session="T-00000000-0000-0000-0000-000000000000"), 0),
    (stream() + b'\n{"type":"result"}', 0),
    (b'{"type":"assistant"}\n', 0),
    (b'not json\n' + stream(), 0),
    (stream(tools=["skill", "mcp__example__lookup"]), 0),
    (stream(), 1),
])
async def test_incomplete_or_failed_execution_never_succeeds(monkeypatch, tmp_path, stdout, exit_code):
    _patch_run(monkeypatch, stdout, exit_code=exit_code)
    result = await AmpCodingAgent(trusted_host=True).resume(THREAD, "task", cwd=tmp_path)
    assert result.exit_code != 0 and result.failure_detail


async def test_missing_thread_failure_keeps_bounded_redacted_diagnostics(monkeypatch, tmp_path):
    # A single observed stderr spelling cannot establish all authentication/network cases.
    monkeypatch.setenv("AMP_API_KEY", "current-test-token")
    stderr = ("startup diagnostic\n" * 300
              + f"Thread https://ampcode.com/threads/{THREAD} does not exist.\n"
              + "AMP_API_KEY=current-test-token other=sgamp_old-client_ABC\n")
    _patch_run(monkeypatch, stderr=stderr.encode(), exit_code=1)
    result = await AmpCodingAgent(trusted_host=True).resume(THREAD, "task", cwd=tmp_path)
    assert result.exit_code != 0
    assert result.failure_detail and "does not exist" in result.failure_detail
    assert len(result.failure_detail) <= 4000
    assert "current-test-token" not in result.failure_detail
    assert "sgamp_old-client_ABC" not in result.failure_detail


@pytest.fixture
def forbid_amp_process(monkeypatch):
    def unexpected_process(*args, **kwargs):
        pytest.fail("Worker validation reached Amp process execution")

    _mock_amp_process(monkeypatch, unexpected_process)


async def test_resume_rejects_invalid_thread_ids(tmp_path, forbid_amp_process):
    # Uppercasing a real thread ID changes its native identity even when it still looks like a UUID.
    for invalid_session in ("../thread", THREAD.upper(), THREAD[2:]):
        with pytest.raises(ValueError, match="Amp thread"):
            await AmpCodingAgent(trusted_host=True).resume(invalid_session, "task", cwd=tmp_path)


async def test_start_requires_a_trusted_host(tmp_path, forbid_amp_process):
    with pytest.raises(RuntimeError, match="trusted-host"):
        await AmpCodingAgent().start("task", tmp_path)


def test_environment_keeps_amp_login_but_excludes_ambient_credentials():
    environment = amp_environment({"HOME": "/worker", "AMP_API_KEY": "amp-secret",
                                   "PATH": "/usr/bin", "GIT_AUTHOR_NAME": "bot",
                                   "AGENTFLOW_WORKER_TOKEN": "worker-secret",
                                   "GH_TOKEN": "personal", "OPENAI_API_KEY": "other",
                                   "AMP_URL": "https://amp.example",
                                   "GIT_CONFIG_PARAMETERS": "personal-credentials",
                                   "SSH_AUTH_SOCK": "/personal/ssh-agent",
                                   "AMP_CURRENT_THREAD_ID": "parent-thread"})
    assert environment["HOME"] == "/worker" and environment["AMP_API_KEY"] == "amp-secret"
    assert "GIT_AUTHOR_NAME" not in environment  # Workspace Git config owns commit identity.
    assert "OPENAI_API_KEY" not in environment and environment["AMP_URL"] == "https://amp.example"
    assert not {"GH_TOKEN", "AGENTFLOW_WORKER_TOKEN", "GIT_CONFIG_PARAMETERS",
                "SSH_AUTH_SOCK", "AMP_CURRENT_THREAD_ID"} & environment.keys()


async def test_interrupted_inference_archives_only_its_initialized_thread(monkeypatch, tmp_path):
    # A killed execute process cannot reach its native auto-archive step.
    init = stream().splitlines()[0].decode()
    python_cli(monkeypatch, 'amp', f'''
import pathlib, sys, time
if sys.argv[1:3] == ["threads", "archive"]:
    pathlib.Path({str(tmp_path / "archived")!r}).write_text(sys.argv[3])
    sys.exit(1)  # Cleanup failure must not replace the inference timeout.
assert "--no-archive-after-execute" not in sys.argv
print({init!r}, flush=True)
time.sleep(30)
''')
    result = await AmpCodingAgent(trusted_host=True, timeout=0.4).start("infer", tmp_path)
    assert result.failure_kind == "timeout" and (tmp_path / "archived").read_text() == THREAD
    # One-shot Ask context with keep_session=False must also auto-archive on Amp.
    (tmp_path / "archived").unlink()
    result = await AmpCodingAgent(trusted_host=True, timeout=0.4).start(
        "ask", tmp_path, context=CodingExecutionContext(keep_session=False),
    )
    assert result.failure_kind == "timeout" and (tmp_path / "archived").read_text() == THREAD


async def test_process_supervisor_drains_both_pipes_and_bounds_output(monkeypatch, tmp_path):
    monkeypatch.setattr("app.worker.agents.amp.AMP_BIN", sys.executable)
    result = await AmpCodingAgent.run_process(
        ["-c", "import os; os.write(1,b'o'*131072); os.write(2,b'e'*131072)"],
        cwd=tmp_path, max_stdout=262144, timeout_kind="idle",
    )
    assert result.exit_code == 0 and len(result.stdout) == len(result.stderr) == 131072
    result = await AmpCodingAgent.run_process(
        ["-c", "import os,time; os.write(2,b'e'*262144); time.sleep(20)"],
        cwd=tmp_path, max_stdout=1024, timeout_kind="idle",
    )
    assert result.overflow and not result.timed_out and len(result.stderr) <= 1024


async def test_download_quota_bounds_files_not_just_process_output(monkeypatch, tmp_path):
    # Amp downloads to disk: limiting stdout alone would still fill the worker disk.
    monkeypatch.setattr("app.worker.agents.amp.AMP_BIN", sys.executable)
    result = await AmpCodingAgent.run_process(
        ["-c", "f=open('attachment', 'wb'); f.write(b'x' * 4096); f.close()"], cwd=tmp_path,
        max_file_bytes=1025, timeout=5,
    )
    assert result.exit_code != 0
    assert (tmp_path / "attachment").stat().st_size == 1025
    assert not result.overflow and not result.timed_out


@pytest.mark.parametrize(("resume", "persistent", "cancel", "expected"), [
    (False, True, True, [THREAD]),
    (True, True, True, []),
    (False, False, True, [THREAD]),
    (False, True, False, []),
    (False, False, False, [THREAD]),
])
async def test_archive_split_init_once(monkeypatch, tmp_path, resume, persistent, cancel, expected):
    # A cancelled command has no result, and init can straddle several pipe reads.
    archived = []

    async def run(args, **kwargs):
        if args[:2] == ["threads", "archive"]:
            archived.append(args[2])
            return AmpProcessResult(b"", b"", 0)
        data = stream()
        for chunk in (data[:10], data[10:42], data[42:]):
            kwargs["stream_stdout"](chunk)
        if cancel:
            raise asyncio.CancelledError
        return AmpProcessResult(b"", b"", 1)

    _mock_amp_process(monkeypatch, run)
    agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path / "history")
    context = CodingExecutionContext(keep_session=persistent)
    call = (agent.resume(THREAD, "continue", cwd=tmp_path, context=context) if resume
            else agent.start("start", tmp_path, context=context))
    if cancel:
        with pytest.raises(asyncio.CancelledError):
            await call
    else:
        assert (await call).exit_code == 1
    assert archived == expected
    checkpoint = tmp_path / "history" / f"{THREAD}.json"
    if persistent:
        assert json.loads(checkpoint.read_bytes())["complete"] is False
    else:
        assert not checkpoint.exists()


@pytest.mark.parametrize(("exit_code", "timed_out", "overflow", "kind", "detail"), [
    (1, False, False, None, "invalid Amp event stream"),
    (0, True, False, "timeout", "Amp: no new stdout/stderr for 10s; execution timed out"),
    (0, False, True, "output_limit", "Amp execution output exceeded byte limit"),
])
async def test_deep_event_preserves_failure_and_archives_thread(
    monkeypatch, tmp_path, exit_code, timed_out, overflow, kind, detail,
):
    # An oversized nesting depth can break JSON decoding after a valid thread was created.
    depth = 50_000
    stdout = stream().splitlines()[0] + b"\n" + b"[" * depth + b"]" * depth
    process = AmpProcessResult(b"", b"", exit_code, timed_out=timed_out, overflow=overflow)
    archive = AsyncMock(return_value=True)

    async def fake_run(*args, **kwargs):
        kwargs["stream_stdout"](stdout)
        return process

    _mock_amp_process(monkeypatch, fake_run)
    monkeypatch.setattr(AmpCodingAgent, "archive_thread", archive)

    result = await AmpCodingAgent(trusted_host=True, timeout=10).start("start", tmp_path)
    assert result.session_id == THREAD and result.exit_code == (124 if timed_out else 1)
    assert (result.failure_kind, result.failure_detail) == (kind, detail)
    archive.assert_awaited_once_with(THREAD)


async def test_amp_single_pass_stream_decodes_each_line_once_and_archives_unterminated_init_on_cancel(
    monkeypatch, tmp_path,
):
    real_loads = json.loads
    loads_calls = 0

    def counting_loads(data, *args, **kwargs):
        nonlocal loads_calls
        loads_calls += 1
        return real_loads(data, *args, **kwargs)

    init, final = stream(result="ok").splitlines()
    assistant = json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "ok"}]}}).encode()
    payload = b"\n".join([init, assistant, final]) + b"\n"

    async def fake_run(*args, **kwargs):
        assert "observe_stdout" not in kwargs
        kwargs["stream_stdout"](payload[:25])
        kwargs["stream_stdout"](payload[25:])
        return AmpProcessResult(b"", b"", 0)

    _mock_amp_process(monkeypatch, fake_run)
    monkeypatch.setattr("app.worker.agents.amp.json.loads", counting_loads)
    agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path / "history")
    result = await agent.start("inspect", tmp_path, context=CodingExecutionContext(keep_session=True))
    assert result.exit_code == 0 and result.last_message == "ok"
    assert loads_calls == 3

    # A cancelled run whose init line arrived without a trailing LF still archives the thread once.
    archived = []

    async def cancel_run(args, **kwargs):
        if args[:2] == ["threads", "archive"]:
            archived.append(args[2])
            return AmpProcessResult(b"", b"", 0)
        kwargs["stream_stdout"](init)
        raise asyncio.CancelledError

    _mock_amp_process(monkeypatch, cancel_run)
    with pytest.raises(asyncio.CancelledError):
        await agent.start("inspect", tmp_path, context=CodingExecutionContext(keep_session=False))
    assert archived == [THREAD]


@pytest.mark.parametrize(("tools", "extra_events", "expected_error"), [
    (["Read"], [], "native shell"),
    ("shell_command", [], "invalid Amp initialization fields"),
    (["shell_command"], [json.dumps({"type": "debug", "detail": "extra"}).encode()], "unknown Amp stream event"),
], ids=["missing-shell", "malformed-tools", "unknown-event"])
async def test_amp_preserves_capture_redactions_after_stream_rejection_and_enforces_raw_output_limit(
    monkeypatch, tmp_path, tools, extra_events, expected_error,
):
    secret = "ephemeral-very-long-credential-value-0123456789"
    rows: list[dict] = []

    async def run(args, **kw):
        if args[:2] == ["threads", "export"]:
            kw["stream_stdout"](json.dumps({"id": THREAD, "messages": rows}).encode())
            return AmpProcessResult(b"", b"", 0)
        init, final = stream(result="done", tools=tools).splitlines()
        events = list(extra_events)
        for role, block in [
            ("user", {"type": "text", "text": kw["input_data"]}),
            ("assistant", {"type": "tool_use", "id": "TU-1", "name": "Read", "input": {}}),
            ("user", {"type": "tool_result", "tool_use_id": "TU-1", "content": json.dumps(secret)}),
            ("assistant", {"type": "text", "text": "done"}),
        ]:
            events.append(json.dumps({"type": role, "message": {"content": [block]}}).encode())
            if block["type"] == "tool_result":
                block = {"type": "tool_result", "toolUseID": "TU-1", "run": {"result": secret}}
            rows.append({"role": role, "protocolMessageID": str(len(rows)), "content": [block]})
        kw["stream_stdout"](b"\n".join([init, *events, final, b""]))
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setenv("AMP_API_KEY", secret)
    _mock_amp_process(monkeypatch, run)
    agent = AmpCodingAgent(trusted_host=True, history_root=tmp_path / "history")
    rejected = await agent.start("inspect", tmp_path, context=CodingExecutionContext(keep_session=True))
    assert rejected.exit_code == 1 and expected_error in (rejected.failure_detail or "")
    # Rotate the credential before repair; capture-time protected snapshots must prevent leaks.
    monkeypatch.delenv("AMP_API_KEY")
    page = await asyncio.to_thread(agent.read_history, HistoryQuery(session_id=THREAD))
    assert secret not in page.model_dump_json()
    assert any(item.kind == "tool_result" and "[REDACTED]" in item.content.text for item in page.items)

    # Raw final answer exceeding max_output_bytes must fail even if redaction would shorten it.
    monkeypatch.setenv("AMP_API_KEY", secret)
    _patch_run(monkeypatch, stream(result=secret))
    limited = await AmpCodingAgent(trusted_host=True).start("inspect", tmp_path, max_output_bytes=20)
    assert limited.exit_code == 1 and limited.failure_kind == "output_limit"
    assert limited.last_message == ""


@pytest.mark.parametrize("target", ["checkpoint", "transcript"])
def test_amp_history_rejects_non_regular_files_without_blocking(tmp_path, target):
    from app.worker.agents.amp.history import AmpHistory, Checkpoint

    root = tmp_path / "history"
    root.mkdir()
    jsonl = root / f"{THREAD}.jsonl"
    checkpoint = jsonl.with_suffix(".json")
    if target == "checkpoint":
        os.mkfifo(checkpoint)
    else:
        os.mkfifo(jsonl)
        state = Checkpoint(complete=True)
        state.stamp(jsonl)
        AmpHistory.save(jsonl, state)
    # Run inside a bounded subprocess so a blocking-open regression fails fast instead of hanging pytest.
    script = (
        "from pathlib import Path\n"
        "from app.contracts.conversation import ConversationFailure\nfrom app.worker.native_history import HistoryQuery\n"
        "from app.worker.agents.amp import AmpCodingAgent\n"
        f"agent = AmpCodingAgent(history_root=Path({str(root)!r}))\n"
        "try:\n"
        f"    agent.read_history(HistoryQuery(session_id={THREAD!r}))\n"
        "except ConversationFailure as exc:\n"
        "    assert exc.code == 'history_unreadable', exc.code\n"
        "else:\n"
        "    raise AssertionError('expected history_unreadable')\n"
    )
    subprocess.run([sys.executable, "-c", script], check=True, timeout=5)
