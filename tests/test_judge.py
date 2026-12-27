"""The real bub library must make one isolated, tool-free call and fail conservatively."""

import asyncio
import json
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import SecretStr, ValidationError

from app.controler.review.judge import ReviewJudge
from app.domain.inference_models import InferenceError
from app.domain.models import TriageVerdict
from app.worker.agents.bub import BubCodingAgent
from app.worker.agents.cli_process import ProcessResult
from app.worker.config import WorkerSettings
from app.worker.runtime import WorkerRuntime
from tests.fakes import pipe
from tests.review_memory import review_context as context


@pytest.fixture
def judge_for():
    def make(*, timeout=60, **configuration):
        settings = WorkerSettings(worker_id="test", serve_ws_url=None, execute=False, trusted_host_execution=False)
        worker = WorkerRuntime(settings, agent=BubCodingAgent(**configuration))
        return ReviewJudge(worker.asks, timeout=timeout)

    return make


@asynccontextmanager
async def model_endpoint(*, output=None, status=200, delay=0, tool_calls=None, finish="stop"):
    requests = []
    tasks = set()

    async def handle(reader, writer):
        task = asyncio.current_task()
        tasks.add(task)
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            length = next(int(line.split(b":", 1)[1]) for line in header.splitlines()
                          if line.lower().startswith(b"content-length:"))
            requests.append(json.loads(await reader.readexactly(length)))
            await asyncio.sleep(delay)
            chunks = [
                {"id": "test", "object": "chat.completion.chunk", "created": 1,
                 "model": "test", "choices": [{"index": 0, "delta": {"content": output},
                                               "finish_reason": None}]},
                {"id": "test", "object": "chat.completion.chunk", "created": 1,
                 "model": "test", "choices": [{"index": 0, "delta": {},
                                               "finish_reason": finish}]},
            ]
            if tool_calls:
                chunks[0]["choices"][0]["delta"]["tool_calls"] = tool_calls
            body = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks)
            body += "data: [DONE]\n\n"
            raw = body.encode()
            retry = "Retry-After: 7\r\n" if status == 500 else ""
            writer.write(f"HTTP/1.1 {status} Test\r\nContent-Type: text/event-stream\r\n"
                         f"{retry}Content-Length: {len(raw)}\r\nConnection: close\r\n\r\n".encode())
            writer.write(raw)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()
            tasks.discard(task)

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1", requests
    finally:
        server.close()
        await server.wait_closed()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("change", [
    {"confidence": 1.1}, {"confidence": "0.9"},
    {"verdict": "resolve"}, {"extra": True}, {"verdict": "revise"},
    {"verdict": "answer", "answer": " "}, {"answer": "Unexpected answer"},
    {"verdict": "answer", "answer": "Reply", "instruction": "Explain it"},
])
def test_verdict_rejects_invalid_numbers_types_and_action_fields(change):
    with pytest.raises(ValidationError):
        TriageVerdict.model_validate({"verdict": "wait", "confidence": 0.5, **change})


async def test_real_bub_contract_is_stateless_and_has_no_tools(monkeypatch, judge_for):
    monkeypatch.setenv("BUB_MODEL", "malicious:override")
    monkeypatch.setenv("BUB_FALLBACK_MODELS", '["malicious:fallback"]')
    monkeypatch.setenv("GITHUB_TOKEN", "must-not-leak")
    output = json.dumps({"verdict": "answer", "confidence": 0.9,
                         "instruction": "Explain the configured retry limit."})
    async with model_endpoint(output=output) as (url, calls):
        judge = judge_for(model="openai:test", api_key=SecretStr("fake-key"), api_base=url)
        first = await judge.triage(context())
        second = await judge.triage(context(2))
    assert first.failure is None
    assert first.verdict.instruction == "Explain the configured retry limit."
    assert first.verdict.answer == ""
    assert first.context_digest == context().digest
    assert first.session_id != second.session_id
    assert len(calls) == 2
    for call in calls:
        assert not call.get("tools")
        assert [m["role"] for m in call["messages"]] == ["system", "user", "system"]
        assert "schema" in call["messages"][-1]["content"]
        assert "must-not-leak" not in json.dumps(call)


@pytest.mark.parametrize("output", ["not JSON",
    '{"verdict":"revise","confidence":NaN,"instruction":"Edit"}',
    '{"verdict":"ignore","verdict":"answer","answer":"bad"}',
    '{"verdict":"answer","answer":"A final answer is no longer Judge output"}',
    '{"verdict":"answer","instruction":" "}',
])
async def test_bad_model_output_waits_without_retries(output, judge_for, monkeypatch):
    # Exercise the judge parser with the exact stdout envelope of the isolated adapter.
    run = AsyncMock(return_value=ProcessResult(json.dumps(output).encode(), b"", 0))
    monkeypatch.setattr("app.worker.agents.bub.run_cli_process", run)
    decision = await judge_for(model="openai:test", api_key=SecretStr("fake")).triage(context())
    assert decision.verdict.verdict == "wait"
    assert decision.failure == "invalid_response"
    run.assert_awaited_once()


async def test_missing_configuration_never_starts_a_process(monkeypatch, judge_for):
    async def forbidden(*args, **kwargs):
        pytest.fail("Missing configuration must not launch bub")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", forbidden)
    decision = await judge_for(model="openai:test").triage(context())
    assert decision.failure == "configuration"


async def test_provider_returns_one_sanitized_failure_without_owning_retries(judge_for):
    async with model_endpoint(status=500, output="secret-diagnostic") as (url, calls):
        with pytest.raises(InferenceError) as caught:
            await judge_for(model="openai:test", api_key=SecretStr("fake"),
                            api_base=url).triage(context())
    assert caught.value.failure.code == "backend_unavailable"
    assert caught.value.failure.retry_after_seconds == 7
    assert len(calls) == 1
    assert "secret-diagnostic" not in caught.value.failure.model_dump_json()


async def test_incomplete_context_waits_without_model_call(judge_for):
    snapshot = context().model_copy(update={"limitations": ["files:truncated"]})
    decision = await judge_for().triage(snapshot)
    assert decision.failure == "incomplete-context"


def child_process(code, err=b""):
    stdin = Mock(drain=AsyncMock(), wait_closed=AsyncMock())
    child = Mock(spec=["stdin", "stdout", "stderr", "wait", "kill", "returncode"],
                 stdin=stdin, returncode=code, wait=AsyncMock(return_value=code))
    if code is not None:
        child.stdout, child.stderr = pipe(), pipe(err)
    else:
        child.stdout, child.stderr = asyncio.StreamReader(), asyncio.StreamReader()

        def kill():
            child.returncode = -9
            child.stdout.feed_eof()
            child.stderr.feed_eof()

        child.kill.side_effect = kill
    return child


async def test_child_output_and_exit_contract(monkeypatch, tmp_path):
    child = child_process(1, b"secret")
    agent = BubCodingAgent(model="openai:test", api_key=SecretStr("fake"))

    async def start(*args, **kwargs):
        assert args[1:4] == ("-I", "-m", "app.worker.agents.bub")
        assert Path(kwargs["cwd"]).parent == tmp_path
        assert Path(kwargs["cwd"]).is_dir()
        assert set(kwargs["env"]) == {
            "PATH", "LANG", "AGENTFLOW_JUDGE_MODEL", "AGENTFLOW_JUDGE_API_KEY", "BUB_HOME",
        }
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    result = await agent.start("Answer", tmp_path)
    assert result.failure_kind == "backend_error" and result.backend == "bub"
    child.wait.assert_awaited()
    child.kill.assert_not_called()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("mode", ["timeout", "cancel"])
async def test_timeout_and_cancellation_kill_and_reap_child(monkeypatch, mode, judge_for):
    child = child_process(None)
    reaped = False

    async def wait():
        nonlocal reaped
        if not reaped:
            reaped = True
            if mode == "cancel":
                raise asyncio.CancelledError
            await asyncio.Event().wait()
        return -9

    child.wait.side_effect = wait
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=child))
    judge = judge_for(timeout=0.01 if mode == "timeout" else 60, model="openai:test", api_key=SecretStr("fake"))
    if mode == "timeout":
        with pytest.raises(InferenceError) as caught:
            await judge.triage(context())
        assert caught.value.failure.code == "execution_timeout"
    else:
        with pytest.raises(asyncio.CancelledError):
            await judge.triage(context())
    child.kill.assert_called_once()
    assert child.wait.await_count == 2


async def test_process_start_error_is_sanitized(monkeypatch, judge_for):
    async def start(*args, **kwargs):
        raise OSError("secret-path")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    result = await judge_for(model="openai:test", api_key=SecretStr("fake")).triage(context())
    assert result.failure == "configuration"
    assert "secret-path" not in result.model_dump_json()


async def test_real_flooded_pipe_is_drained_when_child_is_killed(monkeypatch, judge_for):
    original = asyncio.create_subprocess_exec
    children = []

    async def start(*args, **kwargs):
        # A low transport watermark makes the paused-pipe race deterministic on macOS and Linux.
        child = await original(sys.executable, "-c",
            "import os\nwhile True: os.write(2, b'x' * 65536)", limit=1024, **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    task = asyncio.create_task(judge_for(model="openai:test", api_key=SecretStr("fake"),
                                        timeout=10).triage(context()))
    done, _ = await asyncio.wait({task}, timeout=3)
    if not done:
        # Keep a failing regression test from leaking the old implementation's blocked process.
        for child in children:
            if child.returncode is None:
                child.kill()
            await asyncio.gather(child.stdout.read(), child.stderr.read())
        await task
    assert done, "Judge hung waiting for a killed child with a paused output transport"
    assert task.result().failure == "output_limit"
    assert children[0].returncode is not None


@pytest.mark.parametrize("tool_calls,finish", [
    ([{"index": 0, "id": "call", "type": "function", "function": {
        "name": "shell", "arguments": '{"command":"touch forbidden"}',
    }}], "tool_calls"), (None, "length"),
])
async def test_tool_requests_and_unfinished_model_messages_never_become_decisions(tool_calls, finish, judge_for):
    async with model_endpoint(output='{"verdict":"ignore"}', tool_calls=tool_calls,
                              finish=finish) as (url, calls):
        result = await judge_for(model="openai:test", api_key=SecretStr("fake"),
                                api_base=url).triage(context())
    assert result.failure == "invalid_response"
    assert len(calls) == 1
