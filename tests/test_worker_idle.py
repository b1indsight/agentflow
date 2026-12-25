"""Observable CLI activity, through both public CodingAgent implementations."""

import asyncio
import os
from contextlib import suppress
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.worker.agents import cli_process
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.cli_process import wait_for_inactivity
from app.worker.agents.codex import CodexAgent
from tests.fakes import python_cli
from tests.test_amp_driver import THREAD, stream


@pytest.mark.parametrize("backend", ["amp", "codex"])
async def test_cli_partial_output_renews_idle_timeout(monkeypatch, tmp_path, backend):
    # Each pipe alone stays active longer than the deadline; no newline is needed.
    sid = THREAD.removeprefix("T-")
    if backend == "amp":
        script = f"""
import os, time
for fd in (2, 1):
    for _ in range(6):
        os.write(fd, b" ")
        time.sleep(.055)
os.write(1, {stream()!r})
"""
    else:
        script = f"""
import json, os, sys, time
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
def send(**msg):
    print(json.dumps(msg), flush=True)
read("initialize"); send(id=1, result={{}})
read("initialized")
read("thread/start"); send(id=2, result={{"thread": {{"id": {sid!r}}}}})
read("turn/start"); send(id=3, result={{"turn": {{"id": "t"}}}})
for _ in range(6):
    os.write(2, b" ")
    time.sleep(.055)
item = json.dumps({{"method": "item/completed", "params": {{"threadId": {sid!r}, "turnId": "t",
    "item": {{"type": "agentMessage", "text": '{{"caller_owned":true}}', "phase": "final_answer"}}}}}}).encode() + b"\\n"
step = max(1, len(item) // 6)
for i in range(0, len(item), step):
    os.write(1, item[i:i + step])
    time.sleep(.055)
send(method="turn/completed", params={{"threadId": {sid!r}, "turn": {{"id": "t", "status": "completed"}}}})
assert not sys.stdin.read()
"""
    python_cli(monkeypatch, backend, script)
    agent = (AmpCodingAgent if backend == "amp" else CodexAgent)(trusted_host=True, timeout=0.25)
    result = await agent.start("task", tmp_path)
    assert result.exit_code == 0 and result.last_message == '{"caller_owned":true}'


@pytest.mark.parametrize("backend", ["amp", "codex", "agy"])
async def test_silent_cli_reports_timeout_even_after_process_exit(monkeypatch, tmp_path, backend):
    # A CLI can exit while a descendant holds its pipes open; wait() alone is insufficient.
    stdin = SimpleNamespace(
        write=lambda _: None, is_closing=lambda: False, close=lambda: None,
        drain=AsyncMock(), wait_closed=AsyncMock(),
    )
    process = SimpleNamespace(pid=999999999, returncode=0, stdin=stdin, wait=AsyncMock(return_value=0),
                              stdout=asyncio.StreamReader(), stderr=asyncio.StreamReader())
    process.stderr.feed_data(b"last progress")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    async def close_pipes(*args, **kwargs):
        process.stdout.feed_eof()
        process.stderr.feed_eof()

    monkeypatch.setattr("app.worker.agents.cli_process.stop_process", close_pipes)
    agent = {"amp": AmpCodingAgent, "codex": CodexAgent, "agy": AgyAgent}[backend](trusted_host=True, timeout=0.01)
    session = {"amp": THREAD, "codex": "session-1", "agy": THREAD.replace("T-", "agy-")}[backend]
    result = await agent.resume(session, "task", cwd=tmp_path)
    assert result.exit_code == 124
    assert result.failure_detail == f"{backend.title()}: no new stdout/stderr for 0.01s; execution timed out"


@pytest.mark.parametrize("backend", ["amp", "codex"])
@pytest.mark.parametrize("cancel", [False, True])
async def test_interrupted_cli_cleans_separate_child_group(monkeypatch, tmp_path, backend, cancel):
    # A shell can start its own PGID and go silent after the CLI has announced its session.
    existing = asyncio.all_tasks()
    sid = THREAD.removeprefix("T-") if backend == "codex" else THREAD
    if backend == "amp":
        init = stream().split(b"\n")[0]
        script = f"""
import os, pathlib, signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                         start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
os.write(1, {init!r} + b'\\n')
pathlib.Path('child.pid').write_text(str(child.pid))
time.sleep(60)
"""
    else:
        script = f"""
import json, pathlib, signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
def send(**msg):
    print(json.dumps(msg), flush=True)
read("initialize"); send(id=1, result={{}})
read("initialized")
read("thread/start"); send(id=2, result={{"thread": {{"id": {sid!r}}}}})
read("turn/start"); send(id=3, result={{"turn": {{"id": "t"}}}})
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                         start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
pathlib.Path('child.pid').write_text(str(child.pid))
time.sleep(60)
"""
    python_cli(monkeypatch, backend, script)
    monkeypatch.setattr("app.worker.agents.cli_process.TERMINATION_GRACE", 0.1)
    if backend == "amp":
        run = AmpCodingAgent(trusted_host=True, timeout=0.6).resume(sid, "task", cwd=tmp_path)
    else:
        run = CodexAgent(trusted_host=True, timeout=0.6).start("task", tmp_path)
    task = asyncio.create_task(run)
    pidfile = tmp_path / "child.pid"
    async with asyncio.timeout(5):
        while not pidfile.exists() or not pidfile.read_text():
            await asyncio.sleep(0.01)
    child = int(pidfile.read_text())
    try:
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            result = await task
            assert (result.exit_code, result.failure_kind, result.session_id) == (124, "timeout", sid)
        async with asyncio.timeout(2):
            while True:
                ps = await asyncio.create_subprocess_exec(
                    "ps", "-o", "stat=", "-p", str(child), stdout=asyncio.subprocess.PIPE)
                state, _ = await ps.communicate()
                if not state.strip() or state.strip().startswith(b"Z"):
                    break
                await asyncio.sleep(0.01)
        assert not asyncio.all_tasks() - existing
    finally:
        with suppress(ProcessLookupError):
            os.killpg(child, 9)


@pytest.mark.parametrize("completed", [False, True])
async def test_idle_deadline_preserves_completed_results_and_pending_io(completed):
    # A late watchdog wake-up must not replace an observed result or cancel caller-owned I/O.
    loop = asyncio.get_running_loop()
    io = loop.create_future()
    last_activity = loop.time() - 2
    if completed:
        io.set_result("done")
        assert await wait_for_inactivity(io, timeout=1, last_activity=lambda: last_activity) == "done"
    else:
        with pytest.raises(TimeoutError):
            await wait_for_inactivity(io, timeout=1, last_activity=lambda: last_activity)
        assert not io.done()


async def test_activity_before_idle_deadline_renews_only_the_idle_window(monkeypatch):
    io = asyncio.get_running_loop().create_future()
    now = activity = 0
    waits = []

    async def advance(futures, *, timeout):
        nonlocal now, activity
        assert futures == {io}
        waits.append(timeout)
        if len(waits) == 1:
            activity = 9
            now = 11  # The watchdog wakes after the old deadline.
        else:
            assert len(waits) == 2
            now = 20

    clock = SimpleNamespace(time=lambda: now)
    monkeypatch.setattr(cli_process, "asyncio", SimpleNamespace(get_running_loop=lambda: clock, wait=advance))
    with pytest.raises(TimeoutError):
        await wait_for_inactivity(io, timeout=10, last_activity=lambda: activity)
    assert waits == [10, 8] and not io.done()


async def test_forced_termination_wait_timeout_does_not_replace_cancellation(monkeypatch):
    # A descendant may keep inherited pipes open even after the group is killed.
    proc = SimpleNamespace(pid=123, returncode=None, wait=AsyncMock(side_effect=TimeoutError))
    monkeypatch.setattr(cli_process, "process_groups", lambda pid: {pid})
    monkeypatch.setattr(cli_process, "signal_groups", lambda groups, sig: None)
    await cli_process.stop_process(proc, grace=1)
    assert proc.wait.await_count == 2
