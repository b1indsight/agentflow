"""Observable CLI activity, through both public CodingAgent implementations."""

import asyncio
import os
import sys
from contextlib import suppress
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.worker.execution.agy import AgyAgent
from app.worker.execution.amp_agent import AmpCodingAgent
from app.worker.execution.codex import CodexAgent
from app.worker.execution.idle import wait_for_inactivity
from tests.test_amp_driver import THREAD, stream


@pytest.mark.parametrize("backend", ["amp", "codex"])
async def test_cli_partial_output_renews_idle_timeout(monkeypatch, tmp_path, backend):
    # Each pipe alone stays active longer than the deadline; no newline is needed.
    spawn = asyncio.create_subprocess_exec
    supervisor = AmpCodingAgent.run_process

    async def fake_cli(*args, **kwargs):
        final = stream() if backend == "amp" else b'{"type":"thread.started","thread_id":"s"}\n'
        script = ("import os,time\nfor fd in (2,1):\n for _ in range(8):\n"
                  "  os.write(fd,b' '); time.sleep(.08)\n" f"os.write(1,{final!r})\n")
        if backend == "codex":
            script += f"open({args[args.index('-o') + 1]!r},'w').write('{{\"caller_owned\":true}}')\n"
            return await spawn(sys.executable, "-c", script, **kwargs)
        return await supervisor(["-c", script], **kwargs)

    if backend == "amp":
        monkeypatch.setattr("app.worker.execution.amp_agent.AMP_BIN", sys.executable)
        monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(fake_cli))
    else:
        monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_cli)
    agent = (AmpCodingAgent if backend == "amp" else CodexAgent)(trusted_host=True, timeout=0.4)
    result = await agent.start("task", tmp_path)
    assert result.exit_code == 0 and result.last_message == '{"caller_owned":true}'


@pytest.mark.parametrize("backend", ["amp", "codex", "agy"])
async def test_silent_cli_reports_timeout_even_after_process_exit(monkeypatch, tmp_path, backend):
    # A CLI can exit while a descendant holds its pipes open; wait() alone is insufficient.
    process = SimpleNamespace(pid=999999999, returncode=0, stdin=None, wait=AsyncMock(return_value=0),
                              stdout=asyncio.StreamReader(), stderr=asyncio.StreamReader())
    process.stderr.feed_data(b"last progress")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr("app.worker.execution.cli_process.stop_process", AsyncMock())
    monkeypatch.setattr("app.worker.execution.codex.os.killpg", lambda *_args: None)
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
    cli = tmp_path / backend
    sid = THREAD.removeprefix("T-") if backend == "codex" else THREAD
    init = (f'{{"type":"thread.started","thread_id":"{sid}"}}'.encode()
            if backend == "codex" else stream().split(b"\n")[0])
    cli.write_text(f"""#!{sys.executable}
import os, pathlib, signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                         start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
os.write(1, {init!r} + b'\\n')
pathlib.Path('child.pid').write_text(str(child.pid))
time.sleep(60)
""")
    cli.chmod(0o700)
    if backend == "amp":
        monkeypatch.setattr("app.worker.execution.amp_agent.AMP_BIN", str(cli))
        monkeypatch.setattr("app.worker.execution.cli_process.TERMINATION_GRACE", 0.1)
        run = AmpCodingAgent(trusted_host=True, timeout=2).resume(sid, "task", cwd=tmp_path)
    else:
        monkeypatch.setattr("app.worker.execution.codex.CODEX_BIN", str(cli))
        run = CodexAgent(trusted_host=True, timeout=2).start("task", tmp_path)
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
