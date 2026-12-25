import asyncio
import json
import os
import signal
import sys
import textwrap
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Literal

import pytest

from app.worker.agents import model_catalog
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.codex import CodexAgent


@pytest.fixture
def cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[str, str], None]:
    spawn = model_catalog.run_cli_process

    def install(name: str, code: str) -> None:
        async def run(command, **kwargs):
            assert Path(command[0]).name == name
            return await spawn([sys.executable, "-c", textwrap.dedent(code), *command[1:]], **kwargs)

        monkeypatch.setattr(model_catalog, "run_cli_process", run)

    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex-config"))
    monkeypatch.setenv("AMP_API_KEY", "test-auth")
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKEN", "do-not-inherit")
    return install


@pytest.mark.parametrize("agent", ["codex", "amp"])
async def test_refresh_projects_only_coding_models(
    agent: Literal["codex", "amp"], cli: Callable[[str, str], None], tmp_path: Path,
) -> None:
    rows: list[dict[str, object]]
    if agent == "amp":
        args = ["plugins", "show-agent-options", "--json", "--log-file", os.devnull]
        rows = [
            {"id": "provider/Future", "displayName": "Future",
             "capabilities": {"tools": True, "efforts": ["low", "max"]}},
            {"id": "provider/image", "capabilities": {"tools": False}},
        ]
        check = "assert os.environ['AMP_API_KEY']=='test-auth' and os.environ['AMP_SKIP_UPDATE_CHECK']=='1'"
        efforts = ["low", "max"]
    else:
        args = ["debug", "models"]
        rows = [
            {"slug": "provider/Future", "display_name": "Future", "visibility": "list",
             "supported_reasoning_levels": [{"effort": "high", "description": "not public"}]},
            {"slug": "internal", "visibility": "hide"},
        ]
        check = f"assert os.environ['CODEX_HOME']=={str(tmp_path / 'codex-config')!r}"
        efforts = ["high"]
    cli(agent, f"""
        import os, sys
        from pathlib import Path
        assert sys.argv[1:] == {args!r} and 'AGENTFLOW_WORKER_TOKEN' not in os.environ
        {check}
        sys.stderr.write("x" * 5000000)
        print((Path.home() / 'response').read_text())
    """)
    response = tmp_path / "response"
    backend = AmpCodingAgent() if agent == "amp" else CodexAgent()
    response.write_text('{"models": []}')
    assert await backend.discover_models() == []
    response.write_text(json.dumps({"models": rows, "private": "do not forward"}))
    assert [m.model_dump() for m in await backend.discover_models()] == [
        {"id": "provider/Future", "displayName": "Future", "efforts": efforts},
    ]


@pytest.mark.parametrize("code", [
    None, "import sys; print('{\"models\": []}'); sys.exit('secret-in-stderr')", "print('secret-in-stdout')",
    "print('{\"models\": {}}')", "print('{\"models\": [{\"visibility\": \"list\"}]}')",
    "print(' ' * 8192 + '{\"models\": []}')",
])
async def test_unavailable_is_sanitized(
    code: str | None, cli: Callable[[str, str], None], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(model_catalog, "_MAX_BYTES", 4096)
    if code is not None:
        cli("codex", code)
    with pytest.raises(model_catalog.CatalogUnavailable) as error:
        await CodexAgent().discover_models()
    assert "secret" not in str(error.value)


@pytest.mark.parametrize("cancel", [False, True])
async def test_interrupted_discovery_reaps_cli(
    cancel: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cli,
) -> None:
    pidfile = tmp_path / "pid"
    cli("amp", f"""
        import os, pathlib, time
        pathlib.Path({str(pidfile)!r}).write_text(str(os.getpid()))
        for _ in range(60):
            print(" ", flush=True)
            time.sleep(0.05)
        print('{{"models": []}}')
    """)
    monkeypatch.setattr(model_catalog, "_TIMEOUT", 10 if cancel else 0.5)
    task = asyncio.create_task(AmpCodingAgent().discover_models())
    if cancel:
        async with asyncio.timeout(5):
            while not pidfile.exists():
                await asyncio.sleep(0.01)
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else model_catalog.CatalogUnavailable):
        await task
    with pytest.raises(ProcessLookupError):
        os.kill(int(pidfile.read_text()), 0)


async def test_successful_launcher_reaps_background_group(cli, tmp_path):
    # A successful launcher may detach its pipes while leaving a child in the same group.
    pidfile = tmp_path / "pid"
    cli("codex", f"""
        import pathlib, subprocess, sys
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        pathlib.Path({str(pidfile)!r}).write_text(str(child.pid))
        print('{{"models": []}}')
    """)
    stopped = False
    try:
        assert await CodexAgent().discover_models() == []
        child = int(pidfile.read_text())
        async with asyncio.timeout(3):
            while not stopped:
                # The fixture replaces PATH, and PID 1 may leave an exited child unreaped.
                ps = await asyncio.create_subprocess_exec(
                    "ps", "-o", "stat=", "-p", str(child), env={"PATH": os.defpath},
                    stdout=asyncio.subprocess.PIPE,
                )
                state, _ = await ps.communicate()
                stopped = not state.strip() or state.strip().startswith(b"Z")
                if not stopped:
                    await asyncio.sleep(0.01)
    finally:
        if not stopped:
            with suppress(FileNotFoundError, ProcessLookupError):
                os.kill(int(pidfile.read_text()), signal.SIGKILL)


async def test_agy_catalog_groups_available_variants_and_keeps_fixed_models(cli):
    cli("agy", """
        import sys
        assert sys.argv[1:] == ['models']
        print('gemini-4-neon-xhigh  Gemini 4 Neon (XHigh)')
        print('gemini-4-neon-low    Gemini 4 Neon (Low)  ')
        print('gemini-pro-orchestrator   Orchestrator (Carbon)')
    """)
    assert [row.model_dump() for row in await AgyAgent().discover_models()] == [
        {"id": "gemini-4-neon", "displayName": "Gemini 4 Neon", "efforts": ["xhigh", "low"]},
        {"id": "gemini-pro-orchestrator", "displayName": "Orchestrator (Carbon)", "efforts": []},
    ]
