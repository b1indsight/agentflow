"""Probe Codex App Server startup without submitting turns. Run with Python 3.11+."""

import argparse
import asyncio
import json
import os
import re
import signal
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

# Keep aligned with CodexAgent. The probe is mounted alone into the worker image.
COMMAND = (
    "codex", "app-server", "-c", 'mcp_servers.flow={url="http://127.0.0.1", enabled=false}',
    "-c", 'shell_environment_policy.inherit="all"',
)
INITIALIZE = {
    "clientInfo": {"name": "agentflow", "version": "1"},
    "capabilities": {"optOutNotificationMethods": [
        "item/agentMessage/delta", "item/commandExecution/outputDelta", "item/fileChange/outputDelta",
        "item/reasoning/textDelta", "item/reasoning/summaryTextDelta", "item/plan/delta",
    ]},
}
LOCK = re.compile(r"database (?:table |schema |file )?is locked|sqlite[_ ](?:busy|locked)|database is busy", re.IGNORECASE)
# Mirror app.contracts.conversation without importing the project in the standalone probe.
CODEX_THREAD_ID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
SQLITE = re.compile(r"sqlite|database|migration", re.IGNORECASE)


async def handshake(proc: asyncio.subprocess.Process, home: Path) -> None:
    """Wait for matching replies, ignoring interleaved notifications."""
    writer, reader = proc.stdin, proc.stdout
    assert writer and reader

    async def request(method: str, params: dict[str, Any], seq: int | None = None) -> Any:
        message: dict[str, Any] = {"method": method, "params": params}
        if seq is not None:
            message["id"] = seq
        writer.write(json.dumps(message).encode() + b"\n")
        await writer.drain()
        if seq is None:
            return None
        while line := await reader.readline():
            reply = json.loads(line)
            if not isinstance(reply, dict):
                raise TypeError(f"{method}: invalid message")
            if "id" not in reply:
                continue
            if "method" in reply:
                raise ValueError(f"unexpected server request: {reply['method']}")
            if reply["id"] != seq or "error" in reply or not isinstance(reply.get("result"), dict):
                raise ValueError(f"{method}: {reply}")
            return reply["result"]
        raise EOFError(method)

    await request("initialize", INITIALIZE, 1)
    await request("initialized", {})
    result = await request("thread/start", {
        "cwd": str(home.parent), "approvalPolicy": "never", "sandbox": "danger-full-access",
    }, 2)
    sid = result["thread"]["id"]
    if not isinstance(sid, str) or not re.fullmatch(CODEX_THREAD_ID, sid):
        raise ValueError("invalid thread id")


def group_exists(pid: int) -> bool:
    try:
        os.killpg(pid, 0)
    except PermissionError:
        # Darwin may report EPERM while the last group member is exiting.
        return True
    except ProcessLookupError:
        return False
    return True


async def group_gone(pid: int) -> bool:
    # Descendants may still be exiting when the launcher is reaped.
    for _ in range(50):
        if not group_exists(pid):
            return True
        await asyncio.sleep(0.02)
    return not group_exists(pid)


async def cleanup(proc: asyncio.subprocess.Process, stats: Counter[str]) -> None:
    """Measure normal EOF shutdown separately from forced process group cleanup."""
    assert proc.stdin
    proc.stdin.close()
    try:
        # A wait() registered before exit can block until inherited stdout closes.
        # The child watcher publishes returncode independently of pipe EOF.
        async with asyncio.timeout(5):
            while proc.returncode is None:
                await asyncio.sleep(0.02)
            await proc.wait()
    except TimeoutError:
        stats["shutdown_timeout"] += 1
    if proc.returncode:
        stats["nonzero_exit"] += 1
    if proc.returncode is None or not await group_gone(proc.pid):
        if proc.returncode is not None:
            stats["residual"] += 1
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(proc.pid, sig)
            except ProcessLookupError:
                break
            if await group_gone(proc.pid):
                break
        if group_exists(proc.pid):
            stats["survivor"] += 1
            raise RuntimeError(f"process group {proc.pid} survived cleanup")
    try:
        await asyncio.wait_for(proc.communicate(), 5)
    except TimeoutError:
        stats["pipe_timeout"] += 1


async def probe(home: Path, lane: int, stats: Counter[str]) -> None:
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("AGENTFLOW_", "GITHUB_", "GH_", "GIT_"))}
    env["CODEX_HOME"] = str(home)
    with tempfile.TemporaryFile(dir=home.parent) as log:
        proc = await asyncio.create_subprocess_exec(
            *COMMAND, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=log, env=env, cwd=home.parent,
            start_new_session=True, limit=8 * 1024 * 1024,
        )
        error = ""
        try:
            async with asyncio.timeout(30):
                await handshake(proc, home)
        except (TimeoutError, EOFError, OSError, ValueError, KeyError, TypeError) as exc:
            stats[type(exc).__name__] += 1
            error = repr(exc)
        else:
            stats["handshakes"] += 1
        finally:
            await cleanup(proc, stats)
        log.seek(0)
        stderr = log.read().decode(errors="replace")
        if stderr:
            stats["stderr"] += 1
        diagnostic = error + "\n" + stderr
        if "failed to install system skills" in diagnostic:
            stats["skills_install_error"] += 1
        if LOCK.search(diagnostic):
            stats["lock"] += 1
        elif SQLITE.search(diagnostic):
            stats["sqlite_diagnostic"] += 1
        if diagnostic.strip():
            print(home.name, lane, diagnostic.strip()[:500], flush=True)


async def main() -> int:
    # Finish the bounded in-flight batch so signals cannot interrupt spawn or cleanup.
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prewarm", action="store_true", help="Run one handshake per home before concurrency")
    args = parser.parse_args()
    failed = False
    base = Path(os.getenv("CODEX_PROBE_ROOT", Path.home())).resolve()
    with tempfile.TemporaryDirectory(dir=base) as root:
        homes = [Path(root) / str(i) for i in range(10)]
        for home in homes:
            home.mkdir()
        phases = [("cold", 8), ("warm", 8)]
        if args.prewarm:
            phases = [("single", 1), ("after_single", 8)]
        for phase, lanes in phases:
            stats: Counter[str] = Counter(handshakes=0, lock=0, residual=0, survivor=0)
            for home in homes:
                results = await asyncio.gather(
                    *(probe(home, lane, stats) for lane in range(lanes)), return_exceptions=True,
                )
                for result in results:
                    if isinstance(result, BaseException):
                        raise result
                if stop.is_set():
                    return 1
            print(phase, dict(stats), flush=True)
            failed |= stats["handshakes"] != len(homes) * lanes or any(
                count for key, count in stats.items() if key not in {"handshakes", "stderr"}
            )
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
