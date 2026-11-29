"""Run a native agent in an isolated process group with bounded pipes and joined cleanup."""

import asyncio
import signal
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from loguru import logger

from app.worker.execution.idle import wait_for_inactivity
from app.worker.execution.process_groups import process_groups, signal_groups

TERMINATION_GRACE = 3.0


@dataclass(frozen=True)
class ProcessResult:
    stdout: bytes
    stderr: bytes
    exit_code: int
    timed_out: bool = False
    overflow: bool = False


class _OutputLimit(Exception):
    pass


async def stop_process(proc: asyncio.subprocess.Process) -> None:
    """Bound cleanup before propagating cancellation; arbitrary daemons need external isolation."""
    groups = await asyncio.to_thread(process_groups, proc.pid)
    signal_groups({proc.pid}, signal.SIGTERM)
    try:
        await asyncio.wait_for(proc.wait(), timeout=TERMINATION_GRACE)
    except TimeoutError:
        logger.warning("Agent forced termination; detached-process cleanup is best effort")
    finally:
        # Include separate native shell PGIDs captured while the CLI still owned them.
        signal_groups(groups, signal.SIGTERM)
        signal_groups(groups, signal.SIGKILL)
        await asyncio.wait_for(proc.wait(), timeout=5)


async def run_cli_process(
    command: list[str], *, cwd: Path | None, env: dict[str, str],
    input_text: str | None = None, timeout: float, max_stdout: int = 8 * 1024 * 1024,
    timeout_kind: Literal["total", "idle"] = "total",
    observe_stdout: Callable[[bytes], None] | None = None,
    stream_stdout: Callable[[bytes], None] | None = None,
    on_cancel: Callable[[bytes], Awaitable[None]] | None = None,
) -> ProcessResult:
    """Read both pipes concurrently and reap the process group on every exit path."""
    proc = await asyncio.create_subprocess_exec(
        *command, cwd=cwd, env=env,
        stdin=asyncio.subprocess.PIPE if input_text is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, start_new_session=True,
    )
    stdout, stderr = bytearray(), bytearray()
    loop = asyncio.get_running_loop()
    last_activity = loop.time()

    async def read(stream: asyncio.StreamReader | None, buffer: bytearray) -> None:
        nonlocal last_activity
        assert stream is not None
        received = 0
        while chunk := await stream.read(65536):
            last_activity = loop.time()
            available = max_stdout - received
            received += len(chunk)
            if buffer is stdout and stream_stdout is not None:
                stream_stdout(chunk[:available])
            else:
                buffer.extend(chunk[:available])
                if buffer is stdout and observe_stdout is not None:
                    observe_stdout(chunk[:available])
            if len(chunk) > available:
                raise _OutputLimit

    async def feed() -> None:
        if proc.stdin is not None:
            try:
                proc.stdin.write((input_text or "").encode())
                await proc.stdin.drain()
                proc.stdin.close()
                await proc.stdin.wait_closed()
            except (BrokenPipeError, ConnectionResetError):
                pass  # Early CLI rejections can close stdin before consuming the prompt.

    tasks = [asyncio.create_task(read(proc.stdout, stdout)),
             asyncio.create_task(read(proc.stderr, stderr)),
             asyncio.create_task(feed()), asyncio.create_task(proc.wait())]
    io = asyncio.gather(*tasks)
    timed_out = overflow = cancelled = False

    async def cleanup() -> None:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(io, return_exceptions=True)

        async def discard(stream: asyncio.StreamReader | None) -> None:
            assert stream is not None
            while await stream.read(8192):
                pass

        # Like CodexAgent.cleanup, drain after overflow without retaining any more bytes.
        draining = asyncio.gather(discard(proc.stdout), discard(proc.stderr))
        try:
            await stop_process(proc)
            try:
                await asyncio.wait_for(draining, timeout=5)
            except TimeoutError:
                logger.warning("Agent cleanup exceeded its pipe-drain limit after termination")
        finally:
            draining.cancel()
            await asyncio.gather(draining, return_exceptions=True)

    try:
        if timeout_kind == "idle":
            await wait_for_inactivity(io, timeout=timeout, last_activity=lambda: last_activity)
        else:
            await asyncio.wait_for(asyncio.shield(io), timeout=timeout)
    except TimeoutError:
        timed_out = True
    except _OutputLimit:
        overflow = True
    except asyncio.CancelledError:
        cancelled = True
    finally:
        stopping = asyncio.create_task(cleanup())
        while not stopping.done():
            try:
                await asyncio.shield(stopping)
            except asyncio.CancelledError:
                cancelled = True
        stopping.result()
    if cancelled:
        if on_cancel is not None:
            await on_cancel(bytes(stdout))
        raise asyncio.CancelledError
    return ProcessResult(bytes(stdout), bytes(stderr), proc.returncode or 0, timed_out, overflow)
