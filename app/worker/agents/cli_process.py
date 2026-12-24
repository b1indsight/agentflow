"""Run a native agent in an isolated process group with bounded pipes and joined cleanup."""

import asyncio
import os
import signal
import subprocess
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from loguru import logger

from app.worker.agents.process_identity import capture_process, current_process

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


async def wait_for_inactivity[T](
    io: asyncio.Future[T], *, timeout: float, last_activity: Callable[[], float],
) -> T:
    """Raise after a positive finite idle window; never cancel or take ownership of I/O.

    Readers update ``last_activity`` using the event loop's monotonic clock. Check
    completion first so an already observed result or failure wins a deadline race.
    The caller must reap its process and join its readers, including on cancellation.
    """
    loop = asyncio.get_running_loop()
    while not io.done():
        remaining = last_activity() + timeout - loop.time()
        if remaining <= 0:
            raise TimeoutError
        await asyncio.wait({io}, timeout=remaining)
    return io.result()


def process_groups(pid: int) -> set[int]:
    """Snapshot before signalling: orphaned shells otherwise lose their parent identity."""
    try:
        snapshot = subprocess.run(
            ["ps", "-A", "-o", "pid=,ppid=,pgid="], capture_output=True, text=True,
            check=True, timeout=1,
        )
    except (OSError, subprocess.SubprocessError):
        logger.warning("CLI descendant snapshot unavailable; cleanup may leave detached processes")
        return {pid}
    rows = [tuple(map(int, row.split())) for row in snapshot.stdout.splitlines()]
    descendants = {pid}
    while True:
        children = {child for child, parent, _ in rows if parent in descendants}
        if children <= descendants:
            break
        descendants.update(children)
    return {pid} | {group for child, _, group in rows if child in descendants
                    and group > 1 and group != os.getpgrp()}


def signal_groups(groups: set[int], sig: signal.Signals) -> None:
    """Signal each owned group, tolerating a group that already exited."""
    for group in groups:
        try:
            os.killpg(group, sig)
        except ProcessLookupError:
            pass


async def stop_process(
    proc: asyncio.subprocess.Process, *, grace: float | None = None, start_new_session: bool = True,
) -> None:
    """Bound cleanup before propagating cancellation; arbitrary daemons need external isolation."""
    if not start_new_session:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=5)
        except TimeoutError:
            logger.warning("Agent cleanup exceeded its time limit after termination")
        return
    wait = TERMINATION_GRACE if grace is None else grace
    groups = (await asyncio.to_thread(process_groups, proc.pid)
              if proc.returncode is None or wait > 0 else {proc.pid})
    if wait > 0:
        signal_groups({proc.pid}, signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), timeout=wait)
        except TimeoutError:
            logger.warning("Agent forced termination; detached-process cleanup is best effort")
        finally:
            # Include separate native shell PGIDs captured while the CLI still owned them.
            signal_groups(groups, signal.SIGTERM)
            signal_groups(groups, signal.SIGKILL)
            await asyncio.wait_for(proc.wait(), timeout=5)
    else:
        signal_groups(groups, signal.SIGKILL)
        try:
            await asyncio.wait_for(proc.wait(), timeout=5)
        except TimeoutError:
            logger.warning("Agent cleanup exceeded its time limit after termination")


async def run_cli_process(
    command: list[str], *, cwd: Path | None, env: dict[str, str],
    input_data: str | bytes | None = None, timeout: float | None = None,
    max_stdout: int = 8 * 1024 * 1024, max_stderr: int | None = None,
    timeout_kind: Literal["total", "idle"] = "total",
    grace: float | None = None, start_new_session: bool = True,
    observe_stdout: Callable[[bytes], None] | None = None,
    open_stdin: Callable[[asyncio.StreamWriter], None] | None = None,
    stream_stdout: Callable[[bytes], Awaitable[None] | None] | None = None,
    on_cancel: Callable[[bytes], Awaitable[None]] | None = None,
) -> ProcessResult:
    """Read both pipes concurrently and reap the process group on every exit path."""
    payload = input_data.encode() if isinstance(input_data, str) else input_data
    stderr_limit = max_stdout if max_stderr is None else max_stderr
    # Usage queries and thread maintenance run without a workspace and must not
    # replace the evidence for the agent that could write to the checkout.
    evidence = current_process.get() if cwd is not None else None
    if evidence is not None:
        # Never let a crash between spawn and registration reuse a previous invocation.
        evidence.set("")
    proc = await asyncio.create_subprocess_exec(
        *command, cwd=cwd, env=env,
        stdin=asyncio.subprocess.PIPE if payload is not None or open_stdin else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        start_new_session=start_new_session,
    )
    stdout, stderr = bytearray(), bytearray()
    loop = asyncio.get_running_loop()
    last_activity = loop.time()

    async def read(stream: asyncio.StreamReader | None, buffer: bytearray, limit: int) -> None:
        nonlocal last_activity
        assert stream is not None
        received = 0
        while chunk := await stream.read(65536):
            last_activity = loop.time()
            available = limit - received
            received += len(chunk)
            if buffer is stdout and stream_stdout is not None:
                pending = stream_stdout(chunk[:available])
                if pending is not None:
                    await pending
            else:
                buffer.extend(chunk[:available])
                if buffer is stdout and observe_stdout is not None:
                    observe_stdout(chunk[:available])
            if len(chunk) > available:
                raise _OutputLimit

    async def feed(data: bytes) -> None:
        if proc.stdin is not None:
            try:
                proc.stdin.write(data)
                await proc.stdin.drain()
                proc.stdin.close()
                await proc.stdin.wait_closed()
            except (BrokenPipeError, ConnectionResetError):
                pass  # Early CLI rejections can close stdin before consuming the prompt.

    tasks = [asyncio.create_task(read(proc.stdout, stdout, max_stdout)),
             asyncio.create_task(read(proc.stderr, stderr, stderr_limit)),
             asyncio.create_task(proc.wait())]
    if payload is not None:
        tasks.append(asyncio.create_task(feed(payload)))
    io = asyncio.gather(*tasks)
    timed_out = overflow = cancelled = False

    async def cleanup() -> None:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(io, return_exceptions=True)
        if (payload is not None or open_stdin) and proc.stdin is not None:
            proc.stdin.close()

        async def discard(stream: asyncio.StreamReader | None) -> None:
            assert stream is not None
            while await stream.read(8192):
                pass

        # Drain after overflow without retaining any more bytes so paused pipes cannot block wait.
        draining = asyncio.gather(discard(proc.stdout), discard(proc.stderr))
        try:
            await stop_process(proc, grace=grace, start_new_session=start_new_session)
            try:
                await asyncio.wait_for(draining, timeout=5)
            except TimeoutError:
                logger.warning("Agent cleanup exceeded its pipe-drain limit after termination")
        finally:
            draining.cancel()
            await asyncio.gather(draining, return_exceptions=True)

    try:
        if evidence is not None and start_new_session:
            identity = await asyncio.to_thread(capture_process, proc.pid)
            if identity is not None:
                evidence.set(identity.model_dump_json())
        if open_stdin is not None:
            assert proc.stdin is not None
            open_stdin(proc.stdin)
        if timeout is None:
            await io
        elif timeout_kind == "idle":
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
