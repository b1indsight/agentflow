"""Local evidence for a stop that outlives the worker which launched the agent."""

import os
import subprocess
import sys
from contextvars import ContextVar
from pathlib import Path
from uuid import UUID

from loguru import logger
from pydantic import BaseModel, Field

from app.worker.state.database import KeyValue

# Concurrent executions each inherit their own key when the worker creates the task.
current_process: ContextVar[KeyValue | None] = ContextVar("agent_process", default=None)


def process_key(root: Path, nonce: str) -> KeyValue:
    return KeyValue(root, f"agent-process/{nonce}")


def _scope() -> str:
    """PIDs are local to one boot and, on Linux, one PID namespace."""
    if sys.platform == "linux":
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        if not boot:
            raise ValueError("missing boot identity")
        return f"{boot}/{os.readlink('/proc/self/ns/pid')}"
    if sys.platform == "darwin":
        return subprocess.check_output(
            ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"], text=True, timeout=1,
        ).strip()
    raise OSError("unsupported process identity scope")


def _started_at(pid: int) -> str:
    if sys.platform == "linux":
        # Field 22 is measured in ticks since boot. The parenthesized command may contain ')'.
        return Path(f"/proc/{pid}/stat").read_bytes().rsplit(b")", 1)[1].split()[19].decode("ascii")
    return subprocess.check_output(
        ["ps", "-p", str(pid), "-o", "lstart="], env={"LC_ALL": "C", "TZ": "UTC"},
        text=True, timeout=1,
    ).strip()


class AgentProcess(BaseModel, extra="forbid", strict=True):
    pid: int = Field(gt=1)
    pgid: int = Field(gt=1)
    started_at: str = Field(min_length=1)
    scope: str = Field(min_length=1)


def capture_process(pid: int) -> AgentProcess | None:
    try:
        return AgentProcess(pid=pid, pgid=os.getpgid(pid), started_at=_started_at(pid), scope=_scope())
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        # A short-lived CLI may already be gone. Its normal result can still be delivered.
        logger.warning("Agent process identity unavailable for restart recovery")
        return None


def agent_exited(root: Path, nonce: str) -> bool:
    """Confirm local exit without signalling a process that may have reused the PID."""
    raw = process_key(root, nonce).get()
    if not raw:
        return False
    try:
        original = AgentProcess.model_validate_json(raw)
        if original.pid != original.pgid:
            return False
        current = _scope()
        if original.scope != current:
            # A reboot ends all local process groups. Changing only PID namespaces does not.
            return UUID(original.scope.partition("/")[0]) != UUID(current.partition("/")[0])
        try:
            os.killpg(original.pgid, 0)
        except ProcessLookupError:
            return True
        # A group can outlive its leader. Only a new leader with the same PID proves
        # the old group has disappeared and the kernel has reused its number.
        start = _started_at(original.pid)
        return bool(start) and start != original.started_at and os.getpgid(original.pid) == original.pgid
    except (OSError, subprocess.SubprocessError, ValueError, IndexError, OverflowError):
        return False
