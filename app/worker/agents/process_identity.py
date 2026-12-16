"""Local evidence for a stop that outlives the worker which launched the agent."""

import os
import sqlite3
import subprocess
import sys
from contextvars import ContextVar
from pathlib import Path

from loguru import logger
from pydantic import BaseModel, Field

from app.worker.state.database import KeyValue

# Concurrent executions each inherit their own key when the worker creates the task.
current_process: ContextVar[KeyValue | None] = ContextVar("agent_process", default=None)


def process_key(root: Path, nonce: str) -> KeyValue:
    return KeyValue(root, f"agent-process/{nonce}")


def _started_at(pid: int) -> str:
    if sys.platform == "linux":
        # Field 22 is measured in ticks since boot. The parenthesized command may contain ')'.
        return Path(f"/proc/{pid}/stat").read_bytes().rsplit(b")", 1)[1].split()[19].decode("ascii")
    return subprocess.check_output(
        ["ps", "-p", str(pid), "-o", "lstart="], env={"LC_ALL": "C", "TZ": "UTC"},
        text=True, timeout=1,
    ).strip()


class AgentProcess(BaseModel, extra="ignore", strict=True):
    """Ignore the obsolete scope field in records written by older workers."""

    pid: int = Field(gt=1)
    pgid: int = Field(gt=1)
    started_at: str = Field(min_length=1)


def capture_process(pid: int) -> AgentProcess | None:
    try:
        return AgentProcess(pid=pid, pgid=os.getpgid(pid), started_at=_started_at(pid))
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        # A short-lived CLI may already be gone. Its normal result can still be delivered.
        logger.warning("Agent process identity unavailable for restart recovery")
        return None


def agent_exited(root: Path, nonce: str) -> bool:
    """Decide whether a restarted worker can acknowledge the agent stop."""
    try:
        raw = process_key(root, nonce).get()
        if not raw:
            return False
        original = AgentProcess.model_validate_json(raw)
        if original.pid != original.pgid:
            return False
        try:
            os.killpg(original.pgid, 0)
        except (ProcessLookupError, PermissionError):
            # Treat a group we cannot signal as outside this worker's ownership.
            return True
        # A group can outlive its leader. Only a new leader with the same PID proves
        # the old group has disappeared and the kernel has reused its number.
        start = _started_at(original.pid)
        return bool(start) and start != original.started_at and os.getpgid(original.pid) == original.pgid
    except (OSError, sqlite3.Error, subprocess.SubprocessError, ValueError, IndexError, OverflowError):
        return False
