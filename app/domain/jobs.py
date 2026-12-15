"""Kinds and lifecycle states of persisted jobs."""

from enum import StrEnum
from typing import Literal

CodingPurpose = Literal["code", "answer"]


class JobKind(StrEnum):
    INITIAL = "initial"  # workspace initialization
    ASK = "ask"  # read-only workspace preparation (naming + optional skill selection)
    CODING = "coding"
    ARCHIVE = "archive"  # 收尾归档
    SESSION_ARCHIVE = "session_archive"  # worker-local cleanup after an Attempt ends
    INFERENCE = "inference"

    @property
    def recoverable(self) -> bool:
        """Only coding jobs have non-idempotent side effects requiring recovery and result ACKs."""
        return self is JobKind.CODING


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
