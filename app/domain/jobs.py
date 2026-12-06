"""Kinds and lifecycle states of persisted jobs."""

from enum import StrEnum
from typing import Literal

CodingPurpose = Literal["code", "answer"]


class JobKind(StrEnum):
    INITIAL = "initial"  # workspace initialization
    CODING = "coding"
    ARCHIVE = "archive"  # 收尾归档
    INFERENCE = "inference"


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
