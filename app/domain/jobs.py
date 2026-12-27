"""Kinds and lifecycle states of persisted jobs."""

from enum import StrEnum
from typing import Literal

CodingPurpose = Literal["code", "answer"]


class JobKind(StrEnum):
    INITIAL = "initial"  # workspace initialization
    ASK = "ask"  # single-turn model task, with or without a workspace
    CODING = "coding"
    ARCHIVE = "archive"  # local merge notification or historical cleanup record
    SESSION_ARCHIVE = "session_archive"  # worker-local cleanup after an Attempt ends


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
