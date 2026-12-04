"""Kinds and lifecycle states of persisted jobs."""

from enum import StrEnum


class JobKind(StrEnum):
    INITIAL = "initial"  # workspace initialization
    CODING = "coding"
    REVISION = "revision"  # 修订
    ARCHIVE = "archive"  # 收尾归档
    INFERENCE = "inference"


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
