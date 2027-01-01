"""Kinds and lifecycle states of persisted jobs."""

from enum import StrEnum
from typing import Literal

CodingPurpose = Literal["code", "answer"]


class JobKind(StrEnum):
    INITIAL = "initial"  # workspace initialization
    ASK = "ask"  # single-turn model task, with or without a workspace
    CODING = "coding"
    ARCHIVE = "archive"  # local merge notification or historical cleanup record
    ATTEMPT_ARCHIVE = "attempt_archive"  # worker-local cleanup after an Attempt ends
    WORKER_SYNC_SKILLS = "worker_sync_skills"
    WORKER_PROVISION = "worker_provision"


WORKER_JOB_KINDS = (JobKind.ATTEMPT_ARCHIVE, JobKind.WORKER_PROVISION, JobKind.WORKER_SYNC_SKILLS)


class JobState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
