"""Shared worker exception types kept free of subpackage dependencies."""

from __future__ import annotations


class VcsVerificationError(RuntimeError):
    """A stable VCS completion-stage failure suitable for an INITIAL result."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


class WorkerProtocolError(RuntimeError):
    """A worker message cannot be applied to the owned execution."""
