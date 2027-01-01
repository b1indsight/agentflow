"""A checklist scoped to one coding attempt, independent of the agent transport."""

from collections.abc import Callable
from typing import Literal

from pydantic import BaseModel, Field


class Step(BaseModel, extra="forbid"):
    title: str = Field(pattern=r"\S")
    status: Literal["pending", "in_progress", "done", "skipped", "failed"]
    children: list["Step"] = Field(default_factory=list)


class UpdateSteps(BaseModel, extra="forbid"):
    steps: list[Step]

    def result(self, *, changed: bool) -> "StepUpdateResult":
        # Each parent and substep has its own status and counts once.
        remaining = self.steps.copy()
        done = total = 0
        while remaining:
            step = remaining.pop()
            total += 1
            done += step.status == "done"
            remaining.extend(step.children)
        return StepUpdateResult(changed=changed, done=done, total=total)


class StepUpdateResult(BaseModel, extra="forbid", strict=True):
    changed: bool
    done: int
    total: int


class TaskSteps:
    """Replace the whole list on success. Correction turns share the same instance."""

    def __init__(self, active: Callable[[], bool]) -> None:
        self._active = active
        # None means no update was recorded. An explicit empty list must survive resume.
        self.current: UpdateSteps | None = None

    def update(self, arguments: object) -> StepUpdateResult | None:
        if not self._active():
            return None
        update = UpdateSteps.model_validate(arguments)
        changed = update.steps != (self.current.steps if self.current else [])
        self.current = update
        return update.result(changed=changed)
