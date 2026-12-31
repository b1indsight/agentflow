"""Worker-only coding adapter inputs, native outcomes and resume errors."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from pydantic import SecretStr

from app.domain.ask import FailureCode
from app.domain.models import PushCapability, WorkspaceBinding
from app.domain.steps import TaskSteps


@dataclass
class CodingExecutionResult:
    """One CodingAgent execution, shared by coding and answer-only callers."""

    session_id: str | None
    last_message: str
    exit_code: int
    failure_detail: str | None = None
    failure_kind: Literal["timeout"] | FailureCode | None = None
    backend: str | None = None
    model: str | None = None
    retry_after_seconds: float | None = None


class SessionBusy(RuntimeError):
    """The original session is occupied. No prompt was submitted."""


class SessionUnavailable(RuntimeError):
    """Adapter proved resume was rejected before any model or tool execution."""


@dataclass(frozen=True)
class CodingExecutionContext:
    """Ephemeral per-run capabilities; never persist or log this value."""

    github: PushCapability | None = None
    mcp_url: str | None = None
    mcp_token: SecretStr | None = None
    images: tuple[str, ...] = ()
    skill_dirs: tuple[Path, ...] = ()
    keep_session: bool = True
    read_only: bool = False
    on_session_started: Callable[[str], None] | None = None
    history_owner: tuple[WorkspaceBinding, int] | None = None
    task_steps: TaskSteps | None = None
