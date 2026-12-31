"""Bind Worker permissions once per invocation and prepare each CLI launch."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from app.worker.agents.cli_process import ProcessResult, run_cli_process
from app.worker.permissions import FULL_ACCESS, PermissionProfile
from app.worker.sandbox import SandboxPlatform, UnrestrictedPlatform

type ExecutionAccess = Literal["write", "read_only", "no_tools"]


def _default_policy(cwd: Path, access: ExecutionAccess) -> PermissionProfile:
    return FULL_ACCESS


@dataclass(frozen=True, slots=True)
class CliLauncher:
    """An immutable binding shared only by launch attempts within one invocation."""

    cwd: Path
    permissions: PermissionProfile
    platform: SandboxPlatform

    async def run(
        self, command: list[str], *, env: dict[str, str], timeout: float,
        input_data: str | None = None, grace: float | None = None,
        open_stdin: Callable[[asyncio.StreamWriter], None] | None = None,
        stream_stdout: Callable[[bytes], Awaitable[None] | None] | None = None,
    ) -> ProcessResult:
        """Prepare each attempt separately and apply the coding CLI idle timeout."""
        prepared = self.platform.prepare(command, cwd=self.cwd, permissions=self.permissions)
        return await run_cli_process(
            prepared, cwd=self.cwd, env=env, input_data=input_data, timeout=timeout,
            timeout_kind="idle", grace=grace, open_stdin=open_stdin, stream_stdout=stream_stdout,
        )


@dataclass(frozen=True, slots=True)
class CliLauncherFactory:
    """Select a profile for each invocation without storing task state on the agent."""

    policy: Callable[[Path, ExecutionAccess], PermissionProfile] = _default_policy
    platform: SandboxPlatform = field(default_factory=UnrestrictedPlatform)

    @classmethod
    def fixed(cls, permissions: PermissionProfile, *, agent: str) -> "CliLauncherFactory":
        """Preserve eager validation for callers constructing an agent with a profile."""
        UnrestrictedPlatform.validate(permissions, agent=agent)
        return cls(policy=lambda cwd, access: permissions)

    def bind(self, *, cwd: Path, access: ExecutionAccess) -> CliLauncher:
        return CliLauncher(cwd, self.policy(cwd, access), self.platform)
