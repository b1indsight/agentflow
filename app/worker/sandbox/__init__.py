"""Platform boundary for preparing a CLI command under Worker permissions."""

from pathlib import Path
from typing import Protocol

from app.worker.permissions import PermissionProfile, UnsupportedPermissionProfile


class SandboxPlatform(Protocol):
    """Translate an invocation policy into a command before process supervision starts."""

    def prepare(
        self, command: list[str], *, cwd: Path, permissions: PermissionProfile,
    ) -> list[str]:
        """Return the command to execute or reject the requested permissions."""
        ...


class UnrestrictedPlatform:
    """Pass commands through only when no platform enforcement is needed."""

    @staticmethod
    def validate(permissions: PermissionProfile, *, agent: str = "CLI") -> None:
        if not permissions.is_unrestricted:
            raise UnsupportedPermissionProfile(f"{agent} has no restricted execution backend")

    def prepare(
        self, command: list[str], *, cwd: Path, permissions: PermissionProfile,
    ) -> list[str]:
        self.validate(permissions)
        return command
