"""Platform boundary for preparing a CLI command under Worker permissions."""

from pathlib import Path

from app.worker.permissions import PermissionProfile, require_supported_permissions


def prepare_cli_command(
    command: list[str], *, cwd: Path | None, permissions: PermissionProfile,
) -> list[str]:
    """Pass unrestricted commands through unchanged and reject unsupported policies."""
    require_supported_permissions(permissions, agent="CLI")
    return command
