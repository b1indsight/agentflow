"""Per-invocation bot gh wrapper and configuration; no persistent login or token files."""

import os
import shlex
import shutil
from collections.abc import Mapping
from pathlib import Path

from app.domain.models import PushCredentialAccess
from app.worker.execution.credentials import PUSH_CLIENT, push_client_environment
from app.worker.execution.vcs import VcsVerificationError


def require_gh(path: str | None = None) -> str:
    """Resolve the real executable before changing PATH."""
    executable = shutil.which("gh", path=path)
    if executable is None:
        raise VcsVerificationError("bootstrap", "required executable is unavailable: gh")
    return str(Path(executable).absolute())


def github_environment(
    capability: PushCredentialAccess, directory: Path, source: Mapping[str, str],
) -> dict[str, str]:
    """Create the wrapper/config in a caller-owned private directory and return its environment."""
    real_gh = require_gh(source.get("PATH", os.defpath))
    binaries, config = directory / "bin", directory / "config"
    binaries.mkdir(mode=0o700)
    config.mkdir(mode=0o700)
    wrapper = binaries / "gh"
    wrapper.write_text(f'#!/bin/sh\nexec {PUSH_CLIENT} gh {shlex.quote(real_gh)} "$@"\n')
    wrapper.chmod(0o700)
    return push_client_environment(capability) | {
        "PATH": f"{binaries}{os.pathsep}{source.get('PATH', os.defpath)}",
        "GH_CONFIG_DIR": str(config),
        "GH_HOST": "github.com",
        "GH_REPO": capability.repository,
        "GH_PROMPT_DISABLED": "1",
        "GH_NO_UPDATE_NOTIFIER": "1",
        "GH_NO_EXTENSION_UPDATE_NOTIFIER": "1",
    }
