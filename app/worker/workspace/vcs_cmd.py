"""Low-level VCS command execution, isolated environments, and scratch bare repositories."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import tempfile
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from app.worker.async_utils import shield_join
from app.worker.errors import VcsVerificationError

VCS_COMMAND_TIMEOUT_SECONDS = 30.0


def vcs_environment(source: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a verification environment without worker or credential state."""
    values = os.environ if source is None else source
    environment = {key: values[key] for key in ("PATH", "LANG", "LC_ALL") if key in values}
    environment.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_OPTIONAL_LOCKS": "0",
        }
    )
    return environment


def git_args(*args: str, allow_credentials: bool = False) -> tuple[str, ...]:
    """Disable repository-controlled Git hooks, helpers, and external protocols."""
    return (
        "git",
        "-c",
        f"core.hooksPath={os.devnull}",
        "-c",
        "core.fsmonitor=false",
        *(() if allow_credentials else ("-c", "credential.helper=")),
        "-c",
        "protocol.ext.allow=never",
        *args,
    )


async def kill_process_group(proc: asyncio.subprocess.Process) -> None:
    """Stop descendants and drain buffered output before waiting for pipe closure."""
    if proc.returncode is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except PermissionError:
        # Darwin may report EPERM for a process group that has already exited.
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
    _, cancelled = await shield_join(asyncio.create_task(proc.communicate()))
    if cancelled:
        raise asyncio.CancelledError


async def run_vcs(
    *args: str,
    cwd: Path | None = None,
    timeout: float = VCS_COMMAND_TIMEOUT_SECONDS,
    stage: str = "discovery",
    environment: dict[str, str] | None = None,
) -> tuple[int, str, str]:
    """Execute a VCS subprocess in its own process group with timeout and cleanup fencing."""
    proc = await asyncio.create_subprocess_exec(
        *args,
        cwd=str(cwd) if cwd else None,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=environment if environment is not None else vcs_environment(),
        start_new_session=True,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except (TimeoutError, asyncio.CancelledError) as error:
        await kill_process_group(proc)
        if isinstance(error, asyncio.CancelledError):
            raise
        raise VcsVerificationError(stage, f"{args[0]} command timed out after {timeout:g}s") from error
    return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")


async def vcs_stdout(
    stage: str,
    *args: str,
    cwd: Path,
    environment: dict[str, str] | None = None,
    allow_credentials: bool = False,
    error_message: str | None = None,
) -> str:
    """Run a required VCS command (wrapping Git with safe defaults) and return stripped stdout."""
    try:
        command = (
            git_args(*args[1:], allow_credentials=allow_credentials)
            if args and args[0] == "git"
            else args
        )
        if environment is None:
            code, stdout, _ = await run_vcs(*command, cwd=cwd, stage=stage)
        else:
            code, stdout, _ = await run_vcs(*command, cwd=cwd, stage=stage, environment=environment)
    except FileNotFoundError as error:
        raise VcsVerificationError(stage, f"required executable is unavailable: {args[0]}") from error
    if code != 0:
        raise VcsVerificationError(
            stage,
            error_message if error_message is not None else f"{args[0]} command failed with exit {code}",
        )
    return stdout.strip()


def jj_log_args(
    revset: str,
    template: str = 'commit_id ++ "\\n"',
    *,
    ignore_working_copy: bool = False,
) -> tuple[str, ...]:
    """Build standard graph-free ``jj log`` arguments for one revset and template."""
    prefix = ("jj", "--ignore-working-copy") if ignore_working_copy else ("jj",)
    return (*prefix, "log", "-r", revset, "--no-graph", "-T", template)


async def jj_log(
    stage: str,
    revset: str,
    template: str = 'commit_id ++ "\\n"',
    *,
    cwd: Path,
    ignore_working_copy: bool = False,
) -> str:
    """Run a required ``jj log`` query and return its stripped output."""
    return await vcs_stdout(
        stage, *jj_log_args(revset, template, ignore_working_copy=ignore_working_copy), cwd=cwd,
    )


def require_repository(repo_path: Path) -> None:
    """Require metadata on this directory, never a repository discovered in an ancestor."""
    if not repo_path.is_dir() or repo_path.is_symlink():
        raise VcsVerificationError("workspace", "repository is missing or a symlink")
    git, jj = repo_path / ".git", repo_path / ".jj"
    if git.is_symlink() or jj.is_symlink() or not (git.exists() or jj.is_dir()):
        raise VcsVerificationError("workspace", "repository has no owned Git/jj metadata")


async def require_clean(*args: str, cwd: Path) -> None:
    """Require a status/diff command to return empty stdout."""
    changes = await vcs_stdout("workspace", *args, cwd=cwd)
    if changes:
        raise VcsVerificationError("workspace", "repository has uncommitted changes")


async def git_dir(repo: Path, *, stage: str = "workspace", prefer_jj: bool = False) -> Path:
    """Locate Git metadata without snapshotting a jj working copy."""
    if not (repo / ".git").exists() or (prefer_jj and (repo / ".jj").exists()):
        return Path(await vcs_stdout(stage, "jj", "--ignore-working-copy", "git", "root", cwd=repo))
    return Path(await vcs_stdout(stage, "git", "rev-parse", "--absolute-git-dir", cwd=repo))


def canonical_remote_url(url: str, repo_path: Path) -> str:
    """Validate and normalize an HTTPS or local filesystem remote URL."""
    parsed = urlparse(url)
    if parsed.scheme == "https":
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise VcsVerificationError("push", "remote URL must not contain embedded credentials")
        return url
    if parsed.scheme == "file":
        if parsed.netloc not in ("", "localhost"):
            raise VcsVerificationError("push", "file remote must be local")
        return str(Path(parsed.path).resolve())
    if not parsed.scheme and ":" not in url:
        path = Path(url)
        return str((repo_path / path).resolve() if not path.is_absolute() else path.resolve())
    raise VcsVerificationError("push", "remote must use HTTPS or a local path")


@asynccontextmanager
async def isolated_bare_repo(
    *,
    stage: str,
    object_format: Literal["sha1", "sha256"],
    prefix: str = "agentflow-git-",
    alternate_objects: Path | None = None,
    work_tree: Path | None = None,
) -> AsyncIterator[tuple[Path, dict[str, str]]]:
    """Create a scratch bare Git repo with empty templates and C-quoted alternate objects."""
    with tempfile.TemporaryDirectory(prefix=prefix) as scratch:
        git_root = Path(scratch) / "git"
        await vcs_stdout(
            stage, "git", "init", "--bare", "--template=",
            f"--object-format={object_format}", str(git_root), cwd=Path(scratch),
        )
        env = vcs_environment()
        env["GIT_DIR"] = str(git_root)
        if work_tree is not None:
            env["GIT_WORK_TREE"] = str(work_tree)
        if alternate_objects is not None:
            # Git splits GIT_ALTERNATE_OBJECT_DIRECTORIES on ':' unless C-quoted.
            env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = json.dumps(
                str(alternate_objects), ensure_ascii=False,
            )
        yield git_root, env
