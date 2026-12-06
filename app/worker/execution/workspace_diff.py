"""Count changes in the live worktree without staging files or snapshotting jj's @."""

import asyncio
import shutil
import subprocess
import tempfile
from io import BytesIO
from pathlib import Path

import anyio

from app.domain.models import MAX_WORKSPACE_DIFF_BYTES, WorkspaceDiff
from app.worker.execution.vcs import VcsVerificationError, _required_stdout, _vcs_environment


def _change_counts(patch: bytearray) -> WorkspaceDiff:
    """Pair additions and deletions only within uninterrupted edits in a hunk."""
    added = deleted = modified = 0
    run_added = run_deleted = 0
    in_hunk = False
    for line in BytesIO(patch):
        if in_hunk and line.startswith(b"+"):
            added += 1
            run_added += 1
        elif in_hunk and line.startswith(b"-"):
            deleted += 1
            run_deleted += 1
        elif not line.startswith(b"\\"):
            modified += min(run_added, run_deleted)
            run_added = run_deleted = 0
            in_hunk = line.startswith(b"@@ ") or (in_hunk and line.startswith(b" "))
    modified += min(run_added, run_deleted)
    return WorkspaceDiff(added=added - modified, deleted=deleted - modified, modified=modified)


async def _previous_base(repo: Path, allocation: str, git: list[str], env: dict[str, str]) -> str:
    """Resolve the first parent using the private index, without snapshotting jj's working copy."""
    if (repo / ".jj").exists():
        tip = await _required_stdout(
            "workspace", "jj", "--ignore-working-copy", "log", "-r", "@", "--no-graph",
            "-T", "parents.first().commit_id()", cwd=repo,
        )
        if tip == allocation:
            return tip
        if tip.strip("0"):
            # An empty @ after jj commit should show the commit just made. Include unsnapshotted edits otherwise.
            check = await anyio.run_process(
                [*git, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all", "--quiet", tip, "--"],
                check=False, cwd=repo, env=env,
            )
            if check.returncode == 1:
                return tip
            if check.returncode:
                raise VcsVerificationError("workspace", "diff unavailable")
    else:
        tip = await _required_stdout("workspace", "git", "rev-parse", "HEAD", cwd=repo)
    if tip.strip("0"):
        history = await anyio.run_process([*git, "rev-list", "--parents", "-1", tip], env=env, cwd=repo)
        commits = history.stdout.decode().split()
        if len(commits) > 1:
            return commits[1]
    # Both Git's initial commit and jj's synthetic root compare against an empty tree.
    empty = await anyio.run_process([*git, "mktree"], input=b"", cwd=repo, env=env)
    return empty.stdout.decode().strip()


async def workspace_diff(repo: Path, baseline: str, *, previous: bool = False) -> tuple[WorkspaceDiff, bytearray]:
    """Compare disk with the allocation base or the latest commit/change's first parent."""
    async with asyncio.timeout(8):
        if (repo / ".git").exists():
            git_dir = await _required_stdout("workspace", "git", "rev-parse", "--absolute-git-dir", cwd=repo)
        else:
            git_dir = await _required_stdout("workspace", "jj", "--ignore-working-copy", "git", "root", cwd=repo)
        common = Path(await _required_stdout("workspace", "git", "--git-dir", git_dir, "rev-parse",
                                             "--path-format=absolute", "--git-common-dir", cwd=repo))
        # Use the source objects and ignores, but never its writable index, hooks or diff/clean drivers.
        with tempfile.TemporaryDirectory() as scratch:
            private = Path(scratch) / "git"
            await _required_stdout("workspace", "git", "init", "--bare", "--template=",
                                   f"--object-format={'sha256' if len(baseline) == 64 else 'sha1'}",
                                   str(private), cwd=repo)
            env = {**_vcs_environment(), "GIT_DIR": str(private), "GIT_WORK_TREE": str(repo),
                   "GIT_ALTERNATE_OBJECT_DIRECTORIES": str(common / "objects")}
            git = ["git", "-c", "core.quotePath=false", "-c", f"core.excludesFile={common / 'info/exclude'}"]
            index = Path(git_dir) / "index"
            if (repo / ".git").exists() and index.is_file():
                await anyio.to_thread.run_sync(shutil.copyfile, index, private / "index")
            else:
                await anyio.run_process([*git, "read-tree", baseline], env=env, cwd=repo)
            await anyio.run_process([*git, "add", "--intent-to-add", "--", ".", ":(exclude).jj"],
                                    env=env, cwd=repo, stderr=subprocess.DEVNULL)
            if previous:
                baseline = await _previous_base(repo, baseline, git, env)
            async with await anyio.open_process(
                [*git, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all", "--find-renames",
                 "--no-color", "--unified=10", baseline, "--"], cwd=repo, env=env, stderr=subprocess.DEVNULL
            ) as proc:
                assert proc.stdout is not None
                patch = bytearray()
                try:
                    async for chunk in proc.stdout:
                        if len(patch) + len(chunk) > MAX_WORKSPACE_DIFF_BYTES:
                            raise VcsVerificationError("workspace", "diff exceeds preview limit")
                        patch.extend(chunk)
                    if await proc.wait():
                        raise VcsVerificationError("workspace", "diff unavailable")
                finally:
                    if proc.returncode is None:
                        proc.kill()
    return _change_counts(patch), patch
