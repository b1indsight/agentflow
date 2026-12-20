"""Count delivered or live changes without staging files or snapshotting jj's @."""

import asyncio
import shutil
import subprocess
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import anyio
from anyio.abc import ByteReceiveStream

from app.domain.models import MAX_WORKSPACE_DIFF_BYTES, WorkspaceDiff
from app.worker.workspace.vcs import (
    VcsVerificationError,
    _git_args,
    _required_stdout,
    _run,
    _vcs_environment,
)


async def _line_prefixes(stream: ByteReceiveStream, patch: bytearray | None) -> AsyncIterator[bytes]:
    """Keep only the three bytes needed to recognize a hunk, even for very long lines."""
    prefix = b""
    async for chunk in stream:
        if patch is not None:
            if len(patch) + len(chunk) > MAX_WORKSPACE_DIFF_BYTES:
                raise VcsVerificationError("workspace", "diff exceeds preview limit")
            patch.extend(chunk)
        lines = chunk.split(b"\n")
        if len(lines) == 1:
            prefix = (prefix + chunk[:3])[:3]
            continue
        yield (prefix + lines[0][:3])[:3]
        for line in lines[1:-1]:
            yield line[:3]
        prefix = lines[-1][:3]
    if prefix:
        yield prefix


async def _change_counts(stream: ByteReceiveStream, patch: bytearray | None) -> WorkspaceDiff:
    """Pair additions and deletions only within uninterrupted edits in a hunk."""
    added = deleted = modified = 0
    run_added = run_deleted = 0
    in_hunk = False
    async for line in _line_prefixes(stream, patch):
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


async def _branch_base(
    repo: Path, git_dir: str, allocation: str, target_ref: str, delivered: str | None,
    git: list[str], env: dict[str, str],
) -> str:
    """Advance only to a shared descendant of the allocation, without fetching during a read."""
    code, output, _ = await _run(
        *_git_args("--git-dir", git_dir, "show-ref", "--verify", "--hash", target_ref), cwd=repo,
    )
    target = output.strip()
    if code or target == allocation:
        return allocation
    if delivered:
        tip = delivered
    elif (repo / ".jj").exists():
        tip = await _required_stdout(
            "workspace", "jj", "--ignore-working-copy", "log", "-r", "@", "--no-graph",
            "-T", "commit_id", cwd=repo,
        )
    else:
        tip = await _required_stdout("workspace", "git", "rev-parse", "HEAD", cwd=repo)
    # Resolve history in the same isolated object store as the diff.
    shared = await anyio.run_process([*git, "merge-base", target, tip], cwd=repo, env=env, check=False)
    if shared.returncode:
        return allocation
    candidate = shared.stdout.decode().strip()
    if candidate == allocation:
        return allocation
    ancestor = await anyio.run_process(
        [*git, "merge-base", "--is-ancestor", allocation, candidate], cwd=repo, env=env, check=False,
    )
    return allocation if ancestor.returncode else candidate


async def _previous_base(repo: Path, allocation: str, git: list[str], env: dict[str, str]) -> str:
    """Resolve the first parent using the private index, without snapshotting jj's working copy."""
    if (repo / ".jj").exists():
        tip = await _required_stdout(
            "workspace", "jj", "--ignore-working-copy", "log", "-r", "@", "--no-graph",
            "-T", "parents.first().commit_id()", cwd=repo,
        )
    else:
        tip = await _required_stdout("workspace", "git", "rev-parse", "HEAD", cwd=repo)
    if tip == allocation:
        return tip
    if tip.strip("0"):
        # Show only live edits when present, otherwise show the latest commit.
        check = await anyio.run_process(
            [*git, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all", "--quiet", tip, "--"],
            check=False, cwd=repo, env=env,
        )
        if check.returncode == 1:
            return tip
        if check.returncode:
            raise VcsVerificationError("workspace", "diff unavailable")
        history = await anyio.run_process([*git, "rev-list", "--parents", "-1", tip], env=env, cwd=repo)
        commits = history.stdout.decode().split()
        if len(commits) > 1:
            return commits[1]
    # Both Git's initial commit and jj's synthetic root compare against an empty tree.
    empty = await anyio.run_process([*git, "mktree"], input=b"", cwd=repo, env=env)
    return empty.stdout.decode().strip()


async def workspace_diff(
    repo: Path, baseline: str, *, previous: bool = False, delivered: str | None = None,
    target_ref: str = "refs/remotes/origin/main",
) -> tuple[WorkspaceDiff, bytearray]:
    """Preview live changes, or count a verified delivery without reading the index or keeping a patch."""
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
            if delivered is None:
                index = Path(git_dir) / "index"
                if (repo / ".git").exists() and index.is_file():
                    await anyio.to_thread.run_sync(shutil.copyfile, index, private / "index")
                else:
                    await anyio.run_process([*git, "read-tree", baseline], env=env, cwd=repo)
                await anyio.run_process([*git, "add", "--intent-to-add", "--", ".", ":(exclude).jj"],
                                        env=env, cwd=repo, stderr=subprocess.DEVNULL)
                if previous:
                    baseline = await _previous_base(repo, baseline, git, env)
            if not previous:
                baseline = await _branch_base(repo, git_dir, baseline, target_ref, delivered, git, env)
            revisions = [baseline, delivered] if delivered else [baseline]
            async with await anyio.open_process(
                [*git, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all", "--find-renames",
                 "--no-color", "--unified=0" if delivered else "--unified=10", *revisions, "--"],
                cwd=repo, env=env, stderr=subprocess.DEVNULL,
            ) as proc:
                assert proc.stdout is not None
                patch = bytearray()
                try:
                    counts = await _change_counts(proc.stdout, None if delivered else patch)
                    if await proc.wait():
                        raise VcsVerificationError("workspace", "diff unavailable")
                finally:
                    if proc.returncode is None:
                        proc.kill()
    return counts, patch
