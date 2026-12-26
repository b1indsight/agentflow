"""Count delivered or live changes without staging files or snapshotting jj's @."""

from __future__ import annotations

import asyncio
import shutil
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Literal

from app.domain.models import MAX_WORKSPACE_DIFF_BYTES, WorkspaceDiff
from app.worker.errors import VcsVerificationError
from app.worker.workspace import vcs_cmd
from app.worker.workspace.filesystem import filesystem_operation
from app.worker.workspace.vcs import local_commit


async def _line_prefixes(stream: asyncio.StreamReader, patch: bytearray | None) -> AsyncIterator[bytes]:
    """Keep only the three bytes needed to recognize a hunk, even for very long lines."""
    prefix = b""
    while chunk := await stream.read(65536):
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


async def _change_counts(stream: asyncio.StreamReader, patch: bytearray | None) -> WorkspaceDiff:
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
    repo: Path, metadata: Path, allocation: str, target_ref: str, delivered: str | None,
    git_flags: tuple[str, ...], env: dict[str, str],
) -> str:
    """Advance only to a shared descendant of the allocation, without fetching during a read."""
    code, output, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args("--git-dir", str(metadata), "show-ref", "--verify", "--hash", target_ref),
        cwd=repo,
    )
    target = output.strip()
    if code or target == allocation:
        return allocation
    tip = delivered or await local_commit(repo, stage="workspace")
    # Resolve history in the same isolated object store as the diff.
    code, output, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args(*git_flags, "merge-base", target, tip), cwd=repo, environment=env,
    )
    if code:
        return allocation
    candidate = output.strip()
    if candidate == allocation:
        return allocation
    code, _, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args(*git_flags, "merge-base", "--is-ancestor", allocation, candidate),
        cwd=repo, environment=env,
    )
    return allocation if code else candidate


async def _previous_base(
    repo: Path, allocation: str, git_flags: tuple[str, ...], env: dict[str, str],
) -> str:
    """Resolve the first parent using the private index, without snapshotting jj's working copy."""
    if (repo / ".jj").exists():
        tip = await vcs_cmd.jj_log(
            "workspace", "@", "parents.first().commit_id()", cwd=repo, ignore_working_copy=True,
        )
    else:
        tip = await vcs_cmd.vcs_stdout("workspace", "git", "rev-parse", "HEAD", cwd=repo)
    if tip == allocation:
        return tip
    if tip.strip("0"):
        # Show only live edits when present, otherwise show the latest commit.
        code, _, _ = await vcs_cmd.run_vcs(
            *vcs_cmd.git_args(
                *git_flags, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all",
                "--quiet", tip, "--",
            ),
            cwd=repo, environment=env, stage="workspace",
        )
        if code == 1:
            return tip
        if code:
            raise VcsVerificationError("workspace", "diff unavailable")
        commits = (await vcs_cmd.vcs_stdout(
            "workspace", "git", *git_flags, "rev-list", "--parents", "-1", tip,
            cwd=repo, environment=env, error_message="diff unavailable",
        )).split()
        if len(commits) > 1:
            return commits[1]
    # Both Git's initial commit and jj's synthetic root compare against an empty tree.
    return await vcs_cmd.vcs_stdout(
        "workspace", "git", *git_flags, "mktree",
        cwd=repo, environment=env, error_message="diff unavailable",
    )


async def workspace_diff(
    repo: Path, baseline: str, *, previous: bool = False, delivered: str | None = None,
    target_ref: str = "refs/remotes/origin/main",
) -> tuple[WorkspaceDiff, bytearray]:
    """Preview live changes, or count a verified delivery without reading the index or keeping a patch."""
    async with asyncio.timeout(8):
        metadata = await vcs_cmd.git_dir(repo)
        common = Path(await vcs_cmd.vcs_stdout(
            "workspace", "git", "--git-dir", str(metadata), "rev-parse",
            "--path-format=absolute", "--git-common-dir", cwd=repo,
        ))
        fmt: Literal["sha1", "sha256"] = "sha256" if len(baseline) == 64 else "sha1"
        # Use the source objects and ignores, but never its writable index, hooks or diff/clean drivers.
        async with vcs_cmd.isolated_bare_repo(
            stage="workspace", object_format=fmt, prefix="agentflow-diff-",
            alternate_objects=common / "objects", work_tree=repo,
        ) as (private, env):
            git_flags = ("-c", "core.quotePath=false", "-c", f"core.excludesFile={common / 'info/exclude'}")
            if delivered is None:
                index = metadata / "index"
                if (repo / ".git").exists() and index.is_file():
                    await filesystem_operation(shutil.copyfile, index, private / "index")
                else:
                    await vcs_cmd.vcs_stdout(
                        "workspace", "git", *git_flags, "read-tree", baseline,
                        cwd=repo, environment=env, error_message="diff unavailable",
                    )
                await vcs_cmd.vcs_stdout(
                    "workspace", "git", *git_flags, "add", "--intent-to-add", "--", ".", ":(exclude).jj",
                    cwd=repo, environment=env, error_message="diff unavailable",
                )
                if previous:
                    baseline = await _previous_base(repo, baseline, git_flags, env)
            if not previous:
                baseline = await _branch_base(repo, metadata, baseline, target_ref, delivered, git_flags, env)
            revisions = [baseline, delivered] if delivered else [baseline]
            proc = await asyncio.create_subprocess_exec(
                *vcs_cmd.git_args(
                    *git_flags, "diff", "--no-ext-diff", "--no-textconv", "--ignore-submodules=all",
                    "--find-renames", "--no-color", "--unified=0" if delivered else "--unified=10",
                    *revisions, "--",
                ),
                cwd=repo, env=env, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL, start_new_session=True,
            )
            assert proc.stdout is not None
            patch = bytearray()
            try:
                counts = await _change_counts(proc.stdout, None if delivered else patch)
                code = await proc.wait()
            except BaseException:
                await vcs_cmd.kill_process_group(proc)
                raise
            if code:
                raise VcsVerificationError("workspace", "diff unavailable")
    return counts, patch
