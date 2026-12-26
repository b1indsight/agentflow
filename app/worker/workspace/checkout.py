"""Repository seed bootstrap, checkout alignment, cleanliness checks, and ignored-file queries."""

from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path
from typing import Literal

from app.domain.models import PushCapability
from app.domain.vcs import is_commit_sha
from app.worker.errors import VcsVerificationError
from app.worker.workspace import vcs_cmd
from app.worker.workspace.credentials import git_credential_environment
from app.worker.workspace.filesystem import filesystem_operation


def verify_checkout(revision: str | None, expected: str | None, *, stage: str = "bootstrap") -> None:
    """Reject invalid or mismatched baselines before publishing or reusing a checkout."""
    if not is_commit_sha(revision, expected=expected):
        raise VcsVerificationError(stage, "invalid or mismatched checkout commit")


async def ensure_seed(
    seed: Path, repository: str, base_branch: str, remote: str, push_token: PushCapability | None,
    base_sha: str | None = None,
) -> str:
    """Return the pinned commit or current branch tip, cloning a missing seed atomically.

    Fetch into a private Git ref so seed checkouts, local branches and jj bookmarks stay
    intact. A failed refresh never returns an older cached baseline.
    """
    environment = vcs_cmd.vcs_environment()
    environment.update(git_credential_environment(push_token))
    if seed.exists() and any(seed.iterdir()):
        await require_idle_repository(seed)
        source_git = str(await vcs_cmd.git_dir(seed, stage="bootstrap", prefer_jj=True))
        url = await vcs_cmd.vcs_stdout(
            "bootstrap", "git", "--git-dir", source_git, "remote", "get-url", remote, cwd=seed,
        )
        url = vcs_cmd.canonical_remote_url(url, seed)
        source = base_sha or f"refs/heads/{base_branch}"
        await vcs_cmd.vcs_stdout(
            "bootstrap", "git", "--git-dir", source_git,
            "fetch", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance",
            "--no-write-fetch-head", "--refmap=", "--", url,
            f"+{source}:refs/agentflow/base",
            cwd=seed, environment=environment, allow_credentials=True,
            error_message="repository fetch failed",
        )
        revision = await vcs_cmd.vcs_stdout(
            "bootstrap", "git", "--git-dir", source_git, "rev-parse", "--verify",
            "refs/agentflow/base^{commit}", cwd=seed,
        )
        verify_checkout(revision, base_sha)
        return revision
    temporary = Path(tempfile.mkdtemp(prefix=f"{seed.name}.clone-", dir=seed.parent))
    try:
        # Clone outside any checkout. Local Git configuration must not rewrite the fixed URL.
        with tempfile.TemporaryDirectory(prefix="agentflow-clone-cwd-") as directory:
            await vcs_cmd.vcs_stdout(
                "bootstrap", "git", "clone", "--no-hardlinks",
                "--branch", base_branch, "--origin", remote, "--",
                f"https://github.com/{repository}.git", str(temporary),
                cwd=Path(directory), environment=environment, allow_credentials=True,
                error_message="repository clone failed",
            )
        vcs_cmd.require_repository(temporary)
        revision = await vcs_cmd.vcs_stdout(
            "bootstrap", "git", "rev-parse", "--verify", (base_sha or "HEAD") + "^{commit}", cwd=temporary,
        )
        verify_checkout(revision, base_sha)
        if seed.exists():
            seed.rmdir()  # Fails without touching contents if another process populated it.
        temporary.rename(seed)
        return revision
    finally:
        if temporary.exists():
            await filesystem_operation(shutil.rmtree, temporary)


async def require_idle_repository(repo: Path) -> None:
    """Reject unsettled operations, tracked edits and unknown files; ignored caches may stay."""
    vcs_cmd.require_repository(repo)
    if (repo / ".git").exists():
        metadata = await vcs_cmd.git_dir(repo)
        if any((metadata / name).exists() for name in (
            "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply",
            "sequencer", "index.lock", "HEAD.lock",
        )):
            raise VcsVerificationError("workspace", "repository has an unfinished Git operation")
        await vcs_cmd.require_clean("git", "status", "--porcelain", "--untracked-files=all", cwd=repo)
    if (repo / ".jj").exists():
        await vcs_cmd.require_clean("jj", "diff", "--summary", cwd=repo)
        conflicts = await vcs_cmd.jj_log("workspace", "@ & conflicts()", "commit_id", cwd=repo)
        if conflicts:
            raise VcsVerificationError("workspace", "repository has unresolved jj conflicts")


async def clean_repository(repo: Path) -> None:
    """Discard cancelled working-copy edits without deleting the checkout or ignored caches."""
    vcs_cmd.require_repository(repo)
    if (repo / ".jj").exists():
        await vcs_cmd.vcs_stdout("workspace", "jj", "restore", cwd=repo)
    if (repo / ".git").exists():
        await vcs_cmd.vcs_stdout("workspace", "git", "reset", "--hard", "HEAD", cwd=repo)
        # jj metadata is not disposable even if Git considers it an untracked directory.
        await vcs_cmd.vcs_stdout("workspace", "git", "clean", "-ffd", "-e", ".jj/", cwd=repo)
    await require_idle_repository(repo)


async def _align_idle_repository(repo: Path, seed: Path, revision: str) -> None:
    """Align an already-verified idle copy to the fetched seed commit, preserving caches."""
    if (seed / ".jj").exists():
        # Import only committed objects, including non-colocated jj Git stores.
        source_git = await vcs_cmd.vcs_stdout("workspace", "jj", "git", "root", cwd=seed)
        target_git = await vcs_cmd.vcs_stdout("workspace", "jj", "git", "root", cwd=repo)
        # A fetched object alone is not indexed by jj; a private remote ref makes import see it.
        await vcs_cmd.vcs_stdout("workspace", "git", "--git-dir", target_git, "fetch", "--no-tags",
                                 source_git, f"+{revision}:refs/remotes/agentflow-seed/baseline", cwd=repo)
        await vcs_cmd.vcs_stdout("workspace", "jj", "git", "import", cwd=repo)
        current = set((await vcs_cmd.vcs_stdout(
            "workspace", "jj", "file", "list", "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
        )).split("\0"))
        target = (await vcs_cmd.vcs_stdout(
            "workspace", "jj", "file", "list", "-r", revision,
            "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
        )).split("\0")
        _require_retained_paths(repo, current, target)
        await vcs_cmd.vcs_stdout("workspace", "jj", "new", revision, cwd=repo)
    else:
        await vcs_cmd.vcs_stdout("workspace", "git", "fetch", "--no-tags", str(seed), revision,
                                 cwd=repo)
        await vcs_cmd.vcs_stdout("workspace", "git", "checkout", "--no-overwrite-ignore",
                                 "--detach", revision, cwd=repo)


async def align_repository(repo: Path, seed: Path, revision: str) -> None:
    """Move only an idle managed copy to the fetched remote commit, preserving caches."""
    await require_idle_repository(seed)
    await require_idle_repository(repo)
    await _align_idle_repository(repo, seed, revision)


def _require_retained_paths(repo: Path, current: set[str], target: list[str]) -> None:
    """Reject newly tracked paths that would overwrite retained files, symlinks or jj metadata."""
    for name in target:
        if not name:
            continue
        if name == ".jj" or name.startswith(".jj/"):
            raise VcsVerificationError("workspace", "baseline would overwrite retained cache paths")
        if name in current:
            continue
        path = repo / name
        parents = [parent for parent in path.parents if parent != repo and repo in parent.parents]
        # The idle check proves a tracked ancestor can be replaced, without following it
        # if it is a symlink. Only unknown/ignored blocking ancestors must survive.
        if any(parent.relative_to(repo).as_posix() in current for parent in parents):
            continue
        if any(parent.is_symlink() or (parent.exists() and not parent.is_dir())
               for parent in parents):
            raise VcsVerificationError("workspace", "baseline would overwrite retained cache paths")
        # Inspect only the subtree being replaced, not unrelated retained cache trees.
        pending = [path] if path.exists() or path.is_symlink() else []
        while pending:
            entry = pending.pop()
            if entry.is_dir() and not entry.is_symlink():
                pending.extend(entry.iterdir())
            elif entry.relative_to(repo).as_posix() not in current:
                raise VcsVerificationError(
                    "workspace", "baseline would overwrite retained cache paths",
                )


async def worktree_registered(seed: Path, repo: Path) -> bool:
    """Match the exact managed checkout in Git's registry, without pruning other worktrees."""
    registry = await vcs_cmd.vcs_stdout("workspace", "git", "worktree", "list", "--porcelain", "-z",
                                        cwd=seed)
    return f"worktree {repo}" in registry.split("\0")


async def require_copy_seed(seed: Path) -> None:
    """A full copy must own its Git metadata."""
    await require_idle_repository(seed)
    if (seed / ".git").is_file():
        raise VcsVerificationError("workspace", "linked seed cannot be fully copied")


async def prepare_checkout(kind: Literal["copy", "worktree"], path: Path, seed: Path, revision: str) -> None:
    """Align a populated copy or create or reuse a linked worktree under the repository lock."""
    if kind == "copy":
        if (path / ".git").is_file():
            raise VcsVerificationError("workspace", "full copy has external Git metadata")
        await clean_repository(path)
        await require_idle_repository(seed)
        await _align_idle_repository(path, seed, revision)
    else:
        if not (seed / ".git").is_dir():
            raise VcsVerificationError("workspace", "overflow requires a standalone Git seed")
        if not any(path.iterdir()):
            await vcs_cmd.vcs_stdout("workspace", "git", "worktree", "add", "--detach",
                                     str(path), revision, cwd=seed)
        else:
            await _verify_worktree(path, seed)
            await clean_repository(path)
            await vcs_cmd.vcs_stdout("workspace", "git", "checkout", "--no-overwrite-ignore",
                                     "--detach", revision, cwd=path)


async def _verify_worktree(path: Path, seed: Path) -> None:
    common = await vcs_cmd.vcs_stdout(
        "workspace", "git", "rev-parse", "--path-format=absolute", "--git-common-dir", cwd=path,
    )
    if Path(common) != seed / ".git" or not await worktree_registered(seed, path):
        raise VcsVerificationError("workspace", "worktree ownership does not match seed")


async def ignored_files(directory: Path, relative: Path = Path(".")) -> set[Path]:
    """Only ignored untracked paths in the local Git index can be generated artifacts."""
    if not (directory / ".git").exists():
        return set()
    # A linked worktree has its own index outside .git. Git treats absence as
    # an empty index, which would classify tracked outputs as untracked.
    code, location, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args("rev-parse", "--path-format=absolute", "--git-path", "index"), cwd=directory,
    )
    index = Path(location.removesuffix("\n"))
    if code or not index.is_absolute() or not index.is_file() or index.is_symlink():
        return set()
    before = index.stat()
    code, output, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args("--literal-pathspecs", "ls-files", "--others", "--ignored", "--exclude-standard",
                          "-z", "--", str(relative)), cwd=directory,
    )
    if code or "\ufffd" in output:
        raise VcsVerificationError("workspace", "cannot verify ignored files")
    after = index.stat()
    if not os.path.samestat(before, after) or before.st_ctime_ns != after.st_ctime_ns:
        return set()
    return {Path(name) for name in output.split("\0") if name}
