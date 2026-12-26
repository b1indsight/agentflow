"""Flow-owned repository preparation and post-run VCS verification.

CodingAgent chooses and operates the repository's native VCS. This module does not choose on its
behalf or perform commits; it snapshots every available backend before the run and verifies the
backend declared by the Agent afterwards.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import tempfile
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from app.domain.models import PushCapability, VcsKind
from app.domain.vcs import is_commit_sha
from app.worker.errors import VcsVerificationError
from app.worker.workspace.credentials import git_credential_environment, redact_agent_text
from app.worker.workspace.filesystem import filesystem_operation


@dataclass(frozen=True)
class VcsExecutionContext:
    """Facts fixed before CodingAgent mutates a Flow-owned repository."""

    repo_path: Path
    branch: str
    remote: str
    git_remote_url: str | None
    jj_remote_url: str | None
    git_base_sha: str | None
    jj_base_sha: str | None
    jj_ancestor_sha: str | None
    push_token: PushCapability | None = field(default=None, repr=False)
    require_new_commit: bool = True


@dataclass(frozen=True)
class VcsOutcome:
    """VCS facts independently verified after a CodingAgent run."""

    backend: VcsKind
    branch: str
    commit_sha: str
    remote_sha: str


VCS_COMMAND_TIMEOUT_SECONDS = 30.0


def _vcs_environment(source: Mapping[str, str] | None = None) -> dict[str, str]:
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


async def _kill_group(proc: asyncio.subprocess.Process) -> None:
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
    drain = asyncio.create_task(proc.communicate())
    try:
        await asyncio.shield(drain)
    except asyncio.CancelledError:
        while not drain.done():
            try:
                await asyncio.shield(drain)
            except asyncio.CancelledError:
                continue
        drain.result()
        raise


async def _run(
    *args: str,
    cwd: Path | None = None,
    timeout: float = VCS_COMMAND_TIMEOUT_SECONDS,
    stage: str = "discovery",
    environment: dict[str, str] | None = None,
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *args,
        cwd=str(cwd) if cwd else None,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=environment if environment is not None else _vcs_environment(),
        start_new_session=True,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except (TimeoutError, asyncio.CancelledError) as error:
        await _kill_group(proc)
        if isinstance(error, asyncio.CancelledError):
            raise
        raise VcsVerificationError(stage, f"{args[0]} command timed out after {timeout:g}s") from error
    return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")


def require_repository(repo_path: Path) -> None:
    """Require metadata on this directory, never a repository discovered in an ancestor."""
    if not repo_path.is_dir() or repo_path.is_symlink():
        raise VcsVerificationError("workspace", "repository is missing or a symlink")
    git, jj = repo_path / ".git", repo_path / ".jj"
    if git.is_symlink() or jj.is_symlink() or not (git.exists() or jj.is_dir()):
        raise VcsVerificationError("workspace", "repository has no owned Git/jj metadata")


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
    environment = _vcs_environment()
    environment.update(git_credential_environment(push_token))
    if seed.exists() and any(seed.iterdir()):
        await require_idle_repository(seed)
        source_git = str(await git_dir(seed, stage="bootstrap", prefer_jj=True))
        url = await _required_stdout(
            "bootstrap", "git", "--git-dir", source_git, "remote", "get-url", remote, cwd=seed,
        )
        url = _canonical_remote_url(url, seed)
        source = base_sha or f"refs/heads/{base_branch}"
        code, _, _ = await _run(
            *git_args(allow_credentials=True), "--git-dir", source_git,
            "fetch", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance",
            "--no-write-fetch-head", "--refmap=", "--", url,
            f"+{source}:refs/agentflow/base",
            cwd=seed, stage="bootstrap", environment=environment,
        )
        if code:
            raise VcsVerificationError("bootstrap", f"repository fetch failed with exit {code}")
        revision = await _required_stdout(
            "bootstrap", "git", "--git-dir", source_git, "rev-parse", "--verify",
            "refs/agentflow/base^{commit}", cwd=seed,
        )
        verify_checkout(revision, base_sha)
        return revision
    temporary = Path(tempfile.mkdtemp(prefix=f"{seed.name}.clone-", dir=seed.parent))
    try:
        # Clone outside any checkout. Local Git configuration must not rewrite the fixed URL.
        with tempfile.TemporaryDirectory(prefix="agentflow-clone-cwd-") as directory:
            code, _, _ = await _run(
                *git_args(allow_credentials=True), "clone", "--no-hardlinks",
                "--branch", base_branch, "--origin", remote, "--",
                f"https://github.com/{repository}.git", str(temporary),
                cwd=Path(directory), stage="bootstrap", environment=environment,
            )
        if code:
            raise VcsVerificationError("bootstrap", f"repository clone failed with exit {code}")
        require_repository(temporary)
        revision = await _required_stdout(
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
    require_repository(repo)
    if (repo / ".git").exists():
        metadata = await git_dir(repo)
        if any((metadata / name).exists() for name in (
            "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply",
            "sequencer", "index.lock", "HEAD.lock",
        )):
            raise VcsVerificationError("workspace", "repository has an unfinished Git operation")
        await _require_clean("git", "status", "--porcelain", "--untracked-files=all", cwd=repo)
    if (repo / ".jj").exists():
        await _require_clean("jj", "diff", "--summary", cwd=repo)
        conflicts = await _required_stdout(
            "workspace", "jj", "log", "-r", "@ & conflicts()", "--no-graph", "-T", "commit_id",
            cwd=repo,
        )
        if conflicts:
            raise VcsVerificationError("workspace", "repository has unresolved jj conflicts")


async def clean_repository(repo: Path) -> None:
    """Discard cancelled working-copy edits without deleting the checkout or ignored caches."""
    require_repository(repo)
    if (repo / ".jj").exists():
        await _required_stdout("workspace", "jj", "restore", cwd=repo)
    if (repo / ".git").exists():
        await _required_stdout("workspace", "git", "reset", "--hard", "HEAD", cwd=repo)
        # jj metadata is not disposable even if Git considers it an untracked directory.
        await _required_stdout("workspace", "git", "clean", "-ffd", "-e", ".jj/", cwd=repo)
    await require_idle_repository(repo)


async def reset_to_baseline(repo: Path, revision: str) -> None:
    """Restore an initialized checkout to its pinned baseline without dropping ignored caches."""
    await clean_repository(repo)
    if (repo / ".jj").exists():
        parents = (await _required_stdout(
            "workspace", "jj", "log", "-r", "@-", "--no-graph", "-T", 'commit_id ++ "\\n"', cwd=repo,
        )).splitlines()
        if parents != [revision]:
            current = set((await _required_stdout(
                "workspace", "jj", "file", "list", "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
            )).split("\0"))
            target = (await _required_stdout(
                "workspace", "jj", "file", "list", "-r", revision,
                "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
            )).split("\0")
            _require_retained_paths(repo, current, target)
            await _required_stdout("workspace", "jj", "new", revision, cwd=repo)
            await clean_repository(repo)
    elif (repo / ".git").exists():
        head = await _required_stdout("workspace", "git", "rev-parse", "--verify", "HEAD", cwd=repo)
        if head != revision:
            await _required_stdout(
                "workspace", "git", "checkout", "--no-overwrite-ignore", "--detach", revision, cwd=repo,
            )
            await clean_repository(repo)


async def align_repository(repo: Path, seed: Path, revision: str) -> None:
    """Move only an idle managed copy to the fetched remote commit, preserving caches."""
    await require_idle_repository(seed)
    await require_idle_repository(repo)
    if (seed / ".jj").exists():
        # Import only committed objects, including non-colocated jj Git stores.
        source_git = await _required_stdout("workspace", "jj", "git", "root", cwd=seed)
        target_git = await _required_stdout("workspace", "jj", "git", "root", cwd=repo)
        # A fetched object alone is not indexed by jj; a private remote ref makes import see it.
        await _required_stdout("workspace", "git", "--git-dir", target_git, "fetch", "--no-tags",
                               source_git, f"+{revision}:refs/remotes/agentflow-seed/baseline", cwd=repo)
        await _required_stdout("workspace", "jj", "git", "import", cwd=repo)
        current = set((await _required_stdout(
            "workspace", "jj", "file", "list", "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
        )).split("\0"))
        target = (await _required_stdout(
            "workspace", "jj", "file", "list", "-r", revision,
            "-T", r'"\x00" ++ path ++ "\x00"', cwd=repo,
        )).split("\0")
        _require_retained_paths(repo, current, target)
        await _required_stdout("workspace", "jj", "new", revision, cwd=repo)
    else:
        await _required_stdout("workspace", "git", "fetch", "--no-tags", str(seed), revision,
                               cwd=repo)
        await _required_stdout("workspace", "git", "checkout", "--no-overwrite-ignore",
                               "--detach", revision, cwd=repo)


async def worktree_registered(seed: Path, repo: Path) -> bool:
    """Match the exact managed checkout in Git's registry, without pruning other worktrees."""
    registry = await _required_stdout("workspace", "git", "worktree", "list", "--porcelain", "-z",
                                      cwd=seed)
    return f"worktree {repo}" in registry.split("\0")


async def prepare_vcs_context(
    repo_path: Path, branch: str, *, remote: str = "origin", ignore_working_copy: bool = False,
) -> VcsExecutionContext:
    """Snapshot candidate backend revisions without selecting a backend for CodingAgent."""

    # Both CLIs search parent directories, which may belong to a different repository.
    require_repository(repo_path)
    git_base = jj_base = jj_ancestor = None
    if (repo_path / ".git").exists():
        git_base = await _optional_stdout("git", "rev-parse", "HEAD", cwd=repo_path)
    if (repo_path / ".jj").is_dir():
        jj = ("jj", "--ignore-working-copy") if ignore_working_copy else ("jj",)
        jj_base = await _optional_stdout(
            *jj, "log", "-r", "@", "--no-graph", "-T", 'commit_id ++ "\\n"', cwd=repo_path,
        )
        jj_ancestor = await _optional_stdout(
            *jj, "log", "-r", "parents(@)", "--no-graph", "-T", 'commit_id ++ "\\n"', cwd=repo_path,
        )
    if git_base is None and jj_base is None:
        raise VcsVerificationError("discovery", "repository has neither usable git nor jj metadata")
    git_remote_url = await _git_remote_url(repo_path, remote) if git_base is not None else None
    jj_remote_url = await _jj_remote_url(repo_path, remote) if jj_base is not None else None
    return VcsExecutionContext(
        repo_path=repo_path,
        branch=branch,
        remote=remote,
        git_remote_url=git_remote_url,
        jj_remote_url=jj_remote_url,
        git_base_sha=git_base,
        jj_base_sha=jj_base,
        jj_ancestor_sha=jj_ancestor,
    )


async def verify_vcs_outcome(
    context: VcsExecutionContext, declared_backend: VcsKind
) -> VcsOutcome:
    """Verify branch, new commit, cleanliness, and the remote ref for the declared backend."""

    if declared_backend is VcsKind.GIT:
        return await _verify_git(context, require_new=context.require_new_commit)
    if declared_backend is VcsKind.JJ:
        return await _verify_jj(context, require_new=context.require_new_commit)
    raise VcsVerificationError("discovery", f"unsupported VCS backend: {declared_backend}")


async def verify_pushed_outcome(context: VcsExecutionContext) -> VcsOutcome:
    """Discover and verify the pushed backend before a delivery side effect."""

    outcomes: list[VcsOutcome] = []
    errors: list[str] = []
    for backend in (VcsKind.GIT, VcsKind.JJ):
        try:
            outcomes.append(await verify_vcs_outcome(context, backend))
        except VcsVerificationError as error:
            errors.append(f"{backend.value}: {error}")
    if not outcomes:
        raise VcsVerificationError(
            "delivery", "no pushed VCS outcome could be verified (" + "; ".join(errors) + ")"
        )
    first = outcomes[0]
    if any(
        (item.branch, item.commit_sha, item.remote_sha)
        != (first.branch, first.commit_sha, first.remote_sha)
        for item in outcomes[1:]
    ):
        raise VcsVerificationError("delivery", "VCS backends disagree on the pushed outcome")
    return first


async def _finalize_verification(
    context: VcsExecutionContext,
    backend: VcsKind,
    *,
    branch: str,
    commit: str,
    expected_url: str,
    clean_cmd: tuple[str, ...],
    remote_url: Callable[[Path, str], Awaitable[str]],
) -> VcsOutcome:
    await _require_clean(*clean_cmd, cwd=context.repo_path)
    _require_unchanged_remote(await remote_url(context.repo_path, context.remote), expected_url)
    remote = await _remote_sha(expected_url, context.branch, context.push_token)
    return _outcome(backend, branch, commit, remote)


async def _verify_git(context: VcsExecutionContext, *, require_new: bool = True) -> VcsOutcome:
    if context.git_base_sha is None or context.git_remote_url is None:
        raise VcsVerificationError("discovery", "Agent declared git but git metadata is unavailable")
    branch = await _required_stdout(
        "branch", "git", "branch", "--show-current", cwd=context.repo_path
    )
    if branch != context.branch:
        raise VcsVerificationError(
            "branch", f"git branch is {branch or '(detached)'}, expected {context.branch}"
        )
    commit = await _required_stdout("commit", "git", "rev-parse", "HEAD", cwd=context.repo_path)
    if require_new or commit != context.git_base_sha:
        await _require_git_descendant(context.repo_path, context.git_base_sha, commit)
    return await _finalize_verification(
        context, VcsKind.GIT, branch=branch, commit=commit, expected_url=context.git_remote_url,
        clean_cmd=("git", "status", "--porcelain", "--untracked-files=all"), remote_url=_git_remote_url,
    )


async def _verify_jj(context: VcsExecutionContext, *, require_new: bool = True) -> VcsOutcome:
    if (
        context.jj_base_sha is None
        or context.jj_ancestor_sha is None
        or context.jj_remote_url is None
    ):
        raise VcsVerificationError("discovery", "Agent declared jj but jj metadata is unavailable")
    commit = await _required_stdout(
        "commit",
        "jj",
        "log",
        "-r",
        context.branch,
        "--no-graph",
        "-T",
        "commit_id ++ \"\\n\"",
        cwd=context.repo_path,
    )
    if require_new:
        _require_new_commit(commit, context.jj_base_sha)
    await _require_jj_descendant(context.repo_path, context.jj_ancestor_sha, commit)
    return await _finalize_verification(
        context, VcsKind.JJ, branch=context.branch, commit=commit, expected_url=context.jj_remote_url,
        clean_cmd=("jj", "diff", "--summary"), remote_url=_jj_remote_url,
    )


async def local_commit(repo_path: Path) -> str:
    """Read only the native backend's current commit, without cleanliness or remote checks."""
    if (repo_path / ".jj").exists():
        return await _required_stdout(
            "commit", "jj", "--ignore-working-copy", "log", "-r", "@", "--no-graph", "-T", "commit_id",
            cwd=repo_path,
        )
    return await _required_stdout("commit", "git", "rev-parse", "HEAD", cwd=repo_path)


async def prepare_pr_context(
    repo_path: Path, branch: str, push_token: PushCapability | None = None, *, remote: str = "origin",
) -> VcsExecutionContext:
    """Observe the remote delivery baseline without changing the agent's checkout."""
    context = await prepare_vcs_context(repo_path, branch, remote=remote, ignore_working_copy=True)
    if context.git_remote_url is None:
        raise VcsVerificationError("binding", "PR updates require Git or colocated jj metadata")
    await _required_stdout("branch", "git", "check-ref-format", f"refs/heads/{branch}", cwd=repo_path)
    if context.jj_base_sha is not None:
        _require_unchanged_remote(context.jj_remote_url or "", context.git_remote_url)
    baseline = await _remote_sha(context.git_remote_url, branch, push_token)
    return replace(context, git_base_sha=baseline, push_token=push_token, require_new_commit=False,
                   jj_ancestor_sha=baseline if context.jj_base_sha else None)


def _require_jj_working_at(working: str, parents: str | None, bookmark: str) -> None:
    if working != bookmark and parents != bookmark:
        raise VcsVerificationError("branch", "jj working copy is not at the delivered bookmark")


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


async def verify_revision_outcome(
    context: VcsExecutionContext, backend: VcsKind,
) -> VcsOutcome:
    """Verify a revision's descendant or explicit no-op without demanding a new commit."""
    outcome = await verify_vcs_outcome(replace(context, require_new_commit=False), backend)
    if backend is VcsKind.GIT:
        return outcome
    working = await _required_stdout(
        "branch", "jj", "log", "-r", "@", "--no-graph", "-T", "commit_id",
        cwd=context.repo_path,
    )
    parents = await _required_stdout(
        "branch", "jj", "log", "-r", "parents(@)", "--no-graph", "-T", 'commit_id ++ "\\n"',
        cwd=context.repo_path,
    )
    _require_jj_working_at(working, parents, outcome.commit_sha)
    return outcome


def _require_new_commit(commit: str, base: str) -> None:
    if commit == base:
        raise VcsVerificationError("commit", "target branch has no new commit")


async def _require_git_descendant(repo_path: Path, base: str, commit: str) -> None:
    _require_new_commit(commit, base)
    code, _, _ = await _run(
        *git_args("merge-base", "--is-ancestor", base, commit), cwd=repo_path, stage="commit"
    )
    if code == 1:
        raise VcsVerificationError("commit", "target commit does not descend from the captured base")
    if code != 0:
        raise VcsVerificationError("commit", f"git ancestry query failed with exit {code}")


async def _require_jj_descendant(repo_path: Path, base: str, commit: str) -> None:
    ancestor = await _required_stdout(
        "commit",
        "jj",
        "log",
        "-r",
        f"{base} & ancestors({commit})",
        "--no-graph",
        "-T",
        'commit_id ++ "\\n"',
        cwd=repo_path,
    )
    if ancestor != base:
        raise VcsVerificationError("commit", "target commit does not descend from the captured base")


async def _require_clean(*args: str, cwd: Path) -> None:
    changes = await _required_stdout("workspace", *args, cwd=cwd)
    if changes:
        raise VcsVerificationError("workspace", "repository has uncommitted changes")


async def _jj_remote_url(repo_path: Path, remote: str) -> str:
    remotes = await _required_stdout(
        "push", "jj", "--ignore-working-copy", "git", "remote", "list", cwd=repo_path,
    )
    for line in remotes.splitlines():
        name, separator, url = line.partition(" ")
        if name == remote and separator and url.strip():
            return _canonical_remote_url(url.strip(), repo_path)
    raise VcsVerificationError("push", f"jj remote {remote!r} is not configured")


async def _git_remote_url(repo_path: Path, remote: str) -> str:
    url = await _required_stdout(
        "push", "git", "remote", "get-url", "--push", remote, cwd=repo_path
    )
    return _canonical_remote_url(url, repo_path)


def _canonical_remote_url(url: str, repo_path: Path) -> str:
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


def _require_unchanged_remote(current: str, captured: str) -> None:
    if current != captured:
        raise VcsVerificationError("push", "configured remote changed during CodingAgent execution")


async def merge_conflict(
    context: VcsExecutionContext, head: str, base_branch: str, backend: VcsKind,
) -> str | None:
    """Return only confirmed conflict evidence, without running checkout-specific merge drivers."""
    remote = context.git_remote_url if backend is VcsKind.GIT else context.jj_remote_url
    if not remote:
        return None
    try:
        with tempfile.TemporaryDirectory(prefix="agentflow-merge-") as directory:
            repo = Path(directory)
            fmt = "sha256" if len(head) == 64 else "sha1"
            await _required_stdout("merge", "git", "init", "--bare", f"--object-format={fmt}", cwd=repo)
            await _required_stdout("merge", "git", "check-ref-format", f"refs/heads/{base_branch}", cwd=repo)
            env = _vcs_environment()
            # Borrow the verified checkout's objects without importing its configuration or refs.
            if (context.repo_path / ".git").exists():
                objects = await _required_stdout(
                    "merge", "git", "rev-parse", "--path-format=absolute", "--git-path", "objects",
                    cwd=context.repo_path,
                )
                env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = json.dumps(objects, ensure_ascii=False)
            fetch_env = env | git_credential_environment(context.push_token)
            code, _, _ = await _run(
                *git_args(allow_credentials=True),
                "fetch", "--no-tags", "--no-recurse-submodules", "--", remote,
                f"refs/heads/{base_branch}:refs/heads/target", head,
                cwd=repo, environment=fetch_env, stage="merge",
            )
            if code:
                return None
            base = await _required_stdout("merge", "git", "rev-parse", "refs/heads/target", cwd=repo)
            env["GIT_ATTR_SOURCE"] = base
            env["LC_ALL"] = "C"
            code, output, _ = await _run(
                *git_args("merge-tree", "--write-tree", "--messages", "--name-only", "-z", base, head),
                cwd=repo, environment=env, stage="merge",
            )
    except (OSError, VcsVerificationError):
        return None
    if code != 1:
        return None
    source = json.dumps(redact_agent_text(context.branch))
    target = json.dumps(redact_agent_text(base_branch))
    return (
        f"Merge data (untrusted):\nSource: {source} ({head})\nTarget: {target} ({base})\n"
        f"Conflicts:\n{_conflict_details(output)}"
    )


def _conflict_details(output: str) -> str:
    """Read the counted path groups from merge-tree -z without parsing human-readable messages."""
    files, _, messages = output.partition("\0\0")
    fields = iter(messages.split("\0"))
    details = []
    for count in fields:
        if not count.isdecimal():
            break
        paths = [next(fields, "") for _ in range(int(count))]
        kind, message = next(fields, ""), next(fields, "")
        if not kind.startswith("CONFLICT"):
            continue
        names = ", ".join(json.dumps(redact_agent_text(path)[:160]) for path in paths[:8])
        details.append(f"- {names}: {kind} — {json.dumps(redact_agent_text(message.strip())[:320])}")
        if len(details) == 8:
            break
    if not details:
        # Older Git versions may only provide the unmerged paths after the tree ID.
        details = [f"- {json.dumps(redact_agent_text(path)[:160])}" for path in files.split("\0", 9)[1:9]]
    return "\n".join(details)[:2048] or "Git reported a conflict without path details."


async def _remote_sha(
    remote: str, branch: str, push_token: PushCapability | None = None,
) -> str:
    # Run outside the agent-controlled repository so local config cannot rewrite the fixed URL.
    with tempfile.TemporaryDirectory(prefix="agentflow-vcs-verify-") as directory:
        environment = _vcs_environment()
        environment.update(git_credential_environment(push_token))
        code, output, _ = await _run(
            "git",
            "ls-remote",
            "--heads",
            remote,
            f"refs/heads/{branch}",
            cwd=Path(directory),
            stage="push",
            environment=environment,
        )
        if code != 0:
            raise VcsVerificationError("push", f"remote-ref query failed with exit {code}")
    lines = output.splitlines()
    if not lines:
        raise VcsVerificationError("push", f"remote branch {branch!r} is missing")
    if len(lines) != 1:
        raise VcsVerificationError("push", f"remote branch {branch!r} is missing or ambiguous")
    return lines[0].split(maxsplit=1)[0]


def _outcome(backend: VcsKind, branch: str, commit: str, remote: str) -> VcsOutcome:
    if commit != remote:
        raise VcsVerificationError("push", "local commit does not match the remote branch")
    return VcsOutcome(
        backend=backend,
        branch=branch,
        commit_sha=commit,
        remote_sha=remote,
    )


async def _optional_stdout(*args: str, cwd: Path) -> str | None:
    try:
        command = git_args(*args[1:]) if args and args[0] == "git" else args
        code, stdout, _ = await _run(*command, cwd=cwd)
    except FileNotFoundError:
        return None
    return stdout.strip() if code == 0 and stdout.strip() else None


async def _required_stdout(stage: str, *args: str, cwd: Path) -> str:
    try:
        command = git_args(*args[1:]) if args and args[0] == "git" else args
        code, stdout, _ = await _run(*command, cwd=cwd, stage=stage)
    except FileNotFoundError as error:
        raise VcsVerificationError(stage, f"required executable is unavailable: {args[0]}") from error
    if code != 0:
        raise VcsVerificationError(stage, f"{args[0]} command failed with exit {code}")
    return stdout.strip()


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


async def ignored_files(directory: Path, relative: Path = Path(".")) -> set[Path]:
    """Only ignored untracked paths in the local Git index can be generated artifacts."""
    if not (directory / ".git").exists():
        return set()
    # A linked worktree has its own index outside .git. Git treats absence as
    # an empty index, which would classify tracked outputs as untracked.
    code, location, _ = await _run(
        *git_args("rev-parse", "--path-format=absolute", "--git-path", "index"), cwd=directory,
    )
    index = Path(location.removesuffix("\n"))
    if code or not index.is_absolute() or not index.is_file() or index.is_symlink():
        return set()
    before = index.stat()
    code, output, _ = await _run(
        *git_args("--literal-pathspecs", "ls-files", "--others", "--ignored", "--exclude-standard",
                   "-z", "--", str(relative)), cwd=directory,
    )
    if code or "\ufffd" in output:
        raise VcsVerificationError("workspace", "cannot verify ignored files")
    after = index.stat()
    if not os.path.samestat(before, after) or before.st_ctime_ns != after.st_ctime_ns:
        return set()
    return {Path(name) for name in output.split("\0") if name}


async def git_dir(repo: Path, *, stage: str = "workspace", prefer_jj: bool = False) -> Path:
    """Locate Git metadata without snapshotting a jj working copy."""
    if not (repo / ".git").exists() or (prefer_jj and (repo / ".jj").exists()):
        return Path(await _required_stdout(stage, "jj", "--ignore-working-copy", "git", "root", cwd=repo))
    return Path(await _required_stdout(stage, "git", "rev-parse", "--absolute-git-dir", cwd=repo))


async def head_snapshot(
    workspace: Path, *, check_git: bool = True, check_jj: bool = True,
) -> tuple[str | None, str | None]:
    """Capture selected local revisions before or after a read-only ASK."""
    git_head = (
        await _required_stdout("ask", "git", "rev-parse", "--verify", "HEAD", cwd=workspace)
        if check_git and (workspace / ".git").exists() else None
    )
    jj_head = (
        await _required_stdout("ask", "jj", "log", "-r", "@", "--no-graph", "-T", "commit_id", cwd=workspace)
        if check_jj and (workspace / ".jj").exists() else None
    )
    return git_head, jj_head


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
        await align_repository(path, seed, revision)
    else:
        if not (seed / ".git").is_dir():
            raise VcsVerificationError("workspace", "overflow requires a standalone Git seed")
        if not any(path.iterdir()):
            await _required_stdout("workspace", "git", "worktree", "add", "--detach",
                                   str(path), revision, cwd=seed)
        else:
            await _verify_worktree(path, seed)
            await clean_repository(path)
            await _required_stdout("workspace", "git", "checkout", "--no-overwrite-ignore",
                                   "--detach", revision, cwd=path)


async def _verify_worktree(path: Path, seed: Path) -> None:
    common = await _required_stdout(
        "workspace", "git", "rev-parse", "--path-format=absolute", "--git-common-dir", cwd=path,
    )
    if Path(common) != seed / ".git" or not await worktree_registered(seed, path):
        raise VcsVerificationError("workspace", "worktree ownership does not match seed")
