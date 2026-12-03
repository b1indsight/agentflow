"""Flow-owned repository preparation and post-run VCS verification.

CodingAgent chooses and operates the repository's native VCS. This module does not choose on its
behalf or perform commits; it snapshots every available backend before the run and verifies the
backend declared by the Agent afterwards.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import signal
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from urllib.parse import urlparse

from app.domain.models import GitHubCapability, VcsKind
from app.worker.execution.credentials import git_credential_environment


class VcsVerificationError(RuntimeError):
    """A stable VCS completion-stage failure suitable for an INITIAL result."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


class PendingLocalWork(VcsVerificationError):
    """Local work that the original coding session can reconcile without moving refs."""


class UnpublishedCommit(VcsVerificationError):
    """A successful remote query did not find the expected commit on the branch."""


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
    push_token: GitHubCapability | None = field(default=None, repr=False)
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
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=environment if environment is not None else _vcs_environment(),
        start_new_session=True,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except (TimeoutError, asyncio.CancelledError) as error:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()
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


async def filesystem_operation[**P, T](
    function: Callable[P, T], *args: P.args, **kwargs: P.kwargs,
) -> T:
    """Hold the worker root lock until a filesystem thread stops, even on cancellation."""
    operation = asyncio.get_running_loop().run_in_executor(None, partial(function, *args, **kwargs))
    try:
        return await asyncio.shield(operation)
    except asyncio.CancelledError:
        while not operation.done():
            try:
                await asyncio.shield(operation)
            except asyncio.CancelledError:
                continue
        operation.result()
        raise


async def ensure_seed(
    seed: Path, repository: str, base_branch: str, remote: str, push_token: GitHubCapability | None,
) -> str:
    """Return the current remote baseline, cloning a missing seed atomically.

    Fetch into a private Git ref so seed checkouts, local branches and jj bookmarks stay
    intact. A failed refresh never returns an older cached baseline.
    """
    environment = _vcs_environment()
    environment.update(git_credential_environment(push_token))
    if seed.exists() and any(seed.iterdir()):
        await require_idle_repository(seed)
        if (seed / ".jj").exists():
            source_git = await _required_stdout(
                "bootstrap", "jj", "--ignore-working-copy", "git", "root", cwd=seed,
            )
        else:
            source_git = await _required_stdout(
                "bootstrap", "git", "rev-parse", "--absolute-git-dir", cwd=seed,
            )
        url = await _required_stdout(
            "bootstrap", "git", "--git-dir", source_git, "remote", "get-url", remote, cwd=seed,
        )
        url = _canonical_remote_url(url, seed)
        code, _, _ = await _run(
            "git", "-c", f"core.hooksPath={os.devnull}", "-c", "core.fsmonitor=false",
            "-c", "protocol.ext.allow=never", "--git-dir", source_git,
            "fetch", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance",
            "--no-write-fetch-head", "--refmap=", "--", url,
            f"+refs/heads/{base_branch}:refs/agentflow/base",
            cwd=seed, stage="bootstrap", environment=environment,
        )
        if code:
            raise VcsVerificationError("bootstrap", f"repository fetch failed with exit {code}")
        return await _required_stdout(
            "bootstrap", "git", "--git-dir", source_git, "rev-parse", "--verify",
            "refs/agentflow/base^{commit}", cwd=seed,
        )
    temporary = Path(tempfile.mkdtemp(prefix=f"{seed.name}.clone-", dir=seed.parent))
    try:
        # Clone outside any checkout. Local Git configuration must not rewrite the fixed URL.
        with tempfile.TemporaryDirectory(prefix="agentflow-clone-cwd-") as directory:
            code, _, _ = await _run(
                "git", "-c", f"core.hooksPath={os.devnull}", "-c", "core.fsmonitor=false",
                "-c", "protocol.ext.allow=never", "clone", "--no-hardlinks",
                "--branch", base_branch, "--origin", remote, "--",
                f"https://github.com/{repository}.git", str(temporary),
                cwd=Path(directory), stage="bootstrap", environment=environment,
            )
        if code:
            raise VcsVerificationError("bootstrap", f"repository clone failed with exit {code}")
        require_repository(temporary)
        revision = await _required_stdout("bootstrap", "git", "rev-parse", "HEAD", cwd=temporary)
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
        git_dir = Path(await _required_stdout(
            "workspace", "git", "rev-parse", "--absolute-git-dir", cwd=repo,
        ))
        if any((git_dir / name).exists() for name in (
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

    git_base = await _optional_stdout("git", "rev-parse", "HEAD", cwd=repo_path)
    jj = ("jj", "--ignore-working-copy") if ignore_working_copy else ("jj",)
    jj_base = await _optional_stdout(
        *jj, "log", "-r", "@", "--no-graph", "-T", "commit_id ++ \"\\n\"", cwd=repo_path
    )
    jj_ancestor = await _optional_stdout(
        *jj,
        "log",
        "-r",
        "parents(@)",
        "--no-graph",
        "-T",
        'commit_id ++ "\\n"',
        cwd=repo_path,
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


def agent_guidance(branch: str, *, remote: str = "origin") -> str:
    """Tell CodingAgent the VCS completion contract without preselecting Git or jj."""

    return (
        "Inspect the repository conventions and actual VCS metadata, then choose the repository's "
        "native Git or Jujutsu (jj) workflow yourself. Start from the current checkout, create the "
        f"exact branch or bookmark `{branch}`, make at least one new commit, and push it to "
        f"`{remote}`. Leave no uncommitted changes. In the structured "
        "result set `vcs_backend_used` to exactly `git` or `jj` for the backend you actually used."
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
    await _require_clean("git", "status", "--porcelain", "--untracked-files=all", cwd=context.repo_path)
    current_url = await _git_remote_url(context.repo_path, context.remote)
    _require_unchanged_remote(current_url, context.git_remote_url)
    remote = await _remote_sha(context.git_remote_url, context.branch, context.push_token)
    return _outcome(VcsKind.GIT, branch, commit, remote)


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
    await _require_clean("jj", "diff", "--summary", cwd=context.repo_path)
    current_url = await _jj_remote_url(context.repo_path, context.remote)
    _require_unchanged_remote(current_url, context.jj_remote_url)
    remote = await _remote_sha(context.jj_remote_url, context.branch, context.push_token)
    return _outcome(VcsKind.JJ, context.branch, commit, remote)


async def local_commit(repo_path: Path) -> str:
    """Read only the native backend's current commit, without cleanliness or remote checks."""
    if (repo_path / ".jj").exists():
        return await _required_stdout(
            "commit", "jj", "--ignore-working-copy", "log", "-r", "@", "--no-graph", "-T", "commit_id",
            cwd=repo_path,
        )
    return await _required_stdout("commit", "git", "rev-parse", "HEAD", cwd=repo_path)


async def prepare_revision_context(
    repo_path: Path, branch: str, previous_head_sha: str,
    push_token: GitHubCapability | None = None, *, explicit_retry: bool = False,
) -> VcsExecutionContext:
    """Capture the remote baseline; synchronize the checkout only on an ordinary revision.

    The previous delivery proves local work was published; it does not constrain the new remote
    history. Fetch objects without importing jj refs first, so an unsafe checkout cannot cause
    jj to move bookmarks or automatically rebase unpublished changes during a fetch/import.
    """
    if not repo_path.is_dir():
        raise VcsVerificationError("binding", "existing Flow repository is missing")
    if explicit_retry:
        require_repository(repo_path)
    else:
        await require_idle_repository(repo_path)
    context = await prepare_vcs_context(repo_path, branch, ignore_working_copy=explicit_retry)
    if context.git_base_sha is None or context.git_remote_url is None:
        raise VcsVerificationError("binding", "revision requires Git or colocated jj metadata")
    await _required_stdout("branch", "git", "check-ref-format", f"refs/heads/{branch}", cwd=repo_path)
    if context.jj_base_sha is not None:
        _require_unchanged_remote(context.jj_remote_url or "", context.git_remote_url)
        local = await _required_stdout(
            "branch", "jj", "--ignore-working-copy", "log", "-r", branch,
            "--no-graph", "-T", "commit_id", cwd=repo_path,
        )
        _require_jj_working_at(context.jj_base_sha, context.jj_ancestor_sha, local)
    else:
        local = context.git_base_sha
        await _require_git_branch(context)
    if explicit_retry:
        # The original agent owns any unfinished reconciliation. Anchor delivery to the live
        # remote tip without fetching, importing, or touching either side's refs.
        baseline = await _remote_sha(context.git_remote_url, branch, push_token)
        return replace(context, git_base_sha=baseline, push_token=push_token,
                       jj_ancestor_sha=baseline if context.jj_base_sha else None)
    fetched = await _fetch_revision(context, push_token)
    unpublished = await _required_stdout(
        "baseline", "git", "rev-list", local, "--not", previous_head_sha, fetched, "--",
        cwd=repo_path,
    )
    if unpublished:
        raise PendingLocalWork("baseline", "local branch has unpublished commits")
    # Fetch is the snapshot linearization point. Check local facts again, not remote equality.
    await revalidate_revision_context(context, local)
    if context.jj_base_sha is not None:
        current = set((await _required_stdout(
            "workspace", "git", "ls-tree", "-r", "-z", "--format=%x00%(path)", local, cwd=repo_path,
        )).split("\0"))
        target = (await _required_stdout(
            "workspace", "git", "ls-tree", "-r", "-z", "--format=%x00%(path)", fetched, cwd=repo_path,
        )).split("\0")
        _require_retained_paths(repo_path, current, target)
        await _required_stdout(
            "baseline", "git", "update-ref", f"refs/remotes/{context.remote}/{branch}", fetched,
            cwd=repo_path,
        )
        # Do not abandon rewritten history or rebase other jj changes on import.
        await _required_stdout(
            "baseline", "jj", "--ignore-working-copy", "--config",
            "git.abandon-unreachable-commits=false", "git", "import", cwd=repo_path,
        )
        await _required_stdout(
            "baseline", "jj", "bookmark", "set", "--allow-backwards", branch, "-r", fetched,
            cwd=repo_path,
        )
        await _required_stdout("baseline", "jj", "new", fetched, cwd=repo_path)
    else:
        # -B moves the branch only if checkout succeeds; unlike reset --hard, it preserves
        # unknown files, and --no-overwrite-ignore also protects retained ignored caches.
        await _required_stdout(
            "baseline", "git", "checkout", "--no-overwrite-ignore", "-B", branch, fetched,
            cwd=repo_path,
        )
    synchronized = await prepare_vcs_context(repo_path, branch)
    if (synchronized.git_base_sha != fetched or (
        synchronized.jj_base_sha is not None and synchronized.jj_ancestor_sha != fetched
    )):
        raise VcsVerificationError("baseline", "checkout does not match the fetched coding baseline")
    return replace(synchronized, push_token=push_token)


async def _fetch_revision(context: VcsExecutionContext, push_token: GitHubCapability | None) -> str:
    """Fetch the fixed URL outside repo-controlled config, then import only the fetched objects."""
    assert context.git_remote_url is not None
    environment = _vcs_environment()
    environment.update(git_credential_environment(push_token))
    with tempfile.TemporaryDirectory(prefix="agentflow-revision-fetch-") as directory:
        temporary = Path(directory)
        # Borrow local objects and refs for negotiation without inheriting local Git config.
        await _required_stdout(
            "baseline", "git", "clone", "--bare", "--shared", "--", str(context.repo_path), ".",
            cwd=temporary,
        )
        # Like ensure_seed, keep the assignment helper: this fresh repository has no
        # agent-controlled config, so _git_args() would only erase our own credentials.
        code, _, _ = await _run(
            "git", "-c", f"core.hooksPath={os.devnull}", "-c", "core.fsmonitor=false",
            "-c", "protocol.ext.allow=never", "fetch", "--no-tags", "--no-recurse-submodules",
            "--", context.git_remote_url, f"refs/heads/{context.branch}",
            cwd=temporary, stage="baseline", environment=environment,
        )
        if code:
            raise VcsVerificationError("baseline", f"source branch fetch failed with exit {code}")
        fetched = await _required_stdout(
            "baseline", "git", "rev-parse", "--verify", "FETCH_HEAD^{commit}", cwd=temporary,
        )
        await _required_stdout(
            "baseline", "git", "fetch", "--no-tags", "--no-recurse-submodules", "--refmap=",
            "--", str(temporary), fetched, cwd=context.repo_path,
        )
    return fetched


async def revalidate_revision_context(context: VcsExecutionContext, branch_sha: str) -> None:
    """Check the captured local state and branch target without fetching or moving either."""
    await require_idle_repository(context.repo_path)
    current = await prepare_vcs_context(context.repo_path, context.branch, remote=context.remote)
    if (current.git_remote_url, current.jj_remote_url) != (
        context.git_remote_url, context.jj_remote_url,
    ):
        raise VcsVerificationError("push", "remote changed after revision preparation")
    if (current.git_base_sha, current.jj_base_sha, current.jj_ancestor_sha) != (
        context.git_base_sha, context.jj_base_sha, context.jj_ancestor_sha,
    ):
        raise VcsVerificationError("baseline", "local VCS state changed after revision preparation")
    if context.jj_base_sha is not None:
        bookmark = await _required_stdout(
            "branch", "jj", "log", "-r", context.branch, "--no-graph", "-T", "commit_id",
            cwd=context.repo_path,
        )
        if bookmark != branch_sha:
            raise VcsVerificationError("branch", "jj bookmark changed after revision preparation")
    else:
        await _require_git_branch(context)


async def _require_git_branch(context: VcsExecutionContext) -> None:
    branch = await _required_stdout(
        "branch", "git", "branch", "--show-current", cwd=context.repo_path,
    )
    if branch != context.branch:
        raise VcsVerificationError("branch", "Git working copy is not on the revision branch")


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
    if backend is VcsKind.GIT:
        return await _verify_git(context, require_new=False)
    outcome = await _verify_jj(context, require_new=False)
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
        *_git_args("merge-base", "--is-ancestor", base, commit), cwd=repo_path, stage="commit"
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
        raise PendingLocalWork("workspace", "repository has uncommitted changes")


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


async def _remote_sha(
    remote: str, branch: str, push_token: GitHubCapability | None = None,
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
        raise UnpublishedCommit("push", f"remote branch {branch!r} is missing")
    if len(lines) != 1:
        raise VcsVerificationError("push", f"remote branch {branch!r} is missing or ambiguous")
    return lines[0].split(maxsplit=1)[0]


def _outcome(backend: VcsKind, branch: str, commit: str, remote: str) -> VcsOutcome:
    if commit != remote:
        raise UnpublishedCommit("push", "local commit does not match the remote branch")
    return VcsOutcome(
        backend=backend,
        branch=branch,
        commit_sha=commit,
        remote_sha=remote,
    )


async def _optional_stdout(*args: str, cwd: Path) -> str | None:
    try:
        command = _git_args(*args[1:]) if args and args[0] == "git" else args
        code, stdout, _ = await _run(*command, cwd=cwd)
    except FileNotFoundError:
        return None
    return stdout.strip() if code == 0 and stdout.strip() else None


async def _required_stdout(stage: str, *args: str, cwd: Path) -> str:
    try:
        command = _git_args(*args[1:]) if args and args[0] == "git" else args
        code, stdout, _ = await _run(*command, cwd=cwd, stage=stage)
    except FileNotFoundError as error:
        raise VcsVerificationError(stage, f"required executable is unavailable: {args[0]}") from error
    if code != 0:
        raise VcsVerificationError(stage, f"{args[0]} command failed with exit {code}")
    return stdout.strip()


def _git_args(*args: str) -> tuple[str, ...]:
    """Disable repository-controlled Git hooks, helpers, and external protocols."""

    return (
        "git",
        "-c",
        f"core.hooksPath={os.devnull}",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "credential.helper=",
        "-c",
        "protocol.ext.allow=never",
        *args,
    )
