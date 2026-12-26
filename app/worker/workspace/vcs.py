"""Flow-owned VCS context capture, post-run outcome verification, and conflict probing.

CodingAgent chooses and operates the repository's native VCS. This module does not choose on its
behalf or perform commits; it snapshots every available backend before the run and verifies the
backend declared by the Agent afterwards.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Literal

from app.domain.models import PushCapability, VcsKind
from app.worker.errors import VcsVerificationError
from app.worker.workspace import vcs_cmd
from app.worker.workspace.credentials import git_credential_environment, redact_agent_text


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


async def _optional_stdout(*args: str, cwd: Path) -> str | None:
    try:
        command = vcs_cmd.git_args(*args[1:]) if args and args[0] == "git" else args
        code, stdout, _ = await vcs_cmd.run_vcs(*command, cwd=cwd)
    except FileNotFoundError:
        return None
    return stdout.strip() if code == 0 and stdout.strip() else None


async def prepare_vcs_context(
    repo_path: Path, branch: str, *, remote: str = "origin", ignore_working_copy: bool = False,
) -> VcsExecutionContext:
    """Snapshot candidate backend revisions without selecting a backend for CodingAgent."""
    # Both CLIs search parent directories, which may belong to a different repository.
    vcs_cmd.require_repository(repo_path)
    git_base = jj_base = jj_ancestor = None
    if (repo_path / ".git").exists():
        git_base = await _optional_stdout("git", "rev-parse", "HEAD", cwd=repo_path)
    if (repo_path / ".jj").is_dir():
        jj_base = await _optional_stdout(
            *vcs_cmd.jj_log_args("@", ignore_working_copy=ignore_working_copy), cwd=repo_path,
        )
        jj_ancestor = await _optional_stdout(
            *vcs_cmd.jj_log_args("parents(@)", ignore_working_copy=ignore_working_copy), cwd=repo_path,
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


async def _verify_backend(
    context: VcsExecutionContext,
    declared_backend: VcsKind,
    *,
    remote_shas: dict[tuple[str, str], str] | None = None,
) -> VcsOutcome:
    if declared_backend is VcsKind.GIT:
        return await _verify_git(context, remote_shas=remote_shas)
    if declared_backend is VcsKind.JJ:
        return await _verify_jj(context, remote_shas=remote_shas)
    raise VcsVerificationError("discovery", f"unsupported VCS backend: {declared_backend}")


async def verify_vcs_outcome(
    context: VcsExecutionContext, declared_backend: VcsKind,
) -> VcsOutcome:
    """Verify branch, new commit, cleanliness, and the remote ref for the declared backend."""
    return await _verify_backend(context, declared_backend)


async def verify_pushed_outcome(context: VcsExecutionContext) -> VcsOutcome:
    """Discover and verify the pushed backend before a delivery side effect."""
    outcomes: list[VcsOutcome] = []
    errors: list[str] = []
    # Reuse the remote SHA within one call so colocated jj+git repos avoid duplicate ls-remote calls.
    remote_shas: dict[tuple[str, str], str] = {}
    for backend in (VcsKind.GIT, VcsKind.JJ):
        try:
            outcomes.append(await _verify_backend(context, backend, remote_shas=remote_shas))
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
    remote_shas: dict[tuple[str, str], str] | None = None,
) -> VcsOutcome:
    await vcs_cmd.require_clean(*clean_cmd, cwd=context.repo_path)
    _require_unchanged_remote(await remote_url(context.repo_path, context.remote), expected_url)
    cache_key = (expected_url, context.branch)
    if remote_shas is not None and cache_key in remote_shas:
        remote = remote_shas[cache_key]
    else:
        remote = await _remote_sha(expected_url, context.branch, context.push_token)
        if remote_shas is not None:
            remote_shas[cache_key] = remote
    if commit != remote:
        raise VcsVerificationError("push", "local commit does not match the remote branch")
    return VcsOutcome(backend=backend, branch=branch, commit_sha=commit, remote_sha=remote)


async def _verify_git(
    context: VcsExecutionContext,
    *,
    remote_shas: dict[tuple[str, str], str] | None = None,
) -> VcsOutcome:
    if context.git_base_sha is None or context.git_remote_url is None:
        raise VcsVerificationError("discovery", "Agent declared git but git metadata is unavailable")
    branch = await vcs_cmd.vcs_stdout(
        "branch", "git", "branch", "--show-current", cwd=context.repo_path,
    )
    if branch != context.branch:
        raise VcsVerificationError(
            "branch", f"git branch is {branch or '(detached)'}, expected {context.branch}",
        )
    commit = await vcs_cmd.vcs_stdout("commit", "git", "rev-parse", "HEAD", cwd=context.repo_path)
    if context.require_new_commit or commit != context.git_base_sha:
        await _require_git_descendant(context.repo_path, context.git_base_sha, commit)
    return await _finalize_verification(
        context, VcsKind.GIT, branch=branch, commit=commit, expected_url=context.git_remote_url,
        clean_cmd=("git", "status", "--porcelain", "--untracked-files=all"),
        remote_url=_git_remote_url, remote_shas=remote_shas,
    )


async def _verify_jj(
    context: VcsExecutionContext,
    *,
    remote_shas: dict[tuple[str, str], str] | None = None,
) -> VcsOutcome:
    if (
        context.jj_base_sha is None
        or context.jj_ancestor_sha is None
        or context.jj_remote_url is None
    ):
        raise VcsVerificationError("discovery", "Agent declared jj but jj metadata is unavailable")
    commit = await vcs_cmd.jj_log("commit", context.branch, cwd=context.repo_path)
    if context.require_new_commit and commit == context.jj_base_sha:
        raise VcsVerificationError("commit", "target branch has no new commit")
    ancestor = await vcs_cmd.jj_log(
        "commit", f"{context.jj_ancestor_sha} & ancestors({commit})", cwd=context.repo_path,
    )
    if ancestor != context.jj_ancestor_sha:
        raise VcsVerificationError("commit", "target commit does not descend from the captured base")
    return await _finalize_verification(
        context, VcsKind.JJ, branch=context.branch, commit=commit, expected_url=context.jj_remote_url,
        clean_cmd=("jj", "diff", "--summary"), remote_url=_jj_remote_url, remote_shas=remote_shas,
    )


async def local_commit(repo_path: Path, *, stage: str = "commit") -> str:
    """Read only the native backend's current commit, without cleanliness or remote checks."""
    if (repo_path / ".jj").exists():
        return await vcs_cmd.jj_log(stage, "@", "commit_id", cwd=repo_path, ignore_working_copy=True)
    return await vcs_cmd.vcs_stdout(stage, "git", "rev-parse", "HEAD", cwd=repo_path)


async def prepare_pr_context(
    repo_path: Path, branch: str, push_token: PushCapability | None = None, *, remote: str = "origin",
) -> VcsExecutionContext:
    """Observe the remote delivery baseline without changing the agent's checkout."""
    context = await prepare_vcs_context(repo_path, branch, remote=remote, ignore_working_copy=True)
    if context.git_remote_url is None:
        raise VcsVerificationError("binding", "PR updates require Git or colocated jj metadata")
    await vcs_cmd.vcs_stdout("branch", "git", "check-ref-format", f"refs/heads/{branch}", cwd=repo_path)
    if context.jj_base_sha is not None:
        _require_unchanged_remote(context.jj_remote_url or "", context.git_remote_url)
    baseline = await _remote_sha(context.git_remote_url, branch, push_token)
    return replace(
        context, git_base_sha=baseline, push_token=push_token, require_new_commit=False,
        jj_ancestor_sha=baseline if context.jj_base_sha else None,
    )


async def verify_revision_outcome(
    context: VcsExecutionContext, backend: VcsKind,
) -> VcsOutcome:
    """Verify a revision's descendant or explicit no-op without demanding a new commit."""
    outcome = await verify_vcs_outcome(replace(context, require_new_commit=False), backend)
    if backend is VcsKind.GIT:
        return outcome
    working = await vcs_cmd.jj_log("branch", "@", "commit_id", cwd=context.repo_path)
    parents = await vcs_cmd.jj_log("branch", "parents(@)", cwd=context.repo_path)
    if working != outcome.commit_sha and parents != outcome.commit_sha:
        raise VcsVerificationError("branch", "jj working copy is not at the delivered bookmark")
    return outcome


async def _require_git_descendant(repo_path: Path, base: str, commit: str) -> None:
    if commit == base:
        raise VcsVerificationError("commit", "target branch has no new commit")
    code, _, _ = await vcs_cmd.run_vcs(
        *vcs_cmd.git_args("merge-base", "--is-ancestor", base, commit), cwd=repo_path, stage="commit",
    )
    if code == 1:
        raise VcsVerificationError("commit", "target commit does not descend from the captured base")
    if code != 0:
        raise VcsVerificationError("commit", f"git ancestry query failed with exit {code}")


async def _jj_remote_url(repo_path: Path, remote: str) -> str:
    remotes = await vcs_cmd.vcs_stdout(
        "push", "jj", "--ignore-working-copy", "git", "remote", "list", cwd=repo_path,
    )
    for line in remotes.splitlines():
        name, separator, url = line.partition(" ")
        if name == remote and separator and url.strip():
            return vcs_cmd.canonical_remote_url(url.strip(), repo_path)
    raise VcsVerificationError("push", f"jj remote {remote!r} is not configured")


async def _git_remote_url(repo_path: Path, remote: str) -> str:
    url = await vcs_cmd.vcs_stdout(
        "push", "git", "remote", "get-url", "--push", remote, cwd=repo_path,
    )
    return vcs_cmd.canonical_remote_url(url, repo_path)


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
        # Borrow the verified checkout's objects without importing its configuration or refs.
        objects: Path | None = None
        if (context.repo_path / ".git").exists():
            objects = Path(await vcs_cmd.vcs_stdout(
                "merge", "git", "rev-parse", "--path-format=absolute", "--git-path", "objects",
                cwd=context.repo_path,
            ))
        fmt: Literal["sha1", "sha256"] = "sha256" if len(head) == 64 else "sha1"
        async with vcs_cmd.isolated_bare_repo(
            stage="merge", object_format=fmt, prefix="agentflow-merge-", alternate_objects=objects,
        ) as (repo, env):
            await vcs_cmd.vcs_stdout("merge", "git", "check-ref-format", f"refs/heads/{base_branch}", cwd=repo)
            fetch_env = env | git_credential_environment(context.push_token)
            code, _, _ = await vcs_cmd.run_vcs(
                *vcs_cmd.git_args(allow_credentials=True),
                "fetch", "--no-tags", "--no-recurse-submodules", "--", remote,
                f"refs/heads/{base_branch}:refs/heads/target", head,
                cwd=repo, environment=fetch_env, stage="merge",
            )
            if code:
                return None
            base = await vcs_cmd.vcs_stdout(
                "merge", "git", "rev-parse", "refs/heads/target", cwd=repo, environment=env,
            )
            env["GIT_ATTR_SOURCE"] = base
            env["LC_ALL"] = "C"
            code, output, _ = await vcs_cmd.run_vcs(
                *vcs_cmd.git_args("merge-tree", "--write-tree", "--messages", "--name-only", "-z", base, head),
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
        environment = vcs_cmd.vcs_environment()
        environment.update(git_credential_environment(push_token))
        code, output, _ = await vcs_cmd.run_vcs(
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


async def head_snapshot(
    workspace: Path, *, check_git: bool = True, check_jj: bool = True,
) -> tuple[str | None, str | None]:
    """Capture selected local revisions before or after a read-only ASK."""
    git_head = (
        await vcs_cmd.vcs_stdout("ask", "git", "rev-parse", "--verify", "HEAD", cwd=workspace)
        if check_git and (workspace / ".git").exists() else None
    )
    jj_head = (
        await vcs_cmd.jj_log("ask", "@", "commit_id", cwd=workspace)
        if check_jj and (workspace / ".jj").exists() else None
    )
    return git_head, jj_head
