"""Git branch names accepted as the baseline of a Flow workspace."""

import re


def validate_base_branch(branch: str) -> str:
    """Validate a literal branch name used in refs/heads/<branch>."""
    if (branch in {"", "HEAD", "@"} or branch.startswith("-") or branch.endswith(".")
            or ".." in branch or "@{" in branch
            or re.search(r"[\x00-\x20\x7f~^:?*\[\\]", branch)
            or any(not part or part.startswith(".") or part.endswith(".lock") for part in branch.split("/"))):
        raise ValueError(f"invalid base_branch {branch!r}: expected a Git branch name")
    return branch


def flow_base_branch(value: str | None) -> str:
    return validate_base_branch((value or "").strip() or "main")
