"""Git branch names and Flow naming rules shared across control and worker boundaries."""

import re

# Codex accepts the slug shape, but reserved prefixes/suffixes require explicit validation.
BRANCH_SLUG_SHAPE = r"[a-z][a-z0-9]*/[a-z0-9]+(?:-[a-z0-9]+)*"
BRANCH_SLUG_PATTERN = r"(?!(?:flow|heads)/)(?!.*-attempt(?:-[0-9]+)?$)" + BRANCH_SLUG_SHAPE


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


def is_valid_flow_title(title: object) -> bool:
    return isinstance(title, str) and bool(title.strip()) and len(title) <= 256 and title.isprintable()


def is_valid_branch_slug(branch_slug: object) -> bool:
    return (
        isinstance(branch_slug, str)
        and 3 <= len(branch_slug) <= 48
        and re.fullmatch(BRANCH_SLUG_PATTERN, branch_slug) is not None
    )


def reopened_branch(stem: str, attempt_id: int) -> str:
    """Keep the execution suffix even when a previous or generated branch fills the length limit."""
    suffix = f"-attempt-{attempt_id}"
    prefix = stem[:48 - len(suffix)].rstrip("-/.")
    return f"{prefix}{suffix}"
