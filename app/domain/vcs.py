"""Commit identity shared by wire contracts and repository workspaces."""

from typing import Annotated

from pydantic import Field, TypeAdapter, ValidationError

CommitSha = Annotated[str, Field(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")]
_COMMIT_SHA = TypeAdapter(CommitSha)


def is_commit_sha(value: object, *, expected: str | None = None) -> bool:
    """Apply the same commit type outside models, optionally requiring an exact pin."""
    try:
        sha = _COMMIT_SHA.validate_python(value, strict=True)
    except ValidationError:
        return False
    return expected is None or sha == expected
