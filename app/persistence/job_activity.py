"""Job activity identities shared by workflow writers and ledger readers."""

import re
from typing import Literal, LiteralString

type JobActivityKind = Literal["result", "review-routing", "settled"]


def job_key(job_id: int, kind: JobActivityKind) -> str:
    return f"job:{job_id}:{kind}"


def confirmation_key(job_id: int, request_id: str) -> str:
    return f"job:{job_id}:confirmation:{request_id}"


def job_keys_sql(job_id: LiteralString, kind: Literal["result", "settled"]) -> str:
    """Build both spellings for an IN predicate, leaving the indexed key column bare."""
    legacy = "workflow_result" if kind == "result" else "settled"
    return f"('job:' || ({job_id}) || ':{kind}', '{legacy}:' || ({job_id}))"


def result_prefix_sql(column: LiteralString) -> str:
    """Supply index bounds even when the Job ID comes from the same row."""
    return f"(starts_with({column},'job:') OR starts_with({column},'workflow_result:'))"


# Keep the entire request suffix, including any embedded delimiters.
_FORMATS = (
    (r"^workflow_result:([0-9]+)$", r"job:\1:result", r"^job:([0-9]+):result$", r"workflow_result:\1"),
    (r"^(review-routing|settled):([0-9]+)$", r"job:\2:\1", r"^job:([0-9]+):(review-routing|settled)$", r"\2:\1"),
    (r"^confirmation:([0-9]+):(.+)$", r"job:\1:confirmation:\2", r"^job:([0-9]+):confirmation:(.+)$", r"confirmation:\1:\2"),
)


def activity_keys(key: str) -> list[str]:
    """Return the requested spelling first, followed by its historical or current alias."""
    alias = activity_alias(key)
    return [key, alias] if alias else [key]


def activity_alias(key: str) -> str | None:
    for old, new_key, new, old_key in _FORMATS:
        if match := re.fullmatch(old, key, re.DOTALL):
            return match.expand(new_key)
        if match := re.fullmatch(new, key, re.DOTALL):
            return match.expand(old_key)
    return None


def object_key_sql(column: str, *, alternate: bool = False) -> str:
    """Use a common identity for snapshots or find the other spelling for version comparisons."""
    cases = []
    for old, new_key, new, old_key in _FORMATS:
        cases.append(f"WHEN {column} ~ '{old}' THEN regexp_replace({column}, '{old}', '{new_key}')")
        if alternate:
            cases.append(f"WHEN {column} ~ '{new}' THEN regexp_replace({column}, '{new}', '{old_key}')")
    return f"CASE {' '.join(cases)} ELSE {column} END"
