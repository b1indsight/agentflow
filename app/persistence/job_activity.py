"""Job activity identities shared by workflow writers and ledger readers."""

import re
from typing import Literal

type JobActivityKind = Literal["result", "review-routing", "settled"]


def job_key(job_id: int, kind: JobActivityKind) -> str:
    return f"job:{job_id}:{kind}"


def confirmation_key(job_id: int, request_id: str) -> str:
    return f"job:{job_id}:confirmation:{request_id}"


# Keep the entire request suffix, including any embedded delimiters.
_FORMATS = (
    (r"^workflow_result:([0-9]+)$", r"job:\1:result", r"^job:([0-9]+):result$", r"workflow_result:\1"),
    (r"^(review-routing|settled):([0-9]+)$", r"job:\2:\1", r"^job:([0-9]+):(review-routing|settled)$", r"\2:\1"),
    (r"^confirmation:([0-9]+):(.+)$", r"job:\1:confirmation:\2", r"^job:([0-9]+):confirmation:(.+)$", r"confirmation:\1:\2"),
)


def activity_keys(key: str) -> list[str]:
    """Return the requested spelling first, followed by its historical or current alias."""
    for old, new_key, new, old_key in _FORMATS:
        if match := re.fullmatch(old, key, re.DOTALL):
            return [key, match.expand(new_key)]
        if match := re.fullmatch(new, key, re.DOTALL):
            return [key, match.expand(old_key)]
    return [key]


def object_key_sql(column: str, *, alternate: bool = False) -> str:
    """Use a common identity for snapshots or find the other spelling for version comparisons."""
    cases = []
    for old, new_key, new, old_key in _FORMATS:
        cases.append(f"WHEN {column} ~ '{old}' THEN regexp_replace({column}, '{old}', '{new_key}')")
        if alternate:
            cases.append(f"WHEN {column} ~ '{new}' THEN regexp_replace({column}, '{new}', '{old_key}')")
    return f"CASE {' '.join(cases)} ELSE {column} END"
