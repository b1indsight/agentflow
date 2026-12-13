"""Native Psycopg rows and required insert/read-back invariants."""

from typing import Any

Row = dict[str, Any]
LIVE_FLOW_SQL = "f.state IN ('queued','running','review') AND f.archive_reason IS NULL"


def stored_job_kind(kind: str) -> str:
    """Read pre-unification job labels in historical views and metrics."""
    return "coding" if kind in {"revision", "answer"} else kind


def required[Record](row: Record | None) -> Record:
    """Fail fast when an insert/read-back invariant is violated."""
    if row is None:
        raise RuntimeError("database insert did not produce a readable record")
    return row
