"""Paging and source coverage shared by Flow and activity reads."""

import base64
from typing import Self

from pydantic import BaseModel, ConfigDict

from app.contracts.console import ConsoleFailure, SourceStatus
from app.persistence.database import Database


class Cursor(BaseModel):
    """Encode strict JSON models as URL-safe Base64 tokens."""

    model_config = ConfigDict(extra="forbid", strict=True)

    def encode(self) -> str:
        return base64.urlsafe_b64encode(self.model_dump_json().encode()).decode()

    @classmethod
    def decode(cls, token: str) -> Self:
        try:
            return cls.model_validate_json(base64.b64decode(token, altchars=b"-_", validate=True))
        except ValueError:
            raise ConsoleFailure("cursor_invalid") from None


def resolve_snapshot(
    head_version: int,
    snapshot: int | None,
    cursor_snapshot: int | None,
    *,
    pin_snapshot: bool = True,
    since: int | None = None,
) -> int:
    if cursor_snapshot is not None and pin_snapshot:
        if snapshot is not None and snapshot != cursor_snapshot:
            raise ConsoleFailure("cursor_invalid")
        snapshot = cursor_snapshot
    resolved = head_version if snapshot is None else snapshot
    if not 0 <= resolved <= head_version or (since is not None and not 0 <= since <= resolved):
        raise ConsoleFailure("snapshot_invalid")
    return resolved


def slice_page[T](rows: list[T], limit: int) -> tuple[list[T], bool]:
    """Split a ``limit + 1`` lookahead query into the visible page and ``has_more`` flag."""
    return rows[:limit], len(rows) > limit


def source_statuses(db: Database, flow_id: int) -> list[SourceStatus]:
    """Summarize all child connections without hiding coverage behind a row limit."""
    # Worker children describe historical coverage, not current connection health.
    # Keep their gaps in the status, but let the root own freshness/current errors.
    return db.all(
        "WITH grouped AS (SELECT split_part(source,':',1) AS source,"
        " CASE WHEN bool_or(status='unavailable') THEN 'unavailable'"
        " WHEN bool_or(status='syncing') THEN 'syncing'"
        " WHEN bool_or(pending) THEN 'pending'"
        " WHEN bool_or(status='partial') THEN 'partial' ELSE 'available' END AS status,"
        " coalesce(min(reason) FILTER (WHERE source='worker' AND status='unavailable'),"
        " min(reason)) AS reason,"
        " CASE WHEN split_part(source,':',1)='worker'"
        " THEN min(last_success_at) FILTER (WHERE source='worker')"
        " ELSE min(last_success_at) END AS last_success_at"
        " FROM console_sync WHERE flow_id=%s AND source NOT LIKE 'worker:job:%%' GROUP BY split_part(source,':',1))"
        " SELECT source,status,reason,last_success_at,"
        " coalesce((SELECT jsonb_agg(DISTINCT limitation) FROM console_sync child,"
        " jsonb_array_elements_text(child.limitations) limitation WHERE child.flow_id=%s"
        " AND split_part(child.source,':',1)=grouped.source),'[]') AS limitations"
        " FROM grouped ORDER BY source",
        (flow_id, flow_id), model=SourceStatus,
    )


def worker_coverage(
    sources: list[SourceStatus], *, pending: bool, error: str | None, truncated: bool = False
) -> list[SourceStatus]:
    """Merge current job coverage without hiding gaps in earlier worker sources."""
    worker = next((s.model_copy() for s in sources if s.source == "worker"), None)
    if worker is None:
        worker = SourceStatus(source="worker", status="available")
    if worker.reason == "no_session":
        worker.status = "available"
        worker.reason = None
    if error or truncated:
        worker.status = "partial"
        worker.reason = error or worker.reason
        if truncated:
            worker.limitations = sorted({*worker.limitations, "worker_source_truncated"})
    elif pending and worker.status == "available":
        worker.status = "pending"
    return [s for s in sources if s.source != "worker"] + [worker]
