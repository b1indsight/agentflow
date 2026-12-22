"""Durable bounded scheduling and diagnostics for observations of tracked GitHub PRs."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

from app.github import FeedbackSource
from app.persistence.database import LIVE_FLOW_SQL, Repository

ReconcileSource = FeedbackSource | Literal["threads", "ci"]
# PR status checks share reconcile_checks with the feedback sources under this source name.
PR_SOURCE: Literal["pull_request"] = "pull_request"
type SyncSource = ReconcileSource | Literal["pull_request"]
CI: tuple[ReconcileSource, ...] = ("ci",)
DISCUSSIONS: tuple[ReconcileSource, ...] = ("issue_comments", "pr_comments", "reviews", "threads")
_HINT = (
    " ON CONFLICT(flow_id,source) DO UPDATE SET hint_version=reconcile_checks.hint_version+1,"
    " next_at=CASE WHEN reconcile_checks.failures=0 THEN LEAST(reconcile_checks.next_at,EXCLUDED.next_at)"
    " ELSE reconcile_checks.next_at END"
)
PR_RECONCILE_ELIGIBLE = "NOT f.history_only AND a.delivery_pr_number IS NOT NULL AND a.delivery_state<>'merged'"
_FEEDBACK_RECONCILE_ELIGIBLE = (
    f"{LIVE_FLOW_SQL}"
    " AND a.delivery_state='open' AND a.delivery_pr_number IS NOT NULL"
    " AND (s.source<>'issue_comments' OR f.issue_number IS NOT NULL)"
    " AND (s.source<>'ci' OR (f.state='review' AND a.delivery_head_sha IS NOT NULL))"
)
# Healthy active targets wait for the shared periodic registration or a hint.
# Only independent retry, continuation and terminal deadlines need a timed wakeup.
_PERIODIC = (
    f"({LIVE_FLOW_SQL} AND s.failures=0 AND s.cursor IS NULL AND s.last_success_at IS NOT NULL"
    " AND s.last_error IS DISTINCT FROM 'workflow changed during query')"
)
_CHECK_BY_SOURCE = (
    "SELECT s.*,f.current_attempt_id AS attempt_id FROM reconcile_checks s JOIN flows f ON f.id=s.flow_id"
    " WHERE s.flow_id=%s AND s.source=%s"
)
_DUE_CHECKS = (
    "SELECT s.*,a.id AS attempt_id FROM reconcile_checks s JOIN flows f ON f.id=s.flow_id"
    " JOIN attempts a ON a.id=f.current_attempt_id"
)


type SourceGroup = Literal["pull_request"] | tuple[ReconcileSource, ...]
type SyncKey = tuple[int, SyncSource]


def _scope(group: SourceGroup) -> tuple[list[str], str]:
    if group == PR_SOURCE:
        return [PR_SOURCE], PR_RECONCILE_ELIGIBLE
    return list(group), _FEEDBACK_RECONCILE_ELIGIBLE


class ReconcileState(BaseModel):
    """A PR status check: the reconcile_checks row whose source is PR_SOURCE."""

    flow_id: int
    attempt_id: int
    next_at: datetime
    last_success_at: datetime | None = None
    failures: int = 0
    last_error: str | None = None
    hint_version: int = 0


class FeedbackCheck(ReconcileState):
    source: ReconcileSource
    cursor: str | None = None
    scan_incomplete: bool = False


class ReconcileStore(Repository):
    """Use the database connection, including the caller's workflow transaction."""

    def merged_backlog(self, limit: int, after: int = 0) -> list[int]:
        """Recover persisted current merges that the ordinary PR poller intentionally excludes."""
        return [row["id"] for row in self._db.all(
            "SELECT f.id FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE f.state<>'archived' AND a.delivery_state='merged' AND a.delivery_pr_number IS NOT NULL"
            " AND a.delivery_merged_at IS NOT NULL AND length(a.delivery_merge_commit_sha)>0"
            " AND f.id>%s ORDER BY f.id LIMIT %s", (after, limit),
        )]

    def reset_attempt(self, flow_id: int) -> None:
        """A new delivery starts fresh PR/feedback observations in the resume transaction."""
        self._db.exec("DELETE FROM reconcile_checks WHERE flow_id=%s", (flow_id,))

    def _record_failure(self, flow_id: int, source: str, delay: float, reason: str) -> None:
        self._db.exec(
            "UPDATE reconcile_checks SET next_at=%s,failures=failures+1,last_error=%s"
            " WHERE flow_id=%s AND source=%s",
            (self._db.now() + timedelta(seconds=delay), reason, flow_id, source),
        )

    def discover(self, sources: SourceGroup, limit: int) -> int:
        """Discover newly tracked resources without manufacturing GitHub deliveries."""
        names, eligible = _scope(sources)
        return self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at)"
            " SELECT f.id,s.source,%s FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            f" CROSS JOIN unnest(%s::text[]) s(source) WHERE {eligible}"
            " AND NOT EXISTS (SELECT 1 FROM reconcile_checks r"
            " WHERE r.flow_id=f.id AND r.source=s.source) ORDER BY f.id,s.source"
            " LIMIT %s ON CONFLICT DO NOTHING",
            (self._db.now(), names, limit),
        )

    def start_cycle(self, sources: SourceGroup) -> None:
        """Register healthy active resources for a periodic pass, preserving retries and continuations."""
        now = self._db.now()
        self._db.exec(
            "UPDATE reconcile_checks s SET next_at=%s FROM flows f"
            f" WHERE f.id=s.flow_id AND {_PERIODIC} AND s.source=ANY(%s) AND s.next_at>%s",
            (now, _scope(sources)[0], now),
        )

    def upcoming(
        self, sources: SourceGroup, limit: int, active: list[SyncKey],
    ) -> list[ReconcileState]:
        """Include the first future deadline, excluding every currently executing key."""
        names, eligible = _scope(sources)
        return self._db.all(
            f"{_DUE_CHECKS} WHERE s.source=ANY(%s) AND {eligible}"
            f" AND (s.next_at<=%s OR NOT {_PERIODIC})"
            " AND NOT EXISTS (SELECT 1 FROM unnest(%s::bigint[],%s::text[]) busy(id,source)"
            " WHERE busy.id=s.flow_id AND busy.source=s.source)"
            " ORDER BY s.next_at,s.flow_id,s.source LIMIT %s",
            (names, self._db.now(), [k[0] for k in active], [k[1] for k in active], limit),
            model=ReconcileState if sources == PR_SOURCE else FeedbackCheck,
        )

    def feedback_seed(self, limit: int) -> None:
        self.discover(DISCUSSIONS + CI, limit)

    def feedback_due(self, limit: int, sources: tuple[ReconcileSource, ...] = DISCUSSIONS + CI) -> list[FeedbackCheck]:
        return [c for c in self.upcoming(sources, limit, []) if isinstance(c, FeedbackCheck) and c.next_at <= self._db.now()]

    def feedback_get(self, flow_id: int, source: ReconcileSource) -> FeedbackCheck | None:
        return self._db.one(_CHECK_BY_SOURCE, (flow_id, source), model=FeedbackCheck)

    def feedback_finish(
        self, check: FeedbackCheck, cursor: str | None, delay: float, diagnostic: str | None = None,
        *, complete: bool = True,
    ) -> None:
        now = self._db.now()
        self._db.exec(
            # Consume only hints covered by a first-page read. A hint arriving later
            # survives every continuation and forces a fresh pass after the last page.
            "UPDATE reconcile_checks SET cursor=%s,"
            " next_at=CASE WHEN %s AND hint_version>%s THEN %s ELSE %s END,"
            " hint_version=GREATEST(0,hint_version-%s),failures=0,"
            " last_error=CASE WHEN %s AND scan_incomplete THEN 'scan incomplete; retry full scan' ELSE %s END,"
            " last_success_at=CASE WHEN %s AND NOT scan_incomplete THEN %s ELSE last_success_at END,"
            " scan_incomplete=CASE WHEN %s THEN FALSE ELSE scan_incomplete OR %s END"
            " WHERE flow_id=%s AND source=%s",
            (cursor, cursor is None, check.hint_version if check.cursor is None else 0,
             now, now + timedelta(seconds=delay), check.hint_version if check.cursor is None else 0,
             cursor is None, diagnostic,
             cursor is None and complete, now, cursor is None, not complete,
             check.flow_id, check.source),
        )

    def feedback_failed(self, check: FeedbackCheck, delay: float, reason: str) -> None:
        self._record_failure(check.flow_id, check.source, delay, reason)

    def hint(self, flow_id: int, source: SyncSource = "pull_request") -> None:
        self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at,hint_version) VALUES(%s,%s,%s,1)" + _HINT,
            (flow_id, source, self._db.now()),
        )

    def hint_ci(self, repo: str, sha: str) -> bool:
        """A first notification may precede periodic discovery of this delivery."""
        return bool(self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at,hint_version)"
            " SELECT f.id,'ci',%s,1 FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            f" WHERE {LIVE_FLOW_SQL} AND a.delivery_state='open' AND a.delivery_pr_number IS NOT NULL"
            " AND lower(f.repo)=lower(%s) AND a.delivery_head_sha=%s ORDER BY f.id" + _HINT,
            (self._db.now(), repo, sha),
        ))

    def seed(self, limit: int) -> int:
        return self.discover(PR_SOURCE, limit)

    def due(self, limit: int) -> list[ReconcileState]:
        return [c for c in self.upcoming(PR_SOURCE, limit, []) if c.next_at <= self._db.now()]

    def get(self, flow_id: int) -> ReconcileState | None:
        return self._db.one(_CHECK_BY_SOURCE, (flow_id, PR_SOURCE), model=ReconcileState)

    def succeeded(self, flow_id: int, delay: float, diagnostic: str | None = None, *, hint_version: int) -> None:
        now = self._db.now()
        self._db.exec(
            "UPDATE reconcile_checks SET last_success_at=%s,"
            " next_at=CASE WHEN hint_version=%s THEN %s ELSE %s END,failures=0,last_error=%s"
            " WHERE flow_id=%s AND source=%s",
            (now, hint_version, now + timedelta(seconds=delay), now, diagnostic, flow_id, PR_SOURCE),
        )

    def failed(self, flow_id: int, delay: float, reason: str) -> None:
        self._record_failure(flow_id, PR_SOURCE, delay, reason)

    def defer(self, flow_id: int) -> None:
        """A stale read is neither a successful observation nor a transport failure."""
        self._db.exec(
            "UPDATE reconcile_checks SET next_at=%s,last_error='workflow changed during query'"
            " WHERE flow_id=%s AND source=%s", (self._db.now() + timedelta(seconds=5), flow_id, PR_SOURCE),
        )
