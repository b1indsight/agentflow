"""Durable bounded scheduling and diagnostics for observations of tracked GitHub PRs."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

from app.github import FeedbackSource
from app.persistence.records import LIVE_FLOW_SQL
from app.persistence.repository import Repository

ReconcileSource = FeedbackSource | Literal["threads", "ci"]
# PR status checks share reconcile_checks with the feedback sources under this source name.
PR_SOURCE = "pull_request"
PR_RECONCILE_ELIGIBLE = "NOT f.history_only AND a.delivery_pr_number IS NOT NULL AND a.delivery_state<>'merged'"
_FEEDBACK_RECONCILE_ELIGIBLE = (
    f"{LIVE_FLOW_SQL}"
    " AND a.delivery_state='open' AND a.delivery_pr_number IS NOT NULL"
    " AND (s.source<>'issue_comments' OR f.issue_number IS NOT NULL)"
    " AND (s.source<>'ci' OR (f.state='review' AND a.delivery_head_sha IS NOT NULL))"
)
_CHECK_BY_SOURCE = (
    "SELECT s.*,f.current_attempt_id AS attempt_id FROM reconcile_checks s JOIN flows f ON f.id=s.flow_id"
    " WHERE s.flow_id=%s AND s.source=%s"
)
_DUE_CHECKS = (
    "SELECT s.*,a.id AS attempt_id FROM reconcile_checks s JOIN flows f ON f.id=s.flow_id"
    " JOIN attempts a ON a.id=f.current_attempt_id"
)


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

    def merged_backlog(self, limit: int) -> list[int]:
        """Recover persisted current merges that the ordinary PR poller intentionally excludes."""
        return [row["id"] for row in self._db.all(
            "SELECT f.id FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE f.state<>'archived' AND a.delivery_state='merged' AND a.delivery_pr_number IS NOT NULL"
            " AND a.delivery_merged_at IS NOT NULL AND length(a.delivery_merge_commit_sha)>0"
            " ORDER BY f.id LIMIT %s", (limit,),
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

    def feedback_seed(self, limit: int) -> None:
        self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at)"
            " SELECT f.id,s.source,%s FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " CROSS JOIN (VALUES ('issue_comments'),('pr_comments'),('reviews'),('threads'),('ci')) s(source)"
            f" WHERE {_FEEDBACK_RECONCILE_ELIGIBLE}"
            " AND NOT EXISTS (SELECT 1 FROM reconcile_checks r"
            " WHERE r.flow_id=f.id AND r.source=s.source) ORDER BY f.id,s.source"
            " LIMIT %s ON CONFLICT DO NOTHING",
            (self._db.now(), limit),
        )

    def feedback_due(self, limit: int) -> list[FeedbackCheck]:
        return self._db.all(
            f"{_DUE_CHECKS} WHERE s.next_at<=%s AND s.source<>%s AND {_FEEDBACK_RECONCILE_ELIGIBLE}"
            " ORDER BY s.next_at,s.flow_id,s.source LIMIT %s",
            (self._db.now(), PR_SOURCE, limit), model=FeedbackCheck,
        )

    def feedback_get(self, flow_id: int, source: ReconcileSource) -> FeedbackCheck | None:
        return self._db.one(_CHECK_BY_SOURCE, (flow_id, source), model=FeedbackCheck)

    def feedback_finish(
        self, check: FeedbackCheck, cursor: str | None, delay: float, diagnostic: str | None = None,
        *, complete: bool = True,
    ) -> None:
        now = self._db.now()
        self._db.exec(
            "UPDATE reconcile_checks SET cursor=%s,next_at=%s,failures=0,"
            " last_error=CASE WHEN %s AND scan_incomplete THEN 'scan incomplete; retry full scan' ELSE %s END,"
            " last_success_at=CASE WHEN %s AND NOT scan_incomplete THEN %s ELSE last_success_at END,"
            " scan_incomplete=CASE WHEN %s THEN FALSE ELSE scan_incomplete OR %s END"
            " WHERE flow_id=%s AND source=%s",
            (cursor, now + timedelta(seconds=delay), cursor is None, diagnostic,
             cursor is None and complete, now, cursor is None, not complete,
             check.flow_id, check.source),
        )

    def feedback_failed(self, check: FeedbackCheck, delay: float, reason: str) -> None:
        self._record_failure(check.flow_id, check.source, delay, reason)

    def hint(self, flow_id: int) -> None:
        """Wake a healthy numbered check without bypassing a persisted failure deadline."""
        self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at,hint_version) VALUES(%s,%s,%s,1)"
            " ON CONFLICT(flow_id,source) DO UPDATE SET hint_version=reconcile_checks.hint_version+1,"
            " next_at=CASE WHEN reconcile_checks.failures=0"
            " THEN LEAST(reconcile_checks.next_at,EXCLUDED.next_at)"
            " ELSE reconcile_checks.next_at END", (flow_id, PR_SOURCE, self._db.now()),
        )

    def hint_ci(self, repo: str, sha: str) -> None:
        """Expedite a healthy CI scan. The scan verifies the live PR before scheduling work."""
        self._db.exec(
            "UPDATE reconcile_checks s SET next_at=least(s.next_at,%s)"
            " FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE s.flow_id=f.id AND s.source='ci' AND s.failures=0"
            " AND lower(f.repo)=lower(%s) AND a.delivery_head_sha=%s",
            (self._db.now(), repo, sha),
        )

    def seed(self, limit: int) -> None:
        """Incrementally register existing tracked PRs; never infer new Flows from GitHub."""
        self._db.exec(
            "INSERT INTO reconcile_checks(flow_id,source,next_at)"
            " SELECT f.id,%s,%s FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            f" WHERE {PR_RECONCILE_ELIGIBLE}"
            " AND NOT EXISTS (SELECT 1 FROM reconcile_checks r WHERE r.flow_id=f.id AND r.source=%s)"
            " ORDER BY f.id LIMIT %s ON CONFLICT DO NOTHING",
            (PR_SOURCE, self._db.now(), PR_SOURCE, limit),
        )

    def due(self, limit: int) -> list[ReconcileState]:
        return self._db.all(
            f"{_DUE_CHECKS} WHERE s.source=%s AND s.next_at<=%s AND {PR_RECONCILE_ELIGIBLE}"
            " ORDER BY s.next_at,s.flow_id LIMIT %s",
            (PR_SOURCE, self._db.now(), limit), model=ReconcileState,
        )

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
