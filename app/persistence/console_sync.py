"""Durable bounded source claims, retries and checkpoints for the console archive."""

import hashlib
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from app.contracts.console import ConsoleFailure
from app.contracts.conversation import HistoryItem, SessionHistory
from app.github.console import ConsoleObservation, Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import LIVE_FLOW_SQL, Database, Repository, Row
from app.persistence.history_archive import HistoryWriteError, HistoryWriter, read_history_body

_WORKER_AVAILABILITY = ("no_worker", "no_session", "not_found", "unsupported")


def _enqueue_sources(tx: Database, flow_id: int, sources: Sequence[str], now: datetime) -> None:
    for source in sources:
        tx.exec(
            "INSERT INTO console_sync(flow_id,source) VALUES(%s,%s) ON CONFLICT(flow_id,source)"
            " DO UPDATE SET dirty=console_sync.pending,pending=TRUE,cursor=CASE WHEN console_sync.pending THEN console_sync.cursor ELSE NULL END,"
            " next_at=CASE WHEN console_sync.pending THEN console_sync.next_at ELSE %s END,"
            " status=CASE WHEN console_sync.pending THEN console_sync.status ELSE 'pending' END",
            (flow_id, source, now),
        )


class SyncClaim(BaseModel):
    """Pre-I/O ownership fence; worker records still resolve their own historical Attempts."""

    flow_id: int
    attempt_id: int = Field(strict=True, gt=0)
    source: str
    cursor: str | None
    claim_token: str
    failures: int
    repo: str
    issue_number: int | None
    pr_number: int | None
    installation_id: int | None
    created_at: datetime
    activity_version: int


def _worker_progress(tx: Database, flow_id: int, attempt_id: int, legacy: str | None = None) -> Row | None:
    source = f"worker:{attempt_id}"
    previous = tx.one(
        "SELECT reason,worker_scan_clean,cursor FROM console_sync"
        " WHERE flow_id=%s AND source=%s FOR UPDATE", (flow_id, source),
    )
    if previous is None:
        # Startup migration may precede the first Worker query after upgrade.
        if legacy is None:
            legacy = tx.scalar(
                "SELECT %s || ':' || (metadata->>'session_generation') || ':' || (metadata->>'session_id')"
                " FROM console_activity WHERE flow_id=%s AND attempt_id=%s AND source='worker'"
                " ORDER BY version DESC LIMIT 1", (source, flow_id, attempt_id),
            )
        if legacy:
            previous = tx.one(
                "UPDATE console_sync SET source=%s WHERE flow_id=%s AND source=%s"
                " RETURNING reason,worker_scan_clean,cursor", (source, flow_id, legacy),
            )
    if (not previous or previous["cursor"] in (None, "0")) and tx.exists(
        "SELECT 1 FROM console_activity WHERE flow_id=%s AND attempt_id=%s"
        " AND source='worker' AND metadata ? '_history'", (flow_id, attempt_id),
    ):
        # An absent checkpoint must never cause a published file to be truncated.
        raise HistoryWriteError
    return previous


class ConsoleSyncStore(Repository):
    """A source page and its checkpoint commit together; a crashed claim can be reclaimed."""

    def legacy_attempts(self) -> list[tuple[int, int]]:
        """Unassigned legacy rows have no safe archive destination."""
        return [
            (row["flow_id"], row["attempt_id"]) for row in self._db.all(
                "SELECT DISTINCT flow_id,attempt_id FROM console_activity WHERE source='worker'"
                " AND attempt_id IS NOT NULL AND NOT metadata ? '_history' ORDER BY flow_id,attempt_id"
            )
        ]

    def migrate_attempt(self, root: Path, flow_id: int, attempt_id: int) -> None:
        """Move existing Worker versions without changing their keys, versions or snapshot order."""
        source = f"worker:{attempt_id}"
        with self._db.transaction() as tx:
            tx.one("SELECT flow_id FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow_id,))
            previous = _worker_progress(tx, flow_id, attempt_id)
            checkpoint = previous["cursor"] if previous else None
            writer = HistoryWriter(root, flow_id, attempt_id, checkpoint)
            refs = writer.existing()
            version = 0
            while rows := tx.all(
                "SELECT version,body,metadata,kind,author,occurred_at,title FROM console_activity"
                " WHERE flow_id=%s AND attempt_id=%s AND source='worker' AND NOT metadata ? '_history'"
                " AND version>%s ORDER BY version LIMIT 50", (flow_id, attempt_id, version),
            ):
                for row in rows:
                    version = row["version"]
                    meta = row["metadata"]
                    local_id = str(meta.get("record_id") or f"legacy:{version}").removeprefix(
                        f"{meta.get('session_id')}:"
                    )
                    ref = refs.get((local_id, hashlib.sha256(row["body"].encode()).hexdigest()))
                    if ref is None:
                        # Earlier databases may have only the tool preview. Preserve it as truncated.
                        record = HistoryItem.model_validate({
                            "id": local_id, "timestamp": row["occurred_at"].isoformat(),
                            "role": row["author"], "kind": row["kind"], "call_id": meta.get("call_id"),
                            "content": {"text": row["body"], "name": row["title"] if row["kind"] != "message" else None},
                            "truncated": bool(meta.get("source_truncated") or meta.get("summary_truncated")),
                        })
                        ref = writer.add(record)
                    row["ref"] = ref
                checkpoint = writer.flush()
                for row in rows:
                    ref = row["ref"]
                    try:
                        read_history_body(root, flow_id, {
                            "source": "worker", "attempt_id": attempt_id, "metadata": {"_history": ref},
                        })
                    except ConsoleFailure as exc:
                        raise HistoryWriteError from exc
                    tx.exec(
                        "UPDATE console_activity SET body='',metadata=metadata || %s"
                        " WHERE flow_id=%s AND version=%s", (Jsonb({"_history": ref}), flow_id, row["version"]),
                    )
                writer = HistoryWriter(root, flow_id, attempt_id, checkpoint)
            tx.exec(
                "INSERT INTO console_sync(flow_id,source,pending,status,cursor) VALUES(%s,%s,FALSE,'available',%s)"
                " ON CONFLICT(flow_id,source) DO UPDATE SET cursor=excluded.cursor", (flow_id, source, checkpoint),
            )

    def boundary(self, flow_id: int) -> int:
        return self._db.scalar("SELECT activity_version FROM console_flows WHERE flow_id=%s", (flow_id,))

    def publish_remote(
        self, flow_id: int, attempt_id: int, pr_number: int | None, boundary: int, items: list[Observation],
    ) -> None:
        """Called in the publication transaction after checking the delivery or claim."""
        if not items:
            return
        self._db.one("SELECT flow_id FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow_id,))
        changed = {row["key"] for row in self._db.all(
            "SELECT key FROM console_activity WHERE flow_id=%s AND version>%s AND key=ANY(%s)",
            (flow_id, boundary, [item.key for item in items]),
        )}
        archive = ActivityStore(self._db)
        for item in items:
            if item.key in changed:
                continue
            owned = pr_number is not None and item.source.startswith(
                ("pr.", "inline.reactions:", "review.reactions:")
            ) and item.kind not in {"commit", "check", "status"}
            archive.append(flow_id, item.model_copy(update={"attempt_id": attempt_id if owned else None}))

    def refresh_issues(self) -> None:
        """Collect current Issue content and labels without granting a label actor or clearing backoff."""
        self._db.exec(
            "INSERT INTO console_sync(flow_id,source,next_at)"
            " SELECT f.id,'issue.description',%s FROM flows f"
            f" WHERE {LIVE_FLOW_SQL} AND f.issue_number IS NOT NULL AND f.installation_id IS NOT NULL"
            " ORDER BY f.id ON CONFLICT(flow_id,source) DO UPDATE"
            " SET pending=TRUE,status='pending',next_at=excluded.next_at,cursor=NULL"
            " WHERE NOT console_sync.pending AND console_sync.failures=0", (self._db.now(),),
        )

    def reset_attempt(self, flow_id: int) -> None:
        """Retire old remote claims, preserving append-only activity and worker coverage."""
        with self._db.connection() as connection:
            # Match finish(): publication before source bookkeeping.
            connection.execute(
                "SELECT flow_id FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow_id,)
            )
            connection.execute(
                "DELETE FROM console_sync WHERE flow_id=%s"
                " AND source<>'worker' AND source NOT LIKE 'worker:%%'", (flow_id,),
            )

    def claim(self, worker_flow: int | None = None) -> SyncClaim | None:
        """On-demand sync shares the background publication lease and incremental cursor."""
        with self._db.transaction() as tx:
            now = tx.now()
            if worker_flow is not None:
                tx.exec(
                    "UPDATE console_sync SET pending=TRUE,next_at=%s,dirty=FALSE"
                    " WHERE flow_id=%s AND source='worker'"
                    " AND (claim_until IS NULL OR claim_until<%s)", (now, worker_flow, now),
                )
            row = tx.one(
                "SELECT s.flow_id,s.source,CASE WHEN s.source='worker' AND s.limitations ?| %s"
                " THEN NULL ELSE s.cursor END AS cursor,s.failures,f.repo,f.issue_number,"
                "a.id AS attempt_id,a.delivery_pr_number AS pr_number,f.installation_id,f.created_at,c.activity_version"
                " FROM console_sync s JOIN flows f ON f.id=s.flow_id JOIN console_flows c ON c.flow_id=f.id"
                " JOIN attempts a ON a.id=f.current_attempt_id"
                " WHERE NOT f.history_only AND s.pending AND s.next_at<=%s"
                " AND (%s::bigint IS NULL OR (s.flow_id=%s AND s.source='worker'))"
                " AND (s.source='worker' OR NOT EXISTS (SELECT 1 FROM console_installation_backoff b"
                " WHERE b.installation_id=f.installation_id AND b.until_at>%s))"
                " AND (s.claim_until IS NULL OR s.claim_until<%s) ORDER BY s.next_at,s.flow_id,s.source"
                " LIMIT 1 FOR UPDATE OF s SKIP LOCKED",
                (list(_WORKER_AVAILABILITY), now, worker_flow, worker_flow, now, now),
            )
            if row is None:
                return None
            token = uuid4().hex
            tx.exec(
                "UPDATE console_sync SET claim_token=%s,claim_until=%s,status='syncing'"
                " WHERE flow_id=%s AND source=%s",
                (token, now + timedelta(seconds=60), row["flow_id"], row["source"]),
            )
        return SyncClaim(**row, claim_token=token)

    def sync_status(self, flow_id: int) -> Row | None:
        return self._db.one(
            "SELECT pending,reason,status FROM console_sync WHERE flow_id=%s AND source='worker'", (flow_id,),
        )

    def remote_read_allowed(self, claim: SyncClaim) -> bool:
        """A queued page can lose its claim or PR while waiting for an I/O slot."""
        return self._db.exists(
            "SELECT 1 FROM console_sync s JOIN flows f ON f.id=s.flow_id"
            " JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE s.flow_id=%s AND s.source=%s AND s.claim_token=%s AND s.pending"
            " AND NOT f.history_only AND a.id=%s AND a.delivery_pr_number IS NOT DISTINCT FROM %s",
            (claim.flow_id, claim.source, claim.claim_token, claim.attempt_id, claim.pr_number),
        )

    @staticmethod
    def _owns_publication(tx: Database, claim: SyncClaim) -> bool:
        """Lock publication before source rows; worker pages span historical Attempts."""
        row = tx.one("SELECT facts FROM console_flows WHERE flow_id=%s FOR UPDATE", (claim.flow_id,))
        return row is not None and not row["facts"]["history_only"] and (claim.source == "worker" or (
            row["facts"]["current_attempt_id"] == claim.attempt_id
            and row["facts"]["pr_number"] == claim.pr_number
        ))

    def retire_commit_ci(self, claim: SyncClaim) -> None:
        """Replace pre-upgrade per-SHA queue work with one read of the PR head."""
        family = claim.source.partition(":")[0]
        with self._db.transaction() as tx:
            if not self._owns_publication(tx, claim):
                return
            retired = tx.exec(
                "DELETE FROM console_sync WHERE flow_id=%s AND source LIKE %s",
                (claim.flow_id, f"{family}:%"),
            )
            if retired and claim.pr_number is not None:
                _enqueue_sources(tx, claim.flow_id, (f"pr.{family.removeprefix('commit.')}",), tx.now())

    def finish(
        self,
        claim: SyncClaim,
        items: list[Observation],
        *,
        cursor: str | None,
        more: bool,
        limitations: list[str],
        unavailable_reason: str | None = None,
        sessions: Sequence[SessionHistory] = (),
        history_root: Path | None = None,
        records: Sequence[HistoryItem] = (),
        children: tuple[str, ...] | list[str] = (),
    ) -> bool:
        """Publish a claimed page atomically, rejecting retired remote ownership before any writes."""
        with self._db.transaction() as tx:
            if not self._owns_publication(tx, claim):
                return False
            source = tx.one(
                "SELECT dirty,limitations FROM console_sync WHERE flow_id=%s AND source=%s"
                " AND claim_token=%s FOR UPDATE",
                (claim.flow_id, claim.source, claim.claim_token),
            )
            if source is None:
                return False
            if claim.source == "worker" and (items or sessions):
                attempt_ids = {session.attempt_id for session in sessions}
                for item in items:
                    if item.attempt_id is None:
                        raise ValueError("missing worker Attempt identity")
                    attempt_ids.add(item.attempt_id)
                owned = {
                    row["id"] for row in tx.all(
                        "SELECT id FROM attempts WHERE flow_id=%s AND id=ANY(%s)",
                        (claim.flow_id, list(attempt_ids)),
                    )
                }
                if attempt_ids != owned:
                    raise ValueError("worker Attempt does not belong to Flow")
                if items and (history_root is None or len(sessions) != 1 or len(items) != len(records)):
                    raise ValueError("missing worker history records")
            else:
                ConsoleSyncStore(tx).publish_remote(
                    claim.flow_id, claim.attempt_id, claim.pr_number, claim.activity_version, items,
                )
            now = tx.now()
            # Each non-queued Attempt row tracks coverage and its local byte cursor.
            for session in sessions:
                child_source = f"worker:{session.attempt_id}"
                previous = _worker_progress(
                    tx, claim.flow_id, session.attempt_id,
                    f"{child_source}:{session.session_generation}:{session.session_id}",
                )
                local_cursor = previous["cursor"] if previous else None
                if history_root is not None and (records or session.status == "available"):
                    writer = HistoryWriter(history_root, claim.flow_id, session.attempt_id, local_cursor)
                    archive = ActivityStore(tx)
                    for item, record in zip(items, records, strict=True):
                        if item.attempt_id != session.attempt_id:
                            raise ValueError("worker history belongs to another Attempt")
                        local_id = record.id.removeprefix(session.session_id + ":")
                        archive.append_worker(claim.flow_id, item, writer, record.model_copy(update={"id": local_id}))
                    local_cursor = writer.flush()
                scan_clean = session.status == "available" and (
                    session.starts_at_beginning
                    or (previous is not None and previous["worker_scan_clean"])
                )
                reason = previous["reason"] if previous is not None else None
                if session.status != "available":
                    reason = session.status
                elif session.reached_end and scan_clean:
                    reason = None
                available = reason is None
                tx.exec(
                    "INSERT INTO console_sync(flow_id,source,pending,status,reason,last_success_at,worker_scan_clean,cursor)"
                    " VALUES(%s,%s,FALSE,%s,%s,%s,%s,%s) ON CONFLICT(flow_id,source) DO UPDATE"
                    " SET status=excluded.status,reason=excluded.reason,"
                    " worker_scan_clean=excluded.worker_scan_clean,cursor=excluded.cursor,"
                    " last_success_at=coalesce(excluded.last_success_at,console_sync.last_success_at)",
                    (claim.flow_id, child_source, "available" if available else "partial",
                     reason, now if available else None, scan_clean and not session.reached_end, local_cursor),
                )
            _enqueue_sources(tx, claim.flow_id, children, now)
            repeat = not more and source["dirty"]
            next_cursor = None if repeat and claim.source != "worker" else cursor
            previous_limitations = set(source["limitations"])
            if claim.source == "worker":
                # claim() restarts old, unscoped availability flags at the first session.
                previous_limitations.difference_update(_WORKER_AVAILABILITY)
                if not more and tx.exists(
                    "SELECT 1 FROM console_sync WHERE flow_id=%s AND source LIKE %s"
                    " AND status!='available' LIMIT 1",
                    (claim.flow_id, "worker:%"),
                ):
                    # A later clean session cannot repair an earlier missing one.
                    # The next event/explicit refresh retries the complete session pass.
                    next_cursor = None
            # A clean page or incremental EOF does not repair earlier coverage gaps.
            limitations = sorted(previous_limitations | set(limitations))
            # Availability describes this read only; it never becomes a coverage gap.
            if more or repeat:
                status = "pending"
            elif unavailable_reason is not None:
                status = "unavailable"
            else:
                status = "partial" if limitations else "available"
            tx.exec(
                "UPDATE console_sync SET cursor=%s,pending=%s,dirty=CASE WHEN %s THEN dirty ELSE FALSE END,"
                "claim_token=NULL,claim_until=NULL,failures=0,reason=%s,last_success_at=coalesce(%s,last_success_at),"
                "next_at=%s,status=%s,limitations=%s WHERE flow_id=%s AND source=%s",
                (next_cursor, more or repeat, more, unavailable_reason,
                 now if unavailable_reason is None else None, now + timedelta(milliseconds=100),
                 status, Jsonb(limitations), claim.flow_id, claim.source),
            )
        return True

    def fail(
        self, claim: SyncClaim, code: str, *, delay: float | None, reset_cursor: bool = False,
    ) -> None:
        with self._db.transaction() as tx:
            if not self._owns_publication(tx, claim) or not tx.exists(
                "SELECT 1 FROM console_sync WHERE flow_id=%s AND source=%s AND claim_token=%s FOR UPDATE",
                (claim.flow_id, claim.source, claim.claim_token),
            ):
                return
            now = tx.now()
            if code == "rate_limited" and delay is not None and claim.installation_id is not None:
                tx.exec(
                    "INSERT INTO console_installation_backoff(installation_id,until_at) VALUES(%s,%s)"
                    " ON CONFLICT(installation_id) DO UPDATE SET until_at=greatest("
                    " console_installation_backoff.until_at,excluded.until_at)",
                    (claim.installation_id, now + timedelta(seconds=delay)),
                )
            tx.exec(
                "UPDATE console_sync SET pending=%s,status='unavailable',reason=%s,failures=failures+1,"
                "cursor=CASE WHEN %s THEN NULL ELSE cursor END,claim_token=NULL,claim_until=NULL,next_at=%s"
                " WHERE flow_id=%s AND source=%s AND claim_token=%s",
                (delay is not None, code, reset_cursor, now + timedelta(seconds=delay or 0),
                 claim.flow_id, claim.source, claim.claim_token),
            )

    def observe_webhook(self, observation: ConsoleObservation | None) -> None:
        """Archive explicit observed versions inside the webhook's business transaction."""
        if observation is None:
            return
        repo, issue_number, pull_numbers = observation.repo, observation.issue_number, observation.pull_numbers
        sha, ci_source, observations = observation.sha, observation.ci_source, observation.versions
        with self._db.transaction() as tx:
            flows = tx.all(
                "SELECT f.id,a.id AS attempt_id,a.delivery_pr_number AS pr_number FROM flows f"
                " JOIN attempts a ON a.flow_id=f.id"
                " WHERE NOT f.history_only AND lower(f.repo)=lower(%s)"
                " AND ((f.issue_number=%s AND a.id=f.current_attempt_id)"
                " OR a.delivery_pr_number=ANY(%s) OR a.delivery_head_sha=%s) ORDER BY f.id",
                (repo, issue_number, sorted(pull_numbers), None if pull_numbers else sha),
            )
            owners: dict[int, set[int | None]] = {}
            matching_attempts: dict[int, set[int]] = {}
            for flow in flows:
                matching_attempts.setdefault(flow["id"], set()).add(flow["attempt_id"])
                owners.setdefault(flow["id"], set()).add(
                    flow["attempt_id"] if flow["pr_number"] in pull_numbers else None
                )
            archive = ActivityStore(tx)
            for flow_id, attempts in sorted(owners.items()):
                publication = tx.one(
                    "SELECT (facts->>'current_attempt_id')::bigint AS owner,"
                    " facts->>'head_sha' AS head_sha,facts->>'pr_number' AS pr_number FROM console_flows"
                    " WHERE flow_id=%s FOR UPDATE", (flow_id,),
                )
                current = publication and publication["owner"] in matching_attempts[flow_id]
                if ci_source and not (
                    current and publication and publication["pr_number"] and sha and sha == publication["head_sha"]
                ):
                    continue
                # A SHA alone, or a check shared by multiple Attempts, proves no one owner.
                attempt_id = next(iter(attempts)) if len(attempts) == 1 else None
                for item in observations:
                    archive.append(flow_id, item.model_copy(update={
                        "attempt_id": None if item.kind in {"commit", "check", "status"} else attempt_id,
                    }))
                if ci_source:
                    _enqueue_sources(tx, flow_id, (ci_source,), tx.now())
                elif current:
                    # A retired PR can append history, not schedule reads against its replacement.
                    tx.exec("SELECT console_enqueue(%s)", (flow_id,))
