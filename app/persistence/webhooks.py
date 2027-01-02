"""Durable webhook receipt, leased consumption and bounded retention."""

from __future__ import annotations

from datetime import datetime, timedelta
from random import uniform
from typing import Literal

from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from app.github.webhooks import Audit
from app.persistence.leases import LeaseStore


class DeliveryConflict(ValueError):
    """The sender reused a delivery identity for different bytes or an event type."""


class Webhook(BaseModel):
    delivery_id: str
    event_type: str
    payload: dict | None
    body_digest: str
    received_at: datetime
    state: Literal["pending", "processing", "done", "blocked"]
    attempts: int
    next_at: datetime
    claim_token: str | None
    claim_expires_at: datetime | None
    processed_at: datetime | None
    error_code: str | None


class WebhookStore(LeaseStore):
    """Own durable receipt consumption and transaction-bound delivery audit deduplication."""

    def receive(self, delivery_id: str, event_type: str, payload: dict, digest: str) -> None:
        """Commit receipt before responding; duplicates never reset processing state."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.exec("SET LOCAL statement_timeout = '2s'")
            # Allocate the sequence only after older receipts for this repository commit.
            tx.exec(
                "SELECT pg_advisory_xact_lock(hashtextextended(COALESCE(%s::jsonb "
                "#>> '{repository,full_name}', %s), 1))", (Jsonb(payload), delivery_id),
            )
            tx.exec(
                "INSERT INTO events(delivery_id,event_type,payload,body_digest,received_at,next_at,"
                "inbox_position,state,attempts) VALUES (%s,%s,%s,%s,%s,%s,nextval('events_inbox_position_seq'),"
                "'pending',0) ON CONFLICT(delivery_id) DO UPDATE SET payload=excluded.payload,"
                "body_digest=excluded.body_digest,received_at=excluded.received_at,next_at=excluded.next_at,"
                "inbox_position=excluded.inbox_position,state='pending',attempts=0 "
                "WHERE events.inbox_position IS NULL AND events.event_type=excluded.event_type",
                (delivery_id, event_type, Jsonb(payload), digest, now, now),
            )
            row = tx.one("SELECT event_type,body_digest FROM events WHERE delivery_id=%s", (delivery_id,))
            if row is None or (row["event_type"], row["body_digest"]) != (event_type, digest):
                raise DeliveryConflict("delivery identity conflicts with persisted receipt")

    table = "events"
    key = "delivery_id"
    attempts_column = "attempts"
    deadline = "next_at"

    def has_outstanding(self, repo: str, number: int) -> bool:
        """The scanner must not bypass an outstanding trigger or stop for this Issue."""
        return self._db.exists(
            "SELECT 1 FROM events WHERE inbox_position IS NOT NULL AND processed_at IS NULL "
            "AND payload #>> '{repository,full_name}'=%s "
            "AND payload #>> '{issue,number}'=%s LIMIT 1",
            (repo, str(number)),
        )

    def claim(self) -> Webhook | None:
        # Materialize blockers once per claim to avoid rescanning a busy repo for each
        # follower. GitHub shares numbers between Issues and PRs (including PR comments).
        # Keep a live claim ahead of a newly retried older receipt.
        return self._claim(Webhook, sql.SQL("""
            AND head.inbox_position IS NOT NULL AND head.processed_at IS NULL
            AND head.inbox_position IN (
                WITH blocked AS MATERIALIZED (
                    SELECT inbox_position, payload #>> '{repository,full_name}' AS repo,
                           COALESCE(payload #>> '{issue,number}', payload #>> '{pull_request,number}') AS number
                    FROM events
                    WHERE inbox_position IS NOT NULL AND processed_at IS NULL AND state='blocked'
                )
                SELECT DISTINCT ON (e.payload #>> '{repository,full_name}') e.inbox_position
                FROM events e
                WHERE e.inbox_position IS NOT NULL AND e.processed_at IS NULL
                  AND e.state IN ('pending', 'processing') AND NOT EXISTS (
                    SELECT 1 FROM blocked b
                    WHERE b.inbox_position < e.inbox_position
                      AND b.repo = e.payload #>> '{repository,full_name}'
                      AND b.number = COALESCE(e.payload #>> '{issue,number}', e.payload #>> '{pull_request,number}')
                )
                ORDER BY e.payload #>> '{repository,full_name}', (e.state='processing') DESC, e.inbox_position
            )
            ORDER BY inbox_position
        """))

    def lock(self, item: Webhook) -> bool:
        return self._lock(item.delivery_id, item.claim_token) is not None

    _PROCESSING_CLAIM = "WHERE delivery_id=%s AND state='processing' AND claim_token=%s"

    def complete(self, item: Webhook) -> bool:
        return self._db.exists(
            "UPDATE events SET state='done',processed_at=%s,error_code=NULL,"
            f"claim_token=NULL,claim_expires_at=NULL {self._PROCESSING_CLAIM} RETURNING delivery_id",
            (self._db.now(), item.delivery_id, item.claim_token),
        )

    def fail(self, item: Webhook, error_code: str, *, permanent: bool = False, retry_after: float = 0) -> None:
        # Error codes are exception class names, never messages containing payload/secrets.
        blocked = permanent or item.attempts >= 10
        delay = min(60, uniform(0.8, 1.2) * 2 ** min(item.attempts - 1, 6))
        self._db.exec(
            "UPDATE events SET state=%s,next_at=%s,error_code=%s,"
            f"claim_token=NULL,claim_expires_at=NULL {self._PROCESSING_CLAIM}",
            ("blocked" if blocked else "pending", self._db.now() + timedelta(seconds=max(delay, retry_after)),
             error_code, item.delivery_id, item.claim_token),
        )

    def list(self, limit: int = 50, *, blocked: bool = False) -> list[Webhook]:
        if blocked:
            # Sorting active positions first avoids walking completed receipts
            # in inbox order. Fetch payloads only for the requested page.
            return self._db.all(
                """WITH blocked AS MATERIALIZED (
                       SELECT inbox_position FROM events
                       WHERE inbox_position IS NOT NULL AND processed_at IS NULL AND state='blocked'
                   )
                   SELECT e.* FROM events e
                   JOIN (SELECT inbox_position FROM blocked ORDER BY inbox_position LIMIT %s) page
                   USING (inbox_position) ORDER BY inbox_position""",
                (limit,), model=Webhook,
            )
        return self._db.all(
            "SELECT * FROM events WHERE inbox_position IS NOT NULL ORDER BY received_at DESC,delivery_id LIMIT %s",
            (limit,), model=Webhook,
        )

    def retry(self, delivery_id: str) -> bool:
        return self._db.exists(
            "UPDATE events SET state='pending',attempts=0,next_at=%s,error_code=NULL "
            "WHERE delivery_id=%s AND state='blocked' AND payload IS NOT NULL RETURNING delivery_id",
            (self._db.now(), delivery_id),
        )

    def cleanup(self) -> None:
        """Clear completed payloads after seven days, receipts after ninety; never pending data."""
        now = self._db.now()
        with self._db.transaction() as tx:
            # Match both keys of ix_webhook_retention. Clear the oldest payloads first
            # so even a receipt overdue by 90 days can expire in this transaction.
            tx.exec(
                "UPDATE events SET payload=NULL WHERE delivery_id IN "
                "(SELECT delivery_id FROM events WHERE state='done' AND processed_at<%s "
                "AND (payload IS NOT NULL)::int=1 ORDER BY processed_at LIMIT 500 FOR UPDATE SKIP LOCKED)",
                (now - timedelta(days=7),),
            )
            tx.exec(
                "WITH expired AS (SELECT delivery_id,recorded_at FROM events WHERE state='done' AND processed_at<%s "
                "AND (payload IS NOT NULL)::int=0 ORDER BY processed_at LIMIT 500 FOR UPDATE SKIP LOCKED), "
                "forgotten AS ("
                "DELETE FROM events USING expired x WHERE events.delivery_id=x.delivery_id AND x.recorded_at IS NULL) "
                "UPDATE events SET payload=NULL,inbox_position=NULL,body_digest=NULL,received_at=NULL,state=NULL,"
                "attempts=NULL,next_at=NULL,claim_token=NULL,claim_expires_at=NULL,processed_at=NULL,error_code=NULL "
                "FROM expired x WHERE events.delivery_id=x.delivery_id AND x.recorded_at IS NOT NULL",
                (now - timedelta(days=90),),
            )

    def event_seen(self, delivery_id: str) -> bool:
        return self._db.exists(
            "SELECT 1 FROM events WHERE delivery_id=%s AND recorded_at IS NOT NULL", (delivery_id,),
        )

    def reserve(self, audit: Audit, flow_id: int | None) -> bool:
        """Atomically reserve a delivery and report whether this caller won."""
        return self._db.exists(
            "INSERT INTO events(delivery_id, event_type, flow_id, payload, recorded_at)"
            " VALUES (%s,%s,%s,%s,%s) ON CONFLICT (delivery_id) DO UPDATE"
            " SET recorded_at=excluded.recorded_at,flow_id=excluded.flow_id WHERE events.recorded_at IS NULL"
            " RETURNING delivery_id",
            (audit.delivery_id, audit.event_type, flow_id, Jsonb(audit.payload), self._db.now()),
        )
