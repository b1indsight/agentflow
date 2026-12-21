"""Event-neutral, per-recipient notification receipts."""

from datetime import timedelta
from hashlib import sha256
from uuid import UUID, uuid4

from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, JsonValue

from app.contracts.turn import NotificationBatch, TurnContext
from app.persistence.leases import LeaseStore


class Notification(BaseModel):
    model_config = ConfigDict(frozen=True)
    event_type: str
    event_id: str
    recipient: str
    request_id: UUID
    target_attempt: int | None
    payload: JsonValue


class NotificationClaim(BaseModel):
    """Lease identity only. Read the payload under lock in the delivery transaction."""

    model_config = ConfigDict(frozen=True)
    request_id: UUID
    tries: int
    claim_token: str

    @property
    def attempts(self) -> int:
        return self.tries


class NotificationStore(LeaseStore):
    table = "notify"
    key = "request_id"
    attempts_column = "tries"
    deadline = "due_at"
    database_clock = True
    claim_fields = sql.SQL("w.request_id,w.tries,w.claim_token")
    lock_fields = sql.SQL("*")

    def targets(self, recipients: list[str], turn: TurnContext | None,
                batch: NotificationBatch | None = None) -> dict[str, int | None]:
        """Pin replies to original senders even after Attempt replacement."""
        targets: dict[str, int | None] = dict.fromkeys(recipients)
        sources = [member.turn for member in batch.members] if batch else []
        if turn:
            sources.append(turn)
        for source in sources:
            if source.source in targets:
                targets[source.source] = source.source_attempt_id
        ids = [int(ref[5:]) for ref in targets if ref.startswith("flow:") and targets[ref] is None]
        if ids:
            for row in self._db.all("SELECT id,current_attempt_id FROM flows WHERE id=ANY(%s)", (ids,)):
                targets[f"flow:{row['id']}"] = row["current_attempt_id"]
        return targets

    def record(self, *, event_type: str, event_id: str, payload: dict, recipients: dict[str, int | None]) -> None:
        """Register in the producer transaction. Replays preserve the original snapshot."""
        for recipient, attempt in recipients.items():
            self._db.exec(
                "INSERT INTO notify(event_type,event_id,recipient,recipient_digest,target_attempt,request_id,payload)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(event_type,event_id,recipient_digest) DO NOTHING",
                (event_type, event_id, recipient, sha256(recipient.encode()).digest(), attempt, uuid4(), Jsonb(payload)),
            )

    def claim(self, event_type: str, *, owner_known: bool) -> NotificationClaim | None:
        return self._claim(NotificationClaim, sql.SQL(
            "AND event_type={} AND ({} OR starts_with(recipient,'flow:')) ORDER BY due_at,request_id"
        ).format(sql.Literal(event_type), sql.Literal(owner_known)))

    def lock(self, item: NotificationClaim) -> Notification | None:
        row = self._lock(item.request_id, item.claim_token)
        return Notification.model_validate(row) if row else None

    def settle(self, item: NotificationClaim, state: str, reason: str = "", delay: float = 0) -> Notification | None:
        """Never undo a completed or reclaimed delivery on ambiguous commit."""
        return self._db.one(
            "UPDATE notify SET state=%s,reason=%s,due_at=now()+%s,claim_token=NULL,claim_expires_at=NULL"
            " WHERE request_id=%s AND state='processing' AND claim_token=%s AND claim_expires_at>now() RETURNING *",
            (state, reason, timedelta(seconds=delay), item.request_id, item.claim_token), model=Notification,
        )

    def queued_reviews(self, requests: list[str]) -> list[Notification]:
        return self._db.all(
            "SELECT * FROM notify WHERE event_type='pr_review' AND state='queued'"
            " AND request_id=ANY(%s::uuid[]) FOR UPDATE", (requests,), model=Notification,
        )

    def expire(self, item: Notification) -> None:
        self._db.exec("UPDATE notify SET state='failed',reason='review_expired'"
                      " WHERE request_id=%s AND state='queued'", (item.request_id,))

    def activated(self, requests: list[str]) -> None:
        self._db.exec(
            "UPDATE notify SET state='active' WHERE request_id=ANY(%s::uuid[]) AND state='queued'", (requests,),
        )

    def retire_stale(self, event_type: str) -> list[Notification]:
        """Report unactivated inputs abandoned with their pinned Attempt exactly once."""
        return self._db.all(
            "WITH stale AS (SELECT n.request_id FROM notify n LEFT JOIN attempts a ON a.id=n.target_attempt"
            " LEFT JOIN flows f ON f.id=a.flow_id WHERE n.event_type=%s AND n.state='queued'"
            " AND (f.current_attempt_id IS DISTINCT FROM n.target_attempt OR f.archive_reason IS NOT NULL"
            " OR f.history_only OR f.state='archived') LIMIT 64 FOR UPDATE OF n SKIP LOCKED)"
            " UPDATE notify SET state='failed',reason='target_retired' FROM stale"
            " WHERE notify.request_id=stale.request_id RETURNING notify.*", (event_type,), model=Notification,
        )
