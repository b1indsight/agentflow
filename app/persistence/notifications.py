"""Durable per-recipient delivery records for committed coding results."""

from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from uuid import UUID, uuid4

from app.contracts.result_models import ResultPlan
from app.contracts.turn import TurnContext
from app.github import retry_delay
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Repository


@dataclass(frozen=True)
class DeliveryCandidate:
    """A sweep snapshot. State and tries must still match when taking the lock."""

    job_id: int
    request_id: UUID
    state: str
    tries: int


@dataclass(frozen=True)
class ClaimedDelivery:
    """Recipient and Attempt read under the delivery row lock."""

    request_id: UUID
    state: str
    tries: int
    recipient: str
    target_attempt: int | None


class NotificationStore(Repository):
    def targets(self, recipients: list[str], turn: TurnContext | None) -> dict[str, int | None]:
        """Pin replies to the original sender, even if a replacement already exists."""
        targets: dict[str, int | None] = dict.fromkeys(recipients)
        if turn and turn.source in targets:
            targets[turn.source] = turn.source_attempt_id
        ids = [int(ref[5:]) for ref in targets if ref.startswith("flow:") and targets[ref] is None]
        if ids:
            for row in self._db.all("SELECT id,current_attempt_id FROM flows WHERE id=ANY(%s)", (ids,)):
                targets[f"flow:{row['id']}"] = row["current_attempt_id"]
        return targets

    def record(self, plan: ResultPlan) -> None:
        for recipient, attempt in plan.recipients.items():
            self._db.exec(
                "INSERT INTO result_notifications(job_id,recipient,recipient_digest,target_attempt,request_id)"
                " VALUES (%s,%s,%s,%s,%s) ON CONFLICT(job_id,recipient_digest) DO NOTHING",
                (plan.job_id, recipient, sha256(recipient.encode()).digest(), attempt, uuid4()),
            )

    def due(self, *, owner_known: bool) -> list[DeliveryCandidate]:
        # Activated jobs no longer need monitoring. Queued jobs are pinned by attempt_id.
        return self._db.all(
            "SELECT n.job_id,n.request_id,n.state,n.tries FROM result_notifications n"
            " LEFT JOIN attempts a ON a.id=n.target_attempt LEFT JOIN flows f ON f.id=a.flow_id"
            " WHERE (n.state='pending' AND n.due_at<=now() AND (%s OR starts_with(n.recipient,'flow:')))"
            " OR (n.state='queued' AND n.due_at<=now() AND"
            " (f.current_attempt_id IS DISTINCT FROM n.target_attempt OR f.archive_reason IS NOT NULL"
            " OR f.history_only OR f.state='archived')) ORDER BY n.due_at,n.job_id LIMIT 64", (owner_known,),
            model=DeliveryCandidate,
        )

    def claim(self, candidate: DeliveryCandidate) -> ClaimedDelivery | None:
        return self._db.one(
            "SELECT request_id,state,tries,recipient,target_attempt FROM result_notifications"
            " WHERE request_id=%s AND state=%s"
            " AND tries=%s AND due_at<=now() FOR UPDATE SKIP LOCKED",
            (candidate.request_id, candidate.state, candidate.tries), model=ClaimedDelivery,
        )

    def activated(self, request_id: str) -> None:
        self._db.exec(
            "UPDATE result_notifications SET state='active' WHERE request_id=%s AND state='queued'",
            (request_id,),
        )

    def status(self, plan: ResultPlan, row: ClaimedDelivery, state: str, reason: str = "") -> None:
        """Publish a stable activity version and the delivery checkpoint together."""
        recipient = row.recipient
        now = self._db.now()
        attempts = row.tries + 1
        delay = 0.0
        if state == "retry":
            # A stale queued task must never become eligible for a second enqueue.
            state = row.state if attempts < 5 else "failed"
            delay = retry_delay(attempts, now)
        self._db.exec(
            "UPDATE result_notifications SET state=%s,reason=%s,tries=%s,due_at=now()+%s WHERE request_id=%s",
            (state, reason, attempts, timedelta(seconds=delay), row.request_id),
        )
        labels = {"pending": "稍后重试", "failed": "未送达", "queued": "已入队", "published": "已发布"}
        published = state == "published"
        ActivityStore(self._db).append(plan.flow_id, Observation(
            key=f"notification:{row.request_id}", source="workflow_result", kind="message",
            attempt_id=plan.attempt_id, author="Agent", title=f"{recipient} · {labels[state]}",
            body=f"{plan.input_request}\n\n{plan.finish_summary}" if published else reason or labels[state],
            occurred_at=now, updated_at=now, metadata={"job_id": plan.job_id,
                                                      "recipient": recipient if published else None},
        ))
