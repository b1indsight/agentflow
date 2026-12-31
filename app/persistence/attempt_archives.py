"""Attempt archive jobs addressed to a worker, independent of a live Flow or workspace."""

from collections.abc import Iterable

from psycopg.types.json import Jsonb

from app.domain.models import Flow, Job
from app.persistence.database import JOB_COLUMNS, Repository


class AttemptArchiveStore(Repository):
    def enqueue(self, worker_id: str | None, flow: Flow, attempt_id: int) -> None:
        """Keep the owning Flow's trace even when archiving a previous Attempt."""
        if worker_id is None:
            return
        now = self._db.now()
        payload = {"flow_id": flow.id, "attempt_id": attempt_id}
        self._db.exec(
            "INSERT INTO jobs(kind,state,trace_id,target_worker_id,payload,created_at,updated_at)"
            " VALUES('attempt_archive','queued',%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (flow.trace_id, worker_id, Jsonb(payload), now, now),
        )

    def requeue_disconnected(self, worker_id: str | None = None) -> None:
        """Return unfinished idempotent calls to the queue under the worker lifecycle lock."""
        self._db.exec(
            "UPDATE jobs SET state='queued',assigned_worker_id=NULL,assignment_token=NULL,"
            " dispatch_authorized_at=NULL,updated_at=%s WHERE kind='attempt_archive' AND state='running'"
            " AND (%s::text IS NULL OR target_worker_id=%s)", (self._db.now(), worker_id, worker_id),
        )

    def pending(self, worker_id: str, *, occupied: Iterable[int | None] = (), limit: int = 32) -> list[Job]:
        """Read the oldest queued work eligible for a free Flow head (0 denotes legacy unbound jobs)."""
        return self._db.all(
            f"SELECT {JOB_COLUMNS} FROM jobs WHERE kind='attempt_archive' AND target_worker_id=%s"
            " AND state='queued' AND COALESCE((payload->>'flow_id')::bigint,0)<>ALL(%s::bigint[])"
            " ORDER BY id LIMIT %s", (worker_id, [flow or 0 for flow in occupied], limit), model=Job,
        )

    def claim(self, job: Job, token: str, epoch: str) -> bool:
        assert job.target_worker_id is not None
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(job.target_worker_id)
            return tx.exec(
                "UPDATE jobs SET state='running',assignment_token=%s,assigned_worker_id=target_worker_id,"
                " attempt=attempt+1,dispatch_authorized_at=%s,updated_at=%s WHERE id=%s AND target_worker_id=%s"
                " AND state='queued'"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=target_worker_id AND repository IS NULL"
                " AND connection_epoch=%s AND inventory_epoch=%s AND execute AND status IN ('online','busy'))",
                (token, now, now, job.id, job.target_worker_id, epoch, epoch),
            ) == 1

    def finish(self, job_id: int, worker_id: str, token: str, epoch: str, error: str | None) -> bool:
        """Return whether this claim committed the terminal archive state."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            return tx.exec(
                "UPDATE jobs SET state=%s,last_error=%s,result_received_at=%s,result_applied_at=%s,updated_at=%s"
                " WHERE id=%s AND target_worker_id=%s AND assignment_token=%s AND state='running'"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=target_worker_id AND repository IS NULL"
                " AND connection_epoch=%s)",
                ("failed" if error is not None else "done", error, now, now, now, job_id, worker_id, token, epoch),
            ) == 1
