"""Jobs addressed to a worker, independent of a live Flow or workspace allocation."""

from collections.abc import Iterable

from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from app.domain.models import Job
from app.persistence.repository import Repository


class WorkerJobStore(Repository):
    def enqueue_session_archive(
        self, worker_id: str | None, flow_id: int, attempt_id: int, session_id: str | None,
    ) -> None:
        if worker_id is None:
            return
        now = self._db.now()
        payload = {"flow_id": flow_id, "attempt_id": attempt_id, "session_id": session_id}
        with self._db.connection() as conn:
            conn.execute(
                "INSERT INTO jobs(kind,state,target_worker_id,payload,created_at,updated_at)"
                " VALUES('session_archive','queued',%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (worker_id, Jsonb(payload), now, now),
            )

    def requeue_disconnected(self, worker_id: str | None = None) -> None:
        """Return unfinished idempotent calls to the queue under the worker lifecycle lock."""
        now = self._db.now()
        with self._db.connection() as conn:
            conn.execute(
                "UPDATE jobs SET state='queued',assigned_worker_id=NULL,assignment_token=NULL,"
                " dispatch_authorized_at=NULL,updated_at=%s WHERE kind='session_archive' AND state='running'"
                " AND (%s::text IS NULL OR target_worker_id=%s)", (now, worker_id, worker_id),
            )

    def pending(self, worker_id: str, *, occupied: Iterable[int | None] = (), limit: int = 32) -> list[Job]:
        """Read the oldest queued work eligible for a free Flow head (0 denotes legacy unbound jobs)."""
        with self._db.connection() as conn:
            return conn.cursor(row_factory=class_row(Job)).execute(
                "SELECT * FROM jobs WHERE kind='session_archive' AND target_worker_id=%s"
                " AND state='queued' AND COALESCE((payload->>'flow_id')::bigint,0)<>ALL(%s::bigint[])"
                " ORDER BY id LIMIT %s", (worker_id, [flow or 0 for flow in occupied], limit),
            ).fetchall()

    def claim(self, job: Job, token: str, epoch: str) -> bool:
        assert job.target_worker_id is not None
        now = self._db.now()
        with self._db.transaction() as tx, tx.connection() as conn:
            tx.lock_worker(job.target_worker_id)
            return conn.execute(
                "UPDATE jobs SET state='running',assignment_token=%s,assigned_worker_id=target_worker_id,"
                " attempt=attempt+1,dispatch_authorized_at=%s,updated_at=%s WHERE id=%s AND target_worker_id=%s"
                " AND state='queued'"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=target_worker_id AND repository IS NULL"
                " AND connection_epoch=%s AND inventory_epoch=%s AND execute AND status IN ('online','busy'))",
                (token, now, now, job.id, job.target_worker_id, epoch, epoch),
            ).rowcount == 1

    def finish(self, job_id: int, worker_id: str, token: str, epoch: str, error: str | None) -> None:
        now = self._db.now()
        with self._db.transaction() as tx, tx.connection() as conn:
            tx.lock_worker(worker_id)
            conn.execute(
                "UPDATE jobs SET state=%s,last_error=%s,result_received_at=%s,result_applied_at=%s,updated_at=%s"
                " WHERE id=%s AND target_worker_id=%s AND assignment_token=%s AND state='running'"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=target_worker_id AND repository IS NULL"
                " AND connection_epoch=%s)",
                ("failed" if error is not None else "done", error, now, now, now, job_id, worker_id, token, epoch),
            )
