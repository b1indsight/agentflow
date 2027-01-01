"""Durable, idempotent Worker calls outside Flow dispatch and execution slots."""

from psycopg.types.json import Jsonb

from app.domain.jobs import JobKind, JobState
from app.domain.models import Job
from app.domain.tracing import TraceId, new_trace_id
from app.persistence.database import JOB_COLUMNS, Database, Repository


def requeue_worker_jobs(tx: Database, worker_id: str | None) -> None:
    """Invalidate lost RPC tokens under the caller's worker lifecycle locks."""
    tx.exec(
        "UPDATE jobs SET state='queued',assigned_worker_id=NULL,assignment_token=NULL,"
        " dispatch_authorized_at=NULL,updated_at=%s WHERE target_worker_id IS NOT NULL AND state='running'"
        " AND (%s::text IS NULL OR target_worker_id=%s)", (tx.now(), worker_id, worker_id),
    )


class WorkerJobStore(Repository):
    """Subclasses own queue selection, identity indexes and any claim-time preconditions."""

    kind: JobKind

    def _enqueue(self, worker_id: str, payload: dict, *, trace_id: TraceId | None = None) -> Job | None:
        now = self._db.now()
        return self._db.one(
            "INSERT INTO jobs(kind,state,trace_id,target_worker_id,payload,created_at,updated_at)"
            f" VALUES(%s,'queued',%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING {JOB_COLUMNS}",
            (self.kind, trace_id if trace_id is not None else new_trace_id(), worker_id, Jsonb(payload), now, now), model=Job,
        )

    def _lock_ready_worker(self, worker_id: str, epoch: str) -> bool:
        return self._db.exists(
            "SELECT 1 FROM workers WHERE worker_id=%s AND repository IS NULL"
            " AND connection_epoch=%s AND inventory_epoch=%s AND execute AND status IN ('online','busy') FOR UPDATE",
            (worker_id, epoch, epoch),
        )

    def _still_needed(self, job: Job, epoch: str) -> bool:
        return True

    def claim(self, job: Job, token: str, epoch: str) -> bool:
        """Reserve the queued payload for this RPC only while its connection is current."""
        worker = job.target_worker_id
        if job.kind != self.kind or not worker or not token:
            return False
        with self._db.transaction() as tx:
            store = self.using(tx)
            if not store._lock_ready_worker(worker, epoch):
                return False
            if not store._still_needed(job, epoch):
                return False
            now = tx.now()
            return tx.exec(
                "UPDATE jobs SET state='running',assignment_token=%s,assigned_worker_id=target_worker_id,"
                " attempt=attempt+1,dispatch_authorized_at=%s,updated_at=%s WHERE id=%s AND target_worker_id=%s"
                " AND kind=%s AND state='queued' AND payload=%s",
                (token, now, now, job.id, worker, self.kind, Jsonb(job.payload)),
            ) == 1

    def finish(self, job_id: int, worker_id: str, token: str, epoch: str, error: str | None) -> bool:
        """Apply one terminal reply, ignoring superseded assignments and duplicate receipts."""
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            now = tx.now()
            return tx.exec(
                "UPDATE jobs SET state=%s,last_error=%s,result_received_at=%s,result_applied_at=%s,updated_at=%s"
                " WHERE id=%s AND kind=%s AND target_worker_id=%s AND assigned_worker_id=target_worker_id"
                " AND assignment_token=%s AND state='running'"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=target_worker_id AND repository IS NULL"
                " AND connection_epoch=%s AND status IN ('online','busy'))",
                (JobState.FAILED if error is not None else JobState.DONE, error, now, now, now,
                 job_id, self.kind, worker_id, token, epoch),
            ) == 1
