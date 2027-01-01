"""Reconcile durable capacity requests with current initial-job demand."""

from app.domain.jobs import JobKind, JobState
from app.domain.models import Job
from app.persistence.assignments import AssignmentStore
from app.persistence.database import JOB_COLUMNS
from app.persistence.worker_jobs import WorkerJobStore


class ProvisionStore(WorkerJobStore):
    kind = JobKind.WORKER_PROVISION

    def pending(self, worker_id: str, epoch: str, blocked: set[str], limit: int) -> list[Job]:
        """Keep queued targets current, filling the available page after skipping blocked repositories."""
        with self._db.transaction() as tx:
            store = self.using(tx)
            if not store._lock_ready_worker(worker_id, epoch):
                return []
            demand = AssignmentStore(tx).workspace_demand(worker_id, epoch)
            active = tx.all(
                f"SELECT {JOB_COLUMNS} FROM jobs WHERE kind='worker_provision' AND target_worker_id=%s"
                " AND state IN ('queued','running') ORDER BY id", (worker_id,), model=Job,
            )
            ready: list[Job] = []
            for job in active:
                assert job.payload is not None
                repo = job.payload["repository"]
                if job.state is JobState.RUNNING:
                    demand.pop(repo, None)
                elif demand.get(repo) != job.payload["target_count"]:
                    tx.exec(
                        "UPDATE jobs SET state='failed',last_error='demand_changed',updated_at=%s"
                        " WHERE id=%s AND state='queued'", (tx.now(), job.id),
                    )
                else:
                    demand.pop(repo)
                    if repo not in blocked and len(ready) < limit:
                        ready.append(job)
            for repo, target in demand.items():
                if len(ready) >= limit:
                    break
                if repo not in blocked:
                    created = store._enqueue(worker_id, {"repository": repo, "target_count": target})
                    if created is not None:
                        ready.append(created)
            return ready

    def _still_needed(self, job: Job, epoch: str) -> bool:
        # Sending an earlier request can yield to inventory, cancellation or a quota change.
        assert job.payload is not None and job.target_worker_id is not None
        repo = job.payload["repository"]
        demand = AssignmentStore(self._db).workspace_demand(job.target_worker_id, epoch, repository=repo)
        return demand.get(repo) == job.payload["target_count"]
