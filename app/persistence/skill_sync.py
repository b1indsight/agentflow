"""Reconcile one Worker's durable skill refresh with the current source."""

from app.domain.jobs import JobKind
from app.domain.models import Job
from app.persistence.database import JOB_COLUMNS
from app.persistence.worker_jobs import WorkerJobStore
from app.persistence.workers import SettingsStore, TextSetting


class SkillSyncStore(WorkerJobStore):
    kind = JobKind.WORKER_SYNC_SKILLS

    def repository(self) -> str | None:
        return SettingsStore(self._db).get_value(TextSetting.SKILL_REPOSITORY)

    def pending(self, worker_id: str, epoch: str, *, configured: bool) -> Job | None:
        """Reuse interrupted refreshes, including an unacknowledged clear on reconnect."""
        with self._db.transaction() as tx:
            store = self.using(tx)
            if not store._lock_ready_worker(worker_id, epoch):
                return None
            repository = store.repository()
            payload = {"repository": repository}
            queued = tx.one(
                f"SELECT {JOB_COLUMNS} FROM jobs WHERE kind='worker_sync_skills' AND target_worker_id=%s"
                " AND state='queued'", (worker_id,), model=Job,
            )
            if queued is not None:
                if queued.payload == payload:
                    return queued
                tx.exec(
                    "UPDATE jobs SET state='failed',last_error='source_changed',updated_at=%s"
                    " WHERE id=%s AND state='queued'", (tx.now(), queued.id),
                )
            if repository is None and not configured:
                return None
            return store._enqueue(worker_id, payload)

    def _still_needed(self, job: Job, epoch: str) -> bool:
        # Credential issuance and waiting for the transport lock both yield to settings updates.
        return job.payload == {"repository": self.repository()}
