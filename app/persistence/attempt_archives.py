"""Attempt archive jobs addressed to a worker, independent of a live Flow or workspace."""

from collections.abc import Iterable

from app.domain.jobs import JobKind
from app.domain.models import Flow, Job
from app.persistence.database import JOB_COLUMNS
from app.persistence.worker_jobs import WorkerJobStore


class AttemptArchiveStore(WorkerJobStore):
    kind = JobKind.ATTEMPT_ARCHIVE

    def enqueue(self, worker_id: str | None, flow: Flow, attempt_id: int) -> None:
        if worker_id is not None:
            self._enqueue(worker_id, {"flow_id": flow.id, "attempt_id": attempt_id}, trace_id=flow.trace_id)

    def pending(self, worker_id: str, *, occupied: Iterable[int | None] = (), limit: int = 32) -> list[Job]:
        """Read the oldest queued work eligible for a free Flow head (0 denotes legacy unbound jobs)."""
        return self._db.all(
            f"SELECT {JOB_COLUMNS} FROM jobs WHERE kind='attempt_archive' AND target_worker_id=%s"
            " AND state='queued' AND COALESCE((payload->>'flow_id')::bigint,0)<>ALL(%s::bigint[])"
            " ORDER BY id LIMIT %s", (worker_id, [flow or 0 for flow in occupied], limit), model=Job,
        )
