"""Immutable job boundaries and durable wakeups for controller-owned synchronization."""

from datetime import datetime
from uuid import uuid4

from pydantic import BaseModel

from app.contracts.conversation import JobHistoryRange, session_backend
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Repository


class JobRange(BaseModel):
    job: int
    origin: str
    slot: int
    version: int
    started: datetime
    attempt: int
    worker: str
    generation: int
    source: JobHistoryRange | None
    live: bool
    gap: bool


class JobHistoryStore(Repository):
    def observe(self, flow: int, job: int, resume: str | None, source: JobHistoryRange) -> None:
        """The assignment owner already fenced the Job and validated the observed session."""
        if resume and (resume != source.session_id or not source.start):
            return
        locator = source.model_copy(update={"end": None}).model_dump_json()
        self._db.exec(
            "UPDATE console_sync SET cursor=coalesce(cursor,%s),"
            " reason=CASE WHEN cursor IS NOT NULL AND cursor::jsonb<>%s::jsonb THEN 'history_conflict' ELSE reason END"
            " WHERE flow_id=%s AND source=%s",
            (locator, locator, flow, f"worker:job:{job}"),
        )

    def publish(
        self,
        job_id: int,
        worker: str,
        source: JobHistoryRange | None,
        *,
        live: bool,
        outcome: str = "completed",
    ) -> None:
        """Run within the fenced Started or terminal receipt transaction."""
        row = self._db.one(
            "SELECT j.flow_id,j.attempt_id,j.started_at,a.session_generation,a.coding_agent,"
            " j.payload->'coding'->>'resume_session_id' AS resume,j.observed_session_id"
            " FROM jobs j JOIN attempts a ON a.id=j.attempt_id AND a.flow_id=j.flow_id"
            " WHERE j.id=%s AND j.kind='coding' AND j.assigned_worker_id=%s AND j.started_at IS NOT NULL FOR UPDATE OF j",
            (job_id, worker),
        )
        if row is None:
            return
        if source and (
            session_backend(source.session_id) != row["coding_agent"]
            or (row["resume"] and (row["resume"] != source.session_id or not source.start))
            or (row["observed_session_id"] and row["observed_session_id"] != source.session_id)
        ):
            source = None
        flow = row["flow_id"]
        queue = f"worker:job:{job_id}"
        previous = self._db.one(
            "SELECT cursor,reason FROM console_sync WHERE flow_id=%s AND source=%s",
            (flow, queue),
        )
        if previous and previous["cursor"]:
            prior = JobHistoryRange.model_validate_json(previous["cursor"])
            if source and (prior.session_id, prior.start) != (source.session_id, source.start):
                source = None
                self._db.exec(
                    "UPDATE console_sync SET reason='history_conflict',pending=false"
                    " WHERE flow_id=%s AND source=%s",
                    (flow, queue),
                )
            elif live:
                return
        completed = self._db.one(
            "SELECT metadata FROM console_activity WHERE flow_id=%s AND key=%s",
            (flow, f"job:{job_id}:completed"),
        )
        if completed:
            if not live and completed["metadata"]["end"] != (source.end if source else None):
                self._db.exec(
                    "UPDATE console_sync SET reason='history_conflict',pending=false"
                    " WHERE flow_id=%s AND source=%s",
                    (flow, queue),
                )
            return
        for kind in ("started", "completed"):
            if (kind == "completed" and live) or (kind == "started" and previous):
                continue
            when = row["started_at"] if kind == "started" else self._db.now()
            ActivityStore(self._db).append(
                flow,
                Observation(
                    source="job_history",
                    kind=kind,
                    key=f"job:{job_id}:{kind}",
                    author="worker",
                    attempt_id=row["attempt_id"],
                    occurred_at=when,
                    updated_at=when,
                    title=f"Job #{job_id}",
                    metadata={
                        "job_id": job_id,
                        "origin": uuid4().hex if kind == "started" else None,
                        "worker": worker,
                        "generation": row["session_generation"],
                        "backend": row["coding_agent"],
                        "session_id": source.session_id if source else row["resume"],
                        "start": source.start if source else None,
                        "end": source.end if source and kind == "completed" else None,
                        "outcome": outcome if kind == "completed" else None,
                    },
                ),
            )
        # Newly created sessions become known after Started. Keep the live locator
        # separate from the frozen events. Progress is exclusively in the Attempt file.
        # Preserve an observed start even if the terminal boundary could not be read.
        locator = source.model_copy(update={"end": None}).model_dump_json() if source else None
        self._db.exec(
            "INSERT INTO console_sync(flow_id,source,cursor,pending,next_at) VALUES(%s,%s,%s,%s,now())"
            " ON CONFLICT(flow_id,source) DO UPDATE SET cursor=coalesce(console_sync.cursor,excluded.cursor),"
            " pending=excluded.pending AND console_sync.reason IS NULL,next_at=now()",
            (flow, queue, locator, not live and source is not None and source.end is not None),
        )

    def jobs(self, flow: int, snapshot: int) -> list[JobRange]:
        rows = self._db.all(
            "SELECT s.version AS slot,s.occurred_at AS started,s.attempt_id AS attempt,s.metadata,"
            " c.metadata AS final,c.version,q.cursor,q.reason,f.history_only FROM console_activity s"
            " JOIN flows f ON f.id=s.flow_id"
            " LEFT JOIN console_activity c ON c.flow_id=s.flow_id AND c.attempt_id=s.attempt_id"
            " AND c.key='job:'||(s.metadata->>'job_id')||':completed' AND c.version<=%s"
            " LEFT JOIN console_sync q ON q.flow_id=s.flow_id AND q.source='worker:job:'||(s.metadata->>'job_id')"
            " WHERE s.flow_id=%s AND s.source='job_history' AND s.kind='started' AND s.version<=%s ORDER BY s.version",
            (snapshot, flow, snapshot),
        )
        jobs = []
        for row in rows:
            meta, final = row["metadata"], row["final"]
            source = None
            if not row["reason"] and not row["history_only"]:
                if (
                    final
                    and final["end"]
                    and final["worker"] == meta["worker"]
                    and final["generation"] == meta["generation"]
                ):
                    source = JobHistoryRange(
                        session_id=final["session_id"], start=final["start"], end=final["end"]
                    )
                elif not final and row["cursor"]:
                    source = JobHistoryRange.model_validate_json(row["cursor"])
            jobs.append(
                JobRange(
                    job=meta["job_id"],
                    origin=meta["origin"],
                    worker=meta["worker"],
                    generation=meta["generation"],
                    slot=row["slot"],
                    version=row["version"] or row["slot"],
                    started=row["started"],
                    attempt=row["attempt"],
                    source=source,
                    gap=bool(
                        final and not final["end"] and not row["cursor"] and not row["reason"]
                    ),
                    live=final is None and not row["history_only"],
                )
            )
        return jobs

    def due(self) -> tuple[int, int] | None:
        row = self._db.one(
            "UPDATE console_sync SET next_at=now()+interval '15 seconds' WHERE (flow_id,source)="
            " (SELECT flow_id,source FROM console_sync s WHERE source LIKE 'worker:job:%%' AND pending"
            " AND EXISTS (SELECT 1 FROM flows WHERE id=s.flow_id AND NOT history_only)"
            " AND next_at<=now() ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING flow_id,source",
        )
        return (row["flow_id"], int(row["source"].split(":")[-1])) if row else None

    def progress(self, flow: int, job: int, complete: bool) -> None:
        self._db.exec(
            "UPDATE console_sync SET pending=%s,next_at=now() WHERE flow_id=%s AND source=%s AND pending",
            (not complete, flow, f"worker:job:{job}"),
        )
