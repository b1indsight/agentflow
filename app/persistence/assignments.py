"""Fenced job assignments: claims, leases, preparation retries, and expiry recovery."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Literal

from loguru import logger
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from app.contracts.protocol.execution import (
    AskTask,
    CodingResult,
    Failed,
    Succeeded,
    TerminalPayload,
    execution_call_id,
    execution_result_kind,
    requires_journal,
    terminal_digest,
)
from app.contracts.receipts import ResultInbox
from app.domain.ask import AskFailure, InferenceCapability, StandaloneAskInput
from app.domain.attempts import SUPERSEDING_DELIVERY_STATES
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    CodingBackend,
    Flow,
    FlowPriority,
    Job,
    JobKind,
    JobState,
    WorkerRecord,
)
from app.domain.recovery_policy import (
    PreparationRetry,
    decide_preparation_retry,
)
from app.domain.scheduling.models import (
    FirstBinding,
    Placement,
    SchedulingSnapshot,
    WorkerCapacity,
    WorkerObservation,
)
from app.domain.scheduling.resources import (
    DEFAULT_DEMAND,
    ResourceSnapshot,
    SchedulingDemand,
)
from app.persistence.database import (
    LIVE_FLOW_SQL,
    Database,
    Repository,
    Row,
    enum_values_sql,
    required,
)
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import (
    ACTIVE_ASSIGNMENT_SQL,
    CLEAR_BOUND_WORKER_SLOT_SQL,
    CLEAR_WORKER_SLOT_SQL,
    WORKSPACE_KINDS_SQL,
    WRITABLE_JOB_SQL,
    JobStore,
)
from app.persistence.notifications import NotificationStore
from app.persistence.results import RESOURCE_JOB_SQL
from app.persistence.reviews import ReviewStore
from app.persistence.scheduling import WaitStore
from app.persistence.stops import StopStore
from app.persistence.workers import CHARGED_SLOT_SQL

if TYPE_CHECKING:
    from app.github import GitHubError

_ASSIGNMENT_FLOW = (
    " EXISTS (SELECT 1 FROM flows current_flow WHERE current_flow.id=jobs.flow_id"
    " AND current_flow.current_attempt_id=jobs.attempt_id"
    " AND current_flow.state<>'archived')"
)

# Shared by demand and claims: demand publishes repositories, never job ownership.
# A missing delivery is valid during workspace initialization.
_SELECTED_AGENT = "COALESCE(a.coding_agent,owner.default_coding_agent,owner.coding_agent)"
_AGENT_ALLOWED = f"{_SELECTED_AGENT} = ANY(COALESCE(owner.allowed_coding_agents,ARRAY[owner.coding_agent]))"
_PENDING_JOB = (
    f"j.budget IS NULL AND j.kind IN {WORKSPACE_KINDS_SQL} AND j.attempt_id=f.current_attempt_id AND {LIVE_FLOW_SQL}"
    " AND NOT COALESCE(j.payload ? 'awaiting_turn',FALSE)"
    f" AND (a.delivery_state IS NULL OR a.delivery_state NOT IN {enum_values_sql(SUPERSEDING_DELIVERY_STATES)})"
)
_JOB_WAIT = f"""
CASE WHEN EXISTS (SELECT FROM execution_stops s WHERE s.flow_id=f.id AND s.state<>'confirmed')
     THEN 'stop_pending'
     WHEN EXISTS (SELECT FROM jobs prior WHERE prior.flow_id=f.id AND prior.id<>j.id
          AND {RESOURCE_JOB_SQL.replace('j.', 'prior.')} AND prior.budget IS NULL
          AND (prior.state='running' OR (prior.result_received_at IS NOT NULL AND prior.result_applied_at IS NULL)
               OR EXISTS (SELECT FROM workers held WHERE held.current_job_id=prior.id)))
     THEN 'prior_job'
     WHEN j.prepare_next_at>%s THEN 'prepare_backoff' END
"""
_ELIGIBLE_JOB = f" AND {_PENDING_JOB} AND {_AGENT_ALLOWED} AND ({_JOB_WAIT}) IS NULL"


_BOUND_SLOT = (
    "bound.worker_id=owner.worker_id AND bound.workspace=slot.workspace AND bound.generation=slot.generation"
    " AND (kind='initial' OR slot.reported_generation=slot.generation)"
)
_FREE_SLOT = "slot.inventory_epoch=owner.connection_epoch AND slot.current_job_id IS NULL"

# Reservations survive disconnects and incomplete inventories until the writer
# is known to have exited. The default slot does not consume repository capacity.
_EXECUTION_USED = """(
    SELECT count(*) FROM workers active
    WHERE active.worker_id=owner.worker_id AND active.repository IS NOT NULL
      AND active.current_job_id IS NOT NULL
)"""

_INFERENCE_SLOTS = (
    " FROM workers WHERE repository IS NULL AND status IN ('online','busy') AND NOT draining"
    " AND inventory_epoch=connection_epoch AND inference IS NOT NULL"
)
_RESOURCE_REPORTS = """EXISTS (SELECT FROM workers WHERE repository IS NULL AND execute
    AND resources IS NOT NULL AND status IN ('online','busy'))"""
_INFERENCE = """EXISTS (SELECT FROM workers WHERE repository IS NULL AND NOT draining
    AND status IN ('online','busy') AND inference->'formats' ? 'json')"""
# Once input is frozen an outstanding Ask remains a barrier even on disconnect.
_NEEDS_ASSESSMENT = f"""
j.kind='initial' AND j.payload->'placement'->'demand' IS NULL AND (
    (j.payload->'placement' IS NOT NULL AND (f.priority IS NULL OR
        NOT COALESCE((j.payload->'placement'->>'classification_only')::boolean,FALSE)))
    OR ({_INFERENCE} AND ({_RESOURCE_REPORTS} OR
        (f.priority IS NULL AND NOT EXISTS (SELECT FROM flow_executions x WHERE x.flow_id=f.id))))
)
"""


_CODING_SQL = (
    "SELECT j.id,j.flow_id,slot.workspace,slot.generation,bound.flow_id AS bound_flow"
    f", CASE WHEN a.coding_agent IS NULL THEN {_SELECTED_AGENT} END AS pin_agent"
    " FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id"
    " JOIN workers owner ON owner.worker_id=%s AND owner.repository IS NULL"
    " JOIN workers slot ON slot.worker_id=owner.worker_id AND slot.repository=f.repo"
    " LEFT JOIN flow_executions bound ON bound.flow_id=f.id AND bound.released_at IS NULL"
    " LEFT JOIN flow_executions occupied ON occupied.worker_id=slot.worker_id"
    " AND occupied.workspace=slot.workspace AND occupied.released_at IS NULL"
    " WHERE owner.connection_epoch=%s AND owner.execute AND owner.status IN ('online','busy')"
    f" AND {_EXECUTION_USED} < owner.execution_limit"
    f" AND {_FREE_SLOT} AND j.state='queued' AND (({_BOUND_SLOT})"
    " OR (bound.flow_id IS NULL AND occupied.flow_id IS NULL AND j.kind='initial'"
    " AND NOT owner.draining"
    " AND (SELECT count(*) FROM flow_executions active JOIN flows owned ON owned.id=active.flow_id"
    " WHERE active.worker_id=owner.worker_id AND active.released_at IS NULL"
    " AND owned.repo=f.repo)<owner.repo_workspace_limit))" + _ELIGIBLE_JOB
)

# Keep one row per queued Flow and candidate Worker, including the no-worker case.
_SCHEDULING_SQL = f"""
WITH pending AS (
    SELECT j.flow_id,j.id AS job_id,j.kind,j.payload->'placement'->'demand' AS demand,
           j.payload->'placement'->>'degraded' AS degraded,
           ({_NEEDS_ASSESSMENT}) AS assessing,j.created_at,f.repo,a.coding_agent, {_JOB_WAIT} AS job_wait
    FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id
    WHERE j.flow_id=ANY(%s) AND j.state='queued' AND {_PENDING_JOB}
), next_job AS (
    SELECT DISTINCT ON (flow_id) * FROM pending
    ORDER BY flow_id,(job_wait IS NOT NULL),created_at,job_id
), owners AS MATERIALIZED (
    SELECT owner.*,
       ARRAY(SELECT jsonb_build_array(active.id,active.assignment_token,initial.demand)
             FROM workers busy JOIN jobs active ON active.id=busy.current_job_id
             JOIN LATERAL (
                 SELECT j.payload->'placement'->'demand' AS demand FROM jobs j
                 WHERE j.flow_id=active.flow_id AND j.attempt_id=active.attempt_id AND j.kind='initial'
                   AND j.assigned_worker_id=busy.worker_id AND j.workspace=busy.workspace
                   AND j.generation=busy.generation
                 ORDER BY j.id DESC LIMIT 1
             ) initial ON TRUE
             WHERE busy.worker_id=owner.worker_id AND busy.repository IS NOT NULL) AS reservations
    FROM workers owner WHERE owner.repository IS NULL
)
SELECT a.flow_id,a.job_id,a.job_wait,a.demand,a.degraded,a.assessing,owner.resources,owner.resources_at,
       owner.reservations,
       owner.worker_id,owner.status AS connection,
       owner.inventory_epoch IS NOT DISTINCT FROM owner.connection_epoch AS inventory_ready,
       owner.repo_workspace_limit AS repo_limit, bound.flow_id IS NOT NULL AS bound,
       owner.execute AND ({_AGENT_ALLOWED}) AND
          (bound.flow_id IS NOT NULL OR (a.kind='initial' AND NOT owner.draining)) AS eligible,
       owner.execution_limit, {_EXECUTION_USED} AS execution_used, counts.*
FROM next_job a
LEFT JOIN flow_executions bound ON bound.flow_id=a.flow_id AND bound.released_at IS NULL
LEFT JOIN owners owner ON bound.flow_id IS NULL OR bound.worker_id=owner.worker_id
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE slot.inventory_epoch=owner.connection_epoch) AS inventory,
           count(*) FILTER (WHERE {CHARGED_SLOT_SQL}) AS charged,
           count(occupied.flow_id) AS bindings, count(slot.current_job_id) AS executing,
           count(*) FILTER (WHERE {_FREE_SLOT}
               AND ((bound.flow_id IS NULL AND occupied.flow_id IS NULL) OR ({_BOUND_SLOT}))) AS available,
           count(*) FILTER (WHERE slot.inventory_epoch=owner.connection_epoch AND {_BOUND_SLOT}) > 0 AS binding_matches
    FROM workers slot LEFT JOIN flow_executions occupied ON occupied.worker_id=slot.worker_id
        AND occupied.workspace=slot.workspace AND occupied.released_at IS NULL
    WHERE slot.worker_id=owner.worker_id AND slot.repository=a.repo
) counts
ORDER BY a.flow_id,owner.worker_id
"""


_TOUCH_WORKER_SEEN = (
    "UPDATE workers SET last_seen_at=%s WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s"
)


@dataclass(frozen=True)
class PushCredentialScope:
    """Signing target and workspace binding that must still match before delivery."""

    installation_id: int
    repo: str
    workspace: str
    generation: int


@dataclass(frozen=True)
class WorkspaceCandidate:
    id: int
    flow_id: int
    workspace: str
    generation: int
    bound_flow: int | None
    pin_agent: CodingBackend | None


@dataclass(frozen=True)
class PendingAssessment:
    """Input and scheduling facts read together for one assessment scan."""

    initial: Job
    priority: FlowPriority | None
    previously_bound: bool
    task_content: str | None
    resource_reports: bool


@dataclass(frozen=True)
class JobCandidate:
    id: int
    flow_id: int | None
    workspace: str | None


class AssignmentStore(Repository):
    """Ownership of a job by one worker slot, from claim to release.

    Every write is fenced by the assignment token, the worker's connection epoch and
    the slot's exact current claim. Locks are taken worker -> Flow -> job.
    """

    def _record_preparation_retry(
        self, current: Job, error: GitHubError | None, max_failures: int, window_seconds: float,
    ) -> PreparationRetry:
        retry = decide_preparation_retry(
            current, error, now=self._db.now(), max_failures=max_failures, window_seconds=window_seconds,
        )
        self._db.exec(
            "UPDATE jobs SET prepare_failures=%s,prepare_first_failed_at=%s,prepare_next_at=%s,"
            " prepare_last_error=%s,last_error=%s WHERE id=%s",
            (retry.failures, retry.first_failed_at, retry.next_at, retry.cause, retry.reason, current.id),
        )
        return retry

    def defer_assessment(
        self, initial: Job, error: GitHubError | None, *, max_failures: int, window_seconds: float,
    ) -> None:
        """Fence a failed pre-placement read and publish terminal errors to result recovery."""
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(initial.required_flow_id)
            current = tx.lock_job(initial.id)
            assignments = AssignmentStore(tx)
            if (current is None or current.kind is not JobKind.INITIAL
                    or current.state is not JobState.QUEUED or current.placement_content is not None
                    or current.prepare_failures != initial.prepare_failures
                    or not assignments._accepts_assignment(current, flow)):
                return
            retry = assignments._record_preparation_retry(current, error, max_failures, window_seconds)
            if retry.next_at is None:
                # Result application owns failure effects. Enter its inbox atomically without a slot.
                tx.exec("UPDATE jobs SET state='running' WHERE id=%s", (current.id,))
                terminal = Failed(job_id=current.id, assignment_token="control", error=retry.reason)
                JobStore(tx).record_control_result(current, terminal, retry.reason)

    def retire_assessed_initial(self, flow: Flow) -> Job | None:
        """Supersede only a completed placement decision under the workflow lock."""
        return self._db.one(
            "UPDATE jobs SET state='failed',last_error='Placement reassessment requested',updated_at=%s"
            " WHERE flow_id=%s AND attempt_id=%s AND kind='initial' AND state='queued'"
            " AND payload->'placement'->'demand' IS NOT NULL AND attempt=0"
            " AND NOT EXISTS (SELECT FROM flow_executions b WHERE b.flow_id=jobs.flow_id"
            " AND b.released_at IS NULL) RETURNING *",
            (self._db.now(), flow.id, flow.required_attempt_id), model=Job,
        )

    def freeze_assessment(self, initial: Job, content: str, *, classification_only: bool = False) -> bool:
        """Lock the Flow before freezing so a first-binding poll cannot rank stale input."""
        placement = {"content": content, "classification_only": classification_only}
        return self._db.exec("""
            WITH owner AS (
                SELECT id,current_attempt_id FROM flows WHERE id=%s AND state<>'archived' FOR NO KEY UPDATE
            )
            UPDATE jobs j SET payload=COALESCE(payload,'{}'::jsonb) || %s,
                prepare_failures=0,prepare_first_failed_at=NULL,
                prepare_next_at=NULL,prepare_last_error=NULL,last_error=NULL
            FROM owner WHERE j.flow_id=owner.id AND j.attempt_id=owner.current_attempt_id
              AND j.id=%s AND prepare_failures=%s AND j.state='queued' AND j.kind='initial'
              AND payload->'placement' IS NULL
        """, (initial.required_flow_id, Jsonb({"placement": placement}), initial.id, initial.prepare_failures)) == 1

    def finish_assessment(
        self, job_id: int, demand: SchedulingDemand | None, *, degraded: bool, priority: FlowPriority | None = None,
    ) -> None:
        """Publish validated fields together, ignoring superseded or already claimed INITIALs."""
        with self._db.transaction() as tx:
            owner = tx.scalar("SELECT flow_id FROM jobs WHERE id=%s", (job_id,))
            if owner is None or (flow := tx.lock_workflow(owner)) is None:
                return
            initial = tx.lock_job(job_id)
            if (initial is None or initial.kind is not JobKind.INITIAL or initial.state is not JobState.QUEUED
                    or initial.placement_content is None or not AssignmentStore(tx)._accepts_assignment(initial, flow)
                    or tx.exists("SELECT FROM flow_executions WHERE flow_id=%s AND released_at IS NULL", (flow.id,))):
                return
            if demand is not None:
                tx.exec(
                    "UPDATE jobs SET payload=jsonb_set(payload,'{placement}',(payload->'placement') || %s)"
                    " WHERE id=%s AND payload->'placement'->'demand' IS NULL",
                    (Jsonb({"demand": demand.model_dump(), "degraded": degraded}), job_id),
                )
            if priority is not None and flow.priority is None:
                FlowStore(tx).classify(flow.id, priority)
            # INITIAL is already queued, so the normal enqueue trigger will not fire.
            tx.exec("SELECT pg_notify('dispatch_' || md5(current_schema()), '')")

    def pending_assessments(self) -> list[PendingAssessment]:
        rows = self._db.all(f"""
            SELECT j.*,f.priority,b.flow_id IS NOT NULL AS previously_bound,
                   CASE WHEN j.payload->'placement' IS NULL THEN f.task_content END AS task_content,
                   {_RESOURCE_REPORTS} AS resource_reports
            FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id
            LEFT JOIN flow_executions b ON b.flow_id=f.id
            WHERE j.kind='initial' AND j.state='queued' AND {_PENDING_JOB}
              AND (b.flow_id IS NULL OR b.released_at IS NOT NULL)
              AND NOT EXISTS (SELECT FROM jobs call WHERE call.source_job_id=j.id
                              AND call.budget IS NOT NULL AND call.state IN ('queued','running'))
              AND {_NEEDS_ASSESSMENT} AND ({_JOB_WAIT}) IS NULL ORDER BY j.id
        """, (self._db.now(),))
        return [
            PendingAssessment(
                Job.model_validate(r), FlowPriority(r["priority"]) if r["priority"] else None,
                r["previously_bound"], r["task_content"], r["resource_reports"],
            )
            for r in rows
        ]

    def first_bindings(self, now: datetime) -> list[FirstBinding]:
        """Lock competitors across all repositories before reading capacity or locking Jobs."""
        rows = self._db.all(f"""
            SELECT f.id,f.repo,f.priority,f.scheduling_misses
            FROM flows f JOIN jobs j ON j.flow_id=f.id JOIN attempts a ON a.id=j.attempt_id
            WHERE j.kind='initial' AND j.state='queued' AND {_PENDING_JOB}
              AND NOT EXISTS (SELECT FROM flow_executions x WHERE x.flow_id=f.id)
              AND ({_JOB_WAIT}) IS NULL AND NOT ({_NEEDS_ASSESSMENT})
            ORDER BY j.created_at,j.id FOR NO KEY UPDATE OF f SKIP LOCKED
        """, (now,))
        # Multiple queued jobs must never reserve multiple slots for one Flow.
        return list(dict.fromkeys(
            FirstBinding(
                r["id"], r["repo"], FlowPriority.for_first_binding(r["priority"]), r["scheduling_misses"],
            ) for r in rows
        ))

    def scheduling_snapshot(self, flow_ids: list[int]) -> SchedulingSnapshot:
        """Decode one SQL snapshot without ranking workers or taking dispatch locks."""
        now = self._db.now()
        workers: dict[str, WorkerObservation] = {}
        placements: list[Placement] = []
        rows = self._db.all(_SCHEDULING_SQL, (now, flow_ids)) if flow_ids else []
        for row in rows:
            worker = row["worker_id"]
            resources = row.pop("resources")
            received = row.pop("resources_at")
            reservations = row.pop("reservations")
            if resources and worker not in workers:
                workers[worker] = WorkerObservation(
                    ResourceSnapshot.model_validate(resources), received, [
                        (
                            execution_call_id(job_id, token) if token else None,
                            SchedulingDemand.model_validate(budget) if budget is not None else DEFAULT_DEMAND,
                        )
                        for job_id, token, budget in reservations
                    ],
                )
            demand = row.pop("demand")
            placements.append(Placement(
                row.pop("flow_id"), row.pop("job_id"), row.pop("job_wait"),
                SchedulingDemand.model_validate(demand) if demand is not None else None,
                row.pop("degraded") == "true",
                row.pop("assessing"), WorkerCapacity(**row) if worker is not None else None,
            ))
        return SchedulingSnapshot(now, placements, workers)

    def idle_bindings(self, ids: list[int]) -> list[Row]:
        """Only explicit, current waits with no other work can close a cycle."""
        return self._db.all(
            "SELECT f.id AS holder,t.id AS target,x.worker_id,x.workspace,x.generation,s.repository"
            " FROM scheduling_edges e JOIN flows f ON f.current_attempt_id=e.source_attempt"
            " JOIN jobs src ON src.id=e.source_job AND src.attempt_id=e.source_attempt"
            " JOIN flows t ON t.current_attempt_id=e.target_attempt"
            " JOIN attempts a ON a.id=t.current_attempt_id"
            " JOIN flow_executions x ON x.flow_id=f.id AND x.released_at IS NULL"
            " JOIN workers s ON (s.worker_id,s.workspace,s.generation)=(x.worker_id,x.workspace,x.generation)"
            " JOIN workers w ON w.worker_id=s.worker_id AND w.repository IS NULL"
            f" WHERE {LIVE_FLOW_SQL} AND src.state='done' AND src.result_applied_at IS NOT NULL"
            " AND t.id=ANY(%s) AND t.id=ANY(f.child_flow_ids) AND coalesce(a.delivery_version,0)=0"
            " AND s.current_job_id IS NULL AND s.inventory_epoch=w.connection_epoch"
            " AND s.reported_generation=x.generation AND x.recovery_deadline IS NULL"
            " AND NOT EXISTS (SELECT FROM execution_stops WHERE flow_id=f.id AND state<>'confirmed')"
            " AND NOT EXISTS (SELECT FROM notify WHERE target_attempt=e.source_attempt"
            " AND state IN ('pending','processing','queued'))"
            " AND NOT EXISTS (SELECT FROM jobs j WHERE j.attempt_id=e.source_attempt AND"
            " (j.state IN ('queued','running') OR"
            " (j.result_received_at IS NOT NULL AND j.result_applied_at IS NULL)))"
            " ORDER BY x.worker_id,x.workspace,t.id", (ids,),
        )

    def workspace_demand(self, worker_id: str, epoch: str) -> dict[str, int]:
        """Return absolute local targets, reserving capacity for missing protected slots."""
        return {row["repo"]: row["target"] for row in self._db.all(
            "SELECT DISTINCT f.repo,owner.repo_workspace_limit-capacity.missing AS target"
            " FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id"
            " JOIN workers owner ON owner.worker_id=%s AND owner.repository IS NULL"
            " CROSS JOIN LATERAL (SELECT count(*) AS charged,"
            " count(*) FILTER (WHERE slot.inventory_epoch IS DISTINCT FROM owner.connection_epoch) AS missing"
            " FROM workers slot WHERE slot.worker_id=owner.worker_id AND slot.repository=f.repo"
            f" AND {CHARGED_SLOT_SQL}) capacity"
            " WHERE owner.connection_epoch=%s AND owner.status IN ('online','busy') AND owner.execute AND NOT owner.draining"
            " AND owner.inventory_epoch=owner.connection_epoch AND j.state='queued' AND j.kind='initial'"
            " AND NOT EXISTS (SELECT 1 FROM flow_executions e WHERE e.flow_id=f.id AND e.released_at IS NULL)"
            " AND capacity.charged < owner.repo_workspace_limit"
            + _ELIGIBLE_JOB + " ORDER BY f.repo", (worker_id, epoch, self._db.now()),
        )}

    def candidates(
        self, worker_id: str, epoch: str, now: datetime, *, execute: bool, allow_default: bool, first_job: int | None,
    ) -> tuple[list[JobCandidate], list[WorkerRecord]]:
        """One ordered queue across eligible resources. Recheck ownership under locks before binding."""
        workers = self._db.all(
            "SELECT *" + _INFERENCE_SLOTS + " AND current_job_id IS NULL"
            " ORDER BY last_assigned_at NULLS FIRST,worker_id", model=WorkerRecord,
        ) if allow_default else []
        available = any(w.worker_id == worker_id and w.connection_epoch == epoch for w in workers)
        rows = self._db.all(
            "SELECT q.id,q.flow_id,q.workspace FROM ("
            " SELECT id,flow_id,workspace FROM (" + _CODING_SQL + ") slots WHERE %s"
            " AND (id=%s OR EXISTS (SELECT FROM flow_executions x WHERE x.flow_id=slots.flow_id))"
            " UNION ALL SELECT id,flow_id,NULL FROM jobs WHERE %s AND state='queued'"
            f" AND budget IS NOT NULL AND {WRITABLE_JOB_SQL}"
            ") q JOIN jobs j ON j.id=q.id ORDER BY j.created_at,q.id,q.workspace",
            (worker_id, epoch, now, execute, first_job, available), row_factory=class_row(JobCandidate),
        )
        return rows, workers

    def lock_candidate(
        self, worker_id: str, epoch: str, now: datetime, candidate: JobCandidate,
    ) -> tuple[Flow | None, Job, WorkspaceCandidate | None] | None:
        """Lock the owning Flow before the job, rechecking any repository binding."""
        flow = None
        if candidate.flow_id is not None:
            flow = self._db.one(
                "SELECT * FROM flows WHERE id=%s FOR NO KEY UPDATE SKIP LOCKED",
                (candidate.flow_id,), model=Flow,
            )
            if flow is None:
                return None
        job = self._db.lock_job(candidate.id)
        if (job is None or job.state is not JobState.QUEUED or job.flow_id != candidate.flow_id
                or job.uses_workspace != (candidate.workspace is not None)):
            return None
        row = None
        if candidate.workspace is not None:
            row = self._db.one(
                _CODING_SQL + " AND j.id=%s AND slot.workspace=%s",
                (worker_id, epoch, now, candidate.id, candidate.workspace),
                row_factory=class_row(WorkspaceCandidate),
            )
            if row is None:
                return None
        return flow, job, row

    def bind_workspace(
        self, flow: Flow, row: WorkspaceCandidate, worker_id: str, now: datetime,
    ) -> bool:
        """Bind the selected workspace before claiming the job in the caller's transaction."""
        if self._db._bound_connection is None:
            raise ValueError("binding requires a locked scheduling transaction")
        if row.bound_flow is None and not self._db.exists(
            # Older databases require a value for the unused repo_identity column.
            "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at,repo_identity)"
            " VALUES (%s,%s,%s,%s,%s,'') ON CONFLICT(flow_id) DO UPDATE SET"
            " worker_id=EXCLUDED.worker_id,workspace=EXCLUDED.workspace,generation=EXCLUDED.generation,"
            " bound_at=EXCLUDED.bound_at,released_at=NULL"
            " WHERE flow_executions.released_at IS NOT NULL RETURNING flow_id",
            (row.flow_id, worker_id, row.workspace, row.generation, now),
        ):
            return False
        if row.pin_agent is not None:
            self._db.exec(
                "UPDATE attempts SET coding_agent=%s,updated_at=%s WHERE id=%s AND coding_agent IS NULL",
                (row.pin_agent, now, flow.required_attempt_id),
            )
        return True

    def claim_job(
        self,
        job: Job,
        worker_id: str,
        token: str,
        epoch: str,
        workspace: str,
        generation: int,
        *,
        flow: Flow | None = None,
    ) -> Job:
        """Commit the locked claim and count the reservation once."""
        if self._db._bound_connection is None:
            raise ValueError("claim requires a locked scheduling transaction")
        now = self._db.now()
        budget = job.budget
        assigned = self._db.one(
            "UPDATE jobs SET state='running',assigned_worker_id=%s,assignment_token=%s,"
            " workspace=%s,generation=%s,"
            " started_at=NULL,observed_session_id=NULL,dispatch_authorized_at=NULL,last_error=NULL,attempt=attempt+1,"
            " heartbeat_at=%s,lease_expires_at=%s,recovery_deadline=NULL,result_payload=NULL,"
            " result_digest=NULL,result_received_at=NULL,result_applied_at=NULL,updated_at=%s,budget=%s"
            " WHERE id=%s AND state='queued' RETURNING *",
            (worker_id, token, workspace, generation, now,
             now + self._db.lease_duration, now,
             Jsonb(budget.model_dump(mode="json")) if budget else None, job.id),
            model=Job,
        )
        claimed = self._db.exec(
            "UPDATE workers SET current_job_id=%s,last_assigned_at=%s,"
            " last_seen_at=CASE WHEN repository IS NULL THEN %s ELSE last_seen_at END"
            " WHERE worker_id=%s AND workspace=%s AND generation=%s AND (repository IS NOT NULL)=%s"
            " AND current_job_id IS NULL",
            (job.id, now, now, worker_id, workspace, generation, job.uses_workspace),
        )
        if claimed != 1:
            raise ValueError("assignment lost its locked workspace generation")
        if job.uses_workspace:
            WaitStore(self._db).resume(required(flow).required_attempt_id)
            FlowStore(self._db).transition(required(flow), FlowEvent.JOB_CLAIMED, now=now)
        return required(assigned)

    def _workspace_job(self, job_id: int) -> Job | None:
        candidate = JobStore(self._db).get_job(job_id)
        return candidate if candidate is not None and candidate.uses_workspace else None

    @contextmanager
    def _locked_workspace_job(self, job_id: int) -> Iterator[tuple[Database, Job, Flow | None] | None]:
        candidate = self._workspace_job(job_id)
        if candidate is None:
            yield None
            return
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(candidate.required_flow_id)
            yield tx, candidate, flow

    def _accepts_assignment(self, job: Job, flow: Flow | None) -> bool:
        if flow is None or not flow.accepts(job.kind) or flow.current_attempt_id != job.attempt_id:
            return False
        delivery = AttemptStore(self._db).get_delivery(job.required_flow_id)
        return delivery is None or not delivery.supersedes(job.kind)

    def authorize_dispatch(self, job_id: int, worker_id: str, token: str, epoch: str) -> Job | None:
        """Fence the queue head and return the exact Job authorized for the wire."""
        candidate = JobStore(self._db).get_job(job_id)
        if candidate is None or not (candidate.uses_workspace or candidate.budget is not None):
            return None
        with self._db.transaction() as tx:
            # Worker → Flow → Job. A standalone inference has no Flow to lock.
            flow = None
            if candidate.flow_id is None:
                tx.lock_worker(worker_id)
            else:
                flow = tx.lock_workflow(candidate.flow_id)
            assignments = AssignmentStore(tx)
            job = tx.lock_job(job_id)
            if job is None or not assignments.assignment_active(job_id, worker_id, token, epoch):
                return None
            if job.result_received_at is not None:
                return None
            now = tx.now()
            call = None
            lease = job.lease_expires_at
            if job.budget is None and (lease is None or lease <= now):
                return None
            if job.budget is not None:
                if job.dispatch_authorized_at is not None:
                    return None
                call = JobStore(tx).prepare_locked_call(job, flow, now)
                if call is None:
                    return None
            elif not assignments._accepts_assignment(job, flow):
                return None
            if job.dispatch_authorized_at is None:
                lease = now + tx.lease_duration

            return tx.one(
                "UPDATE jobs SET dispatch_authorized_at=COALESCE(dispatch_authorized_at,%s),"
                " lease_expires_at=%s, budget=%s, updated_at=%s"
                " WHERE id=%s RETURNING *",
                (now, lease, Jsonb(call.model_dump(mode="json")) if call else None,
                 now, job_id), model=Job,
            )

    def observe_session(self, job_id: int, worker_id: str, token: str, epoch: str, session_id: str) -> None:
        """Keep a read hint only. Never start, renew or resume an assignment here."""
        with self._locked_workspace_job(job_id) as locked:
            if locked is None:
                return
            tx, _, flow = locked
            job = tx.one(
                f"SELECT * FROM jobs WHERE {ACTIVE_ASSIGNMENT_SQL} AND {_ASSIGNMENT_FLOW}"
                " AND kind='coding' AND started_at IS NOT NULL AND result_received_at IS NULL"
                " AND lease_expires_at>%s AND recovery_deadline IS NULL FOR UPDATE",
                (job_id, worker_id, token, epoch, tx.now()), model=Job,
            )
            if job is None or job.attempt_id is None or StopStore(tx).has_pending(job.required_flow_id):
                return
            binding = FlowStore(tx).get_flow_execution(job.required_flow_id)
            if (flow is None or flow.archive_reason or not flow.accepts(JobKind.CODING)
                    or binding is None or binding.released_at is not None or binding.worker_id != worker_id
                    or (binding.workspace, binding.generation) != (job.workspace, job.generation)):
                return
            attempt = AttemptStore(tx).get_current_attempt(flow)
            if attempt.coding_agent != "codex":
                return
            if any(sid and sid != session_id for sid in (attempt.codex_session_id, job.observed_session_id)):
                logger.warning("Ignoring conflicting session observation for job {}", job_id)
                return
            if job.observed_session_id is None:
                tx.exec("UPDATE jobs SET observed_session_id=%s WHERE id=%s", (session_id, job_id))

    def start_assignment(
        self, job_id: int, attempt_id: int | None, worker_id: str, token: str, connection_epoch: str = "",
    ) -> bool:
        now = self._db.now()
        with self._db.transaction() as tx:
            candidate = JobStore(tx).get_job(job_id)
            if candidate is None or candidate.attempt_id != attempt_id:
                return False
            if candidate.flow_id is None:
                tx.lock_worker(worker_id)
            else:
                tx.lock_workflow(candidate.flow_id)
            job = tx.one(
                f"SELECT flow_id,kind,workspace,generation FROM jobs WHERE {ACTIVE_ASSIGNMENT_SQL}"
                f" AND started_at IS NULL AND ((budget IS NULL AND {_ASSIGNMENT_FLOW})"
                " OR (budget IS NOT NULL AND dispatch_authorized_at IS NOT NULL"
                " AND budget->>'assignment_epoch'=%s)) FOR UPDATE",
                (job_id, worker_id, token, connection_epoch, connection_epoch),
            )
            if job is None or candidate.uses_workspace and not tx.exists(
                "SELECT 1 FROM flow_executions e WHERE e.flow_id=%s AND e.worker_id=%s"
                " AND e.released_at IS NULL AND e.workspace=%s AND e.generation=%s",
                (job["flow_id"], worker_id, job["workspace"], job["generation"]),
            ):
                return False
            started = tx.exec(
                "UPDATE jobs SET started_at=%s, heartbeat_at=%s, lease_expires_at=%s, updated_at=%s"
                " WHERE id=%s AND state=%s AND assigned_worker_id=%s AND assignment_token=%s AND started_at IS NULL",
                (now, now, now + self._db.lease_duration, now, job_id, JobState.RUNNING, worker_id, token),
            )
            if started == 1 and candidate.continues_pr:
                # Count in the same transaction as Started: a control crash before feedback
                # relay bookkeeping must not leave a real invocation outside the revision cap.
                tx.exec(
                    "UPDATE attempts SET revision_cycles=revision_cycles+1,updated_at=%s WHERE id=%s",
                    (now, attempt_id),
                )
            return started == 1

    def heartbeat_assignment(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str = "",
    ) -> bool:
        """Renew the lease for either slot."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            updated = tx.exec(
                "UPDATE jobs SET heartbeat_at=%s,"
                " lease_expires_at=%s,updated_at=%s"
                f" WHERE {ACTIVE_ASSIGNMENT_SQL}"
                " AND ((budget IS NOT NULL AND started_at IS NOT NULL AND budget->>'assignment_epoch'=%s) OR"
                " (budget IS NULL AND (started_at IS NOT NULL OR (lease_expires_at>%s AND EXISTS"
                " (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.state<>'archived')))))",
                (now, now + self._db.lease_duration, now, job_id, worker_id, token,
                 connection_epoch, connection_epoch, now),
            )
            if updated == 1:
                tx.exec(_TOUCH_WORKER_SEEN, (now, worker_id, connection_epoch))
        return updated == 1

    def resume_assignment(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str,
    ) -> bool:
        """Resume only work whose start was recorded."""
        now = self._db.now()
        with self._locked_workspace_job(job_id) as locked:
            if locked is None:
                return False
            tx, _, _ = locked
            resumed = tx.exec(
                "UPDATE jobs SET recovery_deadline=NULL, heartbeat_at=%s,"
                " lease_expires_at=%s, updated_at=%s"
                f" WHERE {ACTIVE_ASSIGNMENT_SQL} AND budget IS NULL AND {_ASSIGNMENT_FLOW}"
                " AND started_at IS NOT NULL"
                " AND (recovery_deadline IS NULL OR recovery_deadline>%s OR EXISTS"
                " (SELECT 1 FROM flows f JOIN flow_executions e ON e.flow_id=f.id"
                " JOIN attempts a ON a.id=f.current_attempt_id WHERE f.id=jobs.flow_id"
                " AND a.delivery_branch IS NOT NULL AND f.state<>'archived'"
                " AND e.released_at IS NULL AND e.worker_id=jobs.assigned_worker_id))",
                (now, now + self._db.lease_duration, now, job_id, worker_id, token, connection_epoch, now),
            )
            if resumed == 1:
                tx.exec(_TOUCH_WORKER_SEEN, (now, worker_id, connection_epoch))
        return resumed == 1

    def assignment_active(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str = "",
    ) -> bool:
        return self._db.exists(
            f"SELECT 1 FROM jobs WHERE {ACTIVE_ASSIGNMENT_SQL}"
            " AND (budget IS NULL OR budget->>'assignment_epoch'=%s)",
            (job_id, worker_id, token, connection_epoch, connection_epoch),
        )

    def push_credential_scope(
        self, job_id: int, worker_id: str, token: str, epoch: str,
    ) -> PushCredentialScope | None:
        """Read signing authority in one snapshot without renewing or recovering the lease."""
        return self._db.one(
            "SELECT f.installation_id,f.repo,jobs.workspace,jobs.generation FROM jobs"
            " JOIN flows f ON f.id=jobs.flow_id AND f.current_attempt_id=jobs.attempt_id"
            f" WHERE {ACTIVE_ASSIGNMENT_SQL} AND f.installation_id IS NOT NULL"
            " AND jobs.kind IN ('initial','coding') AND jobs.started_at IS NOT NULL"
            " AND jobs.result_received_at IS NULL AND jobs.lease_expires_at>%s"
            " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=f.id"
            " AND (s.state<>'confirmed' OR (s.job_id=jobs.id AND s.assignment_token=jobs.assignment_token)))",
            (job_id, worker_id, token, epoch, self._db.now()), model=PushCredentialScope,
        )

    def record_assignment_result(
        self,
        job_id: int,
        worker_id: str,
        token: str,
        connection_epoch: str,
        terminal: TerminalPayload,
    ) -> str:
        """Persist a fenced business outcome before domain-side result application."""
        return self._record_result(job_id, worker_id, token, connection_epoch, terminal, source="worker")

    def _record_result(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str,
        terminal: TerminalPayload, *, source: Literal["worker", "control"],
    ) -> str:
        if terminal.job_id != job_id or terminal.assignment_token != token:
            raise ValueError("terminal does not match its assignment")
        payload = ResultInbox(source=source, terminal=terminal).model_dump(mode="json")
        digest = terminal_digest(terminal)
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            row = tx.one(
                "SELECT * FROM jobs WHERE id=%s AND assigned_worker_id=%s AND assignment_token=%s"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=%s"
                " AND repository IS NULL AND connection_epoch=%s) FOR UPDATE",
                (job_id, worker_id, token, worker_id, connection_epoch), model=Job,
            )
            if row is None:
                return "rejected"
            if requires_journal(terminal) != row.uses_workspace:
                return "rejected"
            if row.budget is not None and (
                    row.state is not JobState.RUNNING or row.dispatch_authorized_at is None
                    or row.budget.assignment_epoch != connection_epoch):
                return "rejected"
            if row.budget is not None:
                busy = isinstance(terminal, Failed) and isinstance(terminal.error, AskFailure) and terminal.error.code == "busy"
                if source == "worker" and row.started_at is None and not busy:
                    return "rejected"
                if source == "control" and row.started_at is not None:
                    return "rejected"
            if row.result_digest is not None:
                if row.result_digest != digest:
                    return "conflict"
                return "applied" if row.result_applied_at is not None else "pending"
            if isinstance(terminal, Succeeded) and execution_result_kind(terminal.result) != row.execution_kind:
                return "rejected"
            if not AssignmentStore(tx).assignment_active(job_id, worker_id, token, connection_epoch):
                return "rejected"
            if (isinstance(terminal, Succeeded) and isinstance(terminal.result, CodingResult)
                    and terminal.result.output and terminal.result.output.finish):
                if not row.started_at or StopStore(tx).has_pending(row.required_flow_id):
                    return "rejected"
                task = JobStore.frozen_coding(row)
                notify = terminal.result.output.finish.notify
                if notify is None:
                    notify = task.turn.notify if task.turn else []
                # Pin non-source recipients at receipt, before delayed result processing.
                targets = NotificationStore(tx).targets(notify, task.turn, task.notification_batch)
                tx.exec("UPDATE jobs SET payload=payload || %s WHERE id=%s",
                        (Jsonb({"notification_targets": targets}), job_id))
            stored = tx.exec(
                "UPDATE jobs SET result_payload=%s, result_digest=%s, result_received_at=%s, updated_at=%s"
                " WHERE id=%s AND state=%s",
                (Jsonb(payload), digest, now, now, job_id, JobState.RUNNING),
            )
            return "pending" if stored == 1 else "rejected"

    def finish_assignment(
        self, job_id: int, worker_id: str, token: str, state: JobState, connection_epoch: str = "",
    ) -> bool:
        if state not in (JobState.DONE, JobState.FAILED):
            raise ValueError("remote assignments can only finish as done or failed")
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            finished = tx.exec(
                "UPDATE jobs SET state=%s, result_applied_at=COALESCE(result_applied_at,%s), updated_at=%s"
                f" WHERE {ACTIVE_ASSIGNMENT_SQL} AND budget IS NULL",
                (state, now, now, job_id, worker_id, token, connection_epoch),
            )
            if finished == 1:
                tx.exec(CLEAR_WORKER_SLOT_SQL, (job_id,))
        return finished == 1

    def _lock_preparation(self, job_id: int, worker: str, token: str, epoch: str) -> tuple[Flow | None, Job] | None:
        job = self._workspace_job(job_id)
        if job is None:
            return None
        flow = self._db.lock_workflow(job.required_flow_id)
        current = self._db.lock_job(job_id)
        if (current is None or current.started_at is not None or current.result_received_at is not None
                or current.lease_expires_at is None or current.lease_expires_at <= self._db.now()
                or not self.assignment_active(job_id, worker, token, epoch)):
            return None
        return flow, current

    def reject_assignment(
        self, job_id: int, worker: str, token: str, epoch: str,
    ) -> bool:
        """Persist a control failure only for a current, dispatched but unstarted assignment.

        A peer's error supplies correlation, not a terminal result or stop proof. Lock in
        the same worker/workflow/job order as start, cancel, reconnect and result writers.
        Result application alone may commit this outcome and release its slot afterwards.
        """
        with self._db.transaction() as tx:
            assignments = AssignmentStore(tx)
            tx.lock_worker(worker)
            job = JobStore(tx).get_job(job_id)
            if job is None:
                return False
            reason = "assignment payload failed validation"
            terminal = Failed(job_id=job_id, assignment_token=token,
                              error=reason if job.uses_workspace else AskFailure(code="invalid_response"))
            if job.uses_workspace and not assignments._rejectable(job_id, worker, token, epoch):
                return False
            return assignments._record_result(job_id, worker, token, epoch, terminal, source="control") == "pending"

    def _rejectable(self, job_id: int, worker: str, token: str, epoch: str) -> bool:
        tx = self._db
        locked = self._lock_preparation(job_id, worker, token, epoch)
        if locked is None:
            return False
        flow, current = locked
        if (current.result_payload is not None
                or current.result_digest is not None or current.result_applied_at is not None):
            return False
        binding = FlowStore(tx).get_flow_execution(current.required_flow_id)
        return not (
            not self._accepts_assignment(current, flow)
            or binding is None
            or binding.worker_id != worker
            or binding.released_at is not None
            or not tx.exists(
                "SELECT 1 FROM workers WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s"
                " AND EXISTS (SELECT 1 FROM workers slot WHERE slot.worker_id=workers.worker_id"
                " AND slot.current_job_id=%s) AND EXISTS (SELECT 1 FROM jobs WHERE id=%s"
                " AND dispatch_authorized_at>=%s)"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops WHERE flow_id=%s AND state!='confirmed')",
                (worker, epoch, job_id, job_id, binding.bound_at, current.flow_id),
            )
        )

    def clear_preparation(self, job_id: int, worker: str, token: str, epoch: str) -> bool:
        """Clear the read budget only for the same successful, un-dispatched preparation."""
        with self._db.transaction() as tx:
            if AssignmentStore(tx)._lock_preparation(job_id, worker, token, epoch) is None:
                return False
            tx.exec(
                "UPDATE jobs SET prepare_failures=0,prepare_next_at=NULL,prepare_first_failed_at=NULL,"
                " prepare_last_error=NULL WHERE id=%s", (job_id,),
            )
            return True

    def defer_preparation(
        self, job_id: int, worker: str, token: str, epoch: str, error: GitHubError | None,
        *, max_failures: int, window_seconds: float,
    ) -> JobState | None:
        """Atomically retry or fail a read; None rejects stale assignment evidence.

        A missing error means the persisted window expired before issuing another request.
        The caller has not emitted Assignment and must complete the ordinary result path on failure.
        """
        with self._db.transaction() as tx:
            assignments = AssignmentStore(tx)
            locked = assignments._lock_preparation(job_id, worker, token, epoch)
            if locked is None:
                return None
            flow, current = locked
            if not assignments._accepts_assignment(current, flow):
                return JobState.DONE
            retry = assignments._record_preparation_retry(current, error, max_failures, window_seconds)
            if retry.next_at is None:
                terminal = Failed(job_id=job_id, assignment_token=token, error=retry.reason)
                JobStore(tx).record_control_result(current, terminal, retry.reason)
                return JobState.FAILED
            if not assignments.requeue_assignment(job_id, worker, token, epoch):
                raise ValueError("locked preparation could not be requeued")
            return JobState.QUEUED

    def requeue_assignment(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str = "",
    ) -> bool:
        candidate = self._workspace_job(job_id)
        if candidate is None:
            return False
        with FlowStore(self._db).locked(candidate.required_flow_id) as context:
            tx, flow = context.database, context.flow
            requeued = tx.exec(
                "UPDATE jobs SET state=%s, assigned_worker_id=NULL, assignment_token=NULL,"
                " workspace=NULL,generation=NULL, heartbeat_at=NULL, updated_at=%s"
                f" WHERE {ACTIVE_ASSIGNMENT_SQL} AND started_at IS NULL"
                " AND result_received_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.job_id=jobs.id AND s.state!='confirmed')",
                (JobState.QUEUED, self._db.now(), candidate.id, worker_id, token, connection_epoch),
            )
            if requeued == 1:
                if flow is not None and flow.current_attempt_id == candidate.attempt_id:
                    FlowStore(tx).transition(flow, FlowEvent.ASSIGNMENT_REQUEUED)
                tx.exec(
                    CLEAR_BOUND_WORKER_SLOT_SQL,
                    (worker_id, candidate.workspace, candidate.generation, candidate.id),
                )
        return requeued == 1

    def retire_queued_work(self, flow_id: int, *, reason: str = "Flow cancelled", keep_pending_turns: bool = False) -> None:
        """Retire a Flow's pending review, queued or never-dispatched jobs, and inference calls.

        Work that may have started is left alone: ending it requires stop proof.
        """
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(flow_id)
            ReviewStore(tx).cancel(flow_id)
            tx.exec(
                "WITH retired AS (UPDATE jobs SET state=%s, last_error=%s, updated_at=%s WHERE flow_id=%s"
                " AND budget IS NULL AND (NOT %s OR NOT COALESCE(payload ? 'awaiting_turn',FALSE))"
                " AND (state=%s OR (state='running' AND started_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND EXISTS (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.archive_reason IS NOT NULL)))"
                " AND result_received_at IS NULL RETURNING id)"
                " UPDATE workers SET current_job_id=NULL WHERE current_job_id IN (SELECT id FROM retired)",
                (JobState.FAILED, reason, self._db.now(), flow_id, keep_pending_turns, JobState.QUEUED),
            )
            if flow is not None:
                JobStore(tx).cancel_standalone_asks(flow_id, flow=flow)

    def sweep_expired_assignments(self) -> tuple[int, int]:
        """Apply pure recovery decisions under the existing worker-first transaction fence."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_workers()
            # Worker -> Flow -> Job, also for recovery. Never wait for a Flow
            # after locking its job while a result writer holds the opposite order.
            flows = {
                flow.id: flow for flow in tx.all(
                    "SELECT * FROM flows WHERE NOT history_only AND id IN (SELECT flow_id FROM jobs WHERE state IN ('queued','running')"
                    " UNION SELECT flow_id FROM flow_executions WHERE released_at IS NULL) ORDER BY id FOR NO KEY UPDATE",
                    model=Flow,
                )
            }
            jobs = JobStore(tx)
            requeued = failed = 0
            # Assignment/result/stop writers acquire these worker locks too. Keep
            # facts and updates in this transaction, and lock selected jobs before
            # deciding so a received result cannot be overwritten by a stale read.
            candidates = tx.all(
                "SELECT jobs.*, EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=jobs.flow_id"
                " AND s.state!='confirmed') AS has_pending_stop FROM jobs"
                f" WHERE {WRITABLE_JOB_SQL} AND kind IN {WORKSPACE_KINDS_SQL}"
                " AND ((budget IS NOT NULL AND state IN ('queued','running'))"
                " OR (budget IS NULL AND state='running' AND (lease_expires_at<=%s OR recovery_deadline<=%s)))"
                " ORDER BY id FOR UPDATE",
                (now, now),
            )
            resumed: set[int] = set()
            blocked: set[int] = set()
            providers: list[InferenceCapability] | None = None
            for row in candidates:
                job = Job.model_validate(row)
                flow = flows.get(job.flow_id) if job.flow_id is not None else None
                available = None
                if job.state is JobState.QUEUED and job.budget is not None and job.source_job_id is not None:
                    if providers is None:
                        providers = [
                            InferenceCapability.model_validate(w["inference"])
                            for w in tx.all("SELECT inference" + _INFERENCE_SLOTS)
                        ]
                    request = AskTask.from_job(job).input
                    assert isinstance(request, StandaloneAskInput)
                    available = any(provider.supports(request) for provider in providers)
                state = jobs.recover_locked(
                    job, flow, now=now, has_pending_stop=row["has_pending_stop"], provider_available=available,
                )
                if state is JobState.QUEUED and job.state is JobState.RUNNING:
                    requeued += 1
                    if job.uses_workspace:
                        resumed.add(job.required_flow_id)
                elif state is JobState.FAILED:
                    failed += 1
                    if job.uses_workspace:
                        blocked.add(job.required_flow_id)
            for flow_id in sorted(resumed):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.ASSIGNMENT_REQUEUED, now=now)
            for flow_id in sorted(blocked):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.EXECUTION_UNCERTAIN, now=now)
                StopStore(tx).request(flow_id)
        return requeued, failed
