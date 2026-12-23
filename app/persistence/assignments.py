"""Fenced job assignments: claims, leases, preparation retries, and expiry recovery."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from collections.abc import Set as AbstractSet
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

from loguru import logger
from psycopg.types.json import Jsonb

from app.contracts.console import Scheduling
from app.contracts.protocol.execution import (
    CodingResult,
    Failed,
    Succeeded,
    TerminalPayload,
    execution_call_id,
    execution_result_kind,
    terminal_digest,
)
from app.contracts.protocol.inference import InferenceResult
from app.contracts.receipts import ResultInbox
from app.domain.attempts import SUPERSEDING_DELIVERY_STATES
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import InferenceFailure, InferenceTask
from app.domain.inference_policy import (
    MAX_INFERENCE_ATTEMPTS,
    choose_inference_worker,
    plan_inference_attempt,
    resolve_inference_backend,
)
from app.domain.models import (
    CodingBackend,
    Flow,
    Job,
    JobKind,
    JobState,
    WorkerRecord,
)
from app.domain.recovery_policy import (
    RECOVERY_BLOCKED,
    JobRecoveryFacts,
    PreparationRetry,
    RecoveryAction,
    decide_job_recovery,
    decide_preparation_retry,
)
from app.domain.resources import DEFAULT_DEMAND, ResourceSnapshot, SchedulingDemand, resource_fit
from app.persistence.database import (
    LIVE_FLOW_SQL,
    Database,
    Repository,
    Row,
    enum_values_sql,
    required,
)
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.inference import InferenceStore
from app.persistence.jobs import (
    CLEAR_BOUND_WORKER_SLOT_SQL,
    CLEAR_WORKER_SLOT_SQL,
    CURRENT_WORKSPACE_SQL,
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

_ACTIVE_ASSIGNMENT = (
    "jobs.id=%s AND jobs.state='running' AND jobs.assigned_worker_id=%s AND jobs.assignment_token=%s"
    " AND EXISTS (SELECT 1 FROM workers WHERE repository IS NULL"
    " AND worker_id=jobs.assigned_worker_id AND connection_epoch=%s) AND " + CURRENT_WORKSPACE_SQL
)

# Shared by demand and claims: demand publishes repositories, never job ownership.
# A missing delivery is valid during workspace initialization.
_SELECTED_AGENT = "COALESCE(a.coding_agent,owner.default_coding_agent,owner.coding_agent)"
_AGENT_ALLOWED = f"{_SELECTED_AGENT} = ANY(COALESCE(owner.allowed_coding_agents,ARRAY[owner.coding_agent]))"
_PENDING_JOB = (
    f"j.kind IN {WORKSPACE_KINDS_SQL} AND j.attempt_id=f.current_attempt_id AND {LIVE_FLOW_SQL}"
    " AND NOT COALESCE(j.payload ? 'awaiting_turn',FALSE)"
    f" AND (a.delivery_state IS NULL OR a.delivery_state NOT IN {enum_values_sql(SUPERSEDING_DELIVERY_STATES)})"
)
_JOB_WAIT = f"""
CASE WHEN EXISTS (SELECT FROM execution_stops s WHERE s.flow_id=f.id AND s.state<>'confirmed')
     THEN 'stop_pending'
     WHEN EXISTS (SELECT FROM jobs prior WHERE prior.flow_id=f.id AND prior.id<>j.id
          AND {RESOURCE_JOB_SQL.replace('j.', 'prior.')} AND prior.kind<>'inference'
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
# is known to have exited. The default row belongs to the independent inference lane.
_EXECUTION_USED = """(
    SELECT count(*) FROM workers active
    WHERE active.worker_id=owner.worker_id AND active.repository IS NOT NULL
      AND active.current_job_id IS NOT NULL
)"""

# Legacy fleets and installations without a JSON inference lane can claim immediately.
_NEEDS_ASSESSMENT = """
j.kind='initial' AND j.demand IS NULL AND (j.assessment IS NOT NULL OR (
    EXISTS (SELECT FROM workers WHERE repository IS NULL AND execute
            AND resources IS NOT NULL AND status IN ('online','busy'))
    AND EXISTS (SELECT FROM workers WHERE repository IS NULL AND NOT draining
            AND status IN ('online','busy') AND inference->'formats' ? 'json')
))
"""

# Keep one row per queued Flow and candidate Worker, including the no-worker case.
_SCHEDULING_SQL = f"""
WITH pending AS (
    SELECT j.flow_id,j.id AS job_id,j.kind,j.demand,j.assessment->>'degraded' AS degraded,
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
             JOIN jobs initial ON initial.attempt_id=active.attempt_id AND initial.kind='initial'
             WHERE busy.worker_id=owner.worker_id AND initial.assigned_worker_id=owner.worker_id
               AND initial.placed_at IS NOT NULL) AS reservations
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


@dataclass(frozen=True)
class WorkerCapacity:
    worker_id: str
    connection: str
    inventory_ready: bool
    repo_limit: int
    execution_limit: int
    execution_used: int
    bound: bool
    eligible: bool
    inventory: int
    charged: int
    bindings: int
    executing: int
    available: int
    binding_matches: bool
    resource_reason: str | None = None
    score: float | None = None

    @property
    def quota_bound(self) -> bool:
        return not self.bound and self.bindings >= self.repo_limit

    @property
    def reason(self) -> str | None:
        if not self.eligible:
            return "no_eligible_worker"
        if self.connection not in ("online", "busy"):
            return "worker_offline"
        if not self.inventory_ready:
            return "inventory_pending"
        if self.bound:
            if not self.binding_matches:
                return "binding_mismatch"
            if not self.available:
                return "workspace_busy"
        elif self.resource_reason:
            return self.resource_reason
        elif self.quota_bound:
            return "repo_full"
        elif not self.available:
            return "provisioning" if self.charged < self.repo_limit else "repo_full"
        return "worker_full" if self.execution_used >= self.execution_limit else None


@dataclass(frozen=True)
class SchedulingStatus:
    flow_id: int
    job_id: int
    observed_at: datetime
    job_wait: str | None
    candidates: list[WorkerCapacity]
    tier: str | None = None
    degraded: bool = False
    can_reassess: bool = False

    def permits(self, worker_id: str) -> WorkerCapacity | None:
        if self.job_wait:
            return None
        winner = self.winner()
        if winner:
            return winner if winner.worker_id == worker_id else None
        return next((w for w in self.candidates if w.worker_id == worker_id and not w.reason), None)

    def winner(self) -> WorkerCapacity | None:
        ready = [w for w in self.candidates if w.reason is None]
        if not any(w.score is not None for w in ready):
            return None
        return min(ready, key=lambda w: (-(w.score or 0), w.execution_used / w.execution_limit, w.worker_id))

    @property
    def summary(self) -> Scheduling:
        result = self._summary()
        if self.tier:
            scores = [w.score for w in self.candidates if w.score is not None and w.reason is None]
            return result.model_copy(update={
                "tier": self.tier, "degraded": self.degraded, "can_reassess": self.can_reassess, "scores": sorted(scores, reverse=True),
            })
        return result

    def _summary(self) -> Scheduling:
        """Select the closest path to readiness without exposing worker identities."""
        if self.job_wait:
            return Scheduling(state="waiting", reason=self.job_wait)
        reasons = {worker.reason for worker in self.candidates}
        if None in reasons:
            return Scheduling(state="ready")
        for reason in ("worker_full", "workspace_busy", "provisioning", "repo_full", "inventory_pending", "worker_offline",
                       "resources_pending", "resources_unknown", "gpu_unavailable", "platform_mismatch"):
            if reason in reasons:
                return Scheduling(state="waiting", reason=reason)
        reason = "binding_mismatch" if "binding_mismatch" in reasons else "no_eligible_worker"
        return Scheduling(state="unschedulable", reason=reason)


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


def _stored_demand(value: Row | None) -> SchedulingDemand:
    """Read v1 queued jobs and reservations without restoring numeric admission limits."""
    if not value:
        return DEFAULT_DEMAND
    constraints = value["hard_constraints"]
    choices = {key: constraints[key] for key in ("os", "arch", "gpu_backend") if constraints.get(key)}
    if constraints.get("min_vram_bytes"):
        choices.setdefault("gpu_backend", "required")
    return SchedulingDemand.model_validate({**value, "hard_constraints": choices})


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
                    or current.state is not JobState.QUEUED or current.assessment is not None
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
            " AND demand IS NOT NULL AND placed_at IS NULL"
            " AND NOT EXISTS (SELECT FROM flow_executions b WHERE b.flow_id=jobs.flow_id"
            " AND b.released_at IS NULL) RETURNING *",
            (self._db.now(), flow.id, flow.required_attempt_id), model=Job,
        )

    def freeze_assessment(self, initial: Job, content: str) -> bool:
        return self._db.exec(
            "UPDATE jobs SET assessment=%s,prepare_failures=0,prepare_first_failed_at=NULL,"
            " prepare_next_at=NULL,prepare_last_error=NULL,last_error=NULL"
            " WHERE id=%s AND prepare_failures=%s AND state='queued' AND kind='initial'"
            " AND assessment IS NULL AND demand IS NULL AND " + _ASSIGNMENT_FLOW,
            (Jsonb({"content": content}), initial.id, initial.prepare_failures),
        ) == 1

    def finish_assessment(self, job_id: int, demand: SchedulingDemand, *, degraded: bool) -> None:
        with self._db.transaction() as tx:
            changed = tx.exec(
                "UPDATE jobs SET demand=%s, assessment=assessment || %s"
                " WHERE id=%s AND state='queued' AND kind='initial' AND demand IS NULL"
                " AND assessment->>'content' IS NOT NULL AND " + _ASSIGNMENT_FLOW,
                (Jsonb(demand.model_dump()), Jsonb({"degraded": degraded}), job_id),
            )
            if changed:
                # INITIAL is already queued, so the normal enqueue trigger will not fire.
                tx.exec("SELECT pg_notify('dispatch_' || md5(current_schema()), '')")

    def pending_assessments(self) -> list[Job]:
        return self._db.all(f"""
            SELECT j.* FROM jobs j
            JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id
            WHERE j.kind='initial' AND j.state='queued' AND {_PENDING_JOB}
              AND NOT EXISTS (SELECT FROM flow_executions b WHERE b.flow_id=f.id AND b.released_at IS NULL)
              AND NOT EXISTS (SELECT FROM jobs call WHERE call.source_job_id=j.id
                              AND call.source_key='placement' AND call.state IN ('queued','running'))
              AND {_NEEDS_ASSESSMENT} AND ({_JOB_WAIT}) IS NULL ORDER BY j.id
        """, (self._db.now(),), model=Job)

    def scheduling_status(self, flow_ids: list[int]) -> dict[int, SchedulingStatus]:
        """Diagnose queued work in one statement without acquiring dispatch locks."""
        if not flow_ids:
            return {}
        now = self._db.now()
        rows = self._db.all(_SCHEDULING_SQL, (now, flow_ids))
        budgets: dict[str, tuple[ResourceSnapshot, tuple[int, ...]]] = {}
        statuses: dict[int, SchedulingStatus] = {}
        for row in rows:
            flow_id, job_id = row.pop("flow_id"), row.pop("job_id")
            wait = row.pop("job_wait")
            snapshot = row.pop("resources")
            received = row.pop("resources_at")
            reservations = row.pop("reservations")
            demand = row.pop("demand")
            assessing = row.pop("assessing")
            degraded = row.pop("degraded") == "true" or demand is None
            tier = None
            if not row["bound"]:
                if assessing:
                    wait = wait or "assessing_resources"
                elif demand or snapshot:
                    requirement = _stored_demand(demand)
                    tier = requirement.tier
                    worker = row["worker_id"]
                    if snapshot and worker not in budgets:
                        observation = ResourceSnapshot.model_validate(snapshot)
                        observed = set(observation.observed_executions)
                        pending = [
                            _stored_demand(budget).targets() for active_id, token, budget in reservations
                            if not token or execution_call_id(active_id, token) not in observed
                        ]
                        budgets[worker] = observation, tuple(map(sum, zip(*pending, strict=True)))
                    sample, reserved = budgets.get(worker, (None, ()))
                    score, reason = resource_fit(requirement, sample, received, now, reserved)
                    row.update(score=score if snapshot else None, resource_reason=reason)
            status = statuses.setdefault(flow_id, SchedulingStatus(
                flow_id, job_id, now, wait, [], tier, degraded, bool(demand and not row["bound"]),
            ))
            if tier and status.tier is None:
                status = statuses[flow_id] = replace(status, tier=tier)
            if row["worker_id"] is not None:
                status.candidates.append(WorkerCapacity(**row))
        return statuses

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

    def assign_job(self, worker_id: str, token: str, connection_epoch: str = "", *,
                   slot: Literal["execute", "infer"] = "execute", blocked_flows: AbstractSet[tuple[str, str, int]] = frozenset()) -> Job | None:
        """Claim a concrete workspace, retaining Flow affinity and the single inference lane.

        Execute retains Flow affinity; infer compares ready capabilities without claiming
        a repository. Worker-first locks make local preference independent of poll order.
        """
        if slot not in {"execute", "infer"}:
            raise ValueError("unknown worker slot")
        now = self._db.now()
        with self._db.transaction() as tx:
            # A Flow may also own an inference lane on another worker. Fence all
            # owners in deterministic order before locking any Flow or job.
            tx.lock_workers()
            assignments = AssignmentStore(tx)
            if slot == "infer":
                return assignments._assign_inference(worker_id, token, connection_epoch, blocked_flows)
            return assignments._assign_coding(worker_id, token, connection_epoch, now)

    def _assign_inference(self, worker_id: str, token: str, connection_epoch: str, blocked_flows: AbstractSet[tuple[str, str, int]]) -> Job | None:
        """Offer each due call to its preferred ready worker; claim when that is the caller."""
        available = self._db.all(
            "SELECT * FROM workers WHERE repository IS NULL AND status IN ('online','busy') AND NOT draining"
            " AND inventory_epoch=connection_epoch"
            " AND inference IS NOT NULL AND current_inference_job_id IS NULL"
            " ORDER BY last_inference_assigned_at NULLS FIRST,worker_id",
            model=WorkerRecord,
        )
        if not any(w.worker_id == worker_id and w.connection_epoch == connection_epoch for w in available):
            return None
        pending = self._db.all(
            f"SELECT id,flow_id FROM jobs WHERE state='queued' AND kind='inference' AND {WRITABLE_JOB_SQL} ORDER BY created_at,id",
        )
        inference = InferenceStore(self._db)
        attempts = AttemptStore(self._db)
        for row in pending:
            # Lock Flow then job once in worker -> Flow -> job order before deciding.
            flow = self._db.lock_workflow(row["flow_id"]) if row["flow_id"] is not None else None
            job = self._db.lock_job(row["id"])
            if job is None or job.state is not JobState.QUEUED:
                continue
            if inference.cancel_locked_inference(job, flow=flow) is not None:
                continue
            call = required(job.inference)
            attempt = plan_inference_attempt(call, request_id=uuid4().hex, now=self._db.now())
            if attempt is None:
                continue
            if isinstance(attempt, InferenceFailure):
                inference.settle_inference(job, attempt, flow=flow)
                continue
            source_attempt = attempts.get_attempt(job.attempt_id) if job.attempt_id is not None else None
            flow_agent = source_attempt.coding_agent if source_attempt is not None else None
            candidates = available if job.flow_id is None else [
                w for w in available if (w.worker_id, w.connection_epoch, job.flow_id) not in blocked_flows
            ]
            chosen = choose_inference_worker(call, attempt, candidates, preferred_agent=flow_agent)
            if chosen is not None and chosen.worker_id == worker_id:
                return self._claim_job(
                    job, worker_id, token, connection_epoch, chosen.workspace, chosen.generation,
                    flow=flow, worker=chosen, current_task=attempt, flow_coding_agent=flow_agent,
                )
        return None

    def _assign_coding(self, worker_id: str, token: str, connection_epoch: str, now: datetime) -> Job | None:
        """Claim the oldest eligible job for a workspace this worker holds or may bind."""
        selection = (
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
        candidates = self._db.all(
            selection + " ORDER BY j.created_at,j.id,slot.workspace", (worker_id, connection_epoch, now),
        )
        # A losing poll must not lock every Flow and every slot in the queue.
        unbound = {c["flow_id"] for c in candidates if c["bound_flow"] is None}
        eligible = {
            flow_id for flow_id, status in self.scheduling_status(list(unbound)).items()
            if status.permits(worker_id)
        }
        for candidate in candidates:
            if candidate["bound_flow"] is None and candidate["flow_id"] not in eligible:
                continue
            # Lock Flow explicitly before job, and re-evaluate after any competing claim.
            flow = self._db.one(
                "SELECT * FROM flows WHERE id=%s FOR NO KEY UPDATE SKIP LOCKED",
                (candidate["flow_id"],), model=Flow,
            )
            if flow is None:
                continue
            row = self._db.one(
                selection + " AND j.id=%s AND slot.workspace=%s",
                (worker_id, connection_epoch, now, candidate["id"], candidate["workspace"]),
            )
            if row is None:
                continue
            job = required(self._db.lock_job(row["id"]))
            if row["bound_flow"] is None:
                status = self.scheduling_status([flow.id]).get(flow.id)
                if status is None or status.job_id != job.id or not (current := status.permits(worker_id)):
                    continue
                if not self._db.exists(
                    # Older databases require a value for the unused repo_identity column.
                    "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at,repo_identity)"
                    " VALUES (%s,%s,%s,%s,%s,'') ON CONFLICT(flow_id) DO UPDATE SET"
                    " worker_id=EXCLUDED.worker_id,workspace=EXCLUDED.workspace,generation=EXCLUDED.generation,"
                    " bound_at=EXCLUDED.bound_at,released_at=NULL"
                    " WHERE flow_executions.released_at IS NOT NULL RETURNING flow_id",
                    (row["flow_id"], worker_id, row["workspace"], row["generation"], now),
                ):
                    continue
                self._db.exec(
                    "UPDATE jobs SET resource_score=%s,placed_at=%s WHERE id=%s",
                    (current.score, now, job.id),
                )
            if row["pin_agent"] is not None:
                self._db.exec(
                    "UPDATE attempts SET coding_agent=%s,updated_at=%s WHERE id=%s AND coding_agent IS NULL",
                    (row["pin_agent"], now, flow.required_attempt_id),
                )
            return self._claim_job(
                job, worker_id, token, connection_epoch, row["workspace"], row["generation"], flow=flow,
            )
        return None

    def _claim_job(
        self,
        job: Job,
        worker_id: str,
        token: str,
        epoch: str,
        workspace: str,
        generation: int,
        *,
        flow: Flow | None = None,
        worker: WorkerRecord | None = None,
        current_task: InferenceTask | None = None,
        flow_coding_agent: CodingBackend | None = None,
    ) -> Job | None:
        """Commit ownership and the authorized-attempt count under the allocator's locks."""
        now = self._db.now()
        inference = job.inference
        if inference is not None:
            if inference.deadline_at <= now:
                InferenceStore(self._db).settle_inference(
                    job, InferenceFailure(code="execution_timeout"), flow=flow,
                )
                return None
            assert current_task is not None and job.attempt < MAX_INFERENCE_ATTEMPTS
            assert worker is not None and worker.inference is not None
            selected_agent = resolve_inference_backend(
                worker.coding_agent, worker.allowed_coding_agents, flow_coding_agent,
            )
            backend = (
                worker.inference.adapter_version
                if selected_agent is None or selected_agent == worker.coding_agent
                else f"{selected_agent}/v1"
            )
            inference = inference.model_copy(update={
                "current_task": current_task, "assignment_epoch": epoch,
                "coding_agent": selected_agent, "backend": backend, "next_attempt_at": None,
            })
        assigned = self._db.one(
            "UPDATE jobs SET state='running',assigned_worker_id=%s,assignment_token=%s,"
            " workspace=%s,generation=%s,"
            " started_at=NULL,observed_session_id=NULL,dispatch_authorized_at=%s,last_error=NULL,attempt=attempt+1,"
            " heartbeat_at=%s,lease_expires_at=%s,recovery_deadline=NULL,result_payload=NULL,"
            " result_digest=NULL,result_received_at=NULL,result_applied_at=NULL,updated_at=%s,inference=%s"
            " WHERE id=%s AND state='queued' RETURNING *",
            (worker_id, token, workspace, generation, now if inference else None, now,
             inference.deadline_at if inference else now + self._db.lease_duration, now,
             Jsonb(inference.model_dump(mode="json")) if inference else None, job.id),
            model=Job,
        )
        if inference is not None:
            claimed = self._db.exec(
                "UPDATE workers SET current_inference_job_id=%s,last_inference_assigned_at=%s,"
                " last_seen_at=%s WHERE worker_id=%s AND repository IS NULL"
                " AND workspace=%s AND generation=%s AND current_inference_job_id IS NULL",
                (job.id, now, now, worker_id, workspace, generation),
            )
        else:
            claimed = self._db.exec(
                "UPDATE workers SET current_job_id=%s,last_assigned_at=%s"
                " WHERE worker_id=%s AND workspace=%s AND generation=%s AND current_job_id IS NULL",
                (job.id, now, worker_id, workspace, generation),
            )
            self._db.exec(
                "UPDATE workers SET last_assigned_at=%s WHERE worker_id=%s AND repository IS NULL",
                (now, worker_id),
            )
            WaitStore(self._db).resume(required(flow).required_attempt_id)
            FlowStore(self._db).transition(required(flow), FlowEvent.JOB_CLAIMED, now=now)
        if claimed != 1:
            raise ValueError("assignment lost its locked workspace generation")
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

    def authorize_dispatch(self, job_id: int, worker_id: str, token: str, epoch: str) -> bool:
        """Persist the point after which a lost Started ACK cannot mean 'never sent'."""
        with self._locked_workspace_job(job_id) as locked:
            if locked is None:
                return False
            tx, job, flow = locked
            assignments = AssignmentStore(tx)
            if not assignments._accepts_assignment(job, flow):
                return False
            if not assignments.assignment_active(job_id, worker_id, token, epoch):
                return False
            now = tx.now()
            return tx.exec(
                "UPDATE jobs SET dispatch_authorized_at=COALESCE(dispatch_authorized_at,%s),"
                " lease_expires_at=CASE WHEN dispatch_authorized_at IS NULL THEN %s ELSE lease_expires_at END"
                " WHERE id=%s AND assignment_token=%s AND lease_expires_at>%s",
                (now, now + tx.lease_duration, job_id, token, now),
            ) == 1

    def observe_session(self, job_id: int, worker_id: str, token: str, epoch: str, session_id: str) -> None:
        """Keep a read hint only. Never start, renew or resume an assignment here."""
        with self._locked_workspace_job(job_id) as locked:
            if locked is None:
                return
            tx, _, flow = locked
            job = tx.one(
                f"SELECT * FROM jobs WHERE {_ACTIVE_ASSIGNMENT} AND {_ASSIGNMENT_FLOW}"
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
        self, job_id: int, attempt_id: int, worker_id: str, token: str, connection_epoch: str = "",
    ) -> bool:
        now = self._db.now()
        with self._locked_workspace_job(job_id) as locked:
            if locked is None:
                return False
            tx, candidate, _ = locked
            job = tx.one(
                f"SELECT flow_id,kind,workspace,generation FROM jobs WHERE {_ACTIVE_ASSIGNMENT}"
                f" AND attempt_id=%s AND kind<>'inference' AND started_at IS NULL AND {_ASSIGNMENT_FLOW} FOR UPDATE",
                (job_id, worker_id, token, connection_epoch, attempt_id),
            )
            if job is None or not tx.exists(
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
        """Refresh liveness for either slot; inference's absolute budget never renews."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            updated = tx.exec(
                "UPDATE jobs SET heartbeat_at=%s,"
                " lease_expires_at=CASE WHEN kind='inference' THEN lease_expires_at ELSE %s END,updated_at=%s"
                f" WHERE {_ACTIVE_ASSIGNMENT}"
                " AND ((kind='inference' AND inference->>'assignment_epoch'=%s) OR"
                " (kind<>'inference' AND (started_at IS NOT NULL OR (lease_expires_at>%s AND EXISTS"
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
                f" WHERE {_ACTIVE_ASSIGNMENT} AND kind<>'inference' AND {_ASSIGNMENT_FLOW}"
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
            f"SELECT 1 FROM jobs WHERE {_ACTIVE_ASSIGNMENT}"
            " AND (kind<>'inference' OR inference->>'assignment_epoch'=%s)",
            (job_id, worker_id, token, connection_epoch, connection_epoch),
        )

    def push_credential_scope(
        self, job_id: int, worker_id: str, token: str, epoch: str,
    ) -> PushCredentialScope | None:
        """Read signing authority in one snapshot without renewing or recovering the lease."""
        return self._db.one(
            "SELECT f.installation_id,f.repo,jobs.workspace,jobs.generation FROM jobs"
            " JOIN flows f ON f.id=jobs.flow_id AND f.current_attempt_id=jobs.attempt_id"
            f" WHERE {_ACTIVE_ASSIGNMENT} AND f.installation_id IS NOT NULL"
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
        terminal: TerminalPayload | InferenceResult,
    ) -> str:
        """Persist a fenced business outcome before domain-side result application."""
        if terminal.job_id != job_id or terminal.assignment_token != token:
            if isinstance(terminal, InferenceResult):
                return "rejected"
            raise ValueError("terminal does not match its assignment")
        if isinstance(terminal, InferenceResult):
            payload = terminal.model_dump(mode="json")
            digest = hashlib.sha256(terminal.model_dump_json().encode()).hexdigest()
        else:
            payload = ResultInbox(source="worker", terminal=terminal).model_dump(mode="json")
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
            if isinstance(terminal, InferenceResult):
                if (row.state is not JobState.RUNNING or row.inference is None
                        or row.inference.assignment_epoch != connection_epoch
                        or row.inference.current_task is None
                        or terminal.reply_to != row.inference.current_task.request_id):
                    return "rejected"
            elif not row.uses_workspace:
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
                f" WHERE {_ACTIVE_ASSIGNMENT} AND kind<>'inference'",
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

    def reject_assignment(self, job_id: int, worker: str, token: str, epoch: str) -> bool:
        """Persist a control failure only for a current, dispatched but unstarted assignment.

        A peer's error supplies correlation, not a terminal result or stop proof. Lock in
        the same worker/workflow/job order as start, cancel, reconnect and result writers.
        Result application alone may commit this outcome and release its slot afterwards.
        """
        with self._db.transaction() as tx:
            assignments = AssignmentStore(tx)
            locked = assignments._lock_preparation(job_id, worker, token, epoch)
            if locked is None:
                return False
            flow, current = locked
            if (current.result_payload is not None
                    or current.result_digest is not None or current.result_applied_at is not None):
                return False
            binding = FlowStore(tx).get_flow_execution(current.required_flow_id)
            if (
                not assignments._accepts_assignment(current, flow)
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
            ):
                return False
            reason = "assignment payload failed validation"
            JobStore(tx).record_control_result(current, Failed(job_id=job_id, assignment_token=token, error=reason), reason)
            return True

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
                f" WHERE {_ACTIVE_ASSIGNMENT} AND started_at IS NULL"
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
                " AND kind<>'inference' AND (NOT %s OR NOT COALESCE(payload ? 'awaiting_turn',FALSE))"
                " AND (state=%s OR (state='running' AND started_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND EXISTS (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.archive_reason IS NOT NULL)))"
                " AND result_received_at IS NULL RETURNING id)"
                " UPDATE workers SET current_job_id=NULL WHERE current_job_id IN (SELECT id FROM retired)",
                (JobState.FAILED, reason, self._db.now(), flow_id, keep_pending_turns, JobState.QUEUED),
            )
            if flow is not None:
                InferenceStore(tx).cancel_flow_inference(flow_id, flow=flow)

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
            inference_requeued, inference_failed = InferenceStore(tx).sweep_inference(flows)
            # Assignment/result/stop writers acquire these worker locks too. Keep
            # facts and updates in this transaction, and lock selected jobs before
            # deciding so a received result cannot be overwritten by a stale read.
            candidates = tx.all(
                "SELECT j.id,j.flow_id,j.lease_expires_at,j.recovery_deadline,"
                " j.started_at,j.dispatch_authorized_at,j.result_received_at,"
                " EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=j.flow_id"
                " AND s.state!='confirmed') AS has_pending_stop"
                " FROM jobs j JOIN flows f ON f.id=j.flow_id"
                f" WHERE NOT f.history_only AND j.kind IN {WORKSPACE_KINDS_SQL} AND j.state='running'"
                " AND (j.lease_expires_at<=%s OR j.recovery_deadline<=%s) ORDER BY j.id FOR UPDATE OF j",
                (now, now), model=JobRecoveryFacts,
            )
            actions: dict[RecoveryAction, list[int]] = {action: [] for action in RecoveryAction}
            flow_actions: dict[RecoveryAction, set[int]] = {action: set() for action in RecoveryAction}
            for candidate in candidates:
                action = decide_job_recovery(candidate, now)
                actions[action].append(candidate.id)
                flow_actions[action].add(candidate.flow_id)
            requeued_ids = [row["id"] for row in tx.all(
                "UPDATE jobs SET state=%s, assigned_worker_id=NULL, assignment_token=NULL,"
                " workspace=NULL,generation=NULL, heartbeat_at=NULL, lease_expires_at=NULL, updated_at=%s"
                " WHERE id=ANY(%s) AND state=%s AND result_received_at IS NULL RETURNING id",
                (JobState.QUEUED, now, actions[RecoveryAction.REQUEUE], JobState.RUNNING),
            )]
            for flow_id in sorted(flow_actions[RecoveryAction.REQUEUE]):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.ASSIGNMENT_REQUEUED, now=now)
            failed = tx.exec(
                "UPDATE jobs SET state='failed',last_error=%s,updated_at=%s"
                " WHERE id=ANY(%s) AND state='running' AND result_received_at IS NULL",
                (RECOVERY_BLOCKED, now, actions[RecoveryAction.BLOCKED]),
            )
            for flow_id in sorted(flow_actions[RecoveryAction.BLOCKED]):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.EXECUTION_UNCERTAIN, now=now)
                # Failing the job does not prove that its writer has stopped.
                StopStore(tx).request(flow_id)
            if requeued_ids:
                tx.exec("UPDATE workers SET current_job_id=NULL WHERE current_job_id=ANY(%s)", (requeued_ids,))
        return len(requeued_ids) + inference_requeued, failed + inference_failed
