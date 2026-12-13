"""Fenced job assignments: claims, leases, preparation retries, and expiry recovery."""

from __future__ import annotations

import hashlib
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from app.contracts.protocol import (
    Failed,
    InferenceResult,
    Succeeded,
    TerminalPayload,
    execution_result_kind,
    terminal_digest,
)
from app.contracts.receipts import ResultInbox
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import InferenceFailure, InferenceTask
from app.domain.inference_policy import (
    MAX_INFERENCE_ATTEMPTS,
    choose_inference_worker,
    plan_inference_attempt,
    resolve_inference_backend,
)
from app.domain.models import CodingBackend, DeliveryState, Flow, Job, JobState, WorkerRecord
from app.domain.recovery_policy import (
    RECOVERY_BLOCKED,
    JobRecoveryFacts,
    RecoveryAction,
    decide_job_recovery,
    decide_preparation_retry,
)
from app.persistence.attempts import AttemptStore
from app.persistence.flows import FlowStore
from app.persistence.inference import InferenceStore
from app.persistence.jobs import (
    CURRENT_WORKSPACE_SQL,
    MAY_HAVE_EXECUTED_SQL,
    WRITABLE_JOB_SQL,
    JobStore,
)
from app.persistence.records import required
from app.persistence.repository import Repository
from app.persistence.results import RESOURCE_JOB_SQL
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore

if TYPE_CHECKING:
    from app.github import GitHubError
    from app.persistence.database import Database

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
# The state and delivery terms are the set form of Flow.accepts and
# FlowDelivery.supersedes (app/domain/models.py); change them together.
_SELECTED_AGENT = "COALESCE(a.coding_agent,owner.default_coding_agent,owner.coding_agent)"
_ELIGIBLE_JOB = (
    " AND NOT f.history_only AND j.kind<>'inference' AND j.attempt_id=f.current_attempt_id"
    " AND ((j.kind='archive' AND f.state='finalizing') OR (j.kind<>'archive'"
    f" AND {_SELECTED_AGENT}"
    " = ANY(COALESCE(owner.allowed_coding_agents,ARRAY[owner.coding_agent]))"
    " AND f.state IN ('queued','running','review') AND f.archive_reason IS NULL))"
    " AND NOT COALESCE(j.payload ? 'awaiting_turn',FALSE)"
    " AND (j.prepare_next_at IS NULL OR j.prepare_next_at<=%s)"
    " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=f.id AND s.state<>'confirmed')"
    " AND a.delivery_state IS DISTINCT FROM 'closed'"
    " AND ((j.kind='archive') = (a.delivery_state IS NOT DISTINCT FROM 'merged'))"
    " AND NOT EXISTS (SELECT 1 FROM jobs prior WHERE prior.flow_id=f.id AND prior.id<>j.id"
    f" AND {RESOURCE_JOB_SQL.replace('j.', 'prior.')}"
    " AND prior.kind<>'inference' AND (prior.state='running' OR (prior.result_received_at IS NOT NULL"
    " AND prior.result_applied_at IS NULL) OR EXISTS (SELECT 1 FROM workers held"
    " WHERE held.current_job_id=prior.id)))"
)



@dataclass(frozen=True)
class PushCredentialScope:
    """Signing target and workspace binding that must still match before delivery."""

    installation_id: int
    repo: str
    workspace: str
    generation: int


@dataclass(frozen=True)
class ReconnectClaim:
    """A workspace claim observed before the worker reports on its new connection."""

    flow_id: int
    job_id: int
    token: str
    may_have_executed: bool


class AssignmentStore(Repository):
    """Ownership of a job by one worker slot, from claim to release.

    Every write is fenced by the assignment token, the worker's connection epoch and
    the slot's exact current claim. Locks are taken worker -> Flow -> job.
    """

    def reconnect_claims(self, worker_id: str) -> list[ReconnectClaim]:
        """Snapshot current workspace claims without renewing or authorizing them."""
        with self._db.connection() as connection:
            return connection.cursor(row_factory=class_row(ReconnectClaim)).execute(
                "SELECT flow_id, id AS job_id, assignment_token AS token, "
                + MAY_HAVE_EXECUTED_SQL + " AS may_have_executed FROM jobs"
                " WHERE assigned_worker_id=%s AND state='running' AND kind<>'inference'"
                " AND " + CURRENT_WORKSPACE_SQL,
                (worker_id,),
            ).fetchall()

    def silent_assignments(self, worker: str) -> list[tuple[int, str]]:
        """Look for expired execution leases once per worker, excluding ongoing recovery."""
        with self._db.connection() as conn:
            rows = conn.execute(
                "SELECT id, assignment_token FROM jobs WHERE assigned_worker_id=%s AND state='running'"
                " AND kind NOT IN ('inference','session_archive') AND dispatch_authorized_at IS NOT NULL"
                " AND result_received_at IS NULL AND recovery_deadline IS NULL AND lease_expires_at<=%s",
                (worker, self._db.now()),
            ).fetchall()
        return [(row["id"], row["assignment_token"]) for row in rows]

    def reopen_dispatch(
        self, job_id: int, worker: str, token: str, epoch: str,
        flow_id: int, *, received: bool = False,
    ) -> Job | None:
        """Renew the same dispatch for idempotent delivery, without inferring worker state."""
        with self._db.transaction() as tx, tx.connection() as conn:
            flow = tx.lock_workflow(flow_id)
            job = JobStore(tx).get_job(job_id)
            if flow is None or job is None or not flow.accepts(job.kind):
                return None
            now = tx.now()
            # A resend is not proof of liveness. Only worker traffic ends recovery.
            return conn.cursor(row_factory=class_row(Job)).execute(
                "UPDATE jobs SET recovery_deadline=CASE WHEN %s AND started_at IS NULL THEN NULL"
                " ELSE COALESCE(recovery_deadline,%s) END,"
                " lease_expires_at=%s,updated_at=%s WHERE " + _ACTIVE_ASSIGNMENT
                + " AND " + _ASSIGNMENT_FLOW
                + " AND flow_id=%s AND dispatch_authorized_at IS NOT NULL"
                " AND result_received_at IS NULL"
                " AND EXISTS (SELECT 1 FROM flow_executions e WHERE e.flow_id=jobs.flow_id AND e.released_at IS NULL"
                " AND e.worker_id=jobs.assigned_worker_id AND e.workspace=jobs.workspace AND e.generation=jobs.generation)"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=jobs.flow_id AND s.state!='confirmed')"
                " RETURNING *",
                (received, now + tx.recovery_grace, now + tx.lease_duration, now, job_id, worker, token, epoch, flow_id),
            ).fetchone()

    def workspace_demand(self, worker_id: str, epoch: str) -> list[str]:
        """Return unbound queued repositories with room to provision, without claiming jobs."""
        with self._db.connection() as conn:
            return [row["repo"] for row in conn.execute(
                "SELECT DISTINCT f.repo FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id"
                " JOIN workers owner ON owner.worker_id=%s AND owner.repository IS NULL"
                " WHERE owner.connection_epoch=%s AND owner.status IN ('online','busy') AND owner.execute AND NOT owner.draining"
                " AND j.state='queued' AND j.kind='initial'"
                " AND NOT EXISTS (SELECT 1 FROM flow_executions e WHERE e.flow_id=f.id AND e.released_at IS NULL)"
                " AND (SELECT count(*) FROM workers slot WHERE slot.worker_id=owner.worker_id"
                " AND slot.repository=f.repo) < owner.repo_workspace_limit"
                + _ELIGIBLE_JOB + " ORDER BY f.repo", (worker_id, epoch, self._db.now()),
            ).fetchall()]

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
            return assignments._assign_coding(worker_id, token, connection_epoch, now, blocked_flows)

    def _assign_inference(self, worker_id: str, token: str, connection_epoch: str, blocked_flows: AbstractSet[tuple[str, str, int]]) -> Job | None:
        """Offer each due call to its preferred ready worker; claim when that is the caller."""
        with self._db.connection() as connection:
            available = connection.cursor(row_factory=class_row(WorkerRecord)).execute(
                "SELECT * FROM workers WHERE repository IS NULL AND status IN ('online','busy') AND NOT draining"
                " AND inventory_epoch=connection_epoch"
                " AND inference IS NOT NULL AND current_inference_job_id IS NULL"
                " ORDER BY last_inference_assigned_at NULLS FIRST,worker_id",
            ).fetchall()
            caller = next((w for w in available if w.worker_id == worker_id
                           and w.connection_epoch == connection_epoch), None)
            if caller is None:
                return None
            pending = connection.cursor(row_factory=class_row(Job)).execute(
                f"SELECT * FROM jobs WHERE state='queued' AND kind='inference' AND {WRITABLE_JOB_SQL} ORDER BY created_at,id",
            ).fetchall()
        inference = InferenceStore(self._db)
        attempts = AttemptStore(self._db)
        for job in pending:
            call = required(job.inference)
            if inference.inference_needs_cancel(job.id):
                continue
            attempt = plan_inference_attempt(call, request_id=uuid4().hex, now=self._db.now())
            if attempt is None:
                continue
            if isinstance(attempt, InferenceFailure):
                inference.settle_inference(job, attempt)
                continue
            source_attempt = attempts.get_attempt(job.attempt_id) if job.attempt_id is not None else None
            flow_agent = source_attempt.coding_agent if source_attempt is not None else None
            candidates = available if job.flow_id is None else [
                w for w in available if (w.worker_id, w.connection_epoch, job.flow_id) not in blocked_flows
            ]
            chosen = choose_inference_worker(call, attempt, candidates, preferred_agent=flow_agent)
            if chosen is not None and chosen.worker_id == worker_id:
                return self._claim_job(
                    job.id, worker_id, token, connection_epoch, attempt, flow_coding_agent=flow_agent,
                )
        return None

    def _assign_coding(
        self, worker_id: str, token: str, connection_epoch: str, now: datetime,
        blocked_flows: AbstractSet[tuple[str, str, int]],
    ) -> Job | None:
        """Claim the oldest eligible job for a workspace this worker holds or may bind."""
        with self._db.connection() as connection:
            selection = (
                "SELECT j.id,j.flow_id,slot.workspace,slot.generation,bound.flow_id AS bound_flow"
                f", CASE WHEN j.kind<>'archive' AND a.coding_agent IS NULL THEN {_SELECTED_AGENT} END AS pin_agent"
                " FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id"
                " JOIN workers owner ON owner.worker_id=%s AND owner.repository IS NULL"
                " JOIN workers slot ON slot.worker_id=owner.worker_id AND slot.repository=f.repo"
                " LEFT JOIN flow_executions bound ON bound.flow_id=f.id AND bound.released_at IS NULL"
                " LEFT JOIN flow_executions occupied ON occupied.worker_id=slot.worker_id"
                " AND occupied.workspace=slot.workspace AND occupied.released_at IS NULL"
                " WHERE owner.connection_epoch=%s AND owner.execute AND owner.status IN ('online','busy')"
                " AND slot.inventory_epoch=owner.connection_epoch AND slot.current_job_id IS NULL"
                " AND j.state='queued' AND ((bound.worker_id=owner.worker_id AND bound.workspace=slot.workspace"
                " AND bound.generation=slot.generation)"
                " OR (bound.flow_id IS NULL AND occupied.flow_id IS NULL AND j.kind='initial'"
                " AND NOT owner.draining"
                " AND (SELECT count(*) FROM flow_executions active JOIN flows owned ON owned.id=active.flow_id"
                " WHERE active.worker_id=owner.worker_id AND active.released_at IS NULL"
                " AND owned.repo=f.repo)<owner.repo_workspace_limit))" + _ELIGIBLE_JOB
            )
            coding_candidates = connection.execute(
                selection + " ORDER BY j.created_at,j.id,slot.workspace", (worker_id, connection_epoch, now),
            ).fetchall()
            for candidate in coding_candidates:
                if (worker_id, connection_epoch, candidate["flow_id"]) in blocked_flows:
                    continue
                # Lock Flow explicitly before job, and re-evaluate after any competing claim.
                flow = connection.cursor(row_factory=class_row(Flow)).execute(
                    "SELECT * FROM flows WHERE id=%s FOR NO KEY UPDATE SKIP LOCKED",
                    (candidate["flow_id"],),
                ).fetchone()
                if flow is None:
                    continue
                row = connection.execute(
                    selection + " AND j.id=%s AND slot.workspace=%s",
                    (worker_id, connection_epoch, now, candidate["id"], candidate["workspace"]),
                ).fetchone()
                if row is None:
                    continue
                self._db.lock_job(row["id"])
                if row["bound_flow"] is None:
                    # Older databases require a value for the unused repo_identity column.
                    bound = connection.execute(
                        "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at,repo_identity)"
                        " VALUES (%s,%s,%s,%s,%s,'') ON CONFLICT(flow_id) DO UPDATE SET"
                        " worker_id=EXCLUDED.worker_id,workspace=EXCLUDED.workspace,generation=EXCLUDED.generation,"
                        " bound_at=EXCLUDED.bound_at,"
                        " recovery_deadline=NULL,released_at=NULL WHERE flow_executions.released_at IS NOT NULL"
                        " RETURNING flow_id",
                        (row["flow_id"], worker_id, row["workspace"], row["generation"], now),
                    ).fetchone()
                    if bound is None:
                        continue
                if row["pin_agent"] is not None:
                    connection.execute(
                        "UPDATE attempts SET coding_agent=%s,updated_at=%s WHERE id=%s AND coding_agent IS NULL",
                        (row["pin_agent"], now, flow.required_attempt_id),
                    )
                return self._claim_job(row["id"], worker_id, token, connection_epoch, None, flow=flow)
            return None

    def _claim_job(self, job_id: int, worker_id: str, token: str, epoch: str,
                   current_task: InferenceTask | None, *, flow: Flow | None = None,
                   flow_coding_agent: CodingBackend | None = None) -> Job | None:
        """Commit ownership and the authorized-attempt count under the allocator's locks."""
        now = self._db.now()
        candidate = required(JobStore(self._db).get_job(job_id))
        if candidate.flow_id is not None and flow is None:
            flow = self._db.lock_workflow(candidate.flow_id)
        job = required(self._db.lock_job(job_id))
        inference = job.inference
        with self._db.connection() as connection:
            if inference is not None:
                if inference.deadline_at <= now:
                    InferenceStore(self._db).settle_inference(job, InferenceFailure(code="execution_timeout"))
                    return None
                assert current_task is not None and job.attempt < MAX_INFERENCE_ATTEMPTS
                worker = connection.cursor(row_factory=class_row(WorkerRecord)).execute(
                    "SELECT * FROM workers WHERE worker_id=%s AND repository IS NULL", (worker_id,),
                ).fetchone()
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
                    "current_task": current_task,
                    "assignment_epoch": epoch, "coding_agent": selected_agent, "backend": backend,
                    "next_attempt_at": None,
                })
                workspace, generation = worker.workspace, worker.generation
            else:
                binding = required(FlowStore(self._db).get_flow_execution(job.required_flow_id))
                workspace, generation = binding.workspace, binding.generation
            assigned = connection.cursor(row_factory=class_row(Job)).execute(
                "UPDATE jobs SET state='running',assigned_worker_id=%s,assignment_token=%s,"
                " workspace=%s,generation=%s,"
                " started_at=NULL,dispatch_authorized_at=%s,last_error=NULL,attempt=attempt+1,"
                " heartbeat_at=%s,lease_expires_at=%s,recovery_deadline=NULL,result_payload=NULL,"
                " result_digest=NULL,result_received_at=NULL,result_applied_at=NULL,updated_at=%s,inference=%s"
                " WHERE id=%s AND state='queued' RETURNING *",
                (worker_id, token, workspace, generation, now if inference else None, now,
                 inference.deadline_at if inference else now + self._db.lease_duration, now,
                 Jsonb(inference.model_dump(mode="json")) if inference else None, job.id),
            ).fetchone()
            if inference is not None:
                claimed = connection.execute(
                    "UPDATE workers SET current_inference_job_id=%s,last_inference_assigned_at=%s,"
                    " last_seen_at=%s WHERE worker_id=%s AND repository IS NULL"
                    " AND workspace=%s AND generation=%s AND current_inference_job_id IS NULL",
                    (job.id, now, now, worker_id, workspace, generation),
                )
            else:
                claimed = connection.execute(
                    "UPDATE workers SET current_job_id=%s,last_assigned_at=%s"
                    " WHERE worker_id=%s AND workspace=%s AND generation=%s AND current_job_id IS NULL",
                    (job.id, now, worker_id, workspace, generation),
                )
                connection.execute(
                    "UPDATE workers SET last_assigned_at=%s WHERE worker_id=%s AND repository IS NULL",
                    (now, worker_id),
                )
                FlowStore(self._db).transition(required(flow), FlowEvent.JOB_CLAIMED, now=now)
            if claimed.rowcount != 1:
                raise ValueError("assignment lost its locked workspace generation")
            return required(assigned)

    def start_assignment(
        self,
        job_id: int,
        attempt_id: int,
        worker_id: str,
        token: str,
        connection_epoch: str = "",
    ) -> bool:
        now = self._db.now()
        candidate = JobStore(self._db).get_job(job_id)
        if candidate is None or not candidate.uses_workspace:
            return False
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_workflow(candidate.required_flow_id)
            job = connection.execute(
                "SELECT flow_id,kind,workspace,generation FROM jobs WHERE id=%s AND state=%s"
                " AND attempt_id=%s AND kind<>'inference' AND assigned_worker_id=%s AND assignment_token=%s"
                " AND started_at IS NULL AND EXISTS (SELECT 1 FROM workers"
                " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s) AND "
                + CURRENT_WORKSPACE_SQL + " AND " + _ASSIGNMENT_FLOW + " FOR UPDATE",
                (job_id, JobState.RUNNING, attempt_id, worker_id, token, worker_id, connection_epoch),
            ).fetchone()
            if job is None:
                return False
            binding = connection.execute(
                "SELECT 1 FROM flow_executions e"
                " WHERE e.flow_id=%s AND e.worker_id=%s AND e.released_at IS NULL"
                " AND e.workspace=%s AND e.generation=%s",
                (job["flow_id"], worker_id, job["workspace"], job["generation"]),
            ).fetchone()
            if binding is None:
                return False
            started = connection.execute(
                "UPDATE jobs SET started_at=%s, heartbeat_at=%s, lease_expires_at=%s, recovery_deadline=NULL,"
                " updated_at=%s"
                " WHERE id=%s AND state=%s AND assigned_worker_id=%s"
                " AND assignment_token=%s AND started_at IS NULL",
                (
                    now,
                    now,
                    now + self._db.lease_duration,
                    now,
                    job_id,
                    JobState.RUNNING,
                    worker_id,
                    token,
                ),
            )
            if started.rowcount == 1:
                self._count_revision(tx, candidate)
            return started.rowcount == 1

    @staticmethod
    def _count_revision(tx: Database, job: Job) -> None:
        """Count once in the transaction recording the first durable execution evidence."""
        if job.continues_pr:
            with tx.connection() as connection:
                connection.execute(
                    "UPDATE attempts SET revision_cycles=revision_cycles+1,updated_at=%s WHERE id=%s",
                    (tx.now(), job.attempt_id),
                )

    def heartbeat_assignment(
        self,
        job_id: int,
        worker_id: str,
        token: str,
        connection_epoch: str = "",
    ) -> bool:
        """Refresh liveness for either slot; inference's absolute budget never renews."""
        now = self._db.now()
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_worker(worker_id)
            result = connection.execute(
                "UPDATE jobs SET heartbeat_at=%s,"
                " lease_expires_at=CASE WHEN kind='inference' THEN lease_expires_at ELSE %s END,updated_at=%s"
                " WHERE id=%s AND state=%s AND assigned_worker_id=%s"
                " AND assignment_token=%s"
                " AND ((kind='inference' AND inference->>'assignment_epoch'=%s) OR"
                " (kind<>'inference' AND (started_at IS NOT NULL OR (lease_expires_at>%s AND EXISTS"
                " (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.state<>'archived')))))"
                " AND EXISTS (SELECT 1 FROM workers"
                " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s) AND "
                + CURRENT_WORKSPACE_SQL,
                (
                    now,
                    now + self._db.lease_duration,
                    now,
                    job_id,
                    JobState.RUNNING,
                    worker_id,
                    token,
                    connection_epoch,
                    now,
                    worker_id,
                    connection_epoch,
                ),
            )
            if result.rowcount == 1:
                connection.execute(
                    "UPDATE workers SET last_seen_at=%s WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s",
                    (now, worker_id, connection_epoch),
                )
        return result.rowcount == 1

    def resume_assignment(
        self, job_id: int, worker_id: str, token: str, connection_epoch: str
    ) -> bool:
        """Resume started work, including a frozen archive whose Started message was lost."""

        now = self._db.now()
        candidate = JobStore(self._db).get_job(job_id)
        if candidate is None or not candidate.uses_workspace:
            return False
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_workflow(candidate.required_flow_id)
            # Recover a lost Started only against the complete frozen ArchiveTask identity.
            resumed = connection.execute(
                "UPDATE jobs SET recovery_deadline=NULL, heartbeat_at=%s,"
                " lease_expires_at=%s, updated_at=%s, started_at=COALESCE(started_at,%s)"
                " WHERE id=%s AND state=%s AND kind<>'inference'"
                " AND " + _ASSIGNMENT_FLOW
                + " AND (started_at IS NOT NULL OR (kind='archive' AND EXISTS"
                " (SELECT 1 FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
                " JOIN flow_executions e ON e.flow_id=f.id WHERE f.id=jobs.flow_id"
                " AND f.state IN ('finalizing','blocked') AND a.delivery_state='merged' AND e.released_at IS NULL"
                " AND e.worker_id=jobs.assigned_worker_id AND jobs.payload->'archive'=jsonb_build_object("
                " 'kind','archive','flow_id',f.id,'attempt_id',f.current_attempt_id,'repo',f.repo,"
                " 'worker_id',e.worker_id,'delivery_version',a.delivery_version))))"
                " AND assigned_worker_id=%s"
                " AND assignment_token=%s AND (recovery_deadline IS NULL"
                " OR recovery_deadline>%s OR EXISTS (SELECT 1 FROM flows f JOIN flow_executions e ON e.flow_id=f.id JOIN attempts a ON a.id=f.current_attempt_id"
                " WHERE f.id=jobs.flow_id AND a.delivery_branch IS NOT NULL AND f.state<>'archived'"
                " AND e.released_at IS NULL AND e.worker_id=jobs.assigned_worker_id))"
                " AND EXISTS (SELECT 1 FROM workers"
                " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s) AND "
                + CURRENT_WORKSPACE_SQL,
                (
                    now,
                    now + self._db.lease_duration,
                    now,
                    now,
                    job_id,
                    JobState.RUNNING,
                    worker_id,
                    token,
                    now,
                    worker_id,
                    connection_epoch,
                ),
            )
            if resumed.rowcount == 1:
                connection.execute(
                    "UPDATE workers SET last_seen_at=%s"
                    " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s",
                    (now, worker_id, connection_epoch),
                )
        return resumed.rowcount == 1

    def authorize_dispatch(self, job_id: int, worker_id: str, token: str, epoch: str) -> bool:
        """Persist the point after which a lost Started ACK cannot mean 'never sent'."""
        job = JobStore(self._db).get_job(job_id)
        if job is None:
            return False
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(job.required_flow_id)
            if flow is None or not flow.accepts(job.kind) or flow.current_attempt_id != job.attempt_id:
                return False
            delivery = AttemptStore(tx).get_delivery(flow.id)
            if delivery is not None and (delivery.state is DeliveryState.CLOSED or delivery.supersedes(job.kind)):
                return False
            if not AssignmentStore(tx).assignment_active(job_id, worker_id, token, epoch):
                return False
            with tx.connection() as conn:
                now = tx.now()
                return conn.execute(
                    "UPDATE jobs SET dispatch_authorized_at=COALESCE(dispatch_authorized_at,%s),"
                    " lease_expires_at=CASE WHEN dispatch_authorized_at IS NULL THEN %s ELSE lease_expires_at END"
                    " WHERE id=%s AND assignment_token=%s AND lease_expires_at>%s AND result_received_at IS NULL"
                    " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=jobs.flow_id AND s.state!='confirmed')",
                    (now, now + tx.lease_duration, job_id, token, now),
                ).rowcount == 1

    def assignment_active(
        self,
        job_id: int,
        worker_id: str,
        token: str,
        connection_epoch: str = "",
    ) -> bool:
        with self._db.connection() as connection:
            row = connection.execute(
                f"SELECT 1 FROM jobs WHERE {_ACTIVE_ASSIGNMENT}"
                " AND (kind<>'inference' OR inference->>'assignment_epoch'=%s)",
                (job_id, worker_id, token, connection_epoch, connection_epoch),
            ).fetchone()
        return row is not None

    def push_credential_scope(
        self, job_id: int, worker_id: str, token: str, epoch: str,
    ) -> PushCredentialScope | None:
        """Read signing authority in one snapshot without renewing or recovering the lease."""
        with self._db.connection() as conn:
            return conn.cursor(row_factory=class_row(PushCredentialScope)).execute(
                "SELECT f.installation_id,f.repo,jobs.workspace,jobs.generation FROM jobs"
                " JOIN flows f ON f.id=jobs.flow_id AND f.current_attempt_id=jobs.attempt_id"
                f" WHERE {_ACTIVE_ASSIGNMENT} AND f.installation_id IS NOT NULL"
                " AND jobs.kind IN ('initial','coding') AND jobs.started_at IS NOT NULL"
                " AND jobs.result_received_at IS NULL AND jobs.lease_expires_at>%s"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=f.id"
                " AND (s.state<>'confirmed' OR (s.job_id=jobs.id AND s.assignment_token=jobs.assignment_token)))",
                (job_id, worker_id, token, epoch, self._db.now()),
            ).fetchone()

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
            inbox = ResultInbox(source="worker", terminal=terminal)
            payload = inbox.model_dump(mode="json")
            digest = terminal_digest(terminal)
        now = self._db.now()
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_worker(worker_id)
            row = connection.cursor(row_factory=class_row(Job)).execute(
                "SELECT * FROM jobs WHERE id=%s"
                " AND assigned_worker_id=%s AND assignment_token=%s"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=%s"
                " AND repository IS NULL AND connection_epoch=%s) FOR UPDATE",
                (job_id, worker_id, token, worker_id, connection_epoch),
            ).fetchone()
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
            if not self.assignment_active(job_id, worker_id, token, connection_epoch):
                return "rejected"
            # The terminal can be the first proof of execution after a lost Started.
            # Do not extend a lease for already completed work.
            missed_start = row.awaiting_start_evidence
            stored = connection.execute(
                "UPDATE jobs SET result_payload=%s, result_digest=%s,"
                " started_at=CASE WHEN %s THEN %s ELSE started_at END,"
                " result_received_at=%s, updated_at=%s"
                " WHERE id=%s AND state=%s",
                (Jsonb(payload), digest, missed_start, now, now, now, job_id, JobState.RUNNING),
            )
            if stored.rowcount == 1 and missed_start:
                self._count_revision(tx, row)
            return "pending" if stored.rowcount == 1 else "rejected"

    def finish_assignment(
        self,
        job_id: int,
        worker_id: str,
        token: str,
        state: JobState,
        connection_epoch: str = "",
    ) -> bool:
        if state not in (JobState.DONE, JobState.FAILED):
            raise ValueError("remote assignments can only finish as done or failed")
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_worker(worker_id)
            result = connection.execute(
                "UPDATE jobs SET state=%s, result_applied_at=COALESCE(result_applied_at,%s),"
                " updated_at=%s"
                " WHERE id=%s AND state=%s AND assigned_worker_id=%s"
                " AND kind<>'inference'"
                " AND assignment_token=%s AND EXISTS (SELECT 1 FROM workers"
                " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s) AND "
                + CURRENT_WORKSPACE_SQL,
                (
                    state,
                    self._db.now(),
                    self._db.now(),
                    job_id,
                    JobState.RUNNING,
                    worker_id,
                    token,
                    worker_id,
                    connection_epoch,
                ),
            )
            if result.rowcount == 1:
                connection.execute(
                    "UPDATE workers w SET current_job_id=NULL FROM jobs j WHERE j.id=%s"
                    " AND w.worker_id=j.assigned_worker_id AND w.workspace=j.workspace"
                    " AND w.generation=j.generation AND w.current_job_id=j.id", (job_id,),
                )
        return result.rowcount == 1

    def _lock_preparation(self, job_id: int, worker: str, token: str, epoch: str) -> Job | None:
        job = JobStore(self._db).get_job(job_id)
        if job is None or not job.uses_workspace:
            return None
        self._db.lock_workflow(job.required_flow_id)
        current = self._db.lock_job(job_id)
        if (current is None or current.started_at is not None or current.result_received_at is not None
                or current.lease_expires_at is None or current.lease_expires_at <= self._db.now()
                or not self.assignment_active(job_id, worker, token, epoch)):
            return None
        return current

    def reject_assignment(self, job_id: int, worker: str, token: str, epoch: str) -> bool:
        """Persist a control failure only for a current, dispatched but unstarted assignment.

        A peer's error supplies correlation, not a terminal result or stop proof. Lock in
        the same worker/workflow/job order as start, cancel, reconnect and result writers.
        Result application alone may commit this outcome and release its slot afterwards.
        """
        with self._db.transaction() as tx:
            current = AssignmentStore(tx)._lock_preparation(job_id, worker, token, epoch)
            if (
                current is None
                or current.result_payload is not None
                or current.result_digest is not None
                or current.result_applied_at is not None
            ):
                return False
            flows = FlowStore(tx)
            flow = flows.get_flow(current.required_flow_id)
            binding = flows.get_flow_execution(current.required_flow_id)
            delivery = AttemptStore(tx).get_delivery(current.required_flow_id)
            if (
                flow is None
                or not flow.accepts(current.kind)
                or flow.current_attempt_id != current.attempt_id
                or binding is None
                or binding.worker_id != worker
                or binding.released_at is not None
                or (
                    delivery is not None
                    and (
                        delivery.state is DeliveryState.CLOSED or delivery.supersedes(current.kind)
                    )
                )
            ):
                return False
            with tx.connection() as connection:
                if (
                    connection.execute(
                        "SELECT 1 FROM workers WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s"
                        " AND EXISTS (SELECT 1 FROM workers slot WHERE slot.worker_id=workers.worker_id"
                        " AND slot.current_job_id=%s) AND EXISTS (SELECT 1 FROM jobs WHERE id=%s"
                        " AND dispatch_authorized_at>=%s)"
                        " AND NOT EXISTS (SELECT 1 FROM execution_stops"
                        " WHERE flow_id=%s AND state!='confirmed')",
                        (worker, epoch, job_id, job_id, binding.bound_at, current.flow_id),
                    ).fetchone()
                    is None
                ):
                    return False
            reason = "assignment payload failed validation"
            JobStore(tx).record_control_result(
                job_id,
                Failed(job_id=job_id, assignment_token=token, error=reason),
                reason,
            )
            return True

    def clear_preparation(self, job_id: int, worker: str, token: str, epoch: str) -> bool:
        """Clear the read budget only for the same successful, un-dispatched preparation."""
        with self._db.transaction() as tx:
            current = AssignmentStore(tx)._lock_preparation(job_id, worker, token, epoch)
            if current is None:
                return False
            with tx.connection() as connection:
                connection.execute(
                    "UPDATE jobs SET prepare_failures=0,prepare_next_at=NULL,prepare_first_failed_at=NULL,"
                    " prepare_last_error=NULL WHERE id=%s", (job_id,),
                )
            return True

    def fail_received_dispatch(self, job: Job, epoch: str, reason: str) -> bool:
        """Settle a confirmed unstarted resend even when signing outlasted its lease."""
        with self._db.transaction() as tx:
            tx.lock_workflow(job.required_flow_id)
            current = tx.lock_job(job.id)
            store = AssignmentStore(tx)
            if (current is None or current.started_at is not None or current.dispatch_authorized_at is None
                    or current.result_received_at is not None or job.assigned_worker_id is None
                    or job.assignment_token is None
                    or not store.assignment_active(job.id, job.assigned_worker_id, job.assignment_token, epoch)):
                return False
            store.record_preparation_failure(current, reason)
            return True

    def record_preparation_failure(self, job: Job, reason: str) -> None:
        """Under the workflow and job locks, persist failure and fence any received journal."""
        terminal = Failed(job_id=job.id, assignment_token=job.assignment_token or "control", error=reason)
        JobStore(self._db).record_control_result(job.id, terminal, reason)
        StopStore(self._db).request_failed_preparation(job)

    def defer_preparation(
        self, job_id: int, worker: str, token: str, epoch: str, error: GitHubError | None,
        *, max_failures: int, window_seconds: float,
    ) -> JobState | None:
        """Atomically retry or fail a read; None rejects stale assignment evidence.

        A missing error means the persisted window expired before issuing another request.
        """
        with self._db.transaction() as tx:
            current = AssignmentStore(tx)._lock_preparation(job_id, worker, token, epoch)
            if current is None or current.dispatch_authorized_at is not None:
                return None
            flow = FlowStore(tx).get_flow(current.required_flow_id)
            delivery = AttemptStore(tx).get_delivery(current.required_flow_id)
            if (
                flow is None
                or not flow.accepts(current.kind)
                or flow.current_attempt_id != current.attempt_id
                or (delivery is not None and delivery.supersedes(current.kind))
            ):
                return JobState.DONE
            retry = decide_preparation_retry(
                current, error, now=tx.now(), max_failures=max_failures, window_seconds=window_seconds)
            with tx.connection() as connection:
                connection.execute(
                    "UPDATE jobs SET prepare_failures=%s,prepare_first_failed_at=%s,prepare_next_at=%s,"
                    " prepare_last_error=%s,last_error=%s WHERE id=%s",
                    (retry.failures, retry.first_failed_at, retry.next_at, retry.cause, retry.reason, job_id),
                )
            if retry.next_at is None:
                AssignmentStore(tx).record_preparation_failure(current, retry.reason)
                return JobState.FAILED
            if not AssignmentStore(tx).requeue_assignment(job_id, worker, token, epoch):
                raise ValueError("locked preparation could not be requeued")
            return JobState.QUEUED

    def requeue_assignment(
        self,
        job_id: int,
        worker_id: str,
        token: str,
        connection_epoch: str = "",
    ) -> bool:
        candidate = JobStore(self._db).get_job(job_id)
        if candidate is None or not candidate.uses_workspace:
            return False
        with (
            FlowStore(self._db).locked(candidate.required_flow_id) as context,
            context.database.connection() as connection,
        ):
            tx, flow = context.database, context.flow
            result = connection.execute(
                "UPDATE jobs SET state=%s, assigned_worker_id=NULL, assignment_token=NULL,"
                " workspace=NULL,generation=NULL,"
                " heartbeat_at=NULL, updated_at=%s WHERE id=%s AND state=%s"
                " AND assigned_worker_id=%s AND assignment_token=%s AND started_at IS NULL"
                " AND result_received_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.job_id=jobs.id AND s.state!='confirmed')"
                " AND EXISTS (SELECT 1 FROM workers WHERE worker_id=%s"
                " AND repository IS NULL AND connection_epoch=%s) AND " + CURRENT_WORKSPACE_SQL,
                (
                    JobState.QUEUED,
                    self._db.now(),
                    candidate.id,
                    JobState.RUNNING,
                    worker_id,
                    token,
                    worker_id,
                    connection_epoch,
                ),
            )
            if result.rowcount == 1:
                if flow is not None and flow.current_attempt_id == candidate.attempt_id:
                    FlowStore(tx).transition(flow, FlowEvent.ASSIGNMENT_REQUEUED)
                connection.execute(
                    "UPDATE workers SET current_job_id=NULL WHERE worker_id=%s AND workspace=%s"
                    " AND generation=%s AND current_job_id=%s",
                    (worker_id, candidate.workspace, candidate.generation, candidate.id),
                )
        return result.rowcount == 1

    def retire_queued_work(self, flow_id: int, *, reason: str = "Flow cancelled", keep_pending_turns: bool = False) -> None:
        """Retire a Flow's pending review, queued or never-dispatched jobs, and inference calls.

        Work that may have started is left alone: ending it requires stop proof.
        """
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_workflow(flow_id)
            ReviewStore(tx).cancel(flow_id)
            connection.execute(
                "WITH retired AS (UPDATE jobs SET state=%s, last_error=%s, updated_at=%s WHERE flow_id=%s"
                " AND kind<>'inference' AND (NOT %s OR NOT COALESCE(payload ? 'awaiting_turn',FALSE))"
                " AND (state=%s OR (state='running' AND started_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND EXISTS (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.archive_reason IS NOT NULL)))"
                " AND result_received_at IS NULL RETURNING id)"
                " UPDATE workers SET current_job_id=NULL"
                " WHERE current_job_id IN (SELECT id FROM retired)",
                (
                    JobState.FAILED,
                    reason,
                    self._db.now(),
                    flow_id,
                    keep_pending_turns,
                    JobState.QUEUED,
                ),
            )
            InferenceStore(tx).cancel_flow_inference(flow_id)

    def sweep_expired_assignments(self) -> tuple[int, int]:
        """Apply pure recovery decisions under the existing worker-first transaction fence."""

        now = self._db.now()
        with self._db.transaction() as tx, tx.connection() as connection:
            tx.lock_workers()
            # Worker -> Flow -> Job, also for recovery. Never wait for a Flow
            # after locking its job while a result writer holds the opposite order.
            locked_flows = connection.cursor(row_factory=class_row(Flow)).execute(
                "SELECT * FROM flows WHERE NOT history_only AND id IN (SELECT flow_id FROM jobs WHERE state IN ('queued','running')"
                " UNION SELECT flow_id FROM flow_executions WHERE released_at IS NULL) ORDER BY id FOR NO KEY UPDATE"
            ).fetchall()
            flows = {flow.id: flow for flow in locked_flows}
            inference_requeued, inference_failed = InferenceStore(tx).sweep_inference()
            # Assignment/result/stop writers acquire these worker locks too. Keep
            # facts and updates in this transaction, and lock selected jobs before
            # deciding so a received result cannot be overwritten by a stale read.
            candidates = connection.cursor(row_factory=class_row(JobRecoveryFacts)).execute(
                "SELECT j.id,j.flow_id,j.kind,j.lease_expires_at,j.recovery_deadline,"
                " j.started_at,j.dispatch_authorized_at,j.result_received_at,"
                " f.state AS flow_state,a.delivery_state,"
                " EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=j.flow_id"
                " AND s.state!='confirmed') AS has_pending_stop"
                " FROM jobs j JOIN flows f ON f.id=j.flow_id JOIN attempts a ON a.id=j.attempt_id"
                " WHERE NOT f.history_only AND j.kind<>'inference' AND j.state='running'"
                " AND (j.lease_expires_at<=%s OR j.recovery_deadline<=%s)"
                " ORDER BY j.id FOR UPDATE OF j",
                (now, now),
            ).fetchall()
            actions: dict[RecoveryAction, list[int]] = {action: [] for action in RecoveryAction}
            flow_actions: dict[RecoveryAction, set[int]] = {action: set() for action in RecoveryAction}
            for candidate in candidates:
                action = decide_job_recovery(candidate, now)
                actions[action].append(candidate.id)
                flow_actions[action].add(candidate.flow_id)
            requeued_rows = connection.execute(
                "UPDATE jobs SET state=%s, assigned_worker_id=NULL, assignment_token=NULL,"
                " workspace=NULL,generation=NULL,"
                " heartbeat_at=NULL, lease_expires_at=NULL, updated_at=%s"
                " WHERE id=ANY(%s) AND state=%s"
                " AND result_received_at IS NULL"
                " RETURNING id",
                (JobState.QUEUED, now, actions[RecoveryAction.REQUEUE], JobState.RUNNING),
            ).fetchall()
            for flow_id in sorted(flow_actions[RecoveryAction.REQUEUE]):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.ASSIGNMENT_REQUEUED, now=now)
            connection.execute(
                "UPDATE jobs SET last_error=%s WHERE id=ANY(%s) AND state='running'"
                " AND result_received_at IS NULL",
                (RECOVERY_BLOCKED, actions[RecoveryAction.BLOCKED]),
            )
            for flow_id in sorted(flow_actions[RecoveryAction.BLOCKED]):
                FlowStore(tx).transition(flows[flow_id], FlowEvent.EXECUTION_UNCERTAIN, now=now)
            requeued_ids = [row["id"] for row in requeued_rows]
            if requeued_ids:
                connection.execute(
                    "UPDATE workers SET current_job_id=NULL"
                    " WHERE current_job_id=ANY(%s)",
                    (requeued_ids,),
                )
            # A recovery timeout says nothing about whether a writer has stopped.
            # Keep every binding until explicit settlement and release; never clear
            # sibling workspace claims when one Flow's recovery window expires.
        return len(requeued_rows) + inference_requeued, inference_failed
