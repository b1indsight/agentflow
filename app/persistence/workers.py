"""Worker sessions, workspace inventory, and durable coding runtime settings."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from psycopg import sql
from psycopg.types.json import Jsonb

from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import InferenceCapability
from app.domain.models import (
    AgentModelSettings,
    CodingBackend,
    CodingModelSettings,
    Flow,
    JobState,
    WorkerRecord,
    WorkerStatus,
    WorkspaceInventory,
)
from app.persistence.database import Database, Repository, required
from app.persistence.flows import FlowStore
from app.persistence.inference import InferenceStore
from app.persistence.jobs import (
    IDEMPOTENT_WORKSPACE_KIND_SQL,
    MAY_HAVE_EXECUTED_SQL,
    RECOVERABLE_KIND_SQL,
    WRITABLE_JOB_SQL,
)
from app.persistence.session_archives import SessionArchiveStore


class SettingsConflict(Exception):
    """Another settings write has advanced the caller's revision."""


class TextSetting(StrEnum):
    """Nullable text columns that can be changed independently of a settings group."""

    SKILL_REPOSITORY = "skill_repository"


class SettingsStore(Repository):
    """Persist individual settings and the revision-guarded coding defaults."""

    def get_value(self, key: TextSetting) -> str | None:
        row = required(self._db.one(
            sql.SQL("SELECT {} AS value FROM runtime_settings WHERE id=1").format(sql.Identifier(key.value)),
        ))
        return row["value"]

    def set_value(self, key: TextSetting, value: str | None, *, expected: str | None) -> None:
        """Replace a single value only if it still matches the caller's snapshot (including NULL)."""
        updated = self._db.exec(
            sql.SQL("UPDATE runtime_settings SET {col}=%s WHERE id=1 AND {col} IS NOT DISTINCT FROM %s")
            .format(col=sql.Identifier(key.value)), (value, expected),
        )
        if not updated:
            raise SettingsConflict

    def get(self) -> CodingModelSettings:
        return required(self._db.one(
            "SELECT models,revision FROM runtime_settings WHERE id=1", model=CodingModelSettings,
        ))

    def update(
        self, models: dict[str, AgentModelSettings], *, expected_revision: int,
    ) -> CodingModelSettings:
        row = self._db.one(
            "UPDATE runtime_settings SET models=%s,revision=revision+1 WHERE id=1 AND revision=%s"
            " RETURNING models,revision",
            (Jsonb({agent: settings.model_dump() for agent, settings in models.items()}), expected_revision),
            model=CodingModelSettings,
        )
        if row is None:
            raise SettingsConflict
        return row


class WorkerStore(Repository):
    """Who is connected, what each worker can run, and which workspaces it reports.

    Losing a session (disconnect, replacement, or controller restart) only fences its
    work here: unknown inference attempts are recovered and possibly-executed jobs get
    a recovery deadline. Assignments themselves belong to the assignment store.
    """

    def worker_connected(
        self,
        worker_id: str,
        protocol_version: int,
        connection_epoch: str = "",
        *, workspace: str, repo_workspace_limit: int, execute: bool = True,
        coding_agent: CodingBackend | None,
        allowed_coding_agents: list[CodingBackend] | None = None,
    ) -> WorkerRecord:
        WorkspaceInventory(workspace=workspace, repository=None, generation=1, flow_id=None)
        if repo_workspace_limit <= 0:
            raise ValueError("repo workspace limit must be positive")
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_workers()
            previous = tx.one(
                "SELECT * FROM workers WHERE worker_id=%s AND repository IS NULL", (worker_id,), model=WorkerRecord,
            )
            if previous is not None and previous.workspace != workspace:
                raise ValueError("default workspace identity changed; reconcile the worker root")
            if tx.exists(
                "SELECT 1 FROM workers WHERE worker_id=%s AND workspace=%s AND repository IS NOT NULL",
                (worker_id, workspace),
            ):
                raise ValueError("default workspace conflicts with repository inventory")
            if previous is not None and previous.connection_epoch != connection_epoch:
                SessionArchiveStore(tx).requeue_disconnected(worker_id)
                InferenceStore(tx).recover_inference(worker_id)
                _requeue_disconnected_idempotent(tx, now, worker_id)
            row = tx.one(
                "INSERT INTO workers(worker_id,workspace,repo_workspace_limit, protocol_version, status, connection_epoch,"
                " current_job_id, first_connected_at, last_connected_at, last_seen_at,"
                " last_error, last_disconnect_reason,execute,coding_agent,allowed_coding_agents)"
                " VALUES (%s,%s,%s,%s,%s,%s,NULL,%s,%s,%s,NULL,NULL,%s,%s,%s)"
                " ON CONFLICT(worker_id,workspace) DO UPDATE SET protocol_version=excluded.protocol_version,"
                " status='online',repo_workspace_limit=excluded.repo_workspace_limit,"
                " connection_epoch=excluded.connection_epoch,execute=excluded.execute,inference=NULL,"
                " coding_agent=excluded.coding_agent,allowed_coding_agents=excluded.allowed_coding_agents,"
                " last_connected_at=excluded.last_connected_at,"
                " last_seen_at=excluded.last_seen_at, last_error=NULL RETURNING *",
                (worker_id, workspace, repo_workspace_limit, protocol_version, WorkerStatus.ONLINE,
                 connection_epoch, now, now, now, execute, coding_agent, allowed_coding_agents),
                model=WorkerRecord,
            )
            tx.exec("UPDATE workers SET inventory_epoch=NULL WHERE worker_id=%s", (worker_id,))
        return required(row)

    def report_workspace(self, worker_id: str, epoch: str, item: WorkspaceInventory) -> bool:
        """Register concrete identity and freshness without changing ownership.

        The worker can retain a previous local binding until its next assignment.
        Lower reported generations are therefore expected after controller release;
        neither that generation nor the advisory flow_id overwrites controller facts.
        """
        with self._db.transaction() as tx:
            tx.lock_workers()
            owner = tx.one(
                "SELECT * FROM workers WHERE worker_id=%s AND repository IS NULL"
                " AND connection_epoch=%s AND status IN ('online','busy')", (worker_id, epoch),
            )
            if owner is None:
                return False
            row = tx.one("SELECT * FROM workers WHERE worker_id=%s AND workspace=%s", (worker_id, item.workspace))
            if row is not None and (row["repository"] != item.repository or item.generation > row["generation"]):
                return False
            if item.repository is None and (row is None or item.workspace != owner["workspace"] or item.flow_id is not None):
                return False
            if row is None:
                if item.generation != 1:
                    return False
                if item.repository is not None and tx.scalar(
                    "SELECT count(*) FROM workers WHERE worker_id=%s AND repository=%s",
                    (worker_id, item.repository),
                ) >= owner["repo_workspace_limit"]:
                    return False
            now = tx.now()
            tx.exec(
                "INSERT INTO workers(worker_id,workspace,repository,generation,inventory_epoch,"
                " protocol_version,status,first_connected_at,last_connected_at,last_seen_at,execute)"
                " VALUES (%s,%s,%s,%s,%s,%s,'online',%s,%s,%s,FALSE)"
                " ON CONFLICT(worker_id,workspace) DO UPDATE SET inventory_epoch=EXCLUDED.inventory_epoch",
                (worker_id, item.workspace, item.repository, item.generation, epoch,
                 owner["protocol_version"], now, now, now),
            )
            return True

    def worker_ready(self, worker_id: str, connection_epoch: str,
                     capability: InferenceCapability | None) -> bool:
        """Publish inference readiness for this authenticated, fully registered session only."""
        return self._db.exec(
            "UPDATE workers SET inference=%s WHERE worker_id=%s AND connection_epoch=%s"
            " AND repository IS NULL AND status IN ('online','busy')",
            (Jsonb(capability.model_dump(mode="json")) if capability else None, worker_id, connection_epoch),
        ) == 1

    def worker_disconnected(
        self, worker_id: str, reason: str | None = None, connection_epoch: str = "",
    ) -> None:
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_workers()
            if not tx.exists(
                "SELECT 1 FROM workers WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s",
                (worker_id, connection_epoch),
            ):
                return
            _fence_recovery(tx, now + self._db.recovery_grace, now, worker_id=worker_id)
            tx.exec(
                "UPDATE workers SET status=CASE WHEN EXISTS (SELECT 1 FROM jobs"
                " WHERE jobs.id=workers.current_job_id AND jobs.state=%s"
                " AND jobs.started_at IS NOT NULL) OR EXISTS (SELECT 1"
                " FROM flow_executions e WHERE e.worker_id=workers.worker_id"
                " AND e.released_at IS NULL) THEN %s ELSE %s END,"
                " inference=NULL,last_seen_at=%s, last_error=%s, last_disconnect_reason=%s"
                " WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s",
                (JobState.RUNNING, WorkerStatus.RECOVERING, WorkerStatus.OFFLINE,
                 now, reason, reason, worker_id, connection_epoch),
            )

    def recover_abandoned_assignments(self) -> None:
        """Fence startup: preserve coding recovery and retry unknown inference attempts."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_workers()
            tx.exec("UPDATE workers SET status=%s,inference=NULL WHERE repository IS NULL", (WorkerStatus.OFFLINE,))
            _fence_recovery(tx, now + self._db.recovery_grace, now)

    def list_workers(self) -> list[WorkerRecord]:
        return self._db.all("SELECT * FROM workers WHERE repository IS NULL ORDER BY worker_id", model=WorkerRecord)

    def list_workspaces(self, worker_id: str) -> list[WorkerRecord]:
        """Project shared authority from the default row onto each concrete inventory row."""
        return self._db.all(
            "SELECT slot.*,owner.protocol_version,owner.status,owner.connection_epoch,owner.draining,"
            " owner.execute,owner.coding_agent,owner.inference,owner.repo_workspace_limit,owner.last_seen_at,"
            " owner.allowed_coding_agents,owner.default_coding_agent,"
            " owner.first_connected_at,owner.last_connected_at,owner.last_disconnect_reason"
            " FROM workers slot JOIN workers owner ON owner.worker_id=slot.worker_id AND owner.repository IS NULL"
            " WHERE slot.worker_id=%s ORDER BY slot.workspace", (worker_id,), model=WorkerRecord,
        )

    def set_default_coding_agent(self, worker_id: str, agent: CodingBackend | None,
                                 *, expected: CodingBackend | None) -> None:
        with self._db.transaction() as tx:
            owner = tx.one(
                "SELECT default_coding_agent, coding_agent, allowed_coding_agents FROM workers"
                " WHERE worker_id=%s AND repository IS NULL AND execute FOR UPDATE", (worker_id,),
            )
            if owner is None or (agent is not None and agent not in
                                 (owner["allowed_coding_agents"] or [owner["coding_agent"]])):
                raise ValueError("worker does not authorize this coding agent")
            if owner["default_coding_agent"] != expected:
                raise SettingsConflict
            tx.exec("UPDATE workers SET default_coding_agent=%s WHERE worker_id=%s AND repository IS NULL",
                    (agent, worker_id))

    def drain(self, worker_id: str, enabled: bool) -> None:
        if self._db.exec(
            "UPDATE workers SET draining=%s WHERE worker_id=%s AND repository IS NULL", (enabled, worker_id),
        ) != 1:
            raise ValueError("unknown worker")


def _requeue_disconnected_idempotent(
    tx: Database, now: datetime, worker_id: str | None = None,
) -> None:
    """Return unfinished idempotent workspace jobs to the queue without releasing bindings."""
    flows = {
        flow.id: flow for flow in tx.all(
            "SELECT * FROM flows WHERE NOT history_only AND id IN ("
            f" SELECT flow_id FROM jobs WHERE {IDEMPOTENT_WORKSPACE_KIND_SQL}"
            " AND state=%s AND result_received_at IS NULL"
            " AND (%s::text IS NULL OR assigned_worker_id=%s))"
            " ORDER BY id FOR NO KEY UPDATE",
            (JobState.RUNNING, worker_id, worker_id), model=Flow,
        )
    }
    if not flows:
        return
    requeued = tx.all(
        "WITH requeued AS ("
        " UPDATE jobs SET state=%s, assigned_worker_id=NULL, assignment_token=NULL,"
        " workspace=NULL, generation=NULL, started_at=NULL, dispatch_authorized_at=NULL,"
        " heartbeat_at=NULL, lease_expires_at=NULL, recovery_deadline=NULL, updated_at=%s"
        f" WHERE {IDEMPOTENT_WORKSPACE_KIND_SQL} AND state=%s AND result_received_at IS NULL"
        f" AND {WRITABLE_JOB_SQL}"
        " AND (%s::text IS NULL OR assigned_worker_id=%s)"
        " AND (jobs.kind='archive' OR EXISTS (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.archive_reason IS NULL))"
        " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=jobs.flow_id AND s.state!='confirmed')"
        " RETURNING id, flow_id),"
        " cleared AS (UPDATE workers SET current_job_id=NULL WHERE current_job_id IN (SELECT id FROM requeued))"
        " SELECT id, flow_id FROM requeued",
        (JobState.QUEUED, now, JobState.RUNNING, worker_id, worker_id),
    )
    for flow_id in sorted({row["flow_id"] for row in requeued}):
        if (flow := flows.get(flow_id)) is not None:
            FlowStore(tx).transition(flow, FlowEvent.ASSIGNMENT_REQUEUED, now=now)
    retired = tx.all(
        "WITH retired AS ("
        " UPDATE jobs SET state=%s, last_error=%s, updated_at=%s"
        " WHERE kind IN ('initial','ask') AND state=%s AND result_received_at IS NULL"
        f" AND {WRITABLE_JOB_SQL}"
        " AND (%s::text IS NULL OR assigned_worker_id=%s)"
        " AND EXISTS (SELECT 1 FROM flows f WHERE f.id=jobs.flow_id AND f.archive_reason IS NOT NULL)"
        " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=jobs.flow_id AND s.state!='confirmed')"
        " RETURNING id, flow_id),"
        " cleared AS (UPDATE workers SET current_job_id=NULL WHERE current_job_id IN (SELECT id FROM retired))"
        " SELECT id, flow_id FROM retired",
        (JobState.FAILED, "Flow cancelled", now, JobState.RUNNING, worker_id, worker_id),
    )
    for flow_id in sorted({row["flow_id"] for row in retired}):
        FlowStore(tx).try_archive(flow_id)


def _fence_recovery(
    tx: Database, deadline: datetime, now: datetime, worker_id: str | None = None,
) -> None:
    """Requeue idempotent/unstarted/inference work and stamp recovery deadlines on surviving coding executions."""
    SessionArchiveStore(tx).requeue_disconnected(worker_id)
    InferenceStore(tx).recover_inference(worker_id)
    _requeue_disconnected_idempotent(tx, now, worker_id)
    assigned_filter = " AND assigned_worker_id=%s" if worker_id is not None else ""
    extra = (worker_id,) if worker_id is not None else ()
    tx.exec(
        "UPDATE jobs SET recovery_deadline=COALESCE(recovery_deadline,%s), updated_at=%s"
        f" WHERE {RECOVERABLE_KIND_SQL} AND state=%s AND " + MAY_HAVE_EXECUTED_SQL + assigned_filter,
        (deadline, now, JobState.RUNNING, *extra),
    )
