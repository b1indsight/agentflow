"""Worker sessions, workspace inventory, and durable coding runtime settings."""

from __future__ import annotations

import hashlib
import secrets
from datetime import datetime
from enum import StrEnum
from uuid import uuid4

from psycopg import sql
from psycopg.types.json import Jsonb

from app.domain.inference_models import LOCAL_BUB_WORKER_ID, InferenceCapability
from app.domain.models import (
    AgentModelSettings,
    CodingBackend,
    CodingModelSettings,
    JobState,
    WorkerRecord,
    WorkerStatus,
    WorkspaceBinding,
    WorkspaceInventory,
)
from app.domain.scheduling.resources import ResourceSnapshot
from app.persistence.database import Database, Repository, Row, required
from app.persistence.inference import InferenceStore
from app.persistence.jobs import WORKSPACE_KINDS_SQL
from app.persistence.scheduling import WaitStore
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


def _token_digest(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


class ListedWorker(WorkerRecord):
    """A connected or historical worker with its display name resolved."""

    name: str


# A missing directory can still have a writer or a retained session.
CHARGED_SLOT_SQL = """(
    slot.inventory_epoch=owner.connection_epoch OR slot.current_job_id IS NOT NULL
    OR EXISTS (SELECT FROM flow_executions e WHERE e.worker_id=slot.worker_id
               AND e.workspace=slot.workspace AND e.released_at IS NULL)
    OR EXISTS (SELECT FROM execution_stops s WHERE s.worker_id=slot.worker_id
               AND s.workspace=slot.workspace AND s.state!='confirmed')
)"""


class InventoryConflict(ValueError):
    """The reported snapshot cannot be accepted atomically."""


class WorkerStore(Repository):
    """Who is connected, what each worker can run, and which workspaces it reports.

    Losing a session (disconnect, replacement, or controller restart) only fences its
    work here: unknown inference attempts are recovered and possibly-executed jobs get
    a recovery deadline. Assignments themselves belong to the assignment store.
    """

    def released_workspaces(self, worker_id: str, epoch: str) -> list[WorkspaceBinding]:
        """Only the previous, durably released generation of a currently idle slot qualifies."""
        return self._db.all(
            "SELECT e.workspace,e.flow_id,e.generation,w.repository FROM workers w "
            "JOIN flow_executions e ON e.worker_id=w.worker_id AND e.workspace=w.workspace "
            "AND e.generation+1=w.generation WHERE w.worker_id=%s AND w.inventory_epoch=%s "
            "AND e.released_at IS NOT NULL AND w.current_job_id IS NULL AND NOT EXISTS "
            "(SELECT 1 FROM flow_executions a WHERE a.worker_id=w.worker_id AND a.workspace=w.workspace "
            "AND a.released_at IS NULL) ORDER BY e.workspace",
            (worker_id, epoch), model=WorkspaceBinding,
        )

    def issue_token(self, name: str | None) -> str:
        """Create an offline identity and return its only plaintext credential."""
        worker_id = str(uuid4())
        token = secrets.token_urlsafe(32)
        self._db.exec(
            "INSERT INTO worker_identities(worker_id, name, token_digest) VALUES (%s, %s, %s)",
            (worker_id, name or worker_id, _token_digest(token)),
        )
        return token

    def authenticate_worker(self, token: str) -> str | None:
        """Resolve a bearer token independently of any client-supplied ID."""
        return self._db.scalar(
            "SELECT worker_id FROM worker_identities WHERE token_digest=%s",
            (_token_digest(token),),
        )

    def import_credentials(self, credentials: dict[str, str]) -> None:
        """Import legacy identities atomically, accepting only identical repeats."""
        with self._db.transaction() as tx:
            for worker_id, token in credentials.items():
                if worker_id == LOCAL_BUB_WORKER_ID:
                    raise ValueError("cannot import the controller's local worker")
                digest = _token_digest(token)
                inserted = tx.exec(
                    "INSERT INTO worker_identities(worker_id, name, token_digest) VALUES (%s, %s, %s)"
                    " ON CONFLICT DO NOTHING", (worker_id, worker_id, digest),
                )
                if not inserted and not tx.exists(
                    "SELECT 1 FROM worker_identities WHERE worker_id=%s AND token_digest=%s",
                    (worker_id, digest),
                ):
                    raise ValueError("worker ID or token conflicts with an existing identity")

    def worker_connected(
        self,
        worker_id: str,
        protocol_version: int,
        connection_epoch: str = "",
        *, workspace: str, repo_workspace_limit: int, execution_limit: int, execute: bool = True,
        coding_agent: CodingBackend | None,
        allowed_coding_agents: list[CodingBackend] | None = None,
        resources: ResourceSnapshot | None = None,
    ) -> WorkerRecord:
        WorkspaceInventory(workspace=workspace, repository=None, generation=1, flow_id=None)
        if repo_workspace_limit <= 0:
            raise ValueError("repo workspace limit must be positive")
        if execution_limit <= 0:
            raise ValueError("execution limit must be positive")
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
            row = tx.one(
                "INSERT INTO workers(worker_id,workspace,repo_workspace_limit, execution_limit, protocol_version, status, connection_epoch,"
                " current_job_id, first_connected_at, last_connected_at, last_seen_at,"
                " last_error, last_disconnect_reason,execute,coding_agent,allowed_coding_agents)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,NULL,%s,%s,%s,NULL,NULL,%s,%s,%s)"
                " ON CONFLICT(worker_id,workspace) DO UPDATE SET protocol_version=excluded.protocol_version,"
                " status='online',repo_workspace_limit=excluded.repo_workspace_limit,execution_limit=excluded.execution_limit,"
                " connection_epoch=excluded.connection_epoch,execute=excluded.execute,inference=NULL,"
                " coding_agent=excluded.coding_agent,allowed_coding_agents=excluded.allowed_coding_agents,"
                " last_connected_at=excluded.last_connected_at,"
                " last_seen_at=excluded.last_seen_at, last_error=NULL RETURNING *",
                (worker_id, workspace, repo_workspace_limit, execution_limit, protocol_version, WorkerStatus.ONLINE,
                 connection_epoch, now, now, now, execute, coding_agent, allowed_coding_agents),
                model=WorkerRecord,
            )
            tx.exec("UPDATE workers SET inventory_epoch=NULL WHERE worker_id=%s", (worker_id,))
            WorkerStore(tx).report_resources(worker_id, connection_epoch, resources)
        return required(row)

    def report_resources(self, worker_id: str, epoch: str, resources: ResourceSnapshot | None) -> None:
        self._db.exec(
            "UPDATE workers SET resources=%s, resources_at=%s"
            " WHERE worker_id=%s AND repository IS NULL AND connection_epoch=%s",
            (Jsonb(resources.model_dump()) if resources else None,
             self._db.now() if resources else None, worker_id, epoch),
        )

    def report_inventory(self, worker_id: str, epoch: str, items: list[WorkspaceInventory]) -> None:
        """Publish all pages together, accounting for retained identities before additions."""
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            owner = self._inventory_owner(tx, worker_id, epoch)
            if owner is None:
                raise InventoryConflict("registration no longer owns the worker connection")
            known = {r["workspace"]: r for r in tx.all(
                "SELECT workspace,repository,generation,inventory_epoch FROM workers WHERE worker_id=%s", (worker_id,),
            )}
            for item in sorted(items, key=lambda item: item.workspace not in known):
                if not self._report(tx, owner, item, known.get(item.workspace), snapshot=True):
                    raise InventoryConflict("inventory conflicts with workspace ownership")

    def report_workspace(self, worker_id: str, epoch: str, item: WorkspaceInventory) -> bool:
        """Register a live update without changing controller generation or binding."""
        with self._db.transaction() as tx:
            tx.lock_worker(worker_id)
            owner = self._inventory_owner(tx, worker_id, epoch)
            row = tx.one("SELECT * FROM workers WHERE worker_id=%s AND workspace=%s", (worker_id, item.workspace))
            return owner is not None and self._report(tx, owner, item, row, snapshot=False)

    @staticmethod
    def _inventory_owner(tx: Database, worker_id: str, epoch: str) -> Row | None:
        return tx.one(
            "SELECT * FROM workers WHERE worker_id=%s AND repository IS NULL"
            " AND connection_epoch=%s AND status IN ('online','busy')", (worker_id, epoch),
        )

    @staticmethod
    def _report(tx: Database, owner: Row, item: WorkspaceInventory, row: Row | None, *, snapshot: bool) -> bool:
        # A worker may still report the previous generation after controller release.
        worker_id, epoch = owner["worker_id"], owner["connection_epoch"]
        if row is not None and (row["repository"] != item.repository or item.generation > row["generation"]):
            return False
        if item.repository is None and (row is None or item.workspace != owner["workspace"] or item.flow_id is not None):
            return False
        if row is None and item.generation != 1:
            return False
        # Existing inventory survives a configuration decrease. Live additions
        # (including a previously missing identity) must still fit.
        addition = row is None or (not snapshot and row["inventory_epoch"] != epoch)
        if item.repository is not None and addition and tx.scalar(
            "SELECT count(*) FROM workers slot JOIN workers owner USING(worker_id)"
            " WHERE owner.repository IS NULL AND slot.worker_id=%s AND slot.repository=%s"
            f" AND slot.workspace<>%s AND {CHARGED_SLOT_SQL}",
            (worker_id, item.repository, item.workspace),
        ) >= owner["repo_workspace_limit"]:
            return False
        now = tx.now()
        tx.exec(
            "INSERT INTO workers(worker_id,workspace,repository,generation,reported_generation,inventory_epoch,"
            " protocol_version,status,first_connected_at,last_connected_at,last_seen_at,execute)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,'online',%s,%s,%s,FALSE)"
            " ON CONFLICT(worker_id,workspace) DO UPDATE SET inventory_epoch=EXCLUDED.inventory_epoch,"
            " reported_generation=EXCLUDED.reported_generation",
            (worker_id, item.workspace, item.repository, item.generation, item.generation, epoch,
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
            WaitStore(tx).begin_recovery()
            _fence_recovery(tx, now + self._db.recovery_grace, now)

    def list_workers(self) -> list[ListedWorker]:
        return self._db.all(
            "SELECT w.*, COALESCE(i.name, w.worker_id) AS name FROM workers w"
            " LEFT JOIN worker_identities i USING (worker_id) WHERE w.repository IS NULL ORDER BY w.worker_id",
            model=ListedWorker,
        )

    def list_workspaces(self, worker_id: str) -> list[WorkerRecord]:
        """Project shared authority from the default row onto each concrete inventory row."""
        return self._db.all(
            "SELECT slot.*,owner.protocol_version,owner.status,owner.connection_epoch,owner.draining,"
            " owner.execute,owner.coding_agent,owner.inference,owner.repo_workspace_limit,owner.execution_limit,owner.last_seen_at,"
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


def _fence_recovery(
    tx: Database, deadline: datetime, now: datetime, worker_id: str | None = None,
) -> None:
    """Requeue unstarted/inference work and set recovery deadlines on jobs that may have run."""
    SessionArchiveStore(tx).requeue_disconnected(worker_id)
    InferenceStore(tx).recover_inference(worker_id)
    assigned_filter = " AND assigned_worker_id=%s" if worker_id is not None else ""
    extra = (worker_id,) if worker_id is not None else ()
    tx.exec(
        "UPDATE jobs SET recovery_deadline=COALESCE(recovery_deadline,%s), updated_at=%s"
        f" WHERE kind IN {WORKSPACE_KINDS_SQL} AND state=%s"
        " AND (started_at IS NOT NULL OR dispatch_authorized_at IS NOT NULL)" + assigned_filter,
        (deadline, now, JobState.RUNNING, *extra),
    )
