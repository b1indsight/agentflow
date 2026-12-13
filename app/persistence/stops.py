"""Durable cancellation fences and worker allocation drain state."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from psycopg import Connection
from psycopg.rows import class_row
from pydantic import BaseModel

from app.contracts.protocol import ExecutionStopped, MissingExecution, StopFence
from app.contracts.receipts import matches_stop_receipt, stop_receipt_digest
from app.domain.models import DeliveryState, FlowExecution, FlowState, Job
from app.persistence.attempts import AttemptStore
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore
from app.persistence.records import Row
from app.persistence.repository import Repository
from app.persistence.results import RESOURCE_JOB_SQL, UNCONFIRMED_EFFECT_SQL

_PENDING_WORKER_STOPS = (
    " FROM execution_stops s JOIN flows f ON f.id=s.flow_id"
    " WHERE s.worker_id=%s AND s.state!='confirmed' AND NOT f.history_only"
)


class StopIntent(BaseModel):
    request_id: str
    flow_id: int
    job_id: int
    worker_id: str
    workspace: str
    generation: int
    assignment_token: str
    binding_at: datetime
    reason: str
    requested_at: datetime
    state: str
    confirmed_at: datetime | None
    receipt_digest: str | None

    def fence(self) -> StopFence:
        return StopFence(
            request_id=self.request_id,
            flow_id=self.flow_id,
            job_id=self.job_id,
            assignment_token=self.assignment_token,
        )


class StopStore(Repository):

    def request(self, flow_id: int) -> None:
        """Called under the workflow lock before attempting to release the binding."""
        binding = FlowStore(self._db).get_flow_execution(flow_id)
        if binding is None or binding.released_at is not None:
            return
        with self._db.connection() as conn:
            job = conn.execute(
                "SELECT id,assignment_token FROM jobs WHERE flow_id=%s AND assigned_worker_id=%s"
                " AND workspace=%s AND generation=%s"
                " AND kind<>'inference'"
                " AND (started_at IS NOT NULL OR dispatch_authorized_at IS NOT NULL)"
                # A failed resend may have replaced the previous journal. Its stop still
                # covers this dispatch even after confirmation.
                " AND (started_at IS NOT NULL OR result_payload->>'source' IS DISTINCT FROM 'control'"
                " OR EXISTS (SELECT 1 FROM execution_stops s WHERE s.job_id=jobs.id"
                " AND s.assignment_token=jobs.assignment_token))"
                " AND assignment_token IS NOT NULL"
                " AND (started_at>=%s OR dispatch_authorized_at>=%s)"
                " ORDER BY COALESCE(dispatch_authorized_at,started_at) DESC, id DESC LIMIT 1 FOR UPDATE",
                (flow_id, binding.worker_id, binding.workspace, binding.generation, binding.bound_at, binding.bound_at),
            ).fetchone()
            if job is not None:
                self._insert_stop(conn, binding, job["id"], job["assignment_token"], "cancelled")

    def request_failed_preparation(self, job: Job) -> None:
        """Fence only this dispatch, under the same locks as its control result."""
        if job.dispatch_authorized_at is None or job.started_at is not None:
            return
        binding = FlowStore(self._db).get_flow_execution(job.required_flow_id)
        if (binding is None or binding.released_at is not None
                or binding.bound_at.astimezone(UTC) > job.dispatch_authorized_at.astimezone(UTC)
                or binding.worker_id != job.assigned_worker_id or binding.workspace != job.workspace
                or binding.generation != job.generation):
            return
        assert job.assignment_token is not None
        with self._db.connection() as conn:
            self._insert_stop(conn, binding, job.id, job.assignment_token, "preparation_failed")

    def _insert_stop(
        self, conn: Connection[Row], binding: FlowExecution, job_id: int, token: str, reason: str,
    ) -> None:
        # A retry must keep the original request identity and any receipt already recorded.
        conn.execute(
            "INSERT INTO execution_stops(request_id,flow_id,job_id,worker_id,workspace,generation,"
            " assignment_token,binding_at,requested_at,reason) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
            " ON CONFLICT(job_id,assignment_token) DO NOTHING",
            (uuid4().hex, binding.flow_id, job_id, binding.worker_id, binding.workspace,
             binding.generation, token, binding.bound_at, self._db.now(), reason),
        )

    def has_pending(self, flow_id: int) -> bool:
        with self._db.connection() as conn:
            return conn.execute("SELECT 1 FROM execution_stops WHERE flow_id=%s AND state!='confirmed' LIMIT 1",
                                (flow_id,)).fetchone() is not None

    def has_pending_for_worker(self, worker_id: str, flow_id: int) -> bool:
        with self._db.connection() as conn:
            return conn.execute(
                "SELECT 1" + _PENDING_WORKER_STOPS + " AND s.flow_id=%s LIMIT 1",
                (worker_id, flow_id),
            ).fetchone() is not None

    def pending(self, worker_id: str) -> StopIntent | None:
        """Return one intent for legacy single-message callers, never use for recovery scans."""
        pending = self.pending_for_worker(worker_id)
        return pending[0] if pending else None

    def pending_for_worker(self, worker_id: str) -> list[StopIntent]:
        """Enumerate every independent stop; omission is never cleanup evidence."""
        with self._db.connection() as conn:
            return conn.cursor(row_factory=class_row(StopIntent)).execute(
                # Keep the Flow fenced immediately, but send cleanup only after result effects commit.
                "SELECT s.*" + _PENDING_WORKER_STOPS
                + " AND (s.reason<>'preparation_failed' OR EXISTS (SELECT 1 FROM jobs j"
                " WHERE j.id=s.job_id AND j.result_applied_at IS NOT NULL))"
                " ORDER BY s.requested_at,s.request_id", (worker_id,),
            ).fetchall()

    def receipt_request(self, worker_id: str, request_id: str) -> StopIntent | None:
        with self._db.connection() as conn:
            return conn.cursor(row_factory=class_row(StopIntent)).execute(
                "SELECT * FROM execution_stops WHERE worker_id=%s AND request_id=%s",
                (worker_id, request_id),
            ).fetchone()

    def confirm(self, worker_id: str, receipt: ExecutionStopped | MissingExecution, connection_epoch: str) -> bool:
        """Record writer exit immediately; confirm business completion only after effects settle."""
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(receipt.flow_id)
            if flow is None:
                return False
            with tx.connection() as conn:
                intent = conn.cursor(row_factory=class_row(StopIntent)).execute(
                    "SELECT * FROM execution_stops WHERE request_id=%s FOR UPDATE", (receipt.request_id,),
                ).fetchone()
                binding = FlowStore(tx).get_flow_execution(receipt.flow_id)
                worker = conn.execute(
                    "SELECT connection_epoch FROM workers WHERE worker_id=%s AND repository IS NULL", (worker_id,),
                ).fetchone()
                if (
                    intent is None
                    or worker is None
                    or worker["connection_epoch"] != connection_epoch
                    or intent.worker_id != worker_id
                    or intent.job_id != receipt.job_id
                    or intent.flow_id != receipt.flow_id
                    or intent.assignment_token != receipt.assignment_token
                ):
                    return False
                if intent.receipt_digest is not None and not matches_stop_receipt(
                    receipt, intent.receipt_digest
                ):
                    return False
                if intent.state == 'confirmed':
                    # Re-ACK immutable evidence without touching a newer allocation.
                    # The current generation is required only for a first confirmation.
                    return intent.receipt_digest is not None
                if conn.execute(
                    "SELECT 1 FROM workers w JOIN jobs j ON j.assigned_worker_id=w.worker_id"
                    " AND j.workspace=w.workspace AND j.generation=w.generation"
                    " WHERE w.worker_id=%s AND w.workspace=%s AND w.generation=%s"
                    " AND j.id=%s AND j.assignment_token=%s AND (%s OR (j.started_at IS NULL"
                    " AND ((j.result_received_at IS NULL AND j.result_applied_at IS NULL)"
                    " OR (j.dispatch_authorized_at IS NOT NULL"
                    " AND j.result_payload->>'source'='control' AND j.result_applied_at IS NOT NULL"
                    " AND j.state IN ('done','failed')))))",
                    (worker_id, intent.workspace, intent.generation, intent.job_id, intent.assignment_token,
                     isinstance(receipt, ExecutionStopped)),
                ).fetchone() is None:
                    return False
                if (binding is None or binding.worker_id != worker_id or binding.bound_at != intent.binding_at
                        or binding.workspace != intent.workspace or binding.generation != intent.generation):
                    return False
                # A valid historical hash remains the durable identity of this receipt.
                digest = intent.receipt_digest or stop_receipt_digest(receipt)
                conn.execute("UPDATE execution_stops SET state='stopped',receipt_digest=%s WHERE request_id=%s",
                             (digest, intent.request_id))
                conn.execute(
                    "UPDATE workers SET current_job_id=NULL WHERE worker_id=%s AND workspace=%s"
                    " AND generation=%s AND current_job_id=%s",
                    (worker_id, intent.workspace, intent.generation, intent.job_id),
                )
                conn.execute("UPDATE jobs SET state='failed',last_error='execution stopped',updated_at=%s"
                             " WHERE id=%s AND result_received_at IS NULL", (tx.now(), intent.job_id))
                if isinstance(receipt, MissingExecution):
                    # No writer needs cleanup. Normal archive/release checks still fence pending Flow effects.
                    conn.execute("UPDATE execution_stops SET state='confirmed',confirmed_at=%s WHERE request_id=%s",
                                 (tx.now(), intent.request_id))
                    FlowStore(tx).try_archive(intent.flow_id)
                    return True
                if JobStore(tx).has_pending_result(receipt.flow_id) or conn.execute(
                        "SELECT 1 FROM result_effects e JOIN jobs j ON j.id=e.job_id"
                        f" WHERE j.flow_id=%s AND {RESOURCE_JOB_SQL} AND {UNCONFIRMED_EFFECT_SQL} LIMIT 1",
                        (receipt.flow_id,),
                ).fetchone() is not None:
                    return False
                delivery = AttemptStore(tx).get_delivery(intent.flow_id)
                if (
                    delivery is not None
                    and delivery.state is DeliveryState.MERGED
                    and flow.state
                    not in {FlowState.FINALIZING, FlowState.BLOCKED, FlowState.ARCHIVED}
                ):
                    return False
                # Required dispatched effects must converge through the existing result engine.
                conn.execute("UPDATE execution_stops SET state='confirmed',confirmed_at=%s WHERE request_id=%s",
                             (tx.now(), intent.request_id))
                # Merged finalization retains this generation for its archive command.
                # Only actual Flow release advances the controller's generation.
                FlowStore(tx).try_archive(intent.flow_id)
                return True
