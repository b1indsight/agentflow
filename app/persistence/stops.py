"""Durable cancellation fences and worker allocation drain state."""

from __future__ import annotations

from datetime import datetime
from uuid import uuid4

from psycopg.types.json import Jsonb
from pydantic import BaseModel

from app.contracts.protocol.common import StopArguments, StopProgress
from app.contracts.protocol.execution import ExecutionStopped, MissingExecution
from app.contracts.receipts import matches_stop_receipt, stop_receipt_digest
from app.domain.models import DeliveryState, FlowState
from app.persistence.database import Repository
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import CLEAR_BOUND_WORKER_SLOT_SQL, JobStore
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

    def fence(self) -> StopArguments:
        return StopArguments(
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
                " AND budget IS NULL"
                " AND (started_at IS NOT NULL OR dispatch_authorized_at IS NOT NULL)"
                " AND (started_at IS NOT NULL OR result_payload->>'source' IS DISTINCT FROM 'control')"
                " AND assignment_token IS NOT NULL"
                " AND (started_at>=%s OR dispatch_authorized_at>=%s)"
                " ORDER BY id DESC LIMIT 1 FOR UPDATE",
                (flow_id, binding.worker_id, binding.workspace, binding.generation, binding.bound_at, binding.bound_at),
            ).fetchone()
            if job is not None:
                conn.execute(
                    "INSERT INTO execution_stops(request_id,flow_id,job_id,worker_id,workspace,generation,assignment_token,"
                    " binding_at,requested_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)"
                    " ON CONFLICT(job_id,assignment_token) DO NOTHING",
                    (uuid4().hex, flow_id, job['id'], binding.worker_id, binding.workspace, binding.generation, job['assignment_token'],
                     binding.bound_at, self._db.now()),
                )

    def has_pending(self, flow_id: int) -> bool:
        return self._db.exists(
            "SELECT 1 FROM execution_stops WHERE flow_id=%s AND state!='confirmed' LIMIT 1", (flow_id,),
        )

    def has_pending_for_worker(self, worker_id: str, flow_id: int) -> bool:
        return self._db.exists("SELECT 1" + _PENDING_WORKER_STOPS + " AND s.flow_id=%s LIMIT 1", (worker_id, flow_id))

    def pending_for_worker(self, worker_id: str) -> list[StopIntent]:
        """Enumerate every independent stop; omission is never cleanup evidence."""
        return self._db.all(
            "SELECT s.*" + _PENDING_WORKER_STOPS + " ORDER BY s.requested_at,s.request_id",
            (worker_id,), model=StopIntent,
        )

    def receipt_request(self, worker_id: str, request_id: str) -> StopIntent | None:
        return self._db.one(
            "SELECT * FROM execution_stops WHERE worker_id=%s AND request_id=%s",
            (worker_id, request_id), model=StopIntent,
        )

    def observe(self, worker_id: str, epoch: str, job_id: int, token: str, progress: StopProgress) -> None:
        """Only a current, still-pending allocation may publish diagnostic evidence."""
        self._db.exec(
            "UPDATE execution_stops s SET progress=%s,progress_epoch=%s,observed_at=%s"
            " FROM workers owner,workers slot,flow_executions x,jobs j"
            " WHERE s.request_id=%s AND s.state='pending' AND s.worker_id=%s AND s.job_id=%s AND s.assignment_token=%s"
            " AND owner.worker_id=s.worker_id AND owner.repository IS NULL AND owner.connection_epoch=%s"
            " AND owner.status IN ('online','busy') AND slot.worker_id=s.worker_id AND slot.workspace=s.workspace"
            " AND slot.generation=s.generation AND x.flow_id=s.flow_id AND x.worker_id=s.worker_id"
            " AND x.workspace=s.workspace AND x.generation=s.generation AND x.bound_at=s.binding_at AND x.released_at IS NULL"
            " AND j.id=s.job_id AND j.flow_id=s.flow_id AND j.assignment_token=s.assignment_token"
            " AND j.assigned_worker_id=s.worker_id AND j.workspace=s.workspace AND j.generation=s.generation",
            (Jsonb(progress.model_dump(exclude={"request_id"})), epoch, self._db.now(),
             progress.request_id, worker_id, job_id, token, epoch),
        )

    def confirm(self, worker_id: str, receipt: ExecutionStopped | MissingExecution, connection_epoch: str) -> bool:
        """Record writer exit immediately; confirm business completion only after effects settle."""
        if receipt.flow_id is None:
            return False
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(receipt.flow_id)
            if flow is None:
                return False
            intent = tx.one("SELECT * FROM execution_stops WHERE request_id=%s FOR UPDATE",
                            (receipt.request_id,), model=StopIntent)
            binding = FlowStore(tx).get_flow_execution(receipt.flow_id)
            worker_epoch = tx.scalar("SELECT connection_epoch FROM workers WHERE worker_id=%s AND repository IS NULL",
                                     (worker_id,))
            if (
                intent is None
                or worker_epoch != connection_epoch
                or (intent.worker_id, intent.job_id, intent.flow_id, intent.assignment_token)
                != (worker_id, receipt.job_id, receipt.flow_id, receipt.assignment_token)
                or (intent.receipt_digest is not None and not matches_stop_receipt(receipt, intent.receipt_digest))
            ):
                return False
            if intent.state == "confirmed":
                # Re-ACK immutable evidence without touching a newer allocation.
                # The current generation is required only for a first confirmation.
                return intent.receipt_digest is not None
            if not tx.exists(
                "SELECT 1 FROM workers w JOIN jobs j ON j.assigned_worker_id=w.worker_id"
                " AND j.workspace=w.workspace AND j.generation=w.generation"
                " WHERE w.worker_id=%s AND w.workspace=%s AND w.generation=%s"
                " AND j.id=%s AND j.assignment_token=%s AND (%s OR (j.started_at IS NULL"
                " AND j.result_received_at IS NULL AND j.result_applied_at IS NULL))",
                (worker_id, intent.workspace, intent.generation, intent.job_id, intent.assignment_token,
                 isinstance(receipt, ExecutionStopped)),
            ):
                return False
            if (binding is None
                    or (binding.worker_id, binding.bound_at, binding.workspace, binding.generation)
                    != (worker_id, intent.binding_at, intent.workspace, intent.generation)):
                return False
            # A valid historical hash remains the durable identity of this receipt.
            digest = intent.receipt_digest or stop_receipt_digest(receipt)
            tx.exec("UPDATE execution_stops SET state='stopped',receipt_digest=%s WHERE request_id=%s",
                    (digest, intent.request_id))
            tx.exec(
                CLEAR_BOUND_WORKER_SLOT_SQL,
                (worker_id, intent.workspace, intent.generation, intent.job_id),
            )
            tx.exec("UPDATE jobs SET state='failed',last_error='execution stopped',updated_at=%s"
                    " WHERE id=%s AND state='running' AND result_received_at IS NULL", (tx.now(), intent.job_id))
            if not isinstance(receipt, MissingExecution):
                if JobStore(tx).has_pending_result(receipt.flow_id) or tx.exists(
                    "SELECT 1 FROM result_effects e JOIN jobs j ON j.id=e.job_id"
                    f" WHERE j.flow_id=%s AND {RESOURCE_JOB_SQL} AND {UNCONFIRMED_EFFECT_SQL} LIMIT 1",
                    (receipt.flow_id,),
                ):
                    return False
                delivery = AttemptStore(tx).get_delivery(intent.flow_id)
                if (delivery is not None and delivery.state is DeliveryState.MERGED
                        and flow.state not in {FlowState.FINALIZING, FlowState.BLOCKED, FlowState.ARCHIVED}):
                    return False
            # Required dispatched effects must converge through the existing result engine.
            tx.exec("UPDATE execution_stops SET state='confirmed',confirmed_at=%s,not_received=%s WHERE request_id=%s",
                    (tx.now(), isinstance(receipt, MissingExecution), intent.request_id))
            # Only actual Flow release advances the controller's generation.
            FlowStore(tx).try_archive(intent.flow_id)
            return True
