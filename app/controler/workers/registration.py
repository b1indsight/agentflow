"""Worker inventory and readiness for one authenticated connection."""

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol import (
    FlowReceipt,
    InventoryPage,
    RecoveryDecision,
    RecoveryDescriptor,
    Register,
)
from app.controler.workers.dispatch_queue import DispatchQueue
from app.domain.models import JobKind, JobState
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.jobs import JobStore
from app.persistence.workers import WorkerStore


class WorkerRegistration:
    """Track inventory across handshake pages and publish readiness after recovery checks."""

    def __init__(self, database: Database, worker_id: str, register: Register, epoch: str, dispatch: DispatchQueue) -> None:
        self.workers = WorkerStore(database)
        self.jobs = JobStore(database)
        self.assignments = AssignmentStore(database)
        self.dispatch = dispatch
        self.worker_id, self.register, self.epoch = worker_id, register, epoch
        self.unconfirmed_writers: set[int] = set()
        self._receipts: dict[int, FlowReceipt] = {}
        self._seen_workspaces: set[str] = set()
        self._seen_recoveries: dict[int, RecoveryDescriptor] = {}
        self.ready = False

    def publish(self) -> None:
        self.workers.worker_connected(
            self.worker_id, self.register.protocol_version, self.epoch, execute=self.register.execute,
            workspace=self.register.workspace, repo_workspace_limit=self.register.repo_workspace_limit,
            coding_agent=self.register.coding_agent,
            allowed_coding_agents=self.register.allowed_coding_agents,
        )

    def restore_assignments(self) -> None:
        """Requeue unsent preparations and reserve each potentially running Flow."""
        for claim in self.assignments.reconnect_claims(self.worker_id):
            if not claim.may_have_executed and self.assignments.requeue_assignment(
                claim.job_id, self.worker_id, claim.token, self.epoch
            ):
                continue
            self.dispatch.reserve(claim)

    def record_page(self, page: InventoryPage) -> None:
        """Check the whole page before acting on any interrupted assignment."""
        if (page.recoveries or page.receipts or page.unconfirmed_writers) and (self.ready or not self.register.execute):
            raise ProtocolViolation("recovery requires an executing worker during registration")
        for item in page.inventory:
            if not self.ready:
                if item.workspace in self._seen_workspaces:
                    raise ProtocolViolation("duplicate workspace in registration")
                self._seen_workspaces.add(item.workspace)
            if not self.workers.report_workspace(self.worker_id, self.epoch, item):
                raise ProtocolViolation("inventory conflicts with workspace ownership")

        self.unconfirmed_writers.update(page.unconfirmed_writers)
        for receipt in page.receipts:
            if receipt.flow_id in self._receipts:
                raise ProtocolViolation("duplicate Flow receipt in registration")
            self._receipts[receipt.flow_id] = receipt

        for recovery in page.recoveries:
            if recovery.job_id in self._seen_recoveries:
                raise ProtocolViolation("duplicate execution in registration")
            self._seen_recoveries[recovery.job_id] = recovery

    def acknowledge(self, flow_id: int, job_id: int, token: str) -> bool:
        """Release the registration hold only for the exact receipt that was acknowledged."""
        receipt = self._receipts.get(flow_id)
        if receipt is None or (receipt.job_id, receipt.assignment_token) != (job_id, token):
            return False
        del self._receipts[flow_id]
        return True

    def blocks_dispatch(self, flow_id: int) -> bool:
        return flow_id in self._receipts or flow_id in self.unconfirmed_writers

    def finish(self) -> None:
        """Check the complete inventory and publish capabilities for this epoch."""
        if self.register.workspace not in self._seen_workspaces:
            raise ProtocolViolation("default inference workspace was not reported")

        if not self.workers.worker_ready(self.worker_id, self.epoch, self.register.inference):
            raise ProtocolViolation("registration no longer owns the worker connection")

    def recovery_state(self, job_id: int, token: str) -> str | None:
        recovery = self._seen_recoveries.get(job_id)
        return recovery.state if recovery is not None and recovery.assignment_token == token else None

    def recover(self, recovery: RecoveryDescriptor) -> RecoveryDecision | None:
        """Only unstarted work can be discarded. Only a frozen archive can restart."""
        job_id, token = recovery.job_id, recovery.assignment_token
        job = self.jobs.get_job(job_id)
        if (job is None or not job.uses_workspace or job.assigned_worker_id != self.worker_id
                or job.assignment_token != token):
            job = None
        if recovery.state == "archive":
            # Reject would discard unstarted work. A started archive must retain its evidence.
            if (job is None or job.kind is not JobKind.ARCHIVE
                    or not self.assignments.resume_assignment(job_id, self.worker_id, token, self.epoch)):
                return None
            self.dispatch.add(job)
            return RecoveryDecision(job_id=job_id, assignment_token=token, action="resume")

        # Unsent claims were requeued on open. Only stale or retired received journals may be cleared.
        if job is None or (
            job.state in {JobState.DONE, JobState.FAILED} and job.started_at is None
            and (job.dispatch_authorized_at is None or (
                job.result_applied_at is not None and (job.result_payload or {}).get("source") == "control"
            ))
        ):
            return RecoveryDecision(job_id=job_id, assignment_token=token, action="reject")
        return None

    def reported_at_registration(self, workspace: str) -> bool:
        return workspace in self._seen_workspaces

    def close(self, reason: str | None) -> None:
        self.ready = False
        self.workers.worker_disconnected(self.worker_id, reason, connection_epoch=self.epoch)
