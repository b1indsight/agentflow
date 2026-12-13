"""Worker inventory and readiness for one authenticated connection."""

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol import FlowReceipt, InventoryPage, RecoveryDescriptor, Register
from app.persistence.database import Database
from app.persistence.workers import WorkerStore


class WorkerRegistration:
    """Track inventory across handshake pages and publish readiness after recovery checks."""

    def __init__(self, database: Database, worker_id: str, register: Register, epoch: str) -> None:
        self.workers = WorkerStore(database)
        self.worker_id, self.register, self.epoch = worker_id, register, epoch
        self.unconfirmed_writers: set[int] = set()
        self.receipts: dict[int, FlowReceipt] = {}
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
            if receipt.flow_id in self.receipts:
                raise ProtocolViolation("duplicate Flow receipt in registration")
            self.receipts[receipt.flow_id] = receipt

        for recovery in page.recoveries:
            if recovery.job_id in self._seen_recoveries:
                raise ProtocolViolation("duplicate execution in registration")
            self._seen_recoveries[recovery.job_id] = recovery

    def blocks_dispatch(self, flow_id: int) -> bool:
        return flow_id in self.receipts or flow_id in self.unconfirmed_writers

    def finish(self) -> None:
        """Check the complete inventory and publish capabilities for this epoch."""
        if self.register.workspace not in self._seen_workspaces:
            raise ProtocolViolation("default inference workspace was not reported")

        if not self.workers.worker_ready(self.worker_id, self.epoch, self.register.inference):
            raise ProtocolViolation("registration no longer owns the worker connection")

    def received(self, job_id: int, token: str) -> bool:
        recovery = self._seen_recoveries.get(job_id)
        return recovery is not None and recovery.assignment_token == token and recovery.state == "received"

    def interrupted_archive(self, job_id: int, token: str) -> bool:
        recovery = self._seen_recoveries.get(job_id)
        return recovery is not None and recovery.assignment_token == token and recovery.state == "archive"

    def reported_at_registration(self, workspace: str) -> bool:
        return workspace in self._seen_workspaces

    def close(self, reason: str | None) -> None:
        self.ready = False
        self.workers.worker_disconnected(self.worker_id, reason, connection_epoch=self.epoch)
