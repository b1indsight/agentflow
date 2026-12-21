"""Worker inventory and readiness for one authenticated connection."""

from typing import Protocol

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.common import message_header
from app.contracts.protocol.execution import RecoveryDescriptor
from app.contracts.protocol.messages import InventoryPage, Register, Registered
from app.controler.workers.recovery import RecoveryBatch
from app.domain.models import WorkspaceInventory
from app.persistence.workers import WorkerStore


class ReconcilePage(Protocol):
    """Reconcile one inventory page or finalize the inventory after workspace validation."""

    async def __call__(self, reports: list[RecoveryDescriptor], *, final: bool) -> RecoveryBatch: ...



class WorkerRegistration:
    """Track inventory across handshake pages and publish readiness after recovery checks."""

    def __init__(
        self, worker_id: str, register: Register, epoch: str, heartbeat_interval: float,
        workers: WorkerStore, reconcile: ReconcilePage,
    ) -> None:
        self.workers = workers
        self.worker_id, self.register, self.epoch = worker_id, register, epoch
        self.heartbeat_interval = heartbeat_interval
        self._reconcile = reconcile
        self._seen_workspaces: set[str] = set()
        self._seen_recoveries: set[int] = set()
        self.ready = False

    def publish(self) -> None:
        self.workers.worker_connected(
            self.worker_id, self.register.protocol_version, self.epoch, execute=self.register.execute,
            workspace=self.register.workspace, repo_workspace_limit=self.register.repo_workspace_limit,
            coding_agent=self.register.coding_agent,
            allowed_coding_agents=self.register.allowed_coding_agents,
        )

    async def handle_page(self, page: InventoryPage) -> Registered | None:
        """Apply a live workspace update or acknowledge a page of the registration handshake."""
        if self.ready:
            if page.recoveries:
                raise ProtocolViolation("recovery is only allowed during registration")
            for item in page.inventory:
                self._report_workspace(item)
            return None

        for item in page.inventory:
            if item.workspace in self._seen_workspaces:
                raise ProtocolViolation("duplicate workspace in registration")
            self._seen_workspaces.add(item.workspace)
            self._report_workspace(item)

        for recovery in page.recoveries:
            if recovery.job_id in self._seen_recoveries:
                raise ProtocolViolation("duplicate execution in registration")
            self._seen_recoveries.add(recovery.job_id)

        batch = await self._reconcile(page.recoveries, final=False)
        if page.inventory_complete:
            await self._finish()

        return Registered(
            **message_header(self.epoch), control="registered", payload=[],
            recoveries=list(batch.decisions), ready=self.ready, heartbeat_interval=self.heartbeat_interval,
        )

    async def _finish(self) -> None:
        """Check the complete inventory before marking this connection ready for work."""
        if self.register.workspace not in self._seen_workspaces:
            raise ProtocolViolation("default inference workspace was not reported")

        await self._reconcile([], final=True)
        if not self.workers.worker_ready(self.worker_id, self.epoch, self.register.inference):
            raise ProtocolViolation("registration no longer owns the worker connection")
        self.ready = True

    def _report_workspace(self, item: WorkspaceInventory) -> None:
        if not self.workers.report_workspace(self.worker_id, self.epoch, item):
            raise ProtocolViolation("inventory conflicts with workspace ownership")

    def reported_at_registration(self, workspace: str) -> bool:
        return workspace in self._seen_workspaces

    def close(self, reason: str | None) -> None:
        self.ready = False
        self.workers.worker_disconnected(self.worker_id, reason, connection_epoch=self.epoch)
