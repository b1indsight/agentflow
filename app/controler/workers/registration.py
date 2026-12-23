"""Worker inventory and readiness for one authenticated connection."""

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.messages import Inventory, InventoryPage, Register
from app.domain.models import WorkspaceInventory
from app.persistence.workers import InventoryConflict, WorkerStore


class WorkerRegistration:
    """Track inventory across handshake pages and publish readiness for the current epoch."""

    def __init__(self, worker_id: str, register: Register, epoch: str, workers: WorkerStore) -> None:
        self.workers = workers
        self.worker_id, self.register, self.epoch = worker_id, register, epoch
        self._inventory: list[WorkspaceInventory] = []
        self._seen_workspaces: set[str] = set()
        self._seen_recoveries: set[int] = set()
        self.ready = False

    def publish(self) -> None:
        self.workers.worker_connected(
            self.worker_id, self.register.protocol_version, self.epoch, execute=self.register.execute,
            workspace=self.register.workspace, repo_workspace_limit=self.register.repo_workspace_limit,
            execution_limit=self.register.execution_limit,
            coding_agent=self.register.coding_agent, resources=self.register.resources,
            allowed_coding_agents=self.register.allowed_coding_agents,
        )

    def record_page(self, page: InventoryPage) -> None:
        """Record a registration page or a live workspace update."""
        if self.ready:
            if page.recoveries:
                raise ProtocolViolation("recovery is only allowed during registration")
            if isinstance(page, Inventory) and page.resources is not None:
                self.workers.report_resources(self.worker_id, self.epoch, page.resources)
            for item in page.inventory:
                self._report_workspace(item)
            return

        for item in page.inventory:
            if item.workspace in self._seen_workspaces:
                raise ProtocolViolation("duplicate workspace in registration")
            self._seen_workspaces.add(item.workspace)
            self._inventory.append(item)

        for recovery in page.recoveries:
            if recovery.job_id in self._seen_recoveries:
                raise ProtocolViolation("duplicate execution in registration")
            self._seen_recoveries.add(recovery.job_id)

    def validate_inventory(self) -> None:
        if self.register.workspace not in self._seen_workspaces:
            raise ProtocolViolation("default inference workspace was not reported")

        try:
            self.workers.report_inventory(self.worker_id, self.epoch, self._inventory)
        except InventoryConflict as exc:
            raise ProtocolViolation(str(exc)) from exc
        self._inventory.clear()

    def mark_ready(self) -> None:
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
