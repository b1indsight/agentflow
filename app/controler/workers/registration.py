"""Worker inventory and readiness for one authenticated connection."""

from collections.abc import Awaitable, Callable

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.common import message_header
from app.contracts.protocol.execution import RecoveryDecision, RecoveryDescriptor
from app.contracts.protocol.messages import InventoryPage, Register, Registered
from app.domain.models import WorkspaceInventory
from app.persistence.database import Database
from app.persistence.workers import WorkerStore


class WorkerRegistration:
    """Track inventory across handshake pages and publish readiness after recovery checks."""

    def __init__(
        self, database: Database, worker_id: str, register: Register, epoch: str, heartbeat_interval: float,
        reconcile: Callable[[list[RecoveryDescriptor]], Awaitable[list[RecoveryDecision]]],
        missing_journal: Callable[[int], Awaitable[None]],
    ) -> None:
        self.workers = WorkerStore(database)
        self.worker_id, self.register, self.epoch = worker_id, register, epoch
        self.heartbeat_interval = heartbeat_interval
        self.reconcile, self.missing_journal = reconcile, missing_journal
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

        decisions = await self.reconcile(page.recoveries)
        if page.inventory_complete:
            await self._finish()

        return Registered(
            **message_header(self.epoch), control="registered", payload=[],
            recoveries=decisions, ready=self.ready, heartbeat_interval=self.heartbeat_interval,
        )

    async def _finish(self) -> None:
        """Check the complete inventory before marking this connection ready for work."""
        if self.register.workspace not in self._seen_workspaces:
            raise ProtocolViolation("default inference workspace was not reported")

        for workspace in self.workers.list_workspaces(self.worker_id):
            job_id = workspace.current_job_id
            if job_id is not None and job_id not in self._seen_recoveries:
                await self.missing_journal(job_id)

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
