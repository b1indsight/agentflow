"""Workspace provisioning, skill sync, inventory reporting, and resource sampling callbacks."""

from __future__ import annotations

import asyncio
from pathlib import Path

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.session import Session, SessionClosed
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, message_header, result_header
from app.contracts.protocol.messages import (
    Inventory,
    ServerMessageUnion,
    WorkerMessageUnion,
)
from app.contracts.protocol.workspace import (
    ProvisionResult,
    RepositoryDemand,
    SkillSyncError,
    SyncSkills,
    SyncSkillsResult,
)
from app.domain.models import WorkspaceInventory
from app.domain.scheduling.resources import MAX_OBSERVED_EXECUTIONS, ResourceSnapshot
from app.worker.errors import WorkerProtocolError
from app.worker.resources import sample
from app.worker.transport.framing import WorkerConnectionState, worker_payload
from app.worker.workspace.skill import SkillService
from app.worker.workspace.workspaces import RepositoryProvisionError, RepositoryWorkspaces


class WorkerWorkspaceCallbacks:
    """Mount workspace management and on-demand resource reporting when coding is enabled.

    This callback holds explicit workspace dependencies with no reference to ``WorkerRuntime``
    or ``WorkerStateCallbacks``; the session state owner drives the periodic reporting schedule
    and passes observed execution IDs by value.
    """

    def __init__(
        self,
        *,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        workspaces: RepositoryWorkspaces,
        skills: SkillService,
        worker_root: Path,
        connection: WorkerConnectionState,
    ) -> None:
        self.session = session
        self.workspaces = workspaces
        self.skills = skills
        self.worker_root = worker_root
        self.connection = connection
        self._inventory_dirty = False
        self._skills_known = False
        self._skill_receipts: set[asyncio.Task[None]] = set()

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        routes.register("worker.provision", RepositoryDemand, self.on_provision)
        routes.register("worker.sync_skills", SyncSkills, self.on_sync_skills)

    async def registration_inventory(
        self,
    ) -> tuple[tuple[WorkspaceInventory, ...], int, ResourceSnapshot | None]:
        """Collect initial workspace inventory, repo limit, and machine resources for Register."""
        inventory = self.workspaces.inventory()
        repo_limit = self.workspaces.limit
        resources = await asyncio.to_thread(sample, self.worker_root)
        return inventory, repo_limit, resources

    async def flush_dirty_inventory(self) -> None:
        """Publish any workspace inventory update deferred before connection readiness."""
        if self._inventory_dirty:
            await self.report_inventory()

    def ensure_skills_known(self) -> None:
        """Reset cached skills when a fresh assignment arrives before any SyncSkills message."""
        if not self._skills_known:
            # The controller sends a configured source before dispatch. Only a fresh assignment
            # without that message implies no source; registration alone also resumes existing jobs.
            self.skills.reset()
            self._skills_known = True

    async def on_sync_skills(self, call: SyncSkills, message: ServerMessageUnion) -> None:
        if not self.connection.connected:
            raise WorkerProtocolError("skill synchronization requires completed registration")
        clone = self.skills.sync(call.source)
        self._skills_known = True
        receipt = asyncio.create_task(self._report_sync(call.message_id, clone))
        self._skill_receipts.add(receipt)
        receipt.add_done_callback(self._skill_receipts.discard)

    async def _report_sync(self, token: str, clone: asyncio.Task[None]) -> None:
        """Keep clone errors and credentials local. A lost reply is retried by the next connection."""
        error: SkillSyncError | None = None
        try:
            await clone
        except Exception:  # noqa: BLE001 - never serialize private diagnostics from a failed task.
            logger.warning("skill repository sync failed")
            error = "sync_failed"
        if self.skills.pending is not clone:
            error = "superseded"
        if not self.connection.connected:
            return
        reply = SyncSkillsResult(**result_header(token), method="worker.sync_skills", error=error)
        try:
            await self.session.send(worker_payload(self.session.epoch, reply))
        except SessionClosed:
            return  # The session seals failed writes and the Controller requeues the job.

    async def on_provision(self, call: RepositoryDemand, message: ServerMessageUnion) -> None:
        if not self.connection.connected:
            raise WorkerProtocolError("inventory demand requires completed registration")
        error = None
        try:
            await self.workspaces.provision(call.repository, target_count=call.target_count)
        except RepositoryProvisionError as failure:
            error = failure.code
        # Publish partial progress before completing the request. The result grants no
        # capacity, and must not trigger another demand before inventory is applied.
        await self.report_inventory(ProvisionResult(
            **result_header(call.message_id), method=call.method,
            repository=call.repository, error=error,
        ))

    async def report_inventory(self, result: ProvisionResult | None = None) -> None:
        if not self.connection.connected:
            self._inventory_dirty = True
            return
        self._inventory_dirty = False
        inventory = self.workspaces.inventory()
        messages: list[WorkerMessageUnion] = [
            Inventory(
                **message_header(self.session.epoch), control="inventory", payload=[],
                inventory=list(inventory[start:start + MAX_PAYLOAD_ITEMS]),
                recoveries=[], inventory_complete=True,
            )
            for start in range(0, len(inventory), MAX_PAYLOAD_ITEMS)
        ]
        if result is not None:
            messages.append(worker_payload(self.session.epoch, result))
        if messages:
            await self.session.send(*messages)

    async def report_resources(self, observed_executions: list[str]) -> None:
        """Sample machine resources and send an Inventory snapshot for the supplied executions."""
        resources = await asyncio.to_thread(sample, self.worker_root)
        if resources is None or not self.connection.connected:
            return
        await self.session.send(Inventory(
            **message_header(self.session.epoch), control="inventory", payload=[],
            inventory=[], recoveries=[], inventory_complete=True,
            resources=resources.model_copy(
                update={"observed_executions": observed_executions[:MAX_OBSERVED_EXECUTIONS]}
            ),
        ))

    async def aclose(self) -> None:
        await asyncio.gather(*self._skill_receipts, return_exceptions=True)
