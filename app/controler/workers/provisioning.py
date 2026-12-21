"""Request workspace capacity on one worker connection."""

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, call_header
from app.contracts.protocol.messages import WorkerMessageUnion
from app.contracts.protocol.workspace import ProvisionError, ProvisionResult, RepositoryDemand
from app.persistence.assignments import AssignmentStore

PROVISION_RETRY_SECONDS = 30.0


class WorkspaceProvisioning:
    """Track outstanding repository requests and their retry deadlines until disconnect."""

    def __init__(
        self, worker_id: str, epoch: str, assignments: AssignmentStore, routes: Dispatcher[WorkerMessageUnion],
        send: Callable[[RepositoryDemand], Awaitable[bool]], wake: Callable[[], None], timeout: float,
    ) -> None:
        self.worker_id, self.epoch = worker_id, epoch
        self.assignments, self.routes = assignments, routes
        self.send, self.wake, self.timeout = send, wake, timeout
        self.pending: dict[str, tuple[RepositoryDemand, float]] = {}
        self.retry_at: dict[str, float] = {}

    async def poll(self) -> None:
        """Bound in-flight capacity requests independently of jobs and other repositories."""
        now = asyncio.get_running_loop().time()
        for call, deadline in list(self.pending.values()):
            if now >= deadline:
                self._finish_provision(call, "timeout", retryable=True)
        if len(self.pending) >= MAX_PAYLOAD_ITEMS:
            return
        for repository, target in self.assignments.workspace_demand(self.worker_id, self.epoch).items():
            if repository in self.pending or now < self.retry_at.get(repository, 0):
                continue
            call = RepositoryDemand(**call_header(), method="worker.provision", repository=repository, target_count=target)
            self.pending[repository] = call, now + self.timeout
            self.routes.expect_reply(
                call, ProvisionResult, partial(self.on_provisioned, call),
                on_rejected=partial(self._provision_rejected, call),
            )
            try:
                await self.send(call)
            except BaseException:
                self.pending.pop(repository, None)
                raise
            if len(self.pending) >= MAX_PAYLOAD_ITEMS:
                break

    def _finish_provision(self, call: RepositoryDemand, error: str | None, *, retryable: bool) -> None:
        self.routes.forget_reply(call.message_id)
        self.pending.pop(call.repository, None)
        if error is None:
            self.retry_at.pop(call.repository, None)
        else:
            self.retry_at[call.repository] = (
                asyncio.get_running_loop().time() + PROVISION_RETRY_SECONDS if retryable else float("inf")
            )
            logger.bind(event="workspace_provision_failed", worker_id=self.worker_id,
                        repository=call.repository, reason_code=error).warning("")
        self.wake()

    async def _provision_rejected(self, call: RepositoryDemand, reason: str) -> None:
        self._finish_provision(call, "invalid_response", retryable=False)

    async def on_provisioned(self, call: RepositoryDemand, reply: ProvisionResult, message: WorkerMessageUnion) -> None:
        pending = self.pending.get(call.repository)
        if pending is None or pending[0] is not call:
            return
        if reply.repository != call.repository:
            raise ProtocolViolation("provision result belongs to another repository")
        self._finish_provision(call, reply.error, retryable=reply.error is ProvisionError.FILESYSTEM_ERROR)
