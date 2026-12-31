"""Request workspace capacity on one worker connection."""

import asyncio
from dataclasses import dataclass
from functools import partial

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.communication.session import Session
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, call_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.workspace import ProvisionError, ProvisionResult, RepositoryDemand
from app.domain.models import Job
from app.persistence.provisioning import ProvisionStore

PROVISION_RETRY_SECONDS = 30.0


@dataclass(frozen=True)
class PendingProvision:
    job_id: int
    call: RepositoryDemand
    deadline: float


class WorkspaceProvisioning:
    """Track outstanding repository requests and their retry deadlines until disconnect."""

    def __init__(
        self, worker_id: str, epoch: str, store: ProvisionStore, routes: Dispatcher[WorkerMessageUnion],
        session: Session[WorkerMessageUnion, ServerMessageUnion], timeout: float,
    ) -> None:
        self.worker_id, self.epoch = worker_id, epoch
        self.store, self.routes = store, routes
        self.session, self.timeout = session, timeout
        self.pending: dict[str, PendingProvision] = {}
        self.retry_at: dict[str, float] = {}

    async def poll(self) -> None:
        """Dispatch capacity jobs independently of the Flow queue and execution limits."""
        now = asyncio.get_running_loop().time()
        for pending in list(self.pending.values()):
            if now >= pending.deadline:
                self._finish_provision(pending, "timeout")
        room = MAX_PAYLOAD_ITEMS - len(self.pending)
        if not room:
            return
        blocked = {repo for repo, deadline in self.retry_at.items() if deadline > now}
        for job in self.store.pending(self.worker_id, self.epoch, blocked, room):
            assert job.payload is not None
            call = RepositoryDemand(**call_header(), method="worker.provision", **job.payload)
            try:
                await self.session.send_payload(call, is_current=partial(self._claim, job, call))
            except BaseException:
                attempt = self.pending.get(call.repository)
                if attempt is not None and attempt.call is call:
                    self._finish_provision(attempt, "send_failed")
                raise

    def _claim(self, job: Job, call: RepositoryDemand) -> bool:
        # Claim inside the write guard: earlier sends may have waited for the transport lock.
        if job.target_worker_id != self.worker_id or not self.store.claim(job, call.message_id, self.epoch):
            return False
        pending = PendingProvision(job.id, call, asyncio.get_running_loop().time() + self.timeout)
        self.pending[call.repository] = pending
        self.routes.expect_reply(
            call, ProvisionResult, partial(self.on_provisioned, pending),
            on_rejected=partial(self._provision_rejected, pending),
        )
        return True

    def _finish_provision(self, pending: PendingProvision, error: str | None) -> None:
        call = pending.call
        if self.pending.get(call.repository) is not pending:
            return
        now = asyncio.get_running_loop().time()
        # A reply may arrive after its deadline but before the next poll.
        if now >= pending.deadline:
            error = "timeout"
        applied = self.store.finish(pending.job_id, self.worker_id, call.message_id, self.epoch, error)
        self.routes.forget_reply(call.message_id)
        del self.pending[call.repository]
        if not applied:
            return
        if error is None or error == "send_failed":
            self.retry_at.pop(call.repository, None)
        else:
            retryable = error in ("timeout", ProvisionError.FILESYSTEM_ERROR)
            self.retry_at[call.repository] = now + PROVISION_RETRY_SECONDS if retryable else float("inf")
            logger.bind(event="workspace_provision_failed", worker_id=self.worker_id,
                        repository=call.repository, reason_code=error).warning("")
        self.session.wake()

    async def _provision_rejected(self, pending: PendingProvision, reason: str) -> None:
        self._finish_provision(pending, "invalid_response")

    async def on_provisioned(self, pending: PendingProvision, reply: ProvisionResult, message: WorkerMessageUnion) -> None:
        if reply.repository != pending.call.repository:
            raise ProtocolViolation("provision result belongs to another repository")
        self._finish_provision(pending, reply.error)
