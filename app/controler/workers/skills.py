"""Publish the configured skills source before dispatch and track background completion."""

import asyncio
from dataclasses import dataclass
from functools import partial

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import WorkerMessageUnion
from app.contracts.protocol.workspace import SkillRepositorySource, SyncSkills, SyncSkillsResult
from app.controler.workers.callbacks import ServerCallbacks
from app.domain.models import Job
from app.github import GitHubApp, GitHubError
from app.persistence.skill_sync import SkillSyncStore


@dataclass(frozen=True)
class PendingSync:
    job_id: int
    token: str
    deadline: float


class WorkerSkillSync:
    """Coalesce source notifications independently of the execution queue and slots."""

    def __init__(self, worker: ServerCallbacks, github: GitHubApp) -> None:
        self.worker = worker
        self.store = SkillSyncStore(worker.database)
        self.github = github
        self._requested = worker.register.execute
        self._configured = False
        self.pending: PendingSync | None = None

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.before_wait(self.sync)

    def request(self) -> None:
        """Refresh from the latest settings when this execution connection is ready."""
        if self.worker.register.execute:
            self._requested = True
            self.worker.session.wake()

    async def sync(self) -> None:
        """Announce the current source before the driver's next execution dispatch."""
        worker = self.worker
        if self.pending and asyncio.get_running_loop().time() >= self.pending.deadline:
            self._finish(self.pending, "timeout")
        while worker.registered and self._requested:
            self._requested = False
            if self.pending:
                # Repeated clears describe the same cleanup. Its original receipt is still required.
                if not self._configured and self.store.repository() is None:
                    return
                # Even a push to the same repository can replace an in-flight clone.
                self._finish(self.pending, "superseded")
            job = self.store.pending(worker.worker_id, worker.epoch, configured=self._configured)
            if job is None:
                return
            assert job.payload is not None
            repository = job.payload["repository"]
            source = None
            if repository:
                try:
                    token = await self.github.repository_read_token(repository)
                except GitHubError:
                    logger.warning("skill repository read credential unavailable")
                    token = None
                if self._requested:
                    continue
                source = SkillRepositorySource(repository=repository, token=token)

            call = SyncSkills(**call_header(), method="worker.sync_skills", source=source)
            # A failed write seals the session with delivery unknown. Let disconnect requeue the
            # claim, especially for a clear that a fresh connection would otherwise skip.
            sent = await worker.session.send_payload(call, is_current=partial(self._claim, job, call))
            if sent:
                self._configured = source is not None
            else:
                # A settings transaction can commit before its wake reaches this driver.
                # Reconcile before dispatch, including when the source was just cleared.
                self._requested = True

    def _claim(self, job: Job, call: SyncSkills) -> bool:
        if self._requested or not self.store.claim(job, call.message_id, self.worker.epoch):
            return False
        deadline = asyncio.get_running_loop().time() + self.worker.heartbeat_timeout
        pending = self.pending = PendingSync(job.id, call.message_id, deadline)
        self.worker.routes.expect_reply(
            call, SyncSkillsResult, partial(self._completed, pending),
            on_rejected=partial(self._rejected, pending),
        )
        return True

    async def _completed(self, pending: PendingSync, reply: SyncSkillsResult, message: WorkerMessageUnion) -> None:
        self._finish(pending, reply.error)

    async def _rejected(self, pending: PendingSync, reason: str) -> None:
        self._finish(pending, "invalid_response")

    def _finish(self, pending: PendingSync, error: str | None) -> None:
        if self.pending is not pending:
            return
        if asyncio.get_running_loop().time() >= pending.deadline:
            error = "timeout"
        self.store.finish(pending.job_id, self.worker.worker_id, pending.token, self.worker.epoch, error)
        self.worker.routes.forget_reply(pending.token)
        self.pending = None
