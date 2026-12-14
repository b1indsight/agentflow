"""Renew repository push credentials for executions on one worker connection."""

import asyncio
from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.workspace import RenewPushCredential, RenewPushCredentialResult
from app.domain.models import PushCapability
from app.github import GitHubError
from app.persistence.assignments import AssignmentStore, PushCredentialScope


class PushCredentialRenewals:
    """Own pending signatures and recheck execution ownership at the actual write."""

    def __init__(
        self, worker_id: str, epoch: str, execute: bool, assignments: AssignmentStore,
        sign: Callable[[int, str], Coroutine[Any, Any, PushCapability]],
        validate_active: Callable[[int, str], None], matches_current: Callable[[int, str], bool],
        is_stopping: Callable[[int], bool], session: Session[WorkerMessageUnion, ServerMessageUnion],
    ) -> None:
        self.worker_id, self.epoch, self.execute = worker_id, epoch, execute
        self.assignments, self.sign = assignments, sign
        self.validate_active, self.matches_current, self.is_stopping = validate_active, matches_current, is_stopping
        self.session = session
        self.pending: dict[int, tuple[RenewPushCredential, PushCredentialScope, asyncio.Task[PushCapability]]] = {}

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("worker.renew_push_credential", RenewPushCredential, self.on_request)
        routes.before_wait(self.deliver)

    async def aclose(self) -> None:
        tasks = [task for _, _, task in self.pending.values()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.pending.clear()

    def _background_ready(self, task: asyncio.Task) -> None:
        if not task.cancelled():
            task.exception()
        self.session.wake()

    async def on_request(self, item: RenewPushCredential, message: WorkerMessageUnion) -> None:
        """Admit bounded signing work without holding up this worker's heartbeats and stops."""
        job_id, token = item.execution()
        self.validate_active(job_id, token)
        error = "inactive coding assignment"
        if job_id in self.pending or len(self.pending) >= MAX_PAYLOAD_ITEMS:
            error = "push credential renewal busy"
        elif self.execute and not self.is_stopping(job_id):
            scope = self.assignments.push_credential_scope(job_id, self.worker_id, token, self.epoch)
            if scope is not None:
                task = asyncio.create_task(self.sign(scope.installation_id, scope.repo))
                self.pending[job_id] = item, scope, task
                task.add_done_callback(self._background_ready)
                return
        await self.session.send_payload(RenewPushCredentialResult(**result_header(item.message_id), method=item.method, error=error))

    async def deliver(self) -> None:
        """Only the serial driver delivers completed grants, fenced at the actual write."""
        for job_id, (item, scope, task) in tuple(self.pending.items()):
            if not task.done():
                continue
            del self.pending[job_id]
            header = result_header(item.message_id)
            try:
                secret = task.result()
            except GitHubError:
                error = "push credential unavailable"
            else:
                token = item.arguments.assignment_token
                reply = RenewPushCredentialResult(**header, method=item.method, secret=secret)
                if await self.session.send_payload(
                    reply,
                    is_current=partial(self._renewal_current, job_id, token, scope),
                ):
                    continue
                error = "inactive coding assignment"
            await self.session.send_payload(RenewPushCredentialResult(**header, method=item.method, error=error))

    def _renewal_current(self, job_id: int, token: str, scope: PushCredentialScope) -> bool:
        return (not self.is_stopping(job_id) and self.matches_current(job_id, token)
                and self.assignments.push_credential_scope(job_id, self.worker_id, token, self.epoch) == scope)
