"""Renew repository push credentials for executions on one worker connection."""

from collections.abc import Callable, Coroutine
from functools import partial
from typing import Any

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.communication.tasks import ConnectionTaskPool, send_guarded
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, result_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.workspace import RenewPushCredential, RenewPushCredentialResult
from app.domain.models import PushCapability
from app.github import GitHubError
from app.persistence.assignments import AssignmentStore, PushCredentialScope

type _Renewal = tuple[RenewPushCredential, PushCredentialScope, RenewPushCredentialResult]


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
        self._tasks = ConnectionTaskPool[_Renewal](session.wake, limit=MAX_PAYLOAD_ITEMS)

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.register("worker.renew_push_credential", RenewPushCredential, self.on_request)
        routes.before_wait(self.deliver)

    async def aclose(self) -> None:
        await self._tasks.aclose()

    @staticmethod
    def _error(item: RenewPushCredential, error: str) -> RenewPushCredentialResult:
        return RenewPushCredentialResult(**result_header(item.message_id), method=item.method, error=error)

    async def on_request(self, item: RenewPushCredential, message: WorkerMessageUnion) -> None:
        """Admit bounded signing work without holding up this worker's heartbeats and stops."""
        job_id, token = item.execution()
        self.validate_active(job_id, token)

        def start() -> Coroutine[Any, Any, _Renewal] | None:
            if not self.execute or self.is_stopping(job_id):
                return None
            scope = self.assignments.push_credential_scope(job_id, self.worker_id, token, self.epoch)
            return self._sign(item, scope) if scope is not None else None

        status = self._tasks.try_start(start, key=job_id)
        if status != "started":
            error = "push credential renewal busy" if status == "busy" else "inactive coding assignment"
            await self.session.send_payload(self._error(item, error))

    async def _sign(self, item: RenewPushCredential, scope: PushCredentialScope) -> _Renewal:
        try:
            secret = await self.sign(scope.installation_id, scope.repo)
        except GitHubError:
            return item, scope, self._error(item, "push credential unavailable")
        return item, scope, RenewPushCredentialResult(**result_header(item.message_id), method=item.method, secret=secret)

    async def deliver(self) -> None:
        """Only the serial driver delivers completed grants, fenced at the actual write."""
        for item, scope, reply in self._tasks.completed():
            if reply.error:
                await self.session.send_payload(reply)
                continue
            job_id, token = item.execution()
            await send_guarded(
                self.session, reply, is_current=partial(self._renewal_current, job_id, token, scope),
                rejected=self._error(item, "inactive coding assignment"),
            )

    def _renewal_current(self, job_id: int, token: str, scope: PushCredentialScope) -> bool:
        return (not self.is_stopping(job_id) and self.matches_current(job_id, token)
                and self.assignments.push_credential_scope(job_id, self.worker_id, token, self.epoch) == scope)
