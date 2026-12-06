"""Supply authorized execution calls for one worker connection."""

import asyncio
from collections.abc import Callable, Iterator
from uuid import uuid4

from app.contracts.protocol import MAX_PAYLOAD_ITEMS, ExecuteRequest
from app.controler.workers.errors import ProtocolViolation
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.preparation import PreparationStale, PreparationState
from app.domain.models import Job, JobState
from app.persistence.stops import StopStore
from app.plugins import emit_hook


class AssignmentSource:
    """Own this connection's claims until they are ready to send or retired."""

    def __init__(
        self, coordinator: JobCoordinator, worker_id: str, epoch: str, heartbeat_interval: float,
        wake: Callable[[], None], notify_jobs: Callable[[], None],
    ) -> None:
        self.coordinator = coordinator
        self.assignments = coordinator.assignments
        self.stops = StopStore(coordinator.database)
        self.worker_id, self.epoch = worker_id, epoch
        self.heartbeat_interval = heartbeat_interval
        self.wake, self.notify_jobs = wake, notify_jobs
        self.renew_waiting_at: float | None = None
        self.pending: dict[str, tuple[Job, asyncio.Task[ExecuteRequest | PreparationState]]] = {}

    def claim(self) -> None:
        """Start preparation in the background so the connection can keep receiving."""
        for _ in range(MAX_PAYLOAD_ITEMS):
            token = uuid4().hex
            job = self.assignments.assign_job(self.worker_id, token, self.epoch)
            if job is None:
                return
            task = asyncio.create_task(self.prepare(job, token))
            self.pending[token] = job, task
            task.add_done_callback(self._prepared)
        self.wake()

    def _prepared(self, task: asyncio.Task) -> None:
        if not task.cancelled():
            task.exception()
        self.wake()

    def ready(self, blocked: Callable[[int | None], bool]) -> Iterator[tuple[Job, ExecuteRequest]]:
        """Dispatch in claim order, after the previous same-Flow journal ACK."""
        waiting = False
        renew_later = False
        now = asyncio.get_running_loop().time()
        renew_due = self.renew_waiting_at is None or now >= self.renew_waiting_at
        for token, (job, task) in list(self.pending.items()):
            job_id = job.id
            if not task.done():
                waiting = True
                continue
            result = task.result()
            if isinstance(result, JobState):
                del self.pending[token]
                if result is JobState.QUEUED:
                    self.assignments.requeue_assignment(job.id, self.worker_id, token, self.epoch)
                elif self.assignments.finish_assignment(job_id, self.worker_id, token, result, self.epoch):
                    emit_hook(self.coordinator.plugins, "on_job_finished", job=job, state=result, flow=None)
                self.notify_jobs()
                continue

            if waiting or blocked(job.flow_id):
                if renew_due and not self.assignments.heartbeat_assignment(job_id, self.worker_id, token, self.epoch):
                    stored = self.coordinator.jobs.get_job(job_id)
                    if stored is None or stored.state is not JobState.RUNNING:
                        del self.pending[token]
                        continue
                    raise ProtocolViolation("assignment expired while waiting for dispatch")
                waiting = renew_later = True
                continue

            del self.pending[token]
            if not self.stops.authorize_dispatch(job_id, self.worker_id, token, self.epoch):
                raise ProtocolViolation("assignment changed before dispatch authorization")
            if (result.arguments.workspace, result.arguments.generation) != (job.workspace, job.generation):
                raise ProtocolViolation("preparation changed the claimed workspace")
            yield job, result

        if not renew_later:
            self.renew_waiting_at = None
        elif renew_due:
            self.renew_waiting_at = now + self.heartbeat_interval

    async def cancel_flow(self, flow_id: int) -> None:
        """Join preparation before releasing claims for a stopping Flow."""
        for token, (job, task) in list(self.pending.items()):
            if job.flow_id == flow_id:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                del self.pending[token]
                self.assignments.requeue_assignment(job.id, self.worker_id, token, self.epoch)

    async def aclose(self) -> None:
        tasks = [task for _, task in self.pending.values()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.pending.clear()

    async def prepare(
        self, job: Job, token: str
    ) -> ExecuteRequest | PreparationState:
        """Keep the claim leased until preparation finishes or cancellation joins it."""
        preparing = asyncio.create_task(self.coordinator.prepare_for_assignment(job, self.worker_id, token, self.epoch))
        try:
            while True:
                if not self.assignments.heartbeat_assignment(job.id, self.worker_id, token, self.epoch):
                    raise ProtocolViolation("assignment expired during preparation")
                done, _ = await asyncio.wait({preparing}, timeout=self.heartbeat_interval)
                if done:
                    return preparing.result()
        except PreparationStale as error:
            raise ProtocolViolation(str(error)) from error
        finally:
            preparing.cancel()
            await asyncio.gather(preparing, return_exceptions=True)
