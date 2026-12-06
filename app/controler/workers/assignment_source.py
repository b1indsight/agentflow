"""Supply authorized execution calls for one worker connection."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from uuid import uuid4

from app.communication.dispatch import Dispatcher
from app.contracts.protocol import MAX_PAYLOAD_ITEMS, ExecuteRequest, WorkerMessageUnion
from app.controler.workers.errors import ProtocolViolation
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.preparation import PreparationStale, PreparationState
from app.domain.models import Job, JobState
from app.persistence.stops import StopStore
from app.plugins import emit_hook


@dataclass
class PreparingJob:
    job: Job
    task: asyncio.Future[ExecuteRequest | PreparationState]
    published: bool = False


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
        self.pending: dict[str, PreparingJob] = {}

    def bind(
        self, routes: Dispatcher[WorkerMessageUnion], enabled: Callable[[], bool],
        enqueue: Callable[[Job, ExecuteRequest], object],
    ) -> None:
        async def supply() -> None:
            if enabled():
                self.supply(enqueue)
                self.claim()

        routes.before_wait(supply)

    def claim(self) -> None:
        """Start preparation in the background so the connection can keep receiving."""
        for _ in range(MAX_PAYLOAD_ITEMS):
            token = uuid4().hex
            job = self.assignments.assign_job(self.worker_id, token, self.epoch)
            if job is None:
                return
            task = asyncio.create_task(self.prepare(job, token))
            self.pending[token] = PreparingJob(job, task)
            task.add_done_callback(self._prepared)
        self.wake()

    def _prepared(self, task: asyncio.Task) -> None:
        if not task.cancelled():
            task.exception()
        self.wake()

    def supply(self, enqueue: Callable[[Job, ExecuteRequest], object]) -> None:
        """Publish prepared calls in claim order within each Flow, renewing until dispatch."""
        waiting: set[int | None] = set()
        renew_later = False
        now = asyncio.get_running_loop().time()
        renew_due = self.renew_waiting_at is None or now >= self.renew_waiting_at
        for token, claim in list(self.pending.items()):
            job, task = claim.job, claim.task
            job_id = job.id
            if not task.done():
                waiting.add(job.flow_id)
                continue
            try:
                result = task.result()
            except ProtocolViolation:
                # A stop may retire an unsent successor while credentials are being signed.
                stored = self.coordinator.jobs.get_job(job_id)
                if stored is None or stored.state is not JobState.RUNNING:
                    del self.pending[token]
                    continue
                if any(stop.flow_id == job.flow_id for stop in self.stops.pending_for_worker(self.worker_id)):
                    continue  # The stop handler will join and release this preparation.
                raise
            if isinstance(result, JobState):
                del self.pending[token]
                if result is JobState.QUEUED:
                    self.assignments.requeue_assignment(job.id, self.worker_id, token, self.epoch)
                elif self.assignments.finish_assignment(job_id, self.worker_id, token, result, self.epoch):
                    emit_hook(self.coordinator.plugins, "on_job_finished", job=job, state=result, flow=None)
                self.notify_jobs()
                continue

            if job.flow_id not in waiting and not claim.published:
                enqueue(job, result)
                claim.published = True

            if renew_due and not self.assignments.heartbeat_assignment(job_id, self.worker_id, token, self.epoch):
                stored = self.coordinator.jobs.get_job(job_id)
                if stored is None or stored.state is not JobState.RUNNING:
                    del self.pending[token]
                    continue
                raise ProtocolViolation("assignment expired while waiting for dispatch")
            renew_later = True

        if not renew_later:
            self.renew_waiting_at = None
        elif renew_due:
            self.renew_waiting_at = now + self.heartbeat_interval

    def authorize(self, job: Job, request: ExecuteRequest) -> bool:
        """Release the preparation lease and authorize the head at its actual send point."""
        args = request.arguments
        token = args.assignment_token
        if self.pending.pop(token, None) is None:
            return False
        if (args.workspace, args.generation) != (job.workspace, job.generation):
            raise ProtocolViolation("preparation changed the claimed workspace")
        if not self.stops.authorize_dispatch(job.id, self.worker_id, token, self.epoch):
            stored = self.coordinator.jobs.get_job(job.id)
            if stored is None or stored.state is not JobState.RUNNING:
                return False
            raise ProtocolViolation("assignment changed before dispatch authorization")
        return True

    async def cancel_flow(self, flow_id: int) -> None:
        """Join preparation before releasing claims for a stopping Flow."""
        for token, claim in list(self.pending.items()):
            job, task = claim.job, claim.task
            if job.flow_id == flow_id:
                del self.pending[token]
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                self.assignments.requeue_assignment(job.id, self.worker_id, token, self.epoch)

    async def aclose(self) -> None:
        tasks = [claim.task for claim in self.pending.values()]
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
