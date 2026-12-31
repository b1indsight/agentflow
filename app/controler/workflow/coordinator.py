"""Coordinate job preparation, dispatch, and worker lifecycle notifications."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from uuid import uuid4

from loguru import logger
from pluggy import PluginManager

from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS
from app.contracts.protocol.execution import (
    AskTask,
    CodingTask,
    ExecutionTask,
    Failed,
    WorkspaceInitTask,
)
from app.controler.config import ServerSettings
from app.controler.review.triage import triage_review
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.preparation import (
    AttemptTaskUnavailable,
    ExecutionInputs,
    PreparationReadFailure,
    PreparationReads,
    PreparationStale,
    PreparationState,
    preparation_retired,
)
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.revisions import prepare_revision
from app.domain.models import (
    CodingBackend,
    DeliveryState,
    Flow,
    Job,
    JobKind,
    JobState,
    PushCapability,
)
from app.domain.ports import Judge
from app.domain.review_models import ReviewBatch
from app.github import GitHubApp
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore
from app.persistence.workers import SettingsStore, WorkerStore
from app.plugins import emit_hook, get_plugin_manager
from app.telemetry.logging import job_fields


@dataclass
class ConnectionClaims:
    pending: dict[str, tuple[Job, asyncio.Task[None]]] = field(default_factory=dict)
    renewal: asyncio.Task[None] | None = None


class JobCoordinator:
    """Coordinate job dispatch and delegate task preparation and durable decisions."""

    def __init__(
        self,
        github: GitHubApp,
        settings: ServerSettings,
        plugins: PluginManager | None = None,
        *,
        database: Database,
        results: ResultApplication,
    ) -> None:
        self.database = database
        self.attempts = AttemptStore(database)
        self.flows = FlowStore(database)
        self.jobs = JobStore(database)
        self.workers = WorkerStore(database)
        self.assignments = AssignmentStore(database)
        self.scheduler = JobSchedulingService(database)
        self.stops = StopStore(database)
        self.reads = PreparationReads(database, settings)
        self.github = github
        self.settings = settings
        self.plugins = plugins or get_plugin_manager()
        self.results = results
        self.claims: dict[tuple[str, str], ConnectionClaims] = {}
        self.attempt_service = AttemptService(database)

    async def triage(self, batch: ReviewBatch, judge: Judge) -> None:
        await triage_review(batch, judge, database=self.database, github=self.github,
                            confidence_threshold=self.settings.confidence_threshold, plugins=self.plugins)

    async def claim_jobs(
        self, worker: str, epoch: str, heartbeat_interval: float, queued: Callable[[], tuple[Job, ...]],
        enqueue: Callable[[Job, ExecutionInputs], object], wake: Callable[[], None],
        *, execute: bool = True, blocked_ask_flows: set[tuple[str, str, int]] | None = None,
    ) -> None:
        """Claim available slots and queue each Job as soon as its inputs are ready.

        A standalone Ask has frozen inputs and needs no external reads. Its model
        timeout starts at execution, independent of the reservation lease.
        """
        if not execute and blocked_ask_flows is None:
            return
        connection = self.claims.setdefault((worker, epoch), ConnectionClaims())
        if connection.renewal is not None and connection.renewal.done():
            connection.renewal.result()
            connection.renewal = None
        for token, (_, task) in tuple(connection.pending.items()):
            if task.cancelled():
                del connection.pending[token]
            elif task.done():
                task.result()  # Deliver an initializer failure on the owning connection.

        for _ in range(MAX_PAYLOAD_ITEMS):
            token = uuid4().hex
            claimed = self.scheduler.assign_job(
                worker, token, epoch, execute=execute, blocked_flows=blocked_ask_flows,
            )
            if claimed is None:
                break
            with logger.contextualize(**job_fields(claimed)):
                task = asyncio.create_task(self._initialize_and_enqueue(
                    connection, claimed, worker, token, epoch, enqueue,
                ))
            connection.pending[token] = (claimed, task)
            task.add_done_callback(lambda _: wake())
            if not claimed.uses_workspace:
                # No external reads. Publish the reservation before this poll can dispatch another slot.
                await task
                blocked_ask_flows = None
                if not execute:
                    break
        else:
            wake()  # Other free workspaces may still have eligible jobs.

        if connection.renewal is None and (connection.pending or queued()):
            connection.renewal = asyncio.create_task(
                self._renew_reservations(connection, worker, epoch, heartbeat_interval, queued)
            )
            connection.renewal.add_done_callback(lambda _: wake())

    async def _renew_reservations(
        self, connection: ConnectionClaims, worker: str, epoch: str, interval: float,
        queued: Callable[[], tuple[Job, ...]],
    ) -> None:
        """Retain workspace reservations even while the driver is waiting for a slow send."""
        while True:
            await asyncio.sleep(interval)
            jobs = (*(job for job, _ in connection.pending.values()), *queued())
            if not jobs:
                return
            for job in jobs:
                assert job.assignment_token is not None
                if self.assignments.heartbeat_assignment(job.id, worker, job.assignment_token, epoch):
                    continue
                if self.claim_retired(job):
                    pending = connection.pending.get(job.assignment_token)
                    if pending is not None and not pending[1].cancelling():
                        pending[1].cancel()
                elif not self.stops.has_pending_for_worker(worker, job.required_flow_id):
                    raise PreparationStale("assignment expired before dispatch")

    def claim_retired(self, job: Job) -> bool:
        stored = self.jobs.get_job(job.id)
        return stored is None or stored.state is not JobState.RUNNING or stored.assignment_token != job.assignment_token

    async def _initialize_and_enqueue(
        self, connection: ConnectionClaims, job: Job, worker: str, token: str, epoch: str,
        enqueue: Callable[[Job, ExecutionInputs], object],
    ) -> None:
        try:
            inputs = await self.initialize_execution(job, worker, token, epoch)
        except PreparationStale:
            if not self.claim_retired(job):
                if self.stops.has_pending_for_worker(worker, job.required_flow_id):
                    return  # The stop handler joins and releases this reservation.
                raise
            connection.pending.pop(token, None)
            return
        if token not in connection.pending:
            return  # A stop or disconnect withdrew the claim during I/O.
        if isinstance(inputs, JobState):
            if inputs is JobState.QUEUED:
                self.assignments.requeue_assignment(job.id, worker, token, epoch)
            elif self.assignments.finish_assignment(job.id, worker, token, inputs, epoch):
                emit_hook(self.plugins, "on_job_finished", job=job, state=inputs, flow=None)
        else:
            enqueue(job, inputs)
        del connection.pending[token]

    async def close_claims(self, worker: str, epoch: str, *, flow_id: int | None = None) -> None:
        """Cancel and join only this connection's initializers. A stop also releases its Flow's claims."""
        connection = self.claims.get((worker, epoch))
        if connection is None:
            return
        tasks: list[asyncio.Task[None]] = []
        if flow_id is None:
            del self.claims[worker, epoch]
            if connection.renewal is not None:
                tasks.append(connection.renewal)
        selected = [(token, job, task) for token, (job, task) in connection.pending.items()
                    if flow_id is None or job.flow_id == flow_id]
        for token, _, task in selected:
            del connection.pending[token]
            tasks.append(task)
        for task in tasks:
            if not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if flow_id is not None:
            for token, job, _ in selected:
                self.assignments.requeue_assignment(job.id, worker, token, epoch)

    def _execution_inputs(
        self, agent: CodingBackend | None, task: ExecutionTask, *,
        secret: PushCapability | None = None, coding_model: str | None = None,
    ) -> ExecutionInputs:
        """Apply one backend configuration to both forms of Ask."""
        model = effort = None
        defaults = SettingsStore(self.database).get().for_backend(agent) if agent is not None else None
        if defaults is not None:
            if isinstance(task, CodingTask):
                model, effort = defaults.model, defaults.effort
            else:
                model, effort = defaults.utility_model, defaults.utility_effort
        if isinstance(task, CodingTask) and coding_model not in (None, model):
            # A different model may not support the default model's reasoning effort.
            model, effort = coding_model, None
        return ExecutionInputs(task, secret, model, effort)

    async def initialize_execution(
        self,
        job: Job,
        worker: str,
        token: str,
        epoch: str,
    ) -> ExecutionInputs | PreparationState:
        """Build an unstarted assignment, keeping read retries separate from signing failures."""
        if job.assignment_token != token or job.assigned_worker_id != worker:
            raise PreparationStale("job does not match the claim being prepared")
        if job.workspace is None or job.generation is None:
            raise PreparationStale("assignment has no claimed workspace")
        if not job.uses_workspace:
            assert job.budget is not None
            return self._execution_inputs(job.budget.coding_agent, AskTask.from_job(job))
        prepared = await self._prepare_task(job, worker, token, epoch)
        if isinstance(prepared, JobState):
            return prepared
        if not self.assignments.clear_preparation(job.id, worker, token, epoch):
            raise PreparationStale("preparation changed before dispatch")
        agent = None
        coding_model = None
        if isinstance(prepared, (AskTask, CodingTask)):
            owner = next((item for item in self.workers.list_workspaces(worker)
                          if item.repository is None and item.connection_epoch == epoch), None)
            assert prepared.attempt_id is not None
            attempt = self.attempts.get_attempt(prepared.attempt_id)
            if (owner is None or owner.coding_agent is None or attempt is None or attempt.coding_agent is None
                    or attempt.coding_agent not in (owner.allowed_coding_agents or [owner.coding_agent])):
                raise PreparationStale("coding worker identity changed during preparation")
            # A legacy worker supports only its startup agent and rejects unknown task fields.
            if owner.allowed_coding_agents is not None:
                prepared.coding_agent = attempt.coding_agent
            agent, coding_model = attempt.coding_agent, attempt.coding_model
        try:
            secret = await self._assignment_secret(job, prepared)
        except Exception as exc:  # noqa: BLE001 - signing errors become durable control failures
            if not self.assignments.clear_preparation(job.id, worker, token, epoch):
                raise PreparationStale("assignment expired during capability preparation") from None
            await self.fail(job, f"assignment capability failed: {type(exc).__name__}")
            return JobState.FAILED
        # Signing may outlive the lease or race a webhook; validate even without a gateway.
        if not self.assignments.clear_preparation(job.id, worker, token, epoch):
            raise PreparationStale("assignment changed before dispatch")
        delivery = self.attempts.get_delivery(job.required_flow_id)
        if delivery is not None and delivery.supersedes(job.kind):
            if delivery.state is DeliveryState.CLOSED:
                return JobState.DONE
            await self.fail(job, "PR merged before task dispatch")
            return JobState.FAILED
        if prepared.attempt_id != job.attempt_id:
            raise PreparationStale("task belongs to a different Attempt")
        return self._execution_inputs(agent, prepared, secret=secret, coding_model=coding_model)

    async def _prepare_task(
        self, job: Job, worker: str, token: str, epoch: str,
    ) -> ExecutionTask | PreparationState:
        """Bound read preparation for remote assignments."""
        error = None
        if not self.reads.expired(job):
            try:
                prepared = await self.prepare(job)
            except PreparationReadFailure as failure:
                error = failure.error
            else:
                if isinstance(prepared, JobState):
                    assert prepared in (JobState.QUEUED, JobState.DONE, JobState.FAILED)
                return prepared
        state = self.assignments.defer_preparation(
            job.id, worker, token, epoch, error, max_failures=self.settings.prepare_max_failures,
            window_seconds=self.settings.prepare_retry_window_seconds,
        )
        if state is None:
            raise PreparationStale("preparation changed before retry")
        assert state in (JobState.QUEUED, JobState.DONE, JobState.FAILED)
        if state is JobState.FAILED and worker is not None:
            await self.results.apply(job.id)
        return state

    def _active_flow(self, job: Job) -> Flow | PreparationState:
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None:
            return JobState.FAILED
        if preparation_retired(flow, job.kind, job.attempt_id, attempts=self.attempts):
            return JobState.DONE
        return flow

    async def prepare(self, job: Job) -> ExecutionTask | JobState:
        """Build a task from a persisted job and its current workflow state.

        Remote dispatch callers should use ``initialize_execution`` after claiming
        the job; that boundary also handles read retries, signing, and final fences.
        GitHub reads run outside transactions, with state rechecked before freezing.

        Return an execution task when ready, DONE when the work is retired, FAILED
        when prerequisites fail, or QUEUED when revision assignment checks change.
        PreparationReadFailure leaves retry scheduling to the assignment boundary;
        invalid internal state raises ValueError. Failure handling may itself raise
        ResultPending while durable failure effects await recovery.
        """
        flow = self._active_flow(job)
        if isinstance(flow, JobState):
            return flow

        if job.continues_pr:
            attempt = self.attempts.get_current_attempt(flow)
            if attempt.revision_cycles >= self.settings.max_revision_cycles:
                await self.fail(job, f"本次尝试已达修订上限（AGENTFLOW_MAX_REVISION_CYCLES={self.settings.max_revision_cycles}），暂停。")
                return JobState.FAILED
            return await prepare_revision(
                job, flow, attempt, database=self.database, github=self.github,
                reads=self.reads, fail=self.fail,
            )
        if job.uses_workspace:
            try:
                self.attempt_service.check_execution_binding(flow, job)
                if job.kind is JobKind.CODING:
                    return self.attempt_service.load_coding_task(job, flow)
                if job.kind is JobKind.ASK:
                    return self.attempt_service.load_ask_task(job, flow)
                elif job.payload and "workspace_init" in job.payload:
                    prepared = WorkspaceInitTask.model_validate(job.payload["workspace_init"])
                    if (prepared.flow_id != flow.id or prepared.attempt_id != job.attempt_id
                            or prepared.repo != flow.repo or prepared.base_branch != flow.base_branch):
                        raise AttemptTaskUnavailable("Workspace initialization task no longer matches its Flow")
                    return prepared
                else:
                    raise AttemptTaskUnavailable("Workspace initialization task is missing")
            except AttemptTaskUnavailable as exc:
                await self.fail(job, str(exc))
                return JobState.FAILED
        raise ValueError(f"unsupported job kind: {job.kind}")

    async def _assignment_secret(self, job: Job, task: ExecutionTask) -> PushCapability | None:
        if not isinstance(task, (WorkspaceInitTask, CodingTask)):
            return None
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None or flow.installation_id is None:
            raise ValueError("coding assignment has no GitHub installation")
        return await self.issue_push_secret(flow.installation_id, flow.repo)

    async def issue_push_secret(self, installation_id: int, repository: str) -> PushCapability:
        """Mint the same repository-only grant for dispatch and for fenced renewal."""
        return await self.github.installation(installation_id).create_push_capability(repository)

    def mark_started(self, job: Job, worker_id: str) -> None:
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None:
            raise ValueError(f"flow {job.flow_id} disappeared")
        if preparation_retired(flow, job.kind, job.attempt_id, attempts=self.attempts):
            return
        assert job.attempt_id is not None
        attempt = self.attempts.get_attempt(job.attempt_id)
        if attempt is None:
            raise ValueError(f"attempt {job.attempt_id} disappeared")
        execution = self.flows.get_flow_execution(flow.id)
        if execution is None or execution.worker_id != worker_id:
            raise ValueError(f"flow {flow.id} is not bound to worker {worker_id}")
        if job.continues_pr:
            with self.flows.locked(flow.id) as locked:
                tx = locked.database
                fresh = locked.flow
                current = tx.lock_job(job.id)
                if (
                    fresh is None
                    or current is None
                    or preparation_retired(fresh, job.kind, job.attempt_id, attempts=AttemptStore(tx))
                ):
                    return
                ReviewStore(tx).started(current)
        elif job.kind is JobKind.INITIAL:
            emit_hook(self.plugins, "on_flow_start", flow=flow)

    async def fail(self, job: Job, reason: str) -> None:
        """Persist control failures too, so recovery and live failures use the same atomic finish."""
        with self.flows.locked(job.required_flow_id) as locked:
            tx = locked.database
            current = tx.lock_job(job.id)
            if current is None or current.state is not JobState.RUNNING or current.assignment_token != job.assignment_token:
                return
            if current.result_received_at is None:
                message = Failed(
                    job_id=job.id,
                    assignment_token=current.assignment_token or "control",
                    error=reason,
                )
                JobStore(tx).record_control_result(current, message, reason)
        await self.results.apply(job.id)
