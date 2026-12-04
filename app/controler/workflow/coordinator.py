"""Coordinate job preparation, dispatch, and worker lifecycle notifications."""

from __future__ import annotations

from datetime import timedelta

from pluggy import PluginManager

from app.contracts.protocol import (
    AssignmentArguments,
    AssignmentSecret,
    CodingTask,
    ExecutionTask,
    Failed,
    PushSecret,
    RevisionTask,
    WorkspaceInitTask,
)
from app.controler.config import ServerSettings
from app.controler.review.triage import triage_review
from app.controler.workflow.archive import prepare_archive
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.preparation import (
    AttemptTaskUnavailable,
    PreparationReadFailure,
    PreparationReads,
    PreparationStale,
    PreparationState,
    preparation_retired,
)
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.revisions import prepare_revision
from app.domain.models import (
    DeliveryState,
    Flow,
    Job,
    JobKind,
    JobState,
)
from app.domain.ports import Judge
from app.domain.review_models import ReviewBatch
from app.github import GitHubApp
from app.persistence.assignments import AssignmentStore
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.settings import SettingsStore
from app.persistence.workers import WorkerStore
from app.plugins import emit_hook, get_plugin_manager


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
        self.reviews = ReviewStore(database)
        self.workers = WorkerStore(database)
        self.assignments = AssignmentStore(database)
        self.reads = PreparationReads(database, settings)
        self.github = github
        self.settings = settings
        self.plugins = plugins or get_plugin_manager()
        self.results = results
        self.attempt_service = AttemptService(database)

    async def triage(self, batch: ReviewBatch, judge: Judge) -> None:
        await triage_review(batch, judge, database=self.database, github=self.github,
                            confidence_threshold=self.settings.confidence_threshold, plugins=self.plugins)

    async def prepare_for_assignment(
        self,
        job: Job,
        worker: str,
        token: str,
        epoch: str,
    ) -> AssignmentArguments | PreparationState:
        """Build an unstarted assignment, keeping read retries separate from signing failures."""
        prepared: ExecutionTask | PreparationState
        if job.kind in (JobKind.INITIAL, JobKind.CODING):
            flow = self._active_flow(job)
            if isinstance(flow, JobState):
                return flow
            try:
                self.attempt_service.check_execution_binding(flow, job)
                if job.kind is JobKind.CODING:
                    prepared = self.attempt_service.load_coding_task(job, flow)
                elif job.payload and "workspace_init" in job.payload:
                    prepared = WorkspaceInitTask.model_validate(job.payload["workspace_init"])
                    if (prepared.flow_id != flow.id or prepared.attempt_id != job.attempt_id
                            or prepared.repo != flow.repo or prepared.base_branch != job.payload.get("base_branch")):
                        raise AttemptTaskUnavailable("Workspace initialization task no longer matches its Flow")
                else:
                    prepared = await self._prepare_task(job, worker, token, epoch)
            except AttemptTaskUnavailable as exc:
                await self.fail(job, str(exc))
                return JobState.FAILED
        else:
            prepared = await self._prepare_task(job, worker, token, epoch)
        if isinstance(prepared, JobState):
            return prepared
        if not self.assignments.clear_preparation(job.id, worker, token, epoch):
            raise PreparationStale("preparation changed before dispatch")
        model = None
        effort = None
        if isinstance(prepared, (CodingTask, RevisionTask)):
            owner = next((item for item in self.workers.list_workspaces(worker)
                          if item.repository is None and item.connection_epoch == epoch), None)
            attempt = self.attempts.get_attempt(prepared.attempt_id)
            if (owner is None or owner.coding_agent is None or attempt is None or attempt.coding_agent is None
                    or attempt.coding_agent not in (owner.allowed_coding_agents or [owner.coding_agent])):
                raise PreparationStale("coding worker identity changed during preparation")
            # A legacy worker supports only its startup agent and rejects unknown task fields.
            if owner.allowed_coding_agents is not None:
                prepared.coding_agent = attempt.coding_agent
            defaults = SettingsStore(self.database).get().models.get(attempt.coding_agent)
            if defaults is not None:
                model, effort = defaults.model, defaults.effort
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
        if job.workspace is None or job.generation is None:
            raise PreparationStale("assignment has no claimed workspace")
        return AssignmentArguments(
            job_id=job.id, flow_id=job.required_flow_id, assignment_token=token,
            workspace=job.workspace, generation=job.generation, task=prepared, secret=secret,
            model=model, effort=effort,
        )

    async def _prepare_task(
        self, job: Job, worker: str, token: str, epoch: str,
    ) -> ExecutionTask | PreparationState:
        """Bound read preparation for remote assignments."""
        error = None
        expired = (job.prepare_first_failed_at is not None and self.database.now()
                   >= job.prepare_first_failed_at + timedelta(seconds=self.settings.prepare_retry_window_seconds))
        if not expired:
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

        Remote dispatch callers should use ``prepare_for_assignment`` after claiming
        the job; that boundary also handles read retries, signing, and final fences.
        An INITIAL without a saved checkout base uses the legacy discovery path.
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

        if job.kind is JobKind.INITIAL:
            try:
                return await self.attempt_service.resolve_missing_workspace_base(job, flow, github=self.github, reads=self.reads)
            except AttemptTaskUnavailable as exc:
                await self.fail(job, str(exc))
                return JobState.FAILED

        if job.kind is JobKind.REVISION:
            attempt = self.attempts.get_current_attempt(flow)
            return await prepare_revision(
                job, flow, attempt, github=self.github, reads=self.reads,
                flows=self.flows, attempts=self.attempts, reviews=self.reviews,
                settings=self.settings, fail=self.fail,
            )
        if job.kind is JobKind.ARCHIVE:
            return await prepare_archive(
                job, flow, flows=self.flows, attempts=self.attempts,
                jobs=self.jobs, fail=self.fail,
            )
        raise ValueError(f"unsupported job kind: {job.kind}")

    async def _assignment_secret(self, job: Job, task: ExecutionTask) -> AssignmentSecret | None:
        if not isinstance(task, (WorkspaceInitTask, CodingTask, RevisionTask)):
            return None
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None or flow.installation_id is None:
            raise ValueError("coding assignment has no GitHub installation")
        return AssignmentSecret(push=await self.issue_push_secret(flow.installation_id, flow.repo))

    async def issue_push_secret(self, installation_id: int, repository: str) -> PushSecret:
        """Mint the same repository-only grant for dispatch and for fenced renewal."""
        capability = await self.github.installation(installation_id).create_push_capability(repository)
        return PushSecret.model_validate(capability, from_attributes=True)

    def mark_started(self, job: Job, task: ExecutionTask, worker_id: str) -> None:
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None:
            raise ValueError(f"flow {job.flow_id} disappeared")
        if preparation_retired(flow, job.kind, job.attempt_id, attempts=self.attempts):
            return
        attempt = self.attempts.get_attempt(task.attempt_id)
        if attempt is None:
            raise ValueError(f"attempt {task.attempt_id} disappeared")
        execution = self.flows.get_flow_execution(flow.id)
        if execution is None or execution.worker_id != worker_id:
            raise ValueError(f"flow {flow.id} is not bound to worker {worker_id}")
        if job.kind is JobKind.REVISION:
            with self.flows.locked(flow.id) as locked:
                tx = locked.database
                attempts_tx = self.attempts.using(tx)
                reviews_tx = self.reviews.using(tx)
                fresh = locked.flow
                current = tx.lock_job(job.id)
                if (
                    fresh is None
                    or current is None
                    or preparation_retired(fresh, job.kind, job.attempt_id, attempts=attempts_tx)
                ):
                    return
                reviews_tx.started(current)
        elif job.kind is JobKind.INITIAL:
            emit_hook(self.plugins, "on_flow_start", flow=flow)

    async def fail(self, job: Job, reason: str) -> None:
        """Persist control failures too, so recovery and live failures use the same atomic finish."""
        with self.flows.locked(job.required_flow_id) as locked:
            tx = locked.database
            jobs_tx = self.jobs.using(tx)
            current = tx.lock_job(job.id)
            if current is None or current.state is not JobState.RUNNING:
                return
            if current.result_received_at is None:
                message = Failed(
                    job_id=job.id,
                    assignment_token=current.assignment_token or "control",
                    error=reason,
                )
                jobs_tx.record_control_result(job.id, message, reason)
        await self.results.apply(job.id)
