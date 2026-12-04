"""Prepare worker assignments and interpret frozen review decisions."""

from __future__ import annotations

from datetime import timedelta
from functools import partial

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
from app.controler.review.context import build_review_context
from app.controler.workflow.archive import prepare_archive
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.preparation import (
    AttemptTaskUnavailable,
    PreparationReadFailure,
    PreparationReads,
    PreparationStale,
    PreparationState,
    preparation_retired,
    required_pr_number,
)
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.revisions import prepare_revision
from app.domain.models import (
    DeliveryState,
    Flow,
    Job,
    JobKind,
    JobState,
    TriageVerdict,
    Verdict,
)
from app.domain.ports import Judge
from app.domain.review_models import BatchState, ReviewBatch
from app.github import GitHubApp, GitHubError, PullRequest, Repository
from app.persistence.agent_inputs import AgentInputStore
from app.persistence.assignments import AssignmentStore
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.deliveries import DeliveryStore
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.settings import SettingsStore
from app.persistence.workers import WorkerStore
from app.plugins import emit_hook, get_plugin_manager


class JobCoordinator:
    """Build worker tasks and interpret review decisions, delegating durable result application."""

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
        self.deliveries = DeliveryStore(database)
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
        """Resolve feedback into an answer/revise worker task or a wait/ignore decision."""
        with self.flows.locked(batch.flow_id) as locked:
            tx = locked.database
            reviews_tx = self.reviews.using(tx)
            flow = locked.flow
            if not reviews_tx.current(batch):
                return
        assert flow is not None and flow.installation_id is not None
        repo = Repository(self.github.installation(flow.installation_id), flow.repo)
        context = batch.context or await build_review_context(
            repo, flow, batch, required_pr_number(flow, deliveries=self.deliveries),
        )
        with self.flows.locked(flow.id) as locked:
            tx = locked.database
            reviews_tx = self.reviews.using(tx)
            if not reviews_tx.current(batch):
                return
            context = reviews_tx.freeze_context(batch, context)
            reviews_tx.relayed(batch)
        decision = batch.decision or await judge.triage(context)
        if decision.context_digest != context.digest:
            raise ValueError("Judge decision does not match its frozen context")
        verdict = decision.verdict
        if context.limitations or decision.failure:
            verdict = TriageVerdict(verdict=Verdict.WAIT, reason=decision.failure
                or "incomplete-context")
        elif verdict.verdict is Verdict.REVISE and verdict.confidence < self.settings.confidence_threshold:
            verdict = TriageVerdict(verdict=Verdict.WAIT, confidence=verdict.confidence,
                reason=f"low-confidence: {verdict.reason}"[:2000])
        # Remote reads can outlive close/merge or a changed PR baseline.
        remote = (await PullRequest(repo, context.pr_number).refetch()
                  if verdict.verdict in {Verdict.ANSWER, Verdict.REVISE} else None)
        with self.flows.locked(flow.id) as locked:
            tx = locked.database
            jobs_tx = self.jobs.using(tx)
            reviews_tx = self.reviews.using(tx)
            if not reviews_tx.current(batch):
                return
            assert locked.flow is not None
            if remote is not None and (context.pull_request is None or remote.state != "open" or remote.merged
                    or remote.head_sha != context.pull_request.head_sha
                    or remote.base_sha != context.pull_request.base_sha):
                reviews_tx.invalidate_context(batch, context)
                return
            reviews_tx.record_decision(batch, decision.model_copy(update={"verdict": verdict}))
            if verdict.verdict in {Verdict.ANSWER, Verdict.REVISE}:
                job = jobs_tx.enqueue_job(locked.flow, JobKind.REVISION,
                    {"batch_id": batch.id, "instruction": verdict.instruction,
                     "purpose": verdict.verdict.value})
                reviews_tx.advance(batch.id, job)
            else:
                reviews_tx.complete(batch.id,
                    BatchState.COMPLETED if verdict.verdict is Verdict.IGNORE else BatchState.WAITING,
                    list(batch.feedback) if verdict.verdict is Verdict.IGNORE else [])
        emit_hook(self.plugins, "on_review", flow=flow)

    async def prepare_for_assignment(
        self,
        job: Job,
        worker: str,
        token: str,
        epoch: str,
    ) -> AssignmentArguments | PreparationState:
        """Build an unstarted assignment, keeping read retries separate from signing failures."""
        prepared = await self._prepare_task(job, worker, token, epoch)
        if isinstance(prepared, JobState):
            return prepared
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
        delivery = self.deliveries.get_delivery(job.required_flow_id)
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
                if not isinstance(prepared, JobState) and not self.assignments.clear_preparation(job.id, worker, token, epoch):
                    raise PreparationStale("preparation changed before dispatch")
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

    async def prepare(self, job: Job) -> ExecutionTask | JobState:
        """Build a task from a persisted job and its current workflow state.

        Remote dispatch callers should use ``prepare_for_assignment`` after claiming
        the job; that boundary also handles read retries, signing, and final fences.
        This method may freeze the workspace base, create delivery intent or freeze REVISION/ARCHIVE inputs.
        GitHub reads run outside transactions, with state rechecked before freezing.

        Return an execution task when ready, DONE when the work is retired, FAILED
        when prerequisites fail, or QUEUED when revision assignment checks change.
        PreparationReadFailure leaves retry scheduling to the assignment boundary;
        invalid internal state raises ValueError. Failure handling may itself raise
        ResultPending while durable failure effects await recovery.
        """
        flow = self.flows.get_flow(job.required_flow_id)
        if flow is None:
            return JobState.FAILED
        if preparation_retired(flow, job.kind, job.attempt_id, deliveries=self.deliveries):
            return JobState.DONE

        if job.kind in {JobKind.INITIAL, JobKind.CODING}:
            try:
                if job.kind is JobKind.INITIAL:
                    return await self.attempt_service.build_workspace_task(job, flow, github=self.github, reads=self.reads)
                task = await self._prepare_coding(job, flow)
            except AttemptTaskUnavailable as exc:
                await self.fail(job, str(exc))
                return JobState.FAILED
            return task if task is not None else JobState.DONE

        attempt = self.attempts.get_current_attempt(flow)
        if attempt is None:
            await self.fail(job, f"{job.kind} job has no current attempt")
            return JobState.FAILED

        if job.kind is JobKind.REVISION:
            return await prepare_revision(
                job, flow, attempt, github=self.github, reads=self.reads,
                flows=self.flows, deliveries=self.deliveries, reviews=self.reviews,
                settings=self.settings, fail=self.fail,
            )
        if job.kind is JobKind.ARCHIVE:
            return await prepare_archive(
                job, flow, flows=self.flows, deliveries=self.deliveries,
                jobs=self.jobs, fail=self.fail,
            )
        raise ValueError(f"unsupported job kind: {job.kind}")

    async def _prepare_coding(self, job: Job, flow: Flow) -> CodingTask | None:
        """Resolve dispatch inputs, then freeze this job's messages with the Attempt's delivery."""
        execution = self.attempt_service.execution_for_worker(flow, job.assigned_worker_id)
        repository = await self.reads.repository(job, flow, self.github)
        try:
            content = await self.reads.task_content(job, flow, repository)
        except GitHubError as exc:
            raise PreparationReadFailure(exc) from exc
        # A new coding job can retry a failed naming call from an earlier dispatch.
        retry_id = flow.title_job_id if flow.title_job_id is not None and flow.title_job_id < job.id else None
        branch = await self.attempt_service.resolve_coding_branch(
            flow, content, retry_naming_id=retry_id, apply_result=self.results.apply,
            check_new_branch=partial(self.reads.require_available_branch, job, repository),
        )
        if branch is None:
            return None
        with self.flows.locked(flow.id) as locked:
            tx, fresh = locked.database, locked.flow
            if fresh is None or preparation_retired(
                fresh, job.kind, job.attempt_id, deliveries=self.deliveries.using(tx),
            ):
                return None
            attempt = self.attempts.using(tx).get_current_attempt(fresh)
            if attempt.flow_id != fresh.id:
                raise ValueError("coding job has no matching Attempt")
            return AttemptService(tx).build_coding_task(
                fresh, attempt, branch=branch, repo_identity=execution.repo_identity,
                base_branch=(job.payload or {}).get("base_branch") or repository.default_branch,
                task_content=AgentInputStore(tx).initial_content(fresh, job, content),
            )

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
        if preparation_retired(flow, job.kind, job.attempt_id, deliveries=self.deliveries):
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
                deliveries_tx = self.deliveries.using(tx)
                reviews_tx = self.reviews.using(tx)
                fresh = locked.flow
                current = tx.lock_job(job.id)
                if (
                    fresh is None
                    or current is None
                    or preparation_retired(fresh, job.kind, job.attempt_id, deliveries=deliveries_tx)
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
