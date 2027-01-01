"""Prepare immutable result intent, recover remote effects, then commit local consequences once."""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import datetime, timedelta

from loguru import logger
from pluggy import PluginManager
from pydantic import ValidationError

from app.contracts.protocol.execution import (
    AskResult,
    CodingResult,
    Failed,
    PreparationOutput,
    Succeeded,
    WorkspaceInitResult,
    execution_result_kind,
)
from app.contracts.receipts import MergeArchiveNotice, decode_result_inbox
from app.contracts.result_models import (
    ResultPending,
    ResultPlan,
    RunUpdate,
    ThreadReplyEffect,
    unique_pull_request_receipt,
)
from app.contracts.turn import CodingNotice
from app.contracts.turn_content import coding_failure_status
from app.controler.config import ServerSettings
from app.controler.tasks import drain_bounded
from app.controler.workflow import review_requests
from app.controler.workflow.archive import merge_notice_plan
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.effects import ResultEffects
from app.controler.workflow.initial import initial_plan
from app.controler.workflow.plans import failed_plan
from app.controler.workflow.preparation import (
    AttemptTaskUnavailable,
    BranchAlreadyExists,
    PreparationReadFailure,
    PreparationReads,
)
from app.controler.workflow.revisions import revision_plan, verify_revision_result
from app.domain.branches import is_valid_branch_slug, is_valid_flow_title, reopened_branch
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    TERMINAL_STATES,
    CodingOutput,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowState,
    Job,
    JobKind,
    JobState,
)
from app.domain.review_models import BatchState
from app.github import GitHubApp, GitHubError, merges
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.attempt_archives import AttemptArchiveStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.job_activity import job_key
from app.persistence.jobs import JobStore
from app.persistence.notifications import NotificationStore
from app.persistence.results import ResultStore, ToolCallStore
from app.persistence.reviews import ReviewStore
from app.persistence.scheduling import WaitStore
from app.plugins import emit_hook
from app.telemetry.logging import job_fields

MAX_ASK_BRANCH_RETRIES = 2


def _display_body(result: CodingResult) -> str | None:
    """Only use the linked final message for display. Old receipts may contain plain diagnostics."""
    if not result.output or result.exit_code or "/api/files/" not in result.last_message:
        return None
    try:
        display = CodingOutput.model_validate_json(result.last_message)
    except ValidationError:
        return None
    if display == result.output or bool(display.finish) != bool(result.output.finish):
        return None
    if display.finish:
        return f"{display.finish.message}\n\n{display.summary}"
    return display.summary


def _coding_failure(
    job: Job, now: datetime, *, branch_conflict: str | None = None, retrying: tuple[int, int] | None = None,
) -> Observation:
    """Expose a safe diagnostic from the verified inbox even without a native Agent transcript."""
    assert job.result_payload is not None and job.result_digest is not None
    inbox = decode_result_inbox(job.result_payload, job_id=job.id, assignment_token=job.assignment_token,
                                result_digest=job.result_digest)
    author, body = "AgentFlow", "控制端处理任务结果失败。"
    if isinstance(inbox.terminal, Failed):
        if inbox.source == "worker":
            author, body = "Worker", "Worker 报告任务失败。"
    elif isinstance(inbox.terminal, Succeeded):
        result = inbox.terminal.result
        if isinstance(result, WorkspaceInitResult):
            body = "Worker 已返回初始化结果，控制端无法确认工作区基线。"
        elif isinstance(result, AskResult):
            if branch_conflict and retrying is not None:
                body = f"目标分支 `{branch_conflict}` 已存在，已反馈重新生成分支名（自动重试 {retrying[0]}/{retrying[1]}）。"
            elif branch_conflict:
                body = f"目标分支 `{branch_conflict}` 已存在，无法确认可用分支基线。可清理同名分支或点击重试避开冲突。"
            else:
                body = "Worker 已返回准备结果，控制端无法确认分支基线。"
        elif isinstance(result, CodingResult) and result.exit_code:
            author, body = "Worker", coding_failure_status(result)
        else:
            body = "Worker 返回退出码 0，但控制端处理任务结果失败。"
    return Observation(
        key=job_key(job.id, "result"), source="workflow_result", kind="failure",
        attempt_id=job.attempt_id, author=author, occurred_at=now, updated_at=now,
        title=f"任务 #{job.id} 失败", body=body, metadata={"job_id": job.id, "kind": job.kind.value},
    )


def _ask_result(job: Job) -> PreparationOutput | None:
    if job.result_payload is None or job.result_digest is None:
        return None
    answer = JobStore.read_answer(job)
    return answer if isinstance(answer, PreparationOutput) else None


@dataclass(frozen=True)
class _PreparedEffects:
    plan: ResultPlan | None = None
    failure: str | None = None
    remote: merges.Destination | None = None
    content: str | None = None
    ask_result: PreparationOutput | None = None
    ask_existing_delivery: FlowDelivery | None = None
    ask_branch: str | None = None
    ask_branch_verified: bool = False
    ask_branch_conflict: str | None = None


class ResultApplication:
    """One entry point for both a live worker's accepted result and control recovery."""

    def __init__(
        self,
        github: GitHubApp,
        settings: ServerSettings,
        plugins: PluginManager,
        *,
        database: Database,
        effects: ResultEffects,
        wakeup: asyncio.Event | None = None,
    ) -> None:
        self.database = database
        self.flows = FlowStore(database)
        self.jobs = JobStore(database)
        self.result_store = ResultStore(database)
        self.github = github
        self.effects = effects
        self.wakeup = wakeup
        self.settings = settings
        self.plugins = plugins
        self._result_locks: dict[int, asyncio.Lock] = {}
        self._recovery_lock = asyncio.Lock()
        self._recovery_cursor = self._recovery_ceiling = 0

    async def apply(self, job_id: int) -> JobState:
        """Serialize and apply a persisted terminal result for live or recovered work.

        Call after the worker result or control failure has been saved with its
        digest. Missing workflow records, missing results, or conflicting digests
        raise ValueError. An already applied result returns its stored job state.

        Applications of the same job share a local lock. Remote verification and
        effects run outside workflow transactions; the frozen plan and receipts
        let retries resume unfinished work. Local consequences and the completion
        marker commit atomically. Return the completed job state, including FAILED
        for a permanent failure. ResultPending means recovery is still needed:
        retry the same job_id through recover_pending_results, honoring backoff.
        """
        async with self._result_locks.setdefault(job_id, asyncio.Lock()):
            job = self.jobs.get_job(job_id)
            if job is None:
                raise ValueError(f"job {job_id} disappeared")
            if job.result_applied_at is not None:
                return job.state
            if job.kind is JobKind.ARCHIVE and job.assigned_worker_id is not None:
                raise ValueError("historical workspace archive results are read-only")
            if (job.kind in {JobKind.INITIAL, JobKind.ASK}
                    and job.verify_next_at is not None and self.database.now() < job.verify_next_at):
                raise ResultPending(job.verify_last_error or "GitHub read deferred")
            with logger.contextualize(**job_fields(job)):
                return await self._apply(job_id)

    def _defer_read(self, job: Job, failure: PreparationReadFailure, *, prepared: bool = False) -> bool:
        if not failure.error.retryable or job.result_received_at is None:
            return False
        deadline = job.result_received_at + timedelta(seconds=self.settings.prepare_retry_window_seconds)
        return self.result_store.defer_verification(job, failure.error, deadline=deadline, prepared=prepared)

    async def recover_pending_results(self, *, concurrency: int = 4, batch_size: int = 64) -> None:
        """Advance bounded pages past uncertain results, with a fixed ceiling and worker pool."""
        async with self._recovery_lock:
            if not self._recovery_ceiling:
                self._recovery_ceiling = self.jobs.unapplied_result_ceiling()
            jobs = self.jobs.list_unapplied_results(
                after_id=self._recovery_cursor, through_id=self._recovery_ceiling, limit=batch_size,
            )
            if not jobs and self._recovery_cursor:
                self._recovery_ceiling = self.jobs.unapplied_result_ceiling()
                jobs = self.jobs.list_unapplied_results(through_id=self._recovery_ceiling, limit=batch_size)
            self._recovery_cursor = jobs[-1].id if jobs else 0
            if len(jobs) < batch_size or self._recovery_cursor >= self._recovery_ceiling:
                self._recovery_cursor = self._recovery_ceiling = 0
            async def recover(job: Job) -> None:
                with contextlib.suppress(ResultPending):
                    await self.apply(job.id)

            await drain_bounded(
                jobs, concurrency, recover,
                on_error=lambda job: logger.bind(**job_fields(job)).exception("persisted result recovery failed"),
            )

    async def _apply(self, job_id: int) -> JobState:
        """Fence validation and local effects to the exact inbox prepared before locking."""
        job = self.jobs.get_job(job_id)
        if job is None:
            raise ValueError(f"job {job_id} disappeared")
        effects = await self._prepare_effects(job)
        if isinstance(effects, JobState):
            return effects  # Another controller already committed the inbox.
        plan = None
        with self.database.transaction() as tx:
            jobs = JobStore(tx)
            locked = jobs.lock_assignment(job.id)
            if locked is None:
                raise ResultPending("assignment changed before result application")
            current, flow = locked
            if current.result_applied_at is not None:
                return current.state
            if (current.assignment_token, current.result_digest) != (job.assignment_token, job.result_digest):
                raise ResultPending("assignment or result changed before commit")
            state, plan = self._commit_effects(tx, flow, current, effects)
            if not jobs.complete_locked_result(current, flow, state):
                raise ResultPending("result has not reached its atomic completion boundary")
            saved = jobs.get_job(job.id)
            assert saved is not None
            if effects.plan is not None and flow is not None:
                flows = FlowStore(tx)
                if current.attempt_id == flow.current_attempt_id:
                    flows.try_archive(flow.id)
                flow = flows.get_flow(flow.id) or flow
        logger.bind(event="job_result", reason_code="ok" if saved.state is JobState.DONE else "execution_failed").info("")
        self._finished(saved, saved.state, flow if effects.plan is not None else None)
        if plan is not None and flow is not None:
            self._after_commit(flow, current, plan, saved.state)
        return saved.state

    async def _prepare_effects(self, job: Job) -> _PreparedEffects | JobState:
        """Perform remote work before acquiring the final assignment lock."""
        if not job.uses_workspace and job.kind is JobKind.ASK:
            return _PreparedEffects()  # No repository or Flow mutations for this answer.
        job_id = job.id
        revision_error = await verify_revision_result(
            job, github=self.github, database=self.database,
        )
        with self.flows.locked(job.required_flow_id) as context:
            tx = context.database
            result_store_tx = ResultStore(tx)
            flow = context.flow
            current = tx.lock_job(job_id)
            if current is None or flow is None:
                raise ValueError("result workflow disappeared")
            if current.result_applied_at is not None:
                return current.state
            if current.result_payload is None or current.result_digest is None:
                raise ValueError("result application requires a persisted terminal message")
            plan = result_store_tx.get_plan(job_id)
            if plan is None:
                plan = self._prepare(tx, flow, current, revision_error)
                result_store_tx.prepare(plan)
            if plan.digest != current.result_digest:
                raise ValueError("result plan digest conflicts with inbox")
        failure = await self.effects.run(plan)
        remote = None
        if not failure and plan.review_summary:
            remote = await self._review_destination(job, plan)
        content = None
        ask_result: PreparationOutput | None = None
        ask_existing_delivery: FlowDelivery | None = None
        ask_branch: str | None = None
        ask_branch_verified = False
        ask_branch_conflict: str | None = None
        if (job.kind is JobKind.INITIAL and plan.state is JobState.DONE and failure is None
                and flow.accepts(JobKind.CODING) and flow.current_attempt_id == job.attempt_id):
            try:
                content = await AttemptService(self.database).read_initialized_workspace_inputs(
                    flow, job, github=self.github, reads=PreparationReads(self.database, self.settings),
                )
            except PreparationReadFailure as exc:
                if self._defer_read(job, exc):
                    raise ResultPending(str(exc.error)) from exc
                failure = str(exc.error)
            except AttemptTaskUnavailable as exc:
                failure = str(exc)
        if (job.kind is JobKind.ASK and plan.state is JobState.DONE and failure is None
                and flow.accepts(JobKind.CODING) and flow.current_attempt_id == job.attempt_id):
            ask_result = _ask_result(job)
            ask_existing_delivery = AttemptStore(self.database).get_delivery(flow.id)
            if ask_existing_delivery is None:
                if ask_result is None or not is_valid_flow_title(ask_result.title) or not is_valid_branch_slug(ask_result.branch_slug):
                    failure = "invalid ask naming result"
                else:
                    assert isinstance(ask_result.branch_slug, str)
                    ask_branch = ask_result.branch_slug
                    if ActivityStore(self.database).flow_event(flow.id, flow.required_attempt_id, "attempt_started"):
                        ask_branch = reopened_branch(ask_branch, flow.required_attempt_id)
                    reads = PreparationReads(self.database, self.settings)
                    try:
                        await reads.require_available_branch(job, reads.repository(flow, self.github), ask_branch)
                        ask_branch_verified = True
                    except PreparationReadFailure as exc:
                        if self._defer_read(job, exc):
                            raise ResultPending(str(exc.error)) from exc
                        failure = str(exc.error)
                    except BranchAlreadyExists as exc:
                        ask_branch_conflict = ask_result.branch_slug
                        failure = str(exc)
                    except AttemptTaskUnavailable as exc:
                        failure = str(exc)
            else:
                ask_branch_verified = True
        if failure and plan.archive_notice is not None:
            # A permission failure is retryable notification work, never a reversal
            # of the immutable merge conclusion or a reason to retain a Worker.
            self.jobs.set_job_error(job_id, failure)
            raise ResultPending(failure)
        if failure and plan.pr_turn is not None:
            # Code delivery already happened. Preserve its receipts so
            # explicit retry repairs only GitHub without another worker run.
            with self.flows.locked(plan.flow_id) as context:
                tx = context.database
                flow = context.flow
                current = tx.lock_job(job_id)
                pending = (
                    flow is not None and current is not None
                    and flow.state not in TERMINAL_STATES
                    and flow.current_attempt_id == plan.attempt_id
                    and current.result_applied_at is None
                    and not (
                        (delivery := AttemptStore(tx).get_delivery(plan.flow_id)) is not None
                        and delivery.supersedes(current.kind)
                    )
                )
                if pending:
                    JobStore(tx).set_job_error(job_id, failure)
                    assert flow is not None
                    FlowStore(tx).transition(flow, FlowEvent.RESULT_FAILED)
            if pending:
                emit_hook(self.plugins, "on_flow_state", flow=flow)
                raise ResultPending(failure)
        return _PreparedEffects(
            plan, failure, remote, content, ask_result, ask_existing_delivery,
            ask_branch, ask_branch_verified, ask_branch_conflict,
        )

    def _commit_effects(
        self, tx: Database, flow: Flow | None, current: Job, effects: _PreparedEffects,
    ) -> tuple[JobState, ResultPlan | None]:
        plan, failure = effects.plan, effects.failure
        if plan is None:
            return JobState.DONE, None
        if flow is None:
            raise ValueError("result workflow disappeared before commit")
        job_id = current.id
        attempts_tx = AttemptStore(tx)
        if current.result_digest != plan.digest:
            raise ValueError("result digest changed before commit")
        ask_result, ask_branch = effects.ask_result, effects.ask_branch
        ask_branch_conflict = effects.ask_branch_conflict
        delivery = attempts_tx.get_delivery(flow.id)
        retired = flow.retires(current.kind, current.attempt_id, delivery)
        if retired:
            # Preserve the frozen plan/receipts as history; only execution facts survive merge.
            if plan.archive_notice is None:
                plan = self._retired_plan(current, plan.attempt_id)
            # A coding job can finish after the Attempt already ended.
            if plan.run is not None and (
                flow.state is FlowState.ARCHIVED or current.attempt_id != flow.current_attempt_id
            ):
                assert current.attempt_id is not None
                AttemptArchiveStore(tx).enqueue(current.assigned_worker_id, flow, current.attempt_id)
            failure = None
        state = JobState.FAILED if failure else plan.state
        ask_retried: tuple[int, int] | None = None
        if flow.state not in TERMINAL_STATES and not retired:
            if flow.current_attempt_id != plan.attempt_id:
                failure = "result attempt is no longer current"
                state = JobState.FAILED
                ask_branch_conflict = None
            else:
                if current.kind is JobKind.INITIAL and state is JobState.DONE:
                    try:
                        with tx.transaction() as followup_tx:
                            AttemptService(followup_tx).on_workspace_initialized(flow, current, delivery, effects.content)
                    except (ValueError, AttemptTaskUnavailable) as error:
                        failure = f"Could not queue work after workspace initialization: {error}"
                        state = JobState.FAILED
                elif current.kind is JobKind.ASK and state is JobState.DONE:
                    if not effects.ask_branch_verified or (effects.ask_existing_delivery is None) != (delivery is None):
                        raise ResultPending("Flow delivery changed while verifying Ask result")
                    if (delivery is None and ask_branch is not None
                            and any(o.id != flow.id for o in attempts_tx.branch_owners(flow.repo, ask_branch))):
                        assert ask_result is not None and isinstance(ask_result.branch_slug, str)
                        ask_branch_conflict = ask_result.branch_slug
                        failure = f"Flow branch {ask_branch!r} is already claimed by another active Flow"
                        state = JobState.FAILED
                    else:
                        try:
                            with tx.transaction() as followup_tx:
                                if delivery is None:
                                    assert ask_result is not None and isinstance(ask_result.title, str)
                                    assert isinstance(ask_branch, str)
                                    FlowStore(followup_tx).set_title(flow.id, current.id, ask_result.title.strip())
                                    target_branch = ask_branch
                                else:
                                    target_branch = delivery.branch
                                initial = JobStore(followup_tx).latest_initial(flow.required_attempt_id)
                                if initial is None or initial.state is not JobState.DONE:
                                    raise ValueError("Ask requires completed workspace initialization")
                                saved_issue = (current.payload or {}).get("issue_content")
                                AttemptService(followup_tx).enqueue_coding(
                                    flow, branch=target_branch, initial=initial,
                                    issue_content=saved_issue if isinstance(saved_issue, str) else None,
                                )
                        except (ValueError, AttemptTaskUnavailable) as error:
                            failure = f"Could not queue coding after Ask preparation: {error}"
                            state = JobState.FAILED
                if current.kind is JobKind.ASK and ask_branch_conflict is not None:
                    if (effects.ask_existing_delivery is None) != (delivery is None):
                        raise ResultPending("Flow delivery changed while verifying Ask result")
                    retries = int((current.payload or {}).get("branch_conflict_retries", 0))
                    if retries < MAX_ASK_BRANCH_RETRIES:
                        try:
                            with tx.transaction() as followup_tx:
                                AttemptService(followup_tx).retry_ask(
                                    flow, current, rejected_branch=ask_branch_conflict,
                                    branch_conflict_retries=retries + 1,
                                    source_job_id=current.id, source_key="ask_branch_retry",
                                )
                            ask_retried = (retries + 1, MAX_ASK_BRANCH_RETRIES)
                        except (ValueError, AttemptTaskUnavailable) as error:
                            failure = f"Could not retry Ask after branch conflict: {error}"
                self._commit(tx, flow, current, plan, None if ask_retried else failure, effects.remote)
        if failure or plan.error:
            current.last_error = failure or plan.error or "result failed"
            # Distinguish a rejected worker result from an execution or follow-up queue failure.
            rejected_result = not failure and (
                (plan.run is not None and plan.run.exit_code == 0)
                or (current.kind is JobKind.ASK and _ask_result(current) is not None)
            )
            baseline_failed = current.kind in {JobKind.INITIAL, JobKind.ASK} and effects.failure is not None
            if rejected_result or baseline_failed or ask_branch_conflict is not None:
                current.verify_last_error = current.last_error
            ResultStore(tx).skip_remaining(job_id, current.last_error)
        if state is JobState.FAILED and current.uses_workspace:
            ActivityStore(tx).append(flow.id, _coding_failure(
                current, tx.now(),
                branch_conflict=ask_branch if ask_branch_conflict else None,
                retrying=ask_retried,
            ))
        return state, None if retired else plan

    def _finished(self, job: Job, state: JobState, flow: Flow | None) -> None:
        if state in (JobState.DONE, JobState.FAILED):
            emit_hook(self.plugins, "on_job_finished", job=job, state=state, flow=flow)

    async def _review_destination(self, job: Job, plan: ResultPlan) -> merges.Destination | None:
        # Cancellation may have skipped PR creation while effects ran. Retired results
        # still need their final commit, even during an earlier lookup's backoff.
        with self.flows.locked(plan.flow_id) as context:
            flow = context.flow
            if not flow or not context.matches(attempt_id=plan.attempt_id):
                return None
            delivery = AttemptStore(context.database).get_delivery(flow.id)
            if flow.state in TERMINAL_STATES or flow.retires(job.kind, job.attempt_id, delivery):
                return None
        if job.verify_next_at and self.database.now() < job.verify_next_at:
            raise ResultPending(job.verify_last_error or "review lookup deferred")
        try:
            return await review_requests.destination(self.database, self.github, flow, job, plan)
        except GitHubError as error:
            if self._defer_read(job, PreparationReadFailure(error), prepared=True):
                raise ResultPending(str(error)) from error
            logger.warning("Cannot verify review destination for job {}", job.id)
            return None

    def _prepare(
        self, tx: Database, flow: Flow, job: Job, revision_error: str | None = None,
    ) -> ResultPlan:
        """Freeze state-dependent inputs once; later attempts use this same plan and effect order."""
        if job.result_payload is None or job.result_digest is None:
            raise ValueError("result application requires a persisted terminal and digest")
        message = decode_result_inbox(
            job.result_payload,
            job_id=job.id,
            assignment_token=job.assignment_token,
            result_digest=job.result_digest,
        ).terminal
        assert job.attempt_id is not None  # Flow result plans require an Attempt.
        attempt = AttemptStore(tx).get_attempt(job.attempt_id)
        base = ResultPlan(
            job_id=job.id,
            flow_id=flow.id,
            digest=job.result_digest,
            attempt_id=job.attempt_id,
            state=JobState.DONE,
        )
        if isinstance(message, MergeArchiveNotice):
            return merge_notice_plan(
                base, flow, job, message, activity=ActivityStore(tx),
                done_label=self.settings.done_label, in_review_label=self.settings.in_review_label,
            )
        if flow.state in TERMINAL_STATES or job.attempt_id != flow.current_attempt_id:
            return self._retired_plan(job, base.attempt_id)
        # Bind failed results to their review batch too, before handling the terminal kind.
        batch = ReviewStore(tx).batch_for_job(job) if job.continues_pr else None
        if batch is not None:
            base = base.model_copy(update={"batch_id": batch.id})
        delivery = attempt.delivery if attempt else None
        if flow.retires(job.kind, job.attempt_id, delivery):
            return self._retired_plan(job, base.attempt_id)
        if batch is not None and (batch.attempt_id != flow.current_attempt_id
                or batch.state not in {BatchState.READY, BatchState.PROCESSING}):
            return base.model_copy(update={"state": JobState.FAILED,
                "error": "review batch or attempt is no longer current"})
        if isinstance(message, Failed):
            if not isinstance(message.error, str):
                raise TypeError("unexpected failure payload")
            return failed_plan(base, message.error)
        assert isinstance(message, Succeeded)
        result = message.result
        if execution_result_kind(result) != job.execution_kind:
            raise ValueError("result kind does not match persisted job")
        if attempt is None:
            return failed_plan(base, "result has no current attempt")
        if isinstance(result, WorkspaceInitResult):
            return base
        if isinstance(result, AskResult):
            if not isinstance(result.output, PreparationOutput):
                raise TypeError("unexpected Ask output")
            if delivery is None and (
                not is_valid_flow_title(result.output.title) or not is_valid_branch_slug(result.output.branch_slug)
            ):
                return failed_plan(base, "invalid ask naming result")
            return base
        if isinstance(result, CodingResult) and result.output and result.output.finish:
            finish = result.output.finish
            if result.input_request != finish.message or result.delivery_receipt:
                return failed_plan(base, "finish conflicts with the coding receipt")
            recipients = (job.payload or {}).get("notification_targets", {})
            if job.coding_purpose != "code" and any(ref.startswith("flow:") for ref in recipients):
                return failed_plan(base, "read-only assignments cannot delegate")
            base = base.model_copy(update={
                "finish_summary": result.output.summary,
                "wait_for": finish.wait_for,
                "recipients": recipients,
            })
        if isinstance(result, CodingResult):
            if display := _display_body(result):
                base = base.model_copy(update={"display_body": display})
            reviewers = review_requests.reviewers(self.settings, delivery.review_recipients if delivery else None)
            if job.continues_pr:
                plan = revision_plan(
                    tx, base, flow, job, attempt, batch, result, revision_error,
                    in_review_label=self.settings.in_review_label, reviewers=reviewers,
                )
            else:
                plan = initial_plan(
                    base, flow, job, attempt, result, tool_calls=ToolCallStore(tx),
                    in_review_label=self.settings.in_review_label, reviewers=reviewers,
                )
            return review_requests.freeze(tx, job, plan, result.output.summary, self.settings) if result.output else plan
        raise TypeError(f"unsupported result: {type(result).__name__}")

    @staticmethod
    def _retired_plan(job: Job, attempt_id: int | None) -> ResultPlan:
        """A merge supersedes the result's domain intent, but not its immutable execution record."""
        if job.result_payload is None or job.result_digest is None:
            raise ValueError("retired result requires a persisted terminal and digest")
        message = decode_result_inbox(
            job.result_payload,
            job_id=job.id,
            assignment_token=job.assignment_token,
            result_digest=job.result_digest,
        ).terminal
        run = None
        state = JobState.DONE
        reason = "PR closed or merged; late result retained without applying coding/review changes"
        if isinstance(message, Failed):
            state, reason = JobState.FAILED, f"{reason}: {message.error}"
        elif isinstance(message, Succeeded):
            result = message.result
            if execution_result_kind(result) != job.execution_kind:
                raise ValueError("result kind does not match persisted job")
            if isinstance(result, CodingResult):
                run = RunUpdate(exit_code=result.exit_code)
                if result.exit_code != 0:
                    state = JobState.FAILED
        else:
            raise TypeError("persisted inbox message is not terminal")
        return ResultPlan(job_id=job.id, flow_id=job.required_flow_id, digest=job.result_digest,
                          attempt_id=attempt_id, state=state, error=reason, run=run)

    def _commit(
        self,
        tx: Database,
        flow: Flow,
        job: Job,
        plan: ResultPlan,
        failure: str | None,
        remote: merges.Destination | None = None,
    ) -> None:
        """Commit local consequences under the same connection as the final result marker."""
        attempts_tx = AttemptStore(tx)
        flows_tx = FlowStore(tx)
        delivery = attempts_tx.get_delivery(flow.id)
        retired = delivery is not None and delivery.supersedes(job.kind)
        if plan.run is not None and plan.attempt_id is not None:
            attempt = attempts_tx.get_attempt(plan.attempt_id)
            if attempt is None:
                raise ValueError("result attempt disappeared")
            if not retired:
                if plan.state is JobState.DONE and not failure:
                    attempt.awaiting_input = plan.input_request is not None
                if plan.pr_turn is not None:
                    assert plan.pr_turn.output is not None
                    attempt.last_revision_summary = plan.pr_turn.output.summary
                attempts_tx.update_attempt(attempt)
        if retired:
            return
        state = FlowState.BLOCKED if failure else plan.flow_state
        if state is FlowState.BLOCKED:
            flows_tx.transition(flow, FlowEvent.RESULT_FAILED)
        elif state is not None:
            raise ValueError(f"unsupported result Flow outcome: {state}")
        if failure or plan.state is JobState.FAILED:
            return
        batch_state = plan.batch_state
        current = None
        if plan.delivery is not None:
            current = attempts_tx.get_delivery(flow.id)
            if current is None or current.version != plan.delivery.version:
                raise ResultPending("delivery version changed before result commit")
            if plan.input_request is not None:
                if plan.wait_for:
                    WaitStore(tx).declare(flow, job.id, plan.wait_for)
                if plan.recipients:
                    if plan.attempt_id is None:
                        raise ValueError("notification missing source Attempt")
                    task = JobStore.frozen_coding(job)
                    origin = task.turn or task.notification_batch
                    notice = CodingNotice(
                        flow_id=plan.flow_id, attempt_id=plan.attempt_id,
                        reference=origin.request_id if origin else str(job.id),
                        message=plan.input_request, summary=plan.finish_summary or "", display_body=plan.display_body,
                    )
                    NotificationStore(tx).record(
                        event_type="coding_result", event_id=str(job.id),
                        payload=notice.model_dump(mode="json"), recipients=plan.recipients,
                    )
                current.state = plan.delivery.state
                current.head_sha = plan.delivery.head_sha
                current.version += 1
                attempts_tx.update_delivery(current)
                now = tx.now()
                ActivityStore(tx).append(flow.id, Observation(
                    key=job_key(job.id, "result"), source="workflow_result", kind="message",
                    attempt_id=job.attempt_id, author="Agent", title="待处理",
                    body=plan.display_body or (
                        f"{plan.input_request}\n\n{plan.finish_summary}" if plan.finish_summary else plan.input_request
                    ),
                    occurred_at=now, updated_at=now, metadata={
                        "job_id": job.id,
                        **({"delivery_version": current.version, "summary": plan.finish_summary,
                            "queued_input": JobStore(tx).has_queued_input(flow.required_attempt_id)}
                           if plan.finish_summary and current.state is DeliveryState.NONE else {}),
                    },
                ))
            elif plan.pr_turn is not None:
                if job.coding_purpose == "code":
                    current.head_sha = plan.pr_turn.commit_sha
                    current.base_branch = JobStore.frozen_coding(job).base_branch
                    current.version += 1
                    attempts_tx.update_delivery(current)
            else:
                self._commit_initial_delivery(tx, job, current, flow)
            flows_tx.transition(flow, FlowEvent.DELIVERY_APPLIED)
        if plan.batch_id is not None and batch_state is not None:
            consumed = plan.consumed
            addressed_by = None
            if plan.pr_turn is not None:
                records = ResultStore(tx).list_effects(plan.job_id)
                blocked = {(f.item_id, f.version) for r in records
                           if isinstance(r.payload, ThreadReplyEffect)
                           and r.receipt is not None and r.receipt.pending_reason
                           for f in r.payload.feedback_refs}
                consumed = [f for f in consumed if (f.item_id, f.version) not in blocked]
                if any(r.receipt is not None and r.receipt.pending_reason for r in records):
                    if job.coding_purpose == "answer":
                        consumed = []
                    batch_state = BatchState.WAITING
                assert plan.addressed_sha is not None
                addressed_by = (plan.addressed_sha, job.id)
            ReviewStore(tx).complete(plan.batch_id, batch_state, consumed, addressed_by=addressed_by)
        if current and plan.review_summary and batch_state != BatchState.WAITING and not ReviewStore(tx).pending(flow.id):
            review_requests.record(tx, flow, job, current, plan, remote)

    @staticmethod
    def _commit_initial_delivery(tx: Database, job: Job, current: FlowDelivery, flow: Flow) -> None:
        pull_request = unique_pull_request_receipt(ResultStore(tx).list_effects(job.id))
        current.state = DeliveryState.OPEN
        current.pr_number = pull_request.number
        current.url = f"https://github.com/{flow.repo}/pull/{pull_request.number}"
        current.version += 1
        AttemptStore(tx).update_delivery(current)

    def _after_commit(self, flow: Flow, job: Job, plan: ResultPlan, state: JobState) -> None:
        if self.wakeup and (plan.recipients or plan.review_summary) and state is JobState.DONE:
            self.wakeup.set()
        if state is not JobState.DONE or flow.state is FlowState.BLOCKED:
            return
        if flow.state is FlowState.ARCHIVED and job.kind is not JobKind.ARCHIVE:
            return
        if job.kind is JobKind.CODING and not job.continues_pr and plan.delivery is not None and plan.input_request is None:
            delivery = AttemptStore(self.database).get_delivery(flow.id)
            if delivery is None:
                raise ValueError(f"flow {flow.id} has no delivery")
            emit_hook(
                self.plugins,
                "on_pr_opened",
                flow=flow,
                pr_number=delivery.required_pr_number,
            )
