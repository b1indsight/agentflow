"""Control-plane use cases triggered by GitHub events and the admin CLI."""

from __future__ import annotations

from collections.abc import Callable
from functools import partial
from typing import Literal

from loguru import logger
from pluggy import PluginManager

from app.contracts.input_images import attach_refs
from app.contracts.protocol import RevisionTaskResult, Succeeded
from app.contracts.receipts import decode_result_inbox
from app.controler.workflow.archive import verify_archive, verify_merge_notice
from app.controler.workflow.initial import reopened_branch
from app.controler.workflow.lifecycle import close_delivery, record_merge
from app.controler.workflow.plans import coding_failure_status
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    WORKING_STATES,
    ArchiveReason,
    CodingBackend,
    DeliveryState,
    Flow,
    FlowState,
    Job,
    JobKind,
    JobState,
    WorkerView,
)
from app.github import PullRequestMerge
from app.persistence.activity import ActivityStore
from app.persistence.agent_inputs import AgentInputStore
from app.persistence.assignments import AssignmentStore
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.deliveries import DeliveryStore
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore
from app.persistence.reconciliation import ReconcileStore
from app.persistence.results import ResultStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore
from app.persistence.webhooks import WebhookStore
from app.persistence.workers import WorkerStore
from app.plugins import emit_hook, get_plugin_manager

type RetryFailureCode = Literal[
    "flow_not_found",
    "retry_stop_pending",
    "retry_delivery_closed",
    "retry_result_pending",
    "retry_flow_conflict",
    "retry_delivery_merged",
    "retry_execution_unsettled",
    "retry_archived",
]


class RetryRejected(ValueError):
    """Expected retry refusal; public clients consume the code, not the internal message."""

    def __init__(self, code: RetryFailureCode, message: str) -> None:
        super().__init__(message)
        self.code = code


class AgentTaskRejected(ValueError):
    """An Agent task cannot safely be appended to the Flow."""


class FlowReadOnly(Exception):
    def __init__(self) -> None:
        super().__init__("flow_read_only")


class ControlService:
    def __init__(
        self,
        plugins: PluginManager | None = None,
        jobs_available: Callable[[], None] | None = None,
        *,
        after_commit: list[Callable[[], None]] | None = None,
        database: Database,
    ) -> None:
        self.database = database
        self.deliveries = DeliveryStore(database)
        self.flows = FlowStore(database)
        self.jobs = JobStore(database)
        self.result_store = ResultStore(database)
        self.reviews = ReviewStore(database)
        self.stops = StopStore(database)
        self.webhook_store = WebhookStore(database)
        self.workers = WorkerStore(database)
        self.assignments = AssignmentStore(database)
        self._after_commit = after_commit
        self.plugins = plugins or get_plugin_manager()
        self._jobs_available = jobs_available or (lambda: None)

    def _fire(self, hook: str, **kwargs: object) -> None:
        if self._after_commit is not None:
            self._after_commit.append(partial(emit_hook, self.plugins, hook, **kwargs))
        else:
            emit_hook(self.plugins, hook, **kwargs)

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, task_content: str | None = None, images: list[str] | None = None,
        coding_agent: CodingBackend | None = None,
    ) -> Flow | None:
        """Atomically queue a task; only Issue identities deduplicate active Flows."""
        with self.database.transaction() as tx:
            flows_tx = self.flows.using(tx)
            jobs_tx = self.jobs.using(tx)
            tx.serialize_issue(repo, issue_number)
            if flows_tx.get_active_flow(repo, issue_number):
                logger.info("flow already active for {}#{}", repo, issue_number)
                return None
            if images:
                assert task_content is not None
                task_content = attach_refs(task_content, images)
            flow = flows_tx.create_flow(repo, issue_number, installation_id, task_content=task_content,
                                        coding_agent=coding_agent)
            if images:
                AgentInputStore(tx).save_images(flow.id, images)
            jobs_tx.enqueue_job(
                flow, JobKind.INITIAL,
                payload={"issue_number": issue_number} if issue_number is not None else {},
            )
        self._jobs_available()
        logger.info("flow {} created (queued) for {}", flow.id, repo)
        return flow

    def cancel(self, flow: Flow) -> None:
        """Request abandonment, retaining execution ownership until finalization settles."""
        self.finish(
            flow,
            reason=ArchiveReason.ABANDONED,
            summary="Explicitly abandoned",
            expected_attempt_id=flow.required_attempt_id,
        )

    def finish(
        self, flow: Flow, *, reason: ArchiveReason, summary: str, expected_attempt_id: int
    ) -> None:
        """End the selected Attempt; a conclusion without a PR can succeed independently."""
        with self.flows.locked(flow.id) as context:
            tx = context.database
            deliveries_tx = self.deliveries.using(tx)
            flows_tx = self.flows.using(tx)
            jobs_tx = self.jobs.using(tx)
            stops_tx = self.stops.using(tx)
            fresh = context.flow
            if fresh is not None and fresh.history_only:
                raise FlowReadOnly()
            if fresh is None or fresh.current_attempt_id != expected_attempt_id:
                raise ValueError("Flow execution is no longer current")
            if fresh.state is FlowState.ARCHIVED:
                return
            delivery = deliveries_tx.get_delivery(fresh.id)
            merged = delivery is not None and delivery.state is DeliveryState.MERGED
            if merged:
                assert delivery is not None
                record_merge(
                    fresh, delivery, PullRequestMerge.model_validate({
                        "number": delivery.pr_number, "merged": True,
                        "merged_at": delivery.merged_at, "merge_commit_sha": delivery.merge_commit_sha,
                    }), deliveries=deliveries_tx, flows=flows_tx, jobs=jobs_tx,
                    stops=stops_tx, assignments=self.assignments.using(tx), origin="finish",
                )
            else:
                if reason is ArchiveReason.SUCCEEDED:
                    if not summary.strip():
                        raise ValueError("successful completion requires a conclusion")
                    if delivery is not None and delivery.pr_number is not None:
                        raise ValueError("a delivered PR must be merged before successful completion")
                if fresh.archive_reason is not None:
                    return
                fresh.archive_reason = reason
                fresh.archive_summary = summary.strip() or None
                flows_tx.transition(fresh, FlowEvent.FINALIZATION_REQUESTED)
                stops_tx.request(fresh.id)
                self.assignments.using(tx).retire_queued_work(fresh.id)
                fresh = flows_tx.try_archive(fresh.id) or fresh
        if merged:
            self.notify_merge(fresh)
        else:
            self.notify_flow_state(fresh)
            self._jobs_available()
        logger.info("flow {} finalization requested", flow.id)

    def resume(self, flow: Flow, *, expected_attempt_id: int, coding_agent: CodingBackend | None = None) -> Flow:
        """Explicitly start a new Attempt; stale/repeated requests cannot revive old work."""
        with self.database.transaction() as tx:
            tx.serialize_issue(flow.repo, flow.issue_number)
            fresh = tx.lock_workflow(flow.id)
            flows = self.flows.using(tx)
            if fresh is not None and fresh.history_only:
                raise FlowReadOnly()
            if fresh is None or fresh.current_attempt_id != expected_attempt_id:
                raise ValueError("Flow execution is no longer current")
            active = flows.get_active_flow(fresh.repo, fresh.issue_number)
            if active is not None and active.id != fresh.id:
                raise ValueError(f"flow {active.id} is already active for this Issue")
            if (
                fresh.state is not FlowState.ARCHIVED
                or ActivityStore(tx).archived(fresh.id, expected_attempt_id) is None
            ):
                raise ValueError("only an archived Flow can be resumed")
            binding = self.flows.using(tx).get_flow_execution(fresh.id)
            if binding is not None and binding.released_at is None:
                raise ValueError("archived execution is not released")
            ConsoleSyncStore(tx).reset_attempt(fresh.id)
            ReconcileStore(tx).reset_attempt(fresh.id)
            resumed = flows.transition(fresh, FlowEvent.ATTEMPT_STARTED, coding_agent=coding_agent)
            deliveries = self.deliveries.using(tx)
            delivery = deliveries.get_attempt_delivery(expected_attempt_id)
            if delivery is not None:
                stem = delivery.branch.removesuffix(f"-attempt-{expected_attempt_id}")
                deliveries.get_or_create_delivery(
                    resumed.required_attempt_id, reopened_branch(stem, resumed.required_attempt_id),
                )
            flows.select_owner(resumed)
            self.jobs.using(tx).enqueue_job(
                resumed, JobKind.INITIAL,
                payload={"issue_number": resumed.issue_number}
                if resumed.issue_number is not None else {},
            )
        self._jobs_available()
        return resumed

    def on_closed(self, flow: Flow, delivery_id: str, payload: dict) -> None:
        """An authenticated unmerged close retires current work in the event transaction."""
        with self.flows.locked(flow.id) as context:
            tx, fresh = context.database, context.flow
            deliveries = self.deliveries.using(tx)
            delivery = deliveries.get_delivery(flow.id)
            remote = payload.get("pull_request") or {}
            if (
                fresh is None
                or fresh.history_only
                or fresh.current_attempt_id != flow.current_attempt_id
                or delivery is None
                or delivery.pr_number != remote.get("number")
                or fresh.installation_id is None
                or (payload.get("installation") or {}).get("id") != fresh.installation_id
                or (payload.get("repository") or {}).get("full_name") != fresh.repo
                or payload.get("action") != "closed"
                or remote.get("merged") is not False
            ):
                return
            if not self.webhook_store.using(tx).record_event(
                delivery_id, "pull_request", flow.id, payload
            ):
                return
            fresh = close_delivery(
                fresh,
                delivery,
                deliveries=deliveries,
                flows=self.flows.using(tx),
                stops=self.stops.using(tx),
                assignments=self.assignments.using(tx),
            )
        self.notify_flow_state(fresh)
        self._jobs_available()

    def on_merged(self, flow: Flow, delivery_id: str, payload: dict) -> None:
        """Commit the webhook reservation, merge fact and retirement of old work together."""
        merge = PullRequestMerge.model_validate(payload["pull_request"])
        with self.flows.locked(flow.id) as context:
            tx = context.database
            deliveries_tx = self.deliveries.using(tx)
            flows_tx = self.flows.using(tx)
            jobs_tx = self.jobs.using(tx)
            webhook_store_tx = self.webhook_store.using(tx)
            fresh = context.flow
            if (
                fresh is None
                or fresh.history_only
                or payload.get("action") != "closed"
                or (payload.get("repository") or {}).get("full_name") != fresh.repo
                or fresh.installation_id is None
                or (payload.get("installation") or {}).get("id") != fresh.installation_id
            ):
                logger.warning("merge identity does not match flow {}", flow.id)
                return
            delivery = deliveries_tx.delivery_by_pr(fresh.repo, merge.number)
            if delivery is None or delivery.flow_id != fresh.id:
                return
            if not webhook_store_tx.record_event(delivery_id, "pull_request", fresh.id, payload):
                return
            first_merge = record_merge(
                fresh,
                delivery,
                merge,
                deliveries=deliveries_tx,
                flows=flows_tx,
                jobs=jobs_tx,
                stops=self.stops.using(tx),
                assignments=self.assignments.using(tx),
                origin="webhook",
            )
        if first_merge:
            self.notify_merge(fresh)

    def notify_merge(self, flow: Flow) -> None:
        """Notify plugins and workers only after merge facts and archive work have committed."""
        self.notify_flow_state(flow)
        self._fire("on_merged", flow=flow)
        if flow.state is FlowState.ARCHIVED:
            self._fire("on_archived", flow=flow)
        self._jobs_available()

    def append_agent_task(self, flow_id: int, instruction: str, request_id: str, images: list[str] | None = None) -> None:
        """Accept messages independently of whether this Attempt can dispatch work now."""
        with self.flows.locked(flow_id) as context:
            tx, fresh = context.database, context.flow
            if fresh is None:
                raise AgentTaskRejected("flow_not_found")
            if fresh.history_only:
                raise FlowReadOnly()
            inputs = AgentInputStore(tx)
            if images:
                instruction = attach_refs(instruction, images)
            previous = inputs.previous(flow_id, request_id)
            if previous is not None:
                if previous != instruction:
                    raise AgentTaskRejected("agent_task_request_conflict")
                return
            if fresh.state is FlowState.ARCHIVED:
                raise AgentTaskRejected("agent_task_unavailable")
            if images:
                inputs.save_images(flow_id, images)
                if inputs.image_budget_exceeded(flow_id):
                    raise AgentTaskRejected("image_budget_exceeded")
            inputs.record(fresh, request_id, instruction)
            queued = self._queue_agent_inputs(tx, fresh, request_id)
        if queued:
            self._jobs_available()

    def dispatch_pending_inputs(self) -> None:
        """Recover queued messages after a busy execution settles or the controller restarts."""
        for flow_id in AgentInputStore(self.database).ready_flows():
            with self.flows.locked(flow_id) as context:
                queued = context.flow and self._queue_agent_inputs(context.database, context.flow)
            if queued:
                self._jobs_available()

    def _queue_agent_inputs(self, tx: Database, flow: Flow, request_id: str | None = None) -> bool:
        if flow.archive_reason or flow.state not in {FlowState.REVIEW, FlowState.BLOCKED}:
            return False
        jobs, reviews = self.jobs.using(tx), self.reviews.using(tx)
        delivery = self.deliveries.using(tx).get_delivery(flow.id)
        execution = self.flows.using(tx).get_flow_execution(flow.id)
        if (flow.installation_id is None or not delivery
                or delivery.state not in {DeliveryState.OPEN, DeliveryState.WAITING} or not execution or execution.released_at
                or self.stops.using(tx).has_pending(flow.id) or jobs.reopen_blocked(flow.id)
                or any(job.attempt_id == flow.current_attempt_id and job.state in {JobState.QUEUED, JobState.RUNNING}
                       for job in jobs.list_jobs(flow.id))):
            return False
        failed = jobs.latest_failed_job(flow.id) if flow.state is FlowState.BLOCKED else None
        if flow.state is FlowState.BLOCKED and (not failed or failed.kind is not JobKind.REVISION
                                                 or (failed.payload or {}).get("purpose") == "answer"):
            return False
        if not failed and reviews.has_active_batch(flow.id):
            return False
        notes = AgentInputStore(tx).take(flow)
        if not notes:
            return False
        if failed:
            self.flows.using(tx).transition(flow, FlowEvent.RETRY_REQUESTED)
            self._retry_revision(tx, flow, failed, notes)
        elif delivery.state is DeliveryState.WAITING:
            jobs.enqueue_job(flow, JobKind.INITIAL, {"owner_messages": notes, "agent_task_request_id": request_id})
        else:
            batch = reviews.create_batch(flow, trigger="strong", feedback=[])
            job = jobs.enqueue_job(flow, JobKind.REVISION, {
                "batch_id": batch.id, "instruction": "\n\n".join(notes),
                "purpose": "revise", "agent_task_request_id": request_id, "owner_messages": notes,
            })
            reviews.advance(batch.id, job)
        return True

    def _retry_revision(self, tx: Database, flow: Flow, failed: Job, notes: list[str]) -> None:
        payload = dict(failed.payload or {})
        if payload.get("purpose", "revise") == "revise":
            payload.pop("revision", None)  # Freeze a fresh retry assignment; keep the original receipt intact.
            status = "上次修订未完成，请从当前工作区继续。"
            uncalled = failed.dispatch_authorized_at is None and failed.started_at is None
            if failed.result_payload is not None and failed.result_digest is not None:
                terminal = decode_result_inbox(failed.result_payload, job_id=failed.id,
                                               assignment_token=failed.assignment_token,
                                               result_digest=failed.result_digest).terminal
                if isinstance(terminal, Succeeded) and isinstance(terminal.result, RevisionTaskResult):
                    result = terminal.result
                    if result.exit_code:
                        status = coding_failure_status(result)
                    uncalled = not result.invocations and not result.last_message
            if uncalled:
                # A preflight failure never delivered these instructions to the conversation.
                prior = payload.get("owner_messages")
                if prior is None and (payload.get("agent_task_request_id") or payload.get("console_request_id")):
                    prior = [payload["instruction"]]
                notes = [*(prior or []), *notes]
            payload.update(retry_status=status, instruction="\n\n".join(notes), owner_messages=notes)
        job = self.jobs.using(tx).enqueue_job(flow, JobKind.REVISION, payload)
        self.reviews.using(tx).retry(failed, job)

    def retry(self, flow: Flow) -> bool:
        """Requeue eligible work, returning False when an active Flow needs no retry."""
        with self.database.transaction() as tx:
            deliveries_tx = self.deliveries.using(tx)
            flows_tx = self.flows.using(tx)
            jobs_tx = self.jobs.using(tx)
            result_store_tx = self.result_store.using(tx)
            stops_tx = self.stops.using(tx)
            assignments_tx = self.assignments.using(tx)
            tx.serialize_issue(flow.repo, flow.issue_number)
            fresh = tx.lock_workflow(flow.id)
            if fresh is None:
                raise RetryRejected("flow_not_found", f"flow {flow.id} disappeared")
            if fresh.history_only:
                raise FlowReadOnly()
            if fresh.state is FlowState.ARCHIVED:
                notices = [result_store_tx.get_plan(job.id) for job in jobs_tx.list_jobs(fresh.id)
                           if job.attempt_id == fresh.current_attempt_id
                           and job.result_applied_at is None and job.assigned_worker_id is None
                           and job.kind is JobKind.ARCHIVE]
                plan = next((item for item in notices
                             if item is not None and item.archive_notice is not None), None)
                if plan is None or plan.archive_notice is None:
                    raise RetryRejected("retry_archived", "use explicit resume for an archived Flow")
                job = tx.lock_job(plan.job_id)
                assert job is not None
                verify_merge_notice(fresh, job, plan.archive_notice, activity=ActivityStore(tx))
                if result_store_tx.retry_failed_effects(job.id):
                    return True
                raise RetryRejected("retry_result_pending", "archive notification is awaiting reconciliation")
            delivery = deliveries_tx.get_delivery(fresh.id)
            if (stops_tx.has_pending(fresh.id)
                    and (delivery is None or delivery.state is not DeliveryState.MERGED)):
                raise RetryRejected(
                    "retry_stop_pending",
                    "cancellation is awaiting confirmed stop or pending result reconciliation",
                )
            if (
                delivery is not None
                and delivery.state is DeliveryState.CLOSED
                and fresh.archive_reason is None
            ):
                raise RetryRejected(
                    "retry_delivery_closed",
                    "PR is closed or paused; reopen and reconcile its baseline before retry",
                )
            if delivery is not None and delivery.state is DeliveryState.MERGED:
                record_merge(
                    fresh, delivery, PullRequestMerge.model_validate({
                        "number": delivery.pr_number, "merged": True,
                        "merged_at": delivery.merged_at,
                        "merge_commit_sha": delivery.merge_commit_sha,
                    }), deliveries=deliveries_tx, flows=flows_tx, jobs=jobs_tx,
                    stops=stops_tx, assignments=assignments_tx, origin="retry",
                )
            elif jobs_tx.has_pending_result(flow.id):
                if not self._retry_delivery_effects(
                    fresh,
                    database=tx,
                    deliveries=deliveries_tx,
                    flows=flows_tx,
                    jobs=jobs_tx,
                    result_store=result_store_tx,
                ):
                    raise RetryRejected(
                        "retry_result_pending",
                        "Flow has a pending result; reconcile its effects before retry",
                    )
            else:
                active = flows_tx.get_active_flow(fresh.repo, fresh.issue_number)
                if active is not None and active.id != fresh.id:
                    raise RetryRejected(
                        "retry_flow_conflict",
                        f"flow {active.id} is already active for {fresh.repo}#{fresh.issue_number}",
                    )
                if fresh.state in WORKING_STATES or fresh.state is FlowState.FINALIZING:
                    return False
                if any(job.attempt_id == fresh.current_attempt_id and job.state is JobState.RUNNING
                       for job in jobs_tx.list_jobs(fresh.id)):
                    raise RetryRejected(
                        "retry_execution_unsettled", "original executor is not settled"
                    )
                if fresh.archive_reason is not None:
                    flows_tx.transition(fresh, FlowEvent.RETRY_REQUESTED)
                    fresh = flows_tx.try_archive(fresh.id) or fresh
                else:
                    # Recovery may have failed the Flow before its queued work was swept.
                    assignments_tx.retire_queued_work(fresh.id)
                    failed_job = jobs_tx.latest_failed_job(fresh.id)
                    kind = failed_job.kind if failed_job is not None else JobKind.INITIAL
                    delivery = deliveries_tx.get_delivery(fresh.id)
                    if delivery is not None and delivery.supersedes(kind):
                        raise RetryRejected(
                            "retry_delivery_merged", "a merged PR cannot retry coding or review jobs"
                        )
                    flows_tx.transition(fresh, FlowEvent.RETRY_REQUESTED)
                    if failed_job is not None and kind is JobKind.REVISION:
                        notes = (AgentInputStore(tx).take(fresh)
                                 if (failed_job.payload or {}).get("purpose") != "answer" else [])
                        self._retry_revision(tx, fresh, failed_job, notes)
                    else:
                        jobs_tx.enqueue_job(fresh, kind, payload=failed_job.payload if failed_job else (
                            {"issue_number": fresh.issue_number} if fresh.issue_number is not None else {}))
        if fresh.state is FlowState.ARCHIVED and delivery is not None and delivery.state is DeliveryState.MERGED:
            self.notify_merge(fresh)
        else:
            self.notify_flow_state(fresh)
            self._jobs_available()
        return True

    @staticmethod
    def _retry_delivery_effects(
        flow: Flow,
        *,
        database: Database,
        deliveries: DeliveryStore,
        flows: FlowStore,
        jobs: JobStore,
        result_store: ResultStore,
    ) -> bool:
        """Validate verified delivery or cleanup before rearming its failed GitHub effects."""
        plan = result_store.get_pending_plan(flow.id)
        if (
            plan is None
            or (plan.revision is None and plan.archive is None)
            or plan.state is not JobState.DONE
            or plan.attempt_id != flow.current_attempt_id
        ):
            return False
        if plan.archive is not None:
            job = database.lock_job(plan.job_id)
            if job is None:
                return False
            try:
                verify_archive(
                    flow, job, plan.archive, deliveries=deliveries, flows=flows, jobs=jobs
                )
            except ValueError:
                return False
        return result_store.retry_failed_effects(plan.job_id)

    def notify_jobs(self) -> None:
        self._jobs_available()

    def notify_flow_state(self, flow: Flow) -> None:
        self._fire("on_flow_state", flow=flow)

    def list_workers(self) -> list[WorkerView]:
        views: list[WorkerView] = []
        for worker in self.workers.list_workers():
            executions = self.flows.get_worker_executions(worker.worker_id)
            workspaces = self.workers.list_workspaces(worker.worker_id)
            views.append(
                WorkerView(
                    worker_id=worker.worker_id,
                    draining=worker.draining,
                    status=worker.status,
                    workspaces=workspaces,
                    executions=executions,
                    last_seen_at=worker.last_seen_at,
                    last_error=worker.last_error,
                    connection_epoch=worker.connection_epoch,
                    last_disconnect_reason=worker.last_disconnect_reason,
                )
            )
        return views
