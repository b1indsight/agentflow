"""Control-plane use cases triggered by GitHub events and the admin CLI."""

from __future__ import annotations

from collections.abc import Callable
from functools import partial
from typing import Literal
from uuid import uuid4

from loguru import logger
from pluggy import PluginManager

from app.contracts.console import ArchiveBatch, ArchivePreview, ArchiveResult
from app.contracts.input_images import attach_refs
from app.contracts.protocol.execution import CodingResult, CodingTask, Succeeded
from app.contracts.receipts import decode_result_inbox
from app.contracts.turn import NotificationBatch, NotificationMember, TurnContext
from app.contracts.turn_content import coding_failure_status
from app.controler.workflow.archive import verify_merge_notice
from app.controler.workflow.archive_tree import plan_archive_tree
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.creation import FlowService
from app.controler.workflow.lifecycle import close_delivery, finalize_flow, record_merge
from app.domain.branches import reopened_branch
from app.domain.flow_policy import FlowEvent
from app.domain.models import (
    WORKING_STATES,
    ArchiveReason,
    CodingBackend,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowState,
    Job,
    JobKind,
    JobState,
    WorkerView,
)
from app.github import PullRequestMerge
from app.persistence.activity import ActivityStore, AgentInputStore
from app.persistence.assignments import AssignmentStore
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore
from app.persistence.notifications import NotificationStore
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
        *,
        after_commit: list[Callable[[], None]] | None = None,
        database: Database,
    ) -> None:
        self.database = database
        self.flow_service = FlowService(database)
        self.flows = FlowStore(database)
        self.jobs = JobStore(database)
        self.workers = WorkerStore(database)
        self._after_commit = after_commit
        self.plugins = plugins or get_plugin_manager()

    def _fire(self, hook: str, **kwargs: object) -> None:
        if self._after_commit is not None:
            self._after_commit.append(partial(emit_hook, self.plugins, hook, **kwargs))
        else:
            emit_hook(self.plugins, hook, **kwargs)

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, base_branch: str | None = None,
        task_content: str | None = None, images: list[str] | None = None,
        coding_agent: CodingBackend | None = None, coding_model: str | None = None,
    ) -> Flow | None:
        """Atomically queue a task; only Issue identities deduplicate active Flows."""
        return self.flow_service.create_flow(
            repo, issue_number, installation_id, base_branch=base_branch,
            task_content=task_content, images=images, coding_agent=coding_agent, coding_model=coding_model,
        )

    def cancel(self, flow: Flow) -> None:
        """Request abandonment, retaining execution ownership until finalization settles."""
        self.finish(
            flow,
            reason=ArchiveReason.ABANDONED,
            summary="Explicitly abandoned",
            expected_attempt_id=flow.required_attempt_id,
        )

    @staticmethod
    def _finish_target(flow: Flow | None, expected_attempt_id: int) -> Flow | None:
        if flow is not None and flow.history_only:
            raise FlowReadOnly()
        if flow is None or flow.current_attempt_id != expected_attempt_id:
            raise ValueError("Flow execution is no longer current")
        return None if flow.state is FlowState.ARCHIVED else flow

    def finish(
        self, flow: Flow, *, reason: ArchiveReason, summary: str, expected_attempt_id: int
    ) -> None:
        """End the selected Attempt; a conclusion without a PR can succeed independently."""
        cancelled: list[Flow] = []
        with self.database.transaction() as tx:
            if reason is ArchiveReason.ABANDONED:
                # Replayed commands need no graph lock. Revalidate live targets under row locks below.
                flows = FlowStore(tx)
                root = self._finish_target(flows.get_cancellation_root(flow.id), expected_attempt_id)
                if root is None:
                    return
                scope = flows.lock_cancellation_scope(root)
                fresh = scope.pop(flow.id, None)
            else:
                scope = {}
                fresh = tx.lock_workflow(flow.id)
            fresh = self._finish_target(fresh, expected_attempt_id)
            if fresh is None:
                return
            delivery = AttemptStore(tx).get_delivery(fresh.id)
            merged = delivery is not None and delivery.state is DeliveryState.MERGED
            finished = self._finish_locked(tx, fresh, delivery, reason, summary)
            if finished is None:
                return
            fresh = finished
            if not merged:
                affected = {fresh.id, *scope}
                for child in scope.values():
                    sources = sorted(affected.intersection(child.depends_on))
                    cancelled.append(finalize_flow(tx, child, reason, summary=self._cause(fresh, sources)))
        if merged:
            self.notify_merge(fresh)
        else:
            self.notify_flow_state(fresh)
            for child in cancelled:
                self.notify_flow_state(child)
        logger.info("flow {} finalization requested", flow.id)

    @staticmethod
    def _finish_locked(tx: Database, flow: Flow, delivery: FlowDelivery | None,
                       reason: ArchiveReason, summary: str) -> Flow | None:
        """Apply one conclusion under the workflow lock, giving verified merges priority."""
        if delivery is not None and delivery.state is DeliveryState.MERGED:
            record_merge(
                tx, flow, delivery, PullRequestMerge.model_validate({
                    "number": delivery.pr_number, "merged": True,
                    "merged_at": delivery.merged_at, "merge_commit_sha": delivery.merge_commit_sha,
                }), origin="finish",
            )
            return flow
        if reason is ArchiveReason.SUCCEEDED:
            if JobStore(tx).awaiting_start(flow):
                raise ValueError("cannot finish before start dependencies are satisfied")
            if not summary.strip():
                raise ValueError("successful completion requires a conclusion")
            if delivery is not None and delivery.pr_number is not None:
                raise ValueError("a delivered PR must be merged before successful completion")
        if flow.archive_reason is not None:
            return None
        return finalize_flow(tx, flow, reason, summary=summary.strip() or None)

    @staticmethod
    def _cause(root: Flow, sources: list[int]) -> str:
        dependencies = ", ".join(f"#{key}" for key in sources)
        cause = f"Cancelled due to dependencies {dependencies}" if sources else "Archived with descendants"
        return f"{cause} (root #{root.id}, attempt {root.required_attempt_id})."

    def preview_archive_tree(self, flow_id: int, expected_attempt_id: int) -> ArchivePreview:
        with self.database.transaction() as tx:
            root = self._finish_target(FlowStore(tx).get_flow(flow_id), expected_attempt_id)
            if root is None:
                raise ValueError("Already archived")
            return plan_archive_tree(tx, root).preview

    def archive_tree(self, flow_id: int, expected_attempt_id: int, scope: str) -> ArchiveBatch:
        changed: list[Flow] = []
        with self.database.transaction() as tx:
            root = self._finish_target(FlowStore(tx).get_cancellation_root(flow_id), expected_attempt_id)
            if root is None:
                raise ValueError("Already archived")
            tx.lock_start_graph(root.repo, root.installation_id, exclusive=True)
            candidate = plan_archive_tree(tx, root)
            if scope != candidate.preview.scope:
                raise ValueError("Archive scope changed")
            locked = tx.lock_workflows(list(candidate.lock_ids))
            # A creator without dependencies can append a child before its row lock is acquired.
            plan = plan_archive_tree(tx, root)
            if scope != plan.preview.scope or not plan.lock_ids <= locked.keys():
                raise ValueError("Archive scope changed")
            if not any("descendant" in item.reasons for item in plan.preview.targets):
                raise ValueError("No active descendants")
            for item in plan.preview.targets:
                result = self._finish_locked(
                    tx, plan.rows[item.flow_id], plan.deliveries.get(item.flow_id),
                    ArchiveReason.ABANDONED, self._cause(root, item.sources),
                )
                if result is None:
                    raise ValueError("Target already settling")
                changed.append(result)
        for flow in changed:
            if flow.archive_reason is ArchiveReason.SUCCEEDED:
                self.notify_merge(flow)
            else:
                self.notify_flow_state(flow)
        return ArchiveBatch(results=[
            ArchiveResult(flow_id=f.id, attempt_id=f.required_attempt_id, lifecycle=f.state,
                          archive_reason=f.archive_reason) for f in changed
        ])

    def resume(self, flow: Flow, *, expected_attempt_id: int, coding_agent: CodingBackend | None = None) -> Flow:
        """Explicitly start a new Attempt; stale/repeated requests cannot revive old work."""
        with self.database.transaction() as tx:
            if flow.depends_on:
                tx.lock_start_graph(flow.repo, flow.installation_id, exclusive=False)
            tx.serialize_issue(flow.repo, flow.issue_number)
            fresh = tx.lock_workflow(flow.id)
            flows = FlowStore(tx)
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
            binding = flows.get_flow_execution(fresh.id)
            if binding is not None and binding.released_at is None:
                raise ValueError("archived execution is not released")
            flows.require_flow_capacity()
            ConsoleSyncStore(tx).reset_attempt(fresh.id)
            ReconcileStore(tx).reset_attempt(fresh.id)
            resumed = AttemptService(tx).create_attempt(fresh, coding_agent=coding_agent)
            attempts = AttemptStore(tx)
            delivery = attempts.get_current_attempt(fresh).delivery
            if delivery is not None:
                stem = delivery.branch.removesuffix(f"-attempt-{expected_attempt_id}")
                attempts.bind_delivery(
                    resumed.required_attempt_id, reopened_branch(stem, resumed.required_attempt_id),
                )
        return resumed

    def on_closed(self, flow: Flow, delivery_id: str, payload: dict) -> None:
        """An authenticated unmerged close retires current work in the event transaction."""
        with self.flows.locked(flow.id) as context:
            tx, fresh = context.database, context.flow
            delivery = AttemptStore(tx).get_delivery(flow.id)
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
            if not WebhookStore(tx).record_event(
                delivery_id, "pull_request", flow.id, payload
            ):
                return
            fresh = close_delivery(tx, fresh, delivery)
        self.notify_flow_state(fresh)

    def on_merged(self, flow: Flow, delivery_id: str, payload: dict) -> None:
        """Commit the webhook reservation, merge fact and retirement of old work together."""
        merge = PullRequestMerge.model_validate(payload["pull_request"])
        with self.flows.locked(flow.id) as context:
            tx = context.database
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
            delivery = AttemptStore(tx).get_delivery_by_pr(fresh.repo, merge.number)
            if delivery is None or delivery.flow_id != fresh.id:
                return
            if not WebhookStore(tx).record_event(delivery_id, "pull_request", fresh.id, payload):
                return
            first_merge = record_merge(tx, fresh, delivery, merge, origin="webhook")
        if first_merge:
            self.notify_merge(fresh)

    def notify_merge(self, flow: Flow) -> None:
        """Notify plugins only after merge facts and archive work have committed."""
        self.notify_flow_state(flow)
        self._fire("on_merged", flow=flow)
        if flow.state is FlowState.ARCHIVED:
            self._fire("on_archived", flow=flow)

    def append_agent_task(
        self, flow_id: int, instruction: str, request_id: str, images: list[str] | None = None,
        *, turn: TurnContext | None = None,
    ) -> None:
        """Accept messages independently of whether this Attempt can dispatch work now."""
        if turn and turn.request_id != request_id:
            raise AgentTaskRejected("agent_task_request_conflict")
        with self.flows.locked(flow_id) as context:
            tx, fresh = context.database, context.flow
            if fresh is None:
                raise AgentTaskRejected("flow_not_found")
            self.enqueue_locked_input(tx, fresh, instruction, request_id, turn, images)

    def enqueue_locked_input(
        self, tx: Database, fresh: Flow, instruction: str, request_id: str, turn: TurnContext | None,
        images: list[str] | None = None, *, notification: NotificationMember | None = None,
    ) -> None:
        """Append to the common instruction queue with the target workflow already locked."""
        flow_id = fresh.id
        if fresh.history_only:
            raise FlowReadOnly()
        inputs = AgentInputStore(tx)
        if images:
            instruction = attach_refs(instruction, images)
        previous = inputs.previous(flow_id, request_id)
        if previous is not None:
            body, original_turn = previous
            if body != instruction or (original_turn is not None and original_turn != turn):
                raise AgentTaskRejected("agent_task_request_conflict")
            return
        if fresh.archive_reason or fresh.state is FlowState.ARCHIVED:
            raise AgentTaskRejected("agent_task_unavailable")
        if images:
            inputs.save_images(flow_id, images)
            if inputs.image_budget_exceeded(flow_id):
                raise AgentTaskRejected("image_budget_exceeded")
        inputs.record(fresh, request_id, instruction, turn)
        if notification:
            JobStore(tx).enqueue_notification(fresh, notification)
            return
        JobStore(tx).enqueue_job(fresh, JobKind.CODING, {
            **({"turn": turn.model_dump(mode="json")} if turn else {}),
            "awaiting_turn": True, "agent_task_request_id": request_id, "instruction": instruction,
        })
        self._activate_web_turn(tx, fresh)

    def dispatch_pending_inputs(self) -> None:
        """Activate the oldest eligible input per Flow."""
        for flow_id in self.jobs.pending_turn_flows():
            with self.flows.locked(flow_id) as context:
                if context.flow is not None:
                    self._activate_web_turn(context.database, context.flow)

    def _activate_web_turn(self, tx: Database, flow: Flow) -> None:
        if flow.history_only or flow.archive_reason or flow.state not in {FlowState.REVIEW, FlowState.BLOCKED}:
            return
        jobs, reviews = JobStore(tx), ReviewStore(tx)
        attempts, flows = AttemptStore(tx), FlowStore(tx)
        attempt = attempts.get_current_attempt(flow)
        delivery = attempt.delivery
        execution = flows.get_flow_execution(flow.id)
        if (flow.installation_id is None or not delivery
                or (delivery.state is not DeliveryState.OPEN
                    and not (delivery.state is DeliveryState.NONE
                             and (attempt.awaiting_input
                                  or (flow.state is FlowState.BLOCKED and attempt.codex_session_id is not None))))
                or not execution or execution.released_at
                or StopStore(tx).has_pending(flow.id) or jobs.reopen_blocked(flow.id)
                or jobs.has_active_job(flow.id)):
            return
        failed = jobs.latest_failed_job(flow.id) if flow.state is FlowState.BLOCKED else None
        if flow.state is FlowState.BLOCKED and (not failed or failed.kind is not JobKind.CODING):
            return
        if not failed and reviews.has_active_batch(flow.id):
            return
        job = jobs.next_pending_turn(attempt.id, owner_only=failed is not None)
        if job is None:
            return
        payload = dict(job.payload or {})
        del payload["awaiting_turn"]
        if payload.pop("notification", False):
            members = [NotificationMember.model_validate(m) for m in payload.pop("notification_members", [])]
            payload.pop("activate_after", None)
            requests = [member.turn.request_id for member in members]
            if len(members) > 1:
                batch_context = NotificationBatch(request_id=str(uuid4()), members=members)
                payload["notification_batch"] = batch_context.model_dump(mode="json")
            elif members:
                payload["turn"] = members[0].turn.model_dump(mode="json")
            NotificationStore(tx).activated(requests or [payload["agent_task_request_id"]])
        paused = jobs.lifecycle_job(flow.id) if attempt.awaiting_input else None
        prior = reviews.batch_for_job(paused) if paused else None
        if paused and prior:
            batch = reviews.create_batch(flow, trigger=prior.trigger, feedback=prior.feedback)
            if prior.context:
                reviews.freeze_context(batch, prior.context.model_copy(update={"batch_id": batch.id}))
            # The session already received the paused instruction and any images it referenced.
            payload.update(pr_number=delivery.required_pr_number, purpose=paused.coding_purpose)
            reviews.advance(batch.id, job)
        elif delivery.pr_number is None:
            text = payload["instruction"]
            task = AttemptService.prepare_coding(flow, attempt, task_content=text, turn=payload.get("turn"),
                                                 notification_batch=payload.get("notification_batch"),
                                                 images=AgentInputStore(tx).images_for(flow.id, text))
            payload["coding"] = task.model_dump(mode="json")
        else:
            payload["pr_number"] = delivery.pr_number
        if attempt.awaiting_input:
            attempt.awaiting_input = False
            attempts.update_attempt(attempt)
        if failed:
            flows.transition(flow, FlowEvent.RETRY_REQUESTED)
        jobs.activate_turn(flow, job, payload)

    def _retry_pr_turn(self, tx: Database, flow: Flow, failed: Job) -> None:
        payload = dict(failed.payload or {})
        if failed.coding_purpose == "code":
            frozen = payload.pop("coding", None)
            if frozen and (failed.dispatch_authorized_at or failed.started_at):
                if "retry_context" not in payload:
                    payload["retry_context"] = CodingTask.model_validate(frozen).task_content
                payload.pop("instruction", None)
                status = "Previous turn did not finish."
                if failed.result_payload is not None and failed.result_digest is not None:
                    terminal = decode_result_inbox(
                        failed.result_payload, job_id=failed.id,
                        assignment_token=failed.assignment_token, result_digest=failed.result_digest,
                    ).terminal
                    if (isinstance(terminal, Succeeded) and isinstance(terminal.result, CodingResult)
                            and terminal.result.exit_code):
                        status = coding_failure_status(terminal.result)
                payload["retry_status"] = status
        job = JobStore(tx).enqueue_job(flow, JobKind.CODING, payload)
        ReviewStore(tx).retry(failed, job)

    def retry(self, flow: Flow) -> bool:
        """Requeue eligible work, returning False when an active Flow needs no retry."""
        with self.database.transaction() as tx:
            attempts_tx = AttemptStore(tx)
            flows_tx = FlowStore(tx)
            jobs_tx = JobStore(tx)
            result_store_tx = ResultStore(tx)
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
            if jobs_tx.awaiting_start(fresh):
                return False
            delivery = attempts_tx.get_delivery(fresh.id)
            if (StopStore(tx).has_pending(fresh.id)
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
                    tx, fresh, delivery, PullRequestMerge.model_validate({
                        "number": delivery.pr_number, "merged": True,
                        "merged_at": delivery.merged_at,
                        "merge_commit_sha": delivery.merge_commit_sha,
                    }), origin="retry",
                )
            elif jobs_tx.has_pending_result(flow.id):
                if not self._retry_delivery_effects(tx, fresh):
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
                    AssignmentStore(tx).retire_queued_work(fresh.id, keep_pending_turns=True)
                    failed_job = jobs_tx.latest_failed_job(fresh.id)
                    kind = failed_job.kind if failed_job is not None else JobKind.INITIAL
                    delivery = attempts_tx.get_delivery(fresh.id)
                    if delivery is not None and delivery.supersedes(kind):
                        raise RetryRejected(
                            "retry_delivery_merged", "a merged PR cannot retry coding or review jobs"
                        )
                    flows_tx.transition(fresh, FlowEvent.RETRY_REQUESTED)
                    if kind is JobKind.ASK and failed_job is not None:
                        execution = flows_tx.get_flow_execution(fresh.id)
                        if execution is None or execution.released_at is not None:
                            kind = JobKind.INITIAL
                    if kind is JobKind.CODING and failed_job is not None and not failed_job.continues_pr:
                        execution = flows_tx.get_flow_execution(fresh.id)
                        if execution is None or execution.released_at is not None or delivery is None:
                            kind = JobKind.INITIAL
                    if kind is JobKind.CODING and failed_job is not None and failed_job.continues_pr:
                        self._retry_pr_turn(tx, fresh, failed_job)
                    else:
                        payload = failed_job.payload if failed_job else None
                        if kind is JobKind.INITIAL:
                            initial = jobs_tx.latest_initial(fresh.required_attempt_id)
                            restart = dict(initial.payload or {}) if initial else {}
                            if failed_job and failed_job.kind is JobKind.CODING and payload:
                                if "notification_batch" in payload:
                                    restart.pop("turn", None)
                                    restart.update(notification_batch=payload["notification_batch"], coding=payload["coding"])
                                elif "turn" in payload:
                                    restart.pop("notification_batch", None)
                                    restart.update(turn=payload["turn"], coding=payload["coding"])
                            AttemptService(tx).enqueue_initial(fresh, restart)
                        elif kind is JobKind.ASK and failed_job is not None:
                            AttemptService(tx).retry_ask(fresh, failed_job)
                        elif kind is JobKind.CODING and delivery is not None:
                            AttemptService(tx).enqueue_coding(fresh, branch=delivery.branch, payload=payload)
                        else:
                            jobs_tx.enqueue_job(fresh, kind, payload=payload)
        if fresh.state is FlowState.ARCHIVED and delivery is not None and delivery.state is DeliveryState.MERGED:
            self.notify_merge(fresh)
        else:
            self.notify_flow_state(fresh)
        return True

    @staticmethod
    def _retry_delivery_effects(tx: Database, flow: Flow) -> bool:
        """Validate the delivery before rearming its failed GitHub effects."""
        result_store = ResultStore(tx)
        plan = result_store.get_pending_plan(flow.id)
        if (
            plan is None
            or plan.pr_turn is None
            or plan.state is not JobState.DONE
            or plan.attempt_id != flow.current_attempt_id
        ):
            return False
        return result_store.retry_failed_effects(plan.job_id)

    def notify_flow_state(self, flow: Flow) -> None:
        self._fire("on_flow_state", flow=flow)

    def list_workers(self) -> list[WorkerView]:
        views: list[WorkerView] = []
        for worker in self.workers.list_workers():
            executions = self.flows.get_worker_executions(worker.worker_id)
            workspaces = self.workers.list_workspaces(worker.worker_id)
            views.append(
                WorkerView(
                    name=worker.name,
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
