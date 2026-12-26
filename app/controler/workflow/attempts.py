"""Create workflow Attempts and prepare their initial coding tasks."""

from __future__ import annotations

from app.contracts.protocol.execution import (
    AskResult,
    AskTask,
    CodingTask,
    PreparationInput,
    Succeeded,
    WorkspaceInitTask,
)
from app.contracts.receipts import decode_result_inbox
from app.contracts.turn import NotificationBatch, TurnContext
from app.controler.workflow.preparation import AttemptTaskUnavailable, PreparationReads
from app.domain.models import (
    Attempt,
    CodingBackend,
    Flow,
    FlowDelivery,
    Job,
    JobKind,
)
from app.github import GitHubApp
from app.persistence.activity import AgentInputStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore


class AttemptService:
    """Create Attempts and enqueue their workspace and coding tasks."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._flows = FlowStore(database)
        self._attempts = AttemptStore(database)
        self._jobs = JobStore(database)

    def create_attempt(
        self, flow: Flow, *, coding_agent: CodingBackend | None = None, coding_model: str | None = None,
        base_sha: str | None = None, turn: TurnContext | None = None,
    ) -> Flow:
        """Select an Attempt. A deferred first start survives cancellation and resume."""
        first = flow.current_attempt_id is None
        started_at = flow.created_at if first else self._database.now()
        attempt = self._attempts.create(
            flow.id, coding_agent=coding_agent, coding_model=coding_model, created_at=started_at,
        )
        flow = self._flows.select_attempt(flow, attempt, turn=turn)
        if not self._jobs.awaiting_start(flow):
            self.enqueue_initial(flow, base_sha=base_sha)
        return flow

    def enqueue_initial(self, flow: Flow, payload: dict | None = None, *, base_sha: str | None = None) -> Job:
        details = dict(payload or {})
        # A retry inherits task inputs, never the previous INITIAL's decision.
        details.pop("placement", None)
        if ("turn" not in details and "notification_batch" not in details
                and (turn := AgentInputStore(self._database).first_turn(flow.id))):
            details["turn"] = turn.model_dump(mode="json")
        if "workspace_init" in details:
            base_sha = WorkspaceInitTask.model_validate(details["workspace_init"]).base_sha
        task = WorkspaceInitTask(flow_id=flow.id, attempt_id=flow.required_attempt_id,
                                 repo=flow.repo, base_branch=flow.base_branch, base_sha=base_sha)
        details["workspace_init"] = task.model_dump(mode="json")
        return self._jobs.enqueue_job(flow, JobKind.INITIAL, details)

    async def read_initialized_workspace_inputs(
        self, flow: Flow, initial: Job, *, github: GitHubApp, reads: PreparationReads,
    ) -> str | None:
        """Resolve remote inputs before taking the Flow lock to advance this Attempt."""
        delivery = self._attempts.get_delivery(flow.id)
        if delivery and delivery.base_branch is None:
            await reads.require_available_branch(initial, reads.repository(flow, github), delivery.branch)
        if (content := initial.placement_content) is not None:
            return content
        # Existing jobs and fleets without placement inference have no snapshot.
        if flow.issue_number is None:
            return flow.task_content
        return await reads.task_content(initial, flow, reads.repository(flow, github))

    def on_workspace_initialized(
        self, flow: Flow, initial: Job, delivery: FlowDelivery | None, content: str | None,
    ) -> None:
        """Queue workspace Ask preparation after INITIAL completes."""
        if content is None:
            raise ValueError("missing task content for workspace preparation")
        issue_content = content if flow.issue_number is not None else None
        self.enqueue_ask(flow, content, initial=initial, need_naming=delivery is None, issue_content=issue_content)

    def enqueue_ask(
        self, flow: Flow, task_content: str, *, initial: Job, need_naming: bool,
        issue_content: str | None = None,
    ) -> Job:
        """Freeze the read-only Ask preparation job on the initialized workspace."""
        self.check_execution_binding(flow)
        attempt = self._attempts.get_current_attempt(flow)
        inputs = AgentInputStore(self._database)
        task = AskTask(
            flow_id=flow.id,
            attempt_id=attempt.id,
            repo=flow.repo,
            input=PreparationInput(
                issue_number=flow.issue_number, task_content=task_content,
                images=inputs.images_for(flow.id, task_content), need_naming=need_naming,
            ),
        )
        details: dict[str, object] = {"ask": task.model_dump(mode="json")}
        if initial.payload and "turn" in initial.payload:
            details["turn"] = initial.payload["turn"]
        if issue_content is not None:
            details["issue_content"] = issue_content
        ask = self._jobs.enqueue_job(
            flow, JobKind.ASK, details, source_job_id=initial.id, source_key="ask",
        )
        if need_naming:
            self._flows.set_title_job(flow.id, ask.id)
        return ask

    def retry_ask(
        self, flow: Flow, failed_ask: Job, *, rejected_branch: str | None = None,
        branch_conflict_retries: int = 0, source_job_id: int | None = None, source_key: str | None = None,
    ) -> Job:
        """Retry a failed Ask preparation job while preserving the initialized workspace."""
        self.check_execution_binding(flow)
        task = self.load_ask_task(failed_ask, flow)
        if (rejected_branch is None and (failed_ask.last_error or "").startswith("Flow branch ")
                and failed_ask.result_payload is not None and failed_ask.result_digest is not None):
            terminal = decode_result_inbox(
                failed_ask.result_payload, job_id=failed_ask.id,
                assignment_token=failed_ask.assignment_token, result_digest=failed_ask.result_digest,
            ).terminal
            if isinstance(terminal, Succeeded) and isinstance(terminal.result, AskResult):
                rejected_branch = terminal.result.output.branch_slug
        if rejected_branch is not None:
            unavailable = list(dict.fromkeys([*task.input.unavailable_branches, rejected_branch]))[-32:]
            task = task.model_copy(update={"input": task.input.model_copy(update={"unavailable_branches": unavailable})})
        details: dict[str, object] = {"ask": task.model_dump(mode="json")}
        if branch_conflict_retries:
            details["branch_conflict_retries"] = branch_conflict_retries
        if failed_ask.payload and "turn" in failed_ask.payload:
            details["turn"] = failed_ask.payload["turn"]
        saved_issue = (failed_ask.payload or {}).get("issue_content")
        if isinstance(saved_issue, str):
            details["issue_content"] = saved_issue
        retry = self._jobs.enqueue_job(
            flow, JobKind.ASK, details, source_job_id=source_job_id, source_key=source_key,
        )
        if task.input.need_naming:
            self._flows.set_title_job(flow.id, retry.id)
        return retry

    def load_ask_task(self, job: Job, flow: Flow) -> AskTask:
        """Load the queued Ask task and verify its identity against the assigned workspace."""
        frozen = (job.payload or {}).get("ask")
        if frozen is None:
            raise AttemptTaskUnavailable("Ask job has no prepared task")
        task = AskTask.model_validate(frozen)
        if task.flow_id != flow.id or task.attempt_id != job.attempt_id or task.repo != flow.repo:
            raise AttemptTaskUnavailable("Ask task no longer matches its workspace")
        return task

    def check_execution_binding(self, flow: Flow, job: Job | None = None) -> None:
        execution = self._flows.get_flow_execution(flow.id)
        if execution is None or execution.released_at is not None:
            raise AttemptTaskUnavailable("Flow 缺少 active execution binding。")
        if job is not None and (execution.worker_id, execution.workspace, execution.generation) != (
            job.assigned_worker_id, job.workspace, job.generation
        ):
            raise AttemptTaskUnavailable("Flow execution binding 与 assignment 不匹配。")

    def load_coding_task(self, job: Job, flow: Flow) -> CodingTask:
        """Load the queued task and verify its identity against the assigned workspace."""
        frozen = (job.payload or {}).get("coding")
        if frozen is None:
            raise AttemptTaskUnavailable("Coding job has no prepared task")
        task = JobStore.frozen_coding(job)
        if task.flow_id != flow.id or task.attempt_id != job.attempt_id or task.repo != flow.repo:
            raise AttemptTaskUnavailable("Coding task no longer matches its workspace")
        return task

    def enqueue_coding(
        self, flow: Flow, *, branch: str, initial: Job | None = None, payload: dict | None = None,
        issue_content: str | None = None,
    ) -> Job:
        """Freeze the initial coding assignment, or reuse the failed job's original task."""
        self.check_execution_binding(flow)
        attempt = self._attempts.get_current_attempt(flow)
        if attempt.delivery is None or attempt.delivery.base_branch is None:
            attempt.delivery = self._attempts.bind_delivery(attempt.id, branch, base_branch=flow.base_branch)
        if attempt.awaiting_input:
            attempt.awaiting_input = False
            self._attempts.update_attempt(attempt)
        inputs = AgentInputStore(self._database)
        details = dict(payload or {})
        if initial and initial.payload:
            for key in ("turn", "notification_batch", "coding"):
                if key in initial.payload:
                    details[key] = initial.payload[key]
        if "coding" in details:
            original = CodingTask.model_validate(details["coding"])
            text = original.task_content
        else:
            content = flow.task_content
            if flow.issue_number is not None:
                if initial is not None:
                    content = issue_content
                    details["issue_content"] = content
                else:
                    content = self._jobs.coding_issue_content(attempt.id)
            if content is None and attempt.delivery.pr_number is not None:
                content = f"Continue work on {flow.repo} PR #{attempt.delivery.pr_number}."
            if content is None:
                raise AttemptTaskUnavailable("Coding requires the saved Issue content")
            text = content
        task = self.prepare_coding(
            flow, attempt, turn=details.get("turn"), notification_batch=details.get("notification_batch"),
            task_content=text, images=inputs.images_for(flow.id, text),
        )
        if task.pr_number is not None:
            details["pr_number"] = task.pr_number
        details["coding"] = task.model_dump(mode="json")
        return self._jobs.enqueue_job(flow, JobKind.CODING, details, source_job_id=initial.id if initial else None,
                                      source_key="coding" if initial else None)

    @staticmethod
    def prepare_coding(
        flow: Flow, attempt: Attempt, *, task_content: str, images: list[str], turn: TurnContext | None = None,
        notification_batch: NotificationBatch | None = None,
    ) -> CodingTask:
        """Build the worker input from the prepared Attempt and this dispatch's user content."""
        delivery = attempt.delivery
        assert delivery is not None and delivery.base_branch is not None
        return CodingTask(
            turn=turn, notification_batch=notification_batch,
            flow_id=flow.id,
            attempt_id=attempt.id,
            repo=flow.repo,
            issue_number=flow.issue_number,
            task_content=task_content,
            images=images,
            pr_number=delivery.pr_number,
            resume_session_id=attempt.codex_session_id,
            previous_head_sha=delivery.head_sha,
            branch=delivery.branch,
            base_branch=delivery.base_branch,
            remote="origin",
        )
