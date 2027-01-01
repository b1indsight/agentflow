"""Execution task/result schemas, terminal digests, stop fences and recovery calls."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Annotated, Literal, Self

from pydantic import Discriminator, Field, Tag, model_validator

from app.contracts.activity_files import ActivityFile
from app.contracts.input_images import InputImage
from app.contracts.protocol.common import (
    ClaimIdentity,
    ExecutionIdentity,
    MessageId,
    ProtocolModel,
    StopArguments,
    ToolCall,
    ToolResult,
    WirePushCapability,
    _ExecutionCall,
    _ExecutionResult,
    _stable_id,
    call_header,
)
from app.contracts.turn import NotificationBatch, TurnContext
from app.domain.ask import AskFailure, StandaloneAskInput, StandaloneAskOutput
from app.domain.delivery_models import DeliveryReceipt
from app.domain.jobs import CodingPurpose
from app.domain.models import (
    AddressedComment,
    CodingBackend,
    CodingOutput,
    DeferredComment,
    FeedbackRef,
    Job,
    JobKind,
    JobState,
    PushCapability,
    VcsKind,
    WorkspaceBinding,
    WorkspaceDiff,
)
from app.domain.tracing import TraceId
from app.domain.vcs import CommitSha

_BaseSha = Annotated[CommitSha | None, Field(exclude_if=lambda value: value is None)]


class WorkspaceInitTask(ProtocolModel):
    kind: Literal["workspace_init"] = "workspace_init"
    flow_id: int = Field(gt=0)
    attempt_id: int
    repo: str
    base_branch: str
    base_sha: _BaseSha = None


class WorkspaceInitResult(ProtocolModel):
    kind: Literal["workspace_init"] = "workspace_init"
    # Older receipts did not include the revision. Keep their serialized digests stable.
    base_sha: _BaseSha = None


class PreparationInput(ProtocolModel):
    issue_number: int | None
    task_content: str
    images: list[InputImage] = Field(default_factory=list, exclude_if=lambda value: not value)
    need_naming: bool = True
    unavailable_branches: list[str] = Field(default_factory=list, max_length=32, exclude_if=lambda value: not value)


type AskInput = PreparationInput | StandaloneAskInput


class AskTask(ProtocolModel):
    """Frozen input and optional workspace provenance for every Ask."""

    kind: Literal["ask"] = "ask"
    input: AskInput
    coding_agent: CodingBackend | None = Field(default=None, exclude_if=lambda value: value is None)
    flow_id: int | None = Field(default=None, gt=0, exclude_if=lambda v: v is None)
    attempt_id: int | None = Field(default=None, exclude_if=lambda v: v is None)
    repo: str | None = Field(default=None, exclude_if=lambda v: v is None)

    @classmethod
    def from_job(cls, job: Job) -> Self:
        """Load the same immutable payload at scheduling, dispatch and retry."""
        task = cls.model_validate((job.payload or {}).get("ask"))
        if job.kind is not JobKind.ASK or job.uses_workspace != isinstance(task.input, PreparationInput):
            raise ValueError("Ask input does not match its job")
        return task

    def invocation_input(self, job: Job) -> StandaloneAskInput:
        """Combine the frozen prompt with the claimed invocation."""
        if job.budget is None or job.budget.invocation is None or not isinstance(self.input, StandaloneAskInput):
            raise ValueError("Ask requires its authorized input")
        return self.input.model_copy(update=job.budget.invocation.model_dump())

    @model_validator(mode="after")
    def _validate_scope(self) -> Self:
        bound = isinstance(self.input, PreparationInput)
        if any((field is not None) != bound for field in (self.flow_id, self.attempt_id, self.repo)):
            raise ValueError("Ask input and workspace provenance disagree")
        return self


class PreparationOutput(ProtocolModel):
    title: str | None = Field(default=None, min_length=1, max_length=256)
    branch_slug: str | None = Field(default=None, min_length=3, max_length=48)


type AskOutput = PreparationOutput | StandaloneAskOutput


class AskResult(ProtocolModel):
    """Typed output of a successful Ask."""

    kind: Literal["ask"] = "ask"
    output: AskOutput


class CodingTask(ProtocolModel):
    notification_batch: NotificationBatch | None = Field(default=None, exclude_if=lambda value: value is None)
    turn: TurnContext | None = Field(default=None, exclude_if=lambda value: value is None)
    purpose: CodingPurpose = "code"
    pr_number: int | None = Field(default=None, gt=0)

    kind: Literal["coding"] = "coding"
    coding_agent: CodingBackend | None = Field(default=None, exclude_if=lambda value: value is None)
    flow_id: int = Field(gt=0)
    attempt_id: int
    repo: str
    issue_number: int | None
    task_content: str
    images: list[InputImage] = Field(default_factory=list, exclude_if=lambda value: not value)
    branch: str
    base_branch: str = "main"
    remote: str = "origin"
    # A PR prompt may prefix the instruction with frozen context or a stale-head warning.
    instruction_length: int | None = Field(default=None, gt=0, exclude_if=lambda v: v is None)
    continue_attempt: bool = Field(default=False, exclude_if=lambda value: not value)
    previous_head_sha: str | None = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="after")
    def _answer_requires_pr(self) -> Self:
        if self.instruction_length and self.instruction_length > len(self.task_content):
            raise ValueError("instruction exceeds the coding prompt")
        if self.turn and self.notification_batch:
            raise ValueError("a batch has no single source")
        if self.purpose == "answer" and self.pr_number is None:
            raise ValueError("answer turns require an existing PR")
        return self


class ArchiveIdentity(ProtocolModel):
    """Stored identity of a workspace cleanup from before v53."""

    flow_id: int = Field(gt=0)
    attempt_id: int = Field(gt=0)
    repo: str
    worker_id: str
    delivery_version: int = Field(ge=0)
    kind: Literal["archive"] = "archive"


ExecutionTask = Annotated[
    WorkspaceInitTask | AskTask | CodingTask,
    Field(discriminator="kind"),
]


class CodingTaskResult(ProtocolModel):
    # Omit absent counts to preserve the digest of historical receipts.
    workspace_diff: WorkspaceDiff | None = Field(default=None, exclude_if=lambda value: value is None)


class InitialTaskResult(CodingTaskResult):
    """Combined delivery receipt, also stored as 'coding' before turn unification."""

    last_message: str
    exit_code: int
    failure_stage: str | None = None
    failure_detail: str | None = None
    vcs_backend: VcsKind | None = None
    branch: str | None = None
    commit_sha: str | None = None
    remote_sha: str | None = None
    pushed: bool = False
    open_pr_call_id: str | None = None
    delivery_receipt: DeliveryReceipt | None = None
    input_request: str | None = Field(default=None, min_length=1, max_length=4000, exclude_if=lambda v: v is None)
    kind: Literal["initial", "coding"] = "initial"


class _RevisionInvocation(ProtocolModel):
    mode: Literal["resume", "fallback"]
    exit_code: int
    failure: str | None
    after_push_expiry: bool = Field(default=False, exclude_if=lambda value: not value)


class _RevisionOutput(ProtocolModel):
    summary: str = Field(min_length=1)
    vcs_backend_used: VcsKind
    addressed: list[AddressedComment]
    deferred: list[DeferredComment]
    needs_clarification: list[str]


class HistoricalRevisionResult(CodingTaskResult):
    """Settled revision evidence without private session bindings. Never a wire result."""

    kind: Literal["revision"]
    batch_id: int = Field(gt=0)
    feedback_refs: list[FeedbackRef]
    last_message: str
    exit_code: int
    flow_id: int = Field(gt=0)
    attempt_id: int = Field(gt=0)
    mode: Literal["resume", "fallback"]
    invocations: list[_RevisionInvocation] = Field(max_length=3)
    output: _RevisionOutput | None
    failure_stage: str | None
    failure_detail: str | None
    vcs_backend: VcsKind | None
    branch: str | None
    commit_sha: str | None
    remote_sha: str | None
    clean_worktree: bool
    baseline_sha: str | None = Field(default=None, min_length=1, exclude_if=lambda value: value is None)


class CodingResult(CodingTaskResult):
    """One worker-verified coding turn, identified by the enclosing assignment."""
    activity_files: dict[str, list[ActivityFile]] = Field(default_factory=dict, max_length=2, exclude_if=lambda v: not v)
    last_message: str
    exit_code: int
    output: CodingOutput | None = None
    failure_stage: str | None = None
    failure_detail: str | None = None
    branch: str | None = None
    commit_sha: str | None = None
    remote_sha: str | None = None
    baseline_sha: str | None = None
    delivery_receipt: DeliveryReceipt | None = None
    input_request: str | None = Field(default=None, min_length=1, max_length=4000)

    def activity_body(self) -> str | None:
        """Finish messages include the summary. PR review notices prefix the summary later."""
        if self.input_request:
            if self.output and self.output.finish:
                return f"{self.input_request}\n\n{self.output.summary}"
            return self.input_request
        return self.output.summary if self.output else None


class ArchiveResult(ArchiveIdentity):
    cleanup: Literal["released", "removed", "already_absent"]


def execution_result_kind(value: object) -> str | None:
    if isinstance(value, CodingResult):
        return "coding"
    return value.get("kind", "coding") if isinstance(value, dict) else getattr(value, "kind", None)


ExecutionResult = Annotated[
    Annotated[WorkspaceInitResult, Tag("workspace_init")]
    | Annotated[AskResult, Tag("ask")]
    | Annotated[CodingResult, Tag("coding")],
    Discriminator(execution_result_kind),
]


class HistoricalArchiveResult(ArchiveResult):
    """Preserve the original digest when reading archive receipts written before v41."""

    repo_identity: str


class RecoveryDescriptor(ProtocolModel):
    job_id: int
    assignment_token: str
    state: Literal["received", "started", "succeeded", "failed"]
    result_digest: str | None = None
    stop_request_id: str | None = None
    executor_active: bool = False


class RecoveryDecision(ExecutionIdentity):
    action: Literal["resume", "replay"]


class Succeeded(ExecutionIdentity):
    """Durable terminal data; never a standalone wire message."""

    type: Literal["succeeded"] = "succeeded"
    result: ExecutionResult | InitialTaskResult | HistoricalRevisionResult | ArchiveResult | HistoricalArchiveResult


class Failed(ExecutionIdentity):
    type: Literal["failed"] = "failed"
    error: str | AskFailure


class ExecutionStopped(StopArguments):
    """Durable evidence of stopped execution, without delivery metadata."""

    execution_nonce: str = Field(min_length=1, max_length=128)


class MissingExecution(StopArguments):
    """Stop result for an assignment the worker has not received."""

    outcome: Literal["not_received"]


TerminalPayload = Annotated[Succeeded | Failed, Field(discriminator="type")]


def _terminal_content(message: TerminalPayload | Mapping[str, object]) -> bytes:
    receipt = message.model_dump(mode="json") if isinstance(message, (Succeeded, Failed)) else message
    content = {k: v for k, v in receipt.items() if k not in {"job_id", "assignment_token"}}
    return json.dumps(content, sort_keys=True, separators=(",", ":")).encode()


def terminal_digest(message: TerminalPayload | Mapping[str, object]) -> str:
    """Checksum the durable outcome independently of its assignment identity."""
    return hashlib.md5(_terminal_content(message), usedforsecurity=False).hexdigest()


def matches_terminal_digest(message: TerminalPayload | Mapping[str, object], stored: str | None) -> bool:
    """Validate persisted receipts, including SHA-256 checksums from older releases."""
    if stored is not None and len(stored) == 64:
        if isinstance(message, Succeeded) and isinstance(message.result, CodingResult):
            return False  # Unified coding results first ship with the MD5 checksum.
        return hashlib.sha256(_terminal_content(message)).hexdigest() == stored
    return terminal_digest(message) == stored


class AssignmentArguments(ClaimIdentity):
    trace_id: TraceId
    trace_attempt_id: int | None = Field(default=None, strict=True, gt=0, exclude_if=lambda v: v is None)
    task: ExecutionTask
    model: str | None = None
    effort: str | None = None
    flow_id: int | None = None
    workspace: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    generation: int | None = Field(default=None, strict=True, gt=0)
    secret: WirePushCapability | None = None

    def is_redelivery_of(self, previous: Self | None) -> bool:
        """Compare the entire claim and execution inputs except for log correlation."""
        return previous is not None and self == previous.model_copy(update={
            "trace_id": self.trace_id, "trace_attempt_id": self.trace_attempt_id,
        })

    @property
    def log_attempt_id(self) -> int | None:
        """Include Flow-owned inference without conferring workspace authority."""
        return self.task.attempt_id if self.journaled else self.trace_attempt_id

    @property
    def journaled(self) -> bool:
        return self.task.flow_id is not None

    @property
    def binding(self) -> WorkspaceBinding:
        """Project the wire fields onto the same identity used by inventory and recovery."""
        assert self.workspace is not None and self.generation is not None
        assert self.flow_id is not None and self.task.repo is not None
        return WorkspaceBinding(
            workspace=self.workspace, repository=self.task.repo, generation=self.generation, flow_id=self.flow_id,
        )

    @model_validator(mode="after")
    def _flow_identity(self) -> Self:
        if any((value is not None) != self.journaled for value in (self.workspace, self.generation)):
            raise ValueError("assignment requires matching workspace identity")
        if not self.journaled and self.secret is not None:
            raise ValueError("push capability requires a workspace")
        if self.journaled and self.trace_attempt_id is not None:
            raise ValueError("workspace execution already has an Attempt")
        if self.task.flow_id != self.flow_id:
            raise ValueError("assignment and task belong to different Flows")
        return self


class RecoveryRejectedArguments(ProtocolModel):
    job_id: int
    reason: str
    register_message_id: MessageId


class AcceptResultArguments(ExecutionIdentity):
    result_id: MessageId


class AcceptStopArguments(StopArguments):
    receipt_id: MessageId


class ResultAcceptance(ExecutionIdentity):
    state: Literal["done", "failed"]


class ExecuteRequest(ToolCall):
    """Wire call to execute a claimed Job."""

    method: Literal["worker.execute"]
    arguments: AssignmentArguments

    @model_validator(mode="after")
    def _request_identity(self) -> Self:
        task = self.arguments.task
        if isinstance(task, AskTask) and isinstance(task.input, StandaloneAskInput) and self.message_id != task.input.request_id:
            raise ValueError("inference request identity mismatch")
        return self

    @classmethod
    def from_job(
        cls, job: Job, task: ExecutionTask, *, secret: PushCapability | None = None,
        model: str | None = None, effort: str | None = None,
    ) -> Self:
        """Build the wire call from a claimed Job and its prepared execution inputs."""
        token = job.assignment_token
        if (job.state is not JobState.RUNNING or job.assigned_worker_id is None or token is None
                or job.workspace is None or job.generation is None):
            raise ValueError("worker.execute requires a claimed job with a workspace")
        if job.uses_workspace != (task.flow_id is not None):
            raise ValueError("execution resource does not match its claim")
        if job.uses_workspace and task.attempt_id != job.attempt_id:
            raise ValueError("execution task belongs to a different Attempt")
        if isinstance(task, AskTask) and task.input != AskTask.from_job(job).input:
            raise ValueError("Ask input differs from the queued request")
        if job.budget is not None:
            if not isinstance(task, AskTask):
                raise ValueError("Ask requires its authorized input")
            task = task.model_copy(update={"input": task.invocation_input(job), "coding_agent": job.budget.coding_agent})
        arguments = AssignmentArguments(
            trace_id=job.trace_id, trace_attempt_id=None if job.uses_workspace else job.attempt_id,
            job_id=job.id, flow_id=job.required_flow_id if job.uses_workspace else None, assignment_token=token,
            workspace=job.workspace if job.uses_workspace else None,
            generation=job.generation if job.uses_workspace else None, task=task, secret=secret,
            model=model, effort=effort,
        )
        return cls(**call_header(execution_call_id(job.id, token)), method="worker.execute", arguments=arguments)


class StopExecution(ToolCall):
    method: Literal["worker.stop"]
    arguments: StopArguments


class RecoveryRejected(ToolCall):
    method: Literal["worker.reject_recovery"]
    arguments: RecoveryRejectedArguments


class Started(_ExecutionCall):
    method: Literal["server.execution_started"]
    arguments: ExecutionIdentity


class AcceptResultRequest(_ExecutionCall):
    method: Literal["server.accept_result"]
    arguments: AcceptResultArguments


class AcceptStop(_ExecutionCall):
    method: Literal["server.accept_stop"]
    arguments: AcceptStopArguments


class UsageWindow(ProtocolModel):
    """One quota window sampled from the coding agent."""

    used_percent: float = Field(strict=True, ge=0, le=100)
    window_minutes: int = Field(strict=True, gt=0, le=525600)
    resets_at: int | None = Field(strict=True, gt=0, le=253402300799)


TokenCount = Annotated[int, Field(strict=True, ge=0, le=2**53 - 1)]


class TokenUsage(ProtocolModel):
    """Attempt totals. Cached input and reasoning output are included in their respective totals."""

    input_tokens: TokenCount
    cached_input_tokens: TokenCount
    output_tokens: TokenCount
    reasoning_output_tokens: TokenCount | None
    total_tokens: TokenCount


class AgentUsage(ProtocolModel):
    quota_group: Literal["codex", "agy-gemini", "agy-3p", "agy"]
    windows: list[UsageWindow] = Field(default_factory=list, max_length=2)
    tokens: TokenUsage | None = None


def requires_journal(terminal: TerminalPayload) -> bool:
    if isinstance(terminal, Failed):
        return isinstance(terminal.error, str)
    return not (isinstance(terminal.result, AskResult) and isinstance(terminal.result.output, StandaloneAskOutput))


class ExecuteResult(ToolResult):
    _outcome_spec = ("result", "error", "execution result requires exactly one of result or error")

    method: Literal["worker.execute"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    # Display-only metadata stays outside terminal() and its durable digest.
    agent_usage: AgentUsage | None = Field(default=None, exclude_if=lambda v: v is None)
    result: ExecutionResult | None = None
    error: str | AskFailure | None = None

    @property
    def requires_ack(self) -> bool:
        return requires_journal(self.terminal())

    @model_validator(mode="after")
    def _receipt(self) -> Self:
        if not self.requires_ack and self.agent_usage is not None:
            raise ValueError("inference has no workspace usage")
        return self

    def execution(self) -> tuple[int, str] | None:
        if not self.requires_ack:
            return None  # Connection-local receipts have no workspace replay authority.
        return self.job_id, self.assignment_token

    def terminal(self) -> TerminalPayload:
        """Strip transport metadata for both journaled and connection-local executions."""
        if self.result is not None:
            return Succeeded(
                job_id=self.job_id, assignment_token=self.assignment_token, result=self.result
            )
        assert self.error is not None
        return Failed(job_id=self.job_id, assignment_token=self.assignment_token, error=self.error)


class StopResult(_ExecutionResult):
    method: Literal["worker.stop"]
    result: ExecutionStopped | MissingExecution


class AcceptResultResponse(_ExecutionResult):
    method: Literal["server.accept_result"]
    result: ResultAcceptance


class StopAccepted(_ExecutionResult):
    method: Literal["server.accept_stop"]
    result: StopArguments


def execution_call_id(job_id: int, assignment_token: str) -> MessageId:
    """E: stable assignment invocation, without a connection epoch."""
    return _stable_id(["worker.execute", job_id, assignment_token])


def _terminal_id(job_id: int, assignment_token: str, digest: str) -> MessageId:
    return _stable_id(["terminal", job_id, assignment_token, digest])


def terminal_id(terminal: TerminalPayload) -> MessageId:
    """T: identity of the already-redacted durable execution outcome."""
    return _terminal_id(terminal.job_id, terminal.assignment_token, terminal_digest(terminal))


def accept_result_id(result_id: MessageId) -> MessageId:
    """A: request to acknowledge business application of one terminal result."""
    return _stable_id(["server.accept_result", result_id])


def stop_call_id(fence: StopArguments) -> MessageId:
    """C: the same stop invocation across reconnects."""
    parts: list[str | int] = ["stop_execution", fence.request_id]
    if fence.flow_id is not None:
        parts.append(fence.flow_id)
    return _stable_id([*parts, fence.job_id, fence.assignment_token])


def stop_receipt_id(receipt: ExecutionStopped | MissingExecution) -> MessageId:
    """R: evidence from one actual execution, including its nonce."""
    if isinstance(receipt, MissingExecution):
        return _stable_id(["missing_execution", stop_call_id(receipt), receipt.outcome])
    return _stable_id(
        [
            "execution_stopped",
            receipt.request_id,
            receipt.flow_id if receipt.flow_id is not None else "local",
            receipt.job_id,
            receipt.assignment_token,
            receipt.execution_nonce,
        ]
    )


def accept_stop_id(receipt_id: MessageId) -> MessageId:
    """B: request to acknowledge one fenced stop receipt."""
    return _stable_id(["server.accept_stop", receipt_id])
