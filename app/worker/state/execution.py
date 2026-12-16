"""Execution state and durable recovery evidence, independent of a connection's lifetime."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from pydantic import SecretStr, TypeAdapter

from app.contracts.protocol.common import StopFence
from app.contracts.protocol.execution import (
    AgentUsage,
    ArchiveTask,
    AssignmentArguments,
    ExecutionResult,
    ExecutionStopped,
    Failed,
    RecoveryDescriptor,
    Succeeded,
    TerminalPayload,
    WorkspaceInitTask,
    terminal_digest,
)
from app.domain.models import JobState, VcsKind, WorkspaceBinding
from app.worker.state.database import (
    ExecutionStateError,
    read_execution,
    save_execution,
    transaction,
)
from app.worker.state.record import AgentInvocationRecord, ExecutionRecord

_TERMINAL: TypeAdapter[TerminalPayload] = TypeAdapter(TerminalPayload)


class ExecutionState:
    """Own exactly one Flow's durable evidence, independent of other concurrent executions.

    The runtime holds the worker-root lock across recovery and execution.
    """

    def __init__(self, worker_root: Path, flow_id: int) -> None:
        if type(flow_id) is not int or flow_id <= 0:
            raise ValueError("journal Flow must be a positive integer")
        self.worker_root = worker_root
        self._opened_root: tuple[str, int, int] | None = None
        self.flow_id = flow_id
        self.assignment: AssignmentArguments | None = None
        # Any issued token may be echoed much later in the agent's terminal output.
        self.push_tokens: set[SecretStr] = set()
        self.agent_usage: AgentUsage | None = None

    def coding_vcs(self, attempt_id: int) -> VcsKind | None:
        with transaction(self.worker_root) as db:
            row = db.execute("SELECT value FROM kv WHERE key=?", (f"attempt/{attempt_id}/vcs",)).fetchone()
        return VcsKind(row[0]) if row else None

    def bind_coding_vcs(self, attempt_id: int, backend: VcsKind) -> None:
        with transaction(self.worker_root, write=True) as db:
            db.execute("INSERT OR IGNORE INTO kv(key,value) VALUES(?,?)", (f"attempt/{attempt_id}/vcs", backend.value))

    @classmethod
    def scan(cls, root: Path) -> list[int]:
        with transaction(root) as db:
            return [read_execution(row).flow_id for row in db.execute(
                "SELECT * FROM executions WHERE deleted=0 ORDER BY flow_id"
            )]

    def recovery(self, *, executor_active: bool) -> RecoveryDescriptor | None:
        record = self.load()
        if record is None:
            return None
        return RecoveryDescriptor(
            job_id=record.job_id,
            assignment_token=record.assignment_token,
            state=record.state,
            result_digest=record.result_digest,
            stop_request_id=record.stopped.request_id if record.stopped else None,
            archive_resume=record.archive_task is not None and record.state == "started",
            executor_active=record.state == "started" and executor_active,
        )

    def validate_recovery(self, job_id: int, token: str) -> None:
        record = self._required()
        if (record.job_id, record.assignment_token) != (job_id, token):
            raise ExecutionStateError("recovery response does not match the worker session")

    def resume(self, *, executor_active: bool) -> AssignmentArguments:
        """Rebind a live execution; only archive cleanup can resume after process loss."""
        record = self._required()
        assignment = self.assignment
        if assignment is not None and (
            record.workspace is None
            or (
                assignment.job_id,
                assignment.flow_id,
                assignment.assignment_token,
                assignment.workspace,
                assignment.generation,
            ) != (
                record.job_id,
                record.flow_id,
                record.assignment_token,
                record.workspace.workspace,
                record.workspace.generation,
            )
        ):
            raise ExecutionStateError("recovery response does not match the worker session")
        # A live task may finish after Register but before the resume decision. Its durable
        # result can rebind only with the original in-memory assignment, never after restart.
        if (
            assignment is not None
            and record.terminal is not None
            and record.state in {"succeeded", "failed"}
            and not record.acknowledged
            and record.stopped is None
            and (record.terminal.job_id, record.terminal.assignment_token)
            == (record.job_id, record.assignment_token)
        ):
            return assignment
        if self.assignment is None or not executor_active:
            if record.state != "started" or record.archive_task is None:
                raise ExecutionStateError("serve resumed an assignment without a live executor")
            if record.workspace is None:
                raise ExecutionStateError("archive recovery has no selected workspace identity")
            self.assignment = AssignmentArguments(
                job_id=record.job_id,
                flow_id=record.flow_id,
                assignment_token=record.assignment_token,
                workspace=record.workspace.workspace,
                generation=record.workspace.generation,
                task=record.archive_task,
            )
        return self.assignment

    def replay(self) -> TerminalPayload:
        record = self._required()
        if record.terminal is None:
            raise ExecutionStateError("serve requested a result missing from the session")
        return record.terminal

    def complete(self, outcome: ExecutionResult | Exception) -> TerminalPayload:
        """Redact the ephemeral push capability before persisting any execution outcome."""
        assignment = self.assignment
        if assignment is None:
            raise ExecutionStateError("active assignment is missing")
        if isinstance(outcome, Exception):
            terminal: TerminalPayload = Failed(
                job_id=assignment.job_id,
                assignment_token=assignment.assignment_token,
                error=str(outcome),
            )
        else:
            terminal = Succeeded(
                job_id=assignment.job_id,
                assignment_token=assignment.assignment_token,
                result=outcome,
            )
        if assignment.secret is not None:
            self.push_tokens.add(assignment.secret.token)
        if self.push_tokens:
            serialized = terminal.model_dump_json()
            for value in sorted((token.get_secret_value() for token in self.push_tokens), key=len, reverse=True):
                serialized = serialized.replace(value, "[REDACTED]")
            terminal = type(terminal).model_validate_json(serialized)
        self.record_terminal(terminal)
        self.push_tokens.clear()
        return terminal

    def load(self) -> ExecutionRecord | None:
        self._root_identity()
        with transaction(self.worker_root) as db:
            row = db.execute("SELECT * FROM executions WHERE flow_id=? AND deleted=0", (self.flow_id,)).fetchone()
            return read_execution(row) if row else None

    def record_received(self, assignment: AssignmentArguments) -> ExecutionRecord:
        if assignment.flow_id != self.flow_id:
            raise ExecutionStateError("assignment does not match this Flow journal")
        previous = self.load()
        archive = assignment.task if isinstance(assignment.task, ArchiveTask) else None
        agent = None if isinstance(assignment.task, (ArchiveTask, WorkspaceInitTask)) else assignment.task.coding_agent
        selected = WorkspaceBinding(
            workspace=assignment.workspace,
            repository=assignment.task.repo,
            generation=assignment.generation,
            flow_id=assignment.flow_id,
        )
        if previous is not None and not previous.acknowledged:
            if (previous.job_id, previous.assignment_token, previous.workspace,
                previous.archive_task, previous.coding_agent) == (
                    assignment.job_id, assignment.assignment_token, selected, archive, agent,
            ) and previous.state == "received" and previous.stopped is None:
                self.assignment = assignment
                return previous
            raise ExecutionStateError("cannot replace unacknowledged execution evidence")
        if previous is not None and previous.job_id == assignment.job_id and (
            previous.assignment_token == assignment.assignment_token
            or previous.state != "received"
        ):
            raise ExecutionStateError("settled assignment cannot execute again")
        if archive is not None and (
            previous is None
            or previous.flow_id != archive.flow_id
            or not previous.acknowledged
        ):
            raise ExecutionStateError("archive requires the original Flow's worker journal")
        if previous is not None and previous.archive_task is not None and (
            (previous.stopped is None and previous.state not in {"received", "failed"})
            or previous.archive_task != archive
        ):
            raise ExecutionStateError("cannot replace unacknowledged archive cleanup evidence")
        bound = bool(
            previous is not None
            and previous.workspace_bound
            and not isinstance(assignment.task, WorkspaceInitTask)
        )
        if bound and previous is not None and previous.workspace != selected:
            raise ExecutionStateError("assignment target differs from original workspace")
        record = ExecutionRecord(
            job_id=assignment.job_id,
            flow_id=assignment.flow_id,
            assignment_token=assignment.assignment_token,
            state="received",
            execution_nonce=uuid4().hex,
            archive_task=archive,
            coding_agent=agent,
            root_identity=self._root_identity(),
            workspace=selected,
            workspace_bound=bound,
            cleanup_verified=bool(
                previous and previous.flow_id == assignment.flow_id and previous.cleanup_verified
            ),
        )
        self._write(record)
        self.push_tokens = set()
        self.agent_usage = None
        self.assignment = assignment
        return record

    def record_stopped(self, receipt: ExecutionStopped) -> None:
        record = self._required()
        if (record.job_id, record.flow_id, record.assignment_token, record.execution_nonce) != (
            receipt.job_id,
            receipt.flow_id,
            receipt.assignment_token,
            receipt.execution_nonce,
        ):
            raise ExecutionStateError("stop receipt does not match owned execution")
        record.stopped = receipt
        record.acknowledged = False
        record.retire_after_ack = False
        self._write(record)
        self.push_tokens.clear()

    def acknowledge_stop(self, accepted: StopFence) -> None:
        record = self._required()
        if record.stopped is None or (
            record.stopped.request_id,
            record.stopped.flow_id,
            record.stopped.job_id,
            record.stopped.assignment_token,
        ) != (accepted.request_id, accepted.flow_id, accepted.job_id, accepted.assignment_token):
            raise ExecutionStateError("stop acknowledgement does not match receipt")
        if record.acknowledged:
            self.assignment = None
            return
        record.acknowledged = True
        self._write(record)
        self.assignment = None

    def bind_workspace(self, binding: WorkspaceBinding) -> None:
        """Fix the allocation fence before coding; the same Flow may not silently move."""
        record = self._required()
        if record.state != "started" or binding != record.workspace:
            raise ExecutionStateError("workspace does not match the journal allocation")
        record.workspace_bound = True
        self._write(record)

    def verify_cleanup(self, task: ArchiveTask) -> WorkspaceBinding:
        """Persist the exact release fence; the pool separately proves filesystem safety."""
        record = self._required()
        if (
            record.state != "started"
            or record.archive_task != task
            or not record.workspace_bound
            or record.workspace is None
            or (record.workspace.flow_id, record.workspace.repository) != (task.flow_id, task.repo)
        ):
            raise ExecutionStateError("archive cleanup does not match the journal assignment")
        if not record.cleanup_verified:
            record.cleanup_verified = True
            self._write(record)
        return record.workspace

    def _root_identity(self) -> tuple[str, int, int]:
        if self.worker_root.is_symlink():
            raise ExecutionStateError("worker journal root is a symlink")
        root = self.worker_root.resolve()
        if self._opened_root is None:
            root.mkdir(parents=True, exist_ok=True)
        stat = root.stat()
        identity = str(root), stat.st_dev, stat.st_ino
        if self._opened_root is None:
            self._opened_root = identity
        elif self._opened_root != identity:
            raise ExecutionStateError("worker root changed during execution")
        return identity

    def record_started(self) -> ExecutionRecord:
        record = self._required()
        if record.state != "received":
            raise ExecutionStateError(f"cannot start journal in {record.state} state")
        record.state = "started"
        self._write(record)
        return record

    def record_invocation(self, invocation: AgentInvocationRecord) -> None:
        """Keep invocation details on the owning worker for this job."""
        record = self._required()
        if record.state != "started":
            raise ExecutionStateError("invocation requires a started execution")
        record.invocations.append(invocation)
        with transaction(self.worker_root, write=True) as db:
            save_execution(db, record)
            db.execute("INSERT OR REPLACE INTO kv(key,value) VALUES(?,?)",
                       (f"job/{record.job_id}/invocation/{len(record.invocations)}", invocation.model_dump_json()))

    def record_terminal(self, terminal: TerminalPayload) -> ExecutionRecord:
        record = self._required()
        if record.state not in ("started", "succeeded", "failed"):
            raise ExecutionStateError(f"cannot finish journal in {record.state} state")
        if (terminal.job_id, terminal.assignment_token) != (
            record.job_id,
            record.assignment_token,
        ):
            raise ExecutionStateError("terminal result does not match the journal assignment")
        payload = terminal.model_dump(mode="json")
        record.state = "succeeded" if isinstance(terminal, Succeeded) else "failed"
        record.result_digest = terminal_digest(terminal)
        record.terminal = _TERMINAL.validate_python(payload)
        self._write(record)
        return record

    def acknowledge(self, job_id: int, state: JobState) -> None:
        record = self._required()
        if record.job_id != job_id or record.state not in ("succeeded", "failed"):
            raise ExecutionStateError("result acknowledgement does not match terminal journal")
        if state not in (JobState.DONE, JobState.FAILED):
            raise ExecutionStateError("result acknowledgement is not terminal")
        if record.acknowledged:
            self.assignment = None
            return
        record.acknowledged = True
        record.retire_after_ack = record.archive_task is not None and state is JobState.DONE
        self._write(record)
        self.assignment = None

    def reconcile_acknowledgement(self) -> None:
        """Retire acknowledged archive evidence; ACKs never mutate a reusable workspace."""
        record = self.load()
        if record is None or not record.acknowledged:
            return
        if record.retire_after_ack:
            with transaction(self.worker_root, write=True) as db:
                db.execute(
                    "UPDATE executions SET deleted=1 WHERE flow_id=? AND job_id=? AND assignment_token=? "
                    "AND acknowledged=1 AND retire_after_ack=1 AND deleted=0",
                    (self.flow_id, record.job_id, record.assignment_token),
                )

    def clear_rejected(self, job_id: int) -> None:
        record = self._required()
        if record.job_id != job_id:
            raise ExecutionStateError("recovery rejection does not match journal")
        if record.state == "received":
            # Explicit controller rejection, not mere receipt, permits a later token to replace it.
            record.acknowledged = True
            self._write(record)
            self.assignment = None
            return
        raise ExecutionStateError("recovery rejected; retain execution evidence for reconciliation")

    def _required(self) -> ExecutionRecord:
        record = self.load()
        if record is None:
            raise ExecutionStateError("worker journal is missing")
        return record

    def _write(self, record: ExecutionRecord) -> None:
        if record.flow_id != self.flow_id:
            raise ExecutionStateError("cannot write another Flow's journal")
        with transaction(self.worker_root, write=True) as db:
            save_execution(db, record)
