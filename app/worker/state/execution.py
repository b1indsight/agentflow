"""Execution state and durable recovery evidence, independent of a connection's lifetime."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from pydantic import SecretStr

from app.contracts.protocol.common import StopArguments
from app.contracts.protocol.execution import (
    AssignmentArguments,
    ExecutionResult,
    ExecutionStopped,
    Failed,
    Succeeded,
    TerminalPayload,
    WorkspaceInitTask,
    terminal_digest,
)
from app.domain.ask import AskError
from app.domain.models import JobState, VcsKind, WorkspaceBinding
from app.worker.state.database import (
    ExecutionStateError,
    load_execution,
    read_execution,
    save_execution,
    transaction,
)
from app.worker.state.record import AgentInvocationRecord, ExecutionRecord


class PendingStopError(ExecutionStateError):
    """A pending stop receipt still owns this Flow."""


class ExecutionState:
    """Own exactly one Flow's durable evidence, independent of other concurrent executions.

    The runtime holds the worker-root lock across recovery and execution.
    """

    def __init__(self, worker_root: Path, flow_id: int | None) -> None:
        if flow_id is not None and (type(flow_id) is not int or flow_id <= 0):
            raise ValueError("journal Flow must be a positive integer")
        self.worker_root = worker_root
        self._opened_root: tuple[str, int, int] | None = None
        self._flow_id = flow_id
        self._memory: ExecutionRecord | None = None
        self.assignment: AssignmentArguments | None = None
        # Any issued token may be echoed much later in the agent's terminal output.
        self.push_tokens: set[SecretStr] = set()

    @property
    def journaled(self) -> bool:
        return self._flow_id is not None

    @property
    def flow_id(self) -> int:
        if self._flow_id is None:
            raise ExecutionStateError("connection-local execution has no journal")
        return self._flow_id

    def coding_vcs(self, attempt_id: int) -> VcsKind | None:
        with transaction(self.worker_root) as db:
            row = db.execute("SELECT value FROM kv WHERE key=?", (f"attempt/{attempt_id}/vcs",)).fetchone()
        return VcsKind(row[0]) if row else None

    def bind_coding_vcs(self, attempt_id: int, backend: VcsKind) -> None:
        with transaction(self.worker_root, write=True) as db:
            db.execute("INSERT OR IGNORE INTO kv(key,value) VALUES(?,?)", (f"attempt/{attempt_id}/vcs", backend.value))

    @classmethod
    def scan(cls, root: Path) -> list[int]:
        """Load live journal owners. Old archive records remain available by Flow ID."""
        with transaction(root) as db:
            owners = []
            for row in db.execute("SELECT * FROM executions WHERE archive_task IS NULL ORDER BY flow_id"):
                owner = read_execution(row).flow_id
                assert owner is not None
                owners.append(owner)
            return owners

    @classmethod
    def flow_for_job(cls, root: Path, job_id: int) -> int | None:
        """Locate the live Flow owning a job without decoding other execution journals."""
        # SQLite v11 retains the existing schema without adding secondary indexes;
        # filter using scalar columns only so no execution JSON is parsed.
        with transaction(root) as db:
            row = db.execute(
                "SELECT flow_id FROM executions WHERE job_id=? AND archive_task IS NULL "
                "ORDER BY flow_id LIMIT 1",
                (job_id,),
            ).fetchone()
        return int(row[0]) if row is not None else None

    @classmethod
    def has_unsettled_workspace(cls, root: Path, workspace_id: str, *, exclude_flow: int) -> bool:
        """Check whether another live Flow still holds an unsettled record on this workspace."""
        # SQLite v11 retains the existing schema without adding secondary indexes; filter out
        # terminal/acknowledged-received rows first, then validate candidate rows with the
        # canonical journal decoder so noncanonical or corrupted stop/workspace evidence fails closed.
        with transaction(root) as db:
            rows = db.execute(
                "SELECT * FROM executions "
                "WHERE flow_id != ? AND archive_task IS NULL "
                "AND state IN ('received', 'started') "
                "AND NOT (state = 'received' AND acknowledged != 0)",
                (exclude_flow,),
            ).fetchall()
        for row in rows:
            record = read_execution(row)
            if (
                record.workspace is not None
                and record.workspace.workspace == workspace_id
                and record.stopped is None
            ):
                return True
        return False

    @classmethod
    def root_identity(
        cls, worker_root: Path, expected: tuple[str, int, int] | None = None,
    ) -> tuple[str, int, int]:
        """Return the root directory identity and fail if a pinned root was replaced."""
        if worker_root.is_symlink():
            raise ExecutionStateError("worker journal root is a symlink")
        root = worker_root.resolve()
        if expected is None:
            root.mkdir(parents=True, exist_ok=True)
        stat = root.stat()
        identity = str(root), stat.st_dev, stat.st_ino
        if expected is not None and expected != identity:
            raise ExecutionStateError("worker root changed during execution")
        return identity

    @property
    def pinned_root(self) -> tuple[str, int, int] | None:
        return self._opened_root

    def validate_recovery(
        self, job_id: int, token: str, record: ExecutionRecord | None = None,
    ) -> ExecutionRecord:
        record = record or self._required()
        if (record.job_id, record.assignment_token) != (job_id, token):
            raise ExecutionStateError("recovery response does not match the worker session")
        return record

    def _assigned_record(self, assignment: AssignmentArguments, record: ExecutionRecord) -> ExecutionRecord:
        if (
            self.assignment is not assignment
            or (record.job_id, record.assignment_token) != (assignment.job_id, assignment.assignment_token)
            or record.workspace != assignment.binding
        ):
            raise ExecutionStateError("assignment does not match the worker session")
        return record

    def workspace_target(self, assignment: AssignmentArguments) -> WorkspaceBinding:
        """Return the exact target recorded before this job started, even before preparation."""
        record = self._assigned_record(assignment, self._required())
        if record.state != "started" or record.workspace is None:
            raise ExecutionStateError("workspace requires a started assignment")
        return record.workspace

    def verify_active(self, assignment: AssignmentArguments) -> ExecutionRecord:
        """Confirm the pinned root and live journal still match the active started assignment."""
        record = self._assigned_record(assignment, self._required())
        if record.state != "started" or record.acknowledged or record.stopped is not None:
            raise ExecutionStateError("assignment does not match the worker session")
        return record

    def resume(self, *, executor_active: bool, record: ExecutionRecord | None = None) -> None:
        """Validate a reconnect against the original in-memory assignment."""
        if self.assignment is None:
            raise ExecutionStateError("serve resumed an assignment without a live executor")
        record = self._assigned_record(self.assignment, record or self._required())
        # A live task may finish after Register but before the resume decision. Its durable
        # result can rebind only with the original in-memory assignment, never after restart.
        if record.terminal is not None and not record.acknowledged and record.stopped is None:
            return
        if not executor_active:
            raise ExecutionStateError("serve resumed an assignment without a live executor")

    def complete(self, outcome: ExecutionResult | Exception, record: ExecutionRecord | None = None) -> ExecutionRecord:
        """Redact the ephemeral push capability before persisting any execution outcome."""
        assignment = self.assignment
        if assignment is None:
            raise ExecutionStateError("active assignment is missing")
        if isinstance(outcome, Exception):
            terminal: TerminalPayload = Failed(
                job_id=assignment.job_id,
                assignment_token=assignment.assignment_token,
                error=outcome.failure if isinstance(outcome, AskError) and not self.journaled else str(outcome),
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
        record = self.record_terminal(terminal, record)
        self.push_tokens.clear()
        return record

    def load(self) -> ExecutionRecord | None:
        if not self.journaled:
            return self._memory
        self._root_identity()
        with transaction(self.worker_root) as db:
            return load_execution(db, self.flow_id)

    @contextmanager
    def _edit(self, snapshot: ExecutionRecord | None = None) -> Iterator[ExecutionRecord]:
        """Validate and update the current evidence under the same SQLite write lock."""
        if not self.journaled:
            assert self._memory is not None
            yield self._memory
            return
        self._root_identity()
        with transaction(self.worker_root, write=True) as db:
            current = load_execution(db, self.flow_id, snapshot)
            if current is None:
                raise ExecutionStateError("worker journal is missing")
            yield current
            if snapshot != current:
                save_execution(db, current)

    def record_received(
        self, assignment: AssignmentArguments, previous: ExecutionRecord | None = None,
    ) -> ExecutionRecord:
        if assignment.journaled != self.journaled:
            raise ExecutionStateError("assignment scope mismatch")
        if not self.journaled:
            # The connection owns this record. It never enters SQLite or recovery.
            self._memory = ExecutionRecord(
                job_id=assignment.job_id, flow_id=None, execution_nonce=uuid4().hex,
                trace_id=assignment.trace_id, attempt_id=assignment.log_attempt_id,
                assignment_token=assignment.assignment_token, state="received", root_identity=None)
            self.assignment = assignment
            return self._memory
        if assignment.flow_id != self.flow_id:
            raise ExecutionStateError("assignment does not match this Flow journal")
        self._root_identity()
        with transaction(self.worker_root, write=True) as db:
            previous = load_execution(db, self.flow_id, previous)
            record = self._receive(assignment, previous)
            if record is not previous:
                save_execution(db, record)
        if record is not previous:
            self.push_tokens.clear()
        self.assignment = assignment
        return record

    def _receive(self, assignment: AssignmentArguments, previous: ExecutionRecord | None) -> ExecutionRecord:
        agent = None if isinstance(assignment.task, WorkspaceInitTask) else assignment.task.coding_agent
        selected = assignment.binding
        if previous is not None and not previous.acknowledged:
            if previous.stopped is not None:
                raise PendingStopError("cannot replace unacknowledged execution evidence")
            if (previous.job_id, previous.assignment_token, previous.workspace, previous.coding_agent) == (
                assignment.job_id, assignment.assignment_token, selected, agent,
            ) and previous.state == "received":
                return previous
            raise ExecutionStateError("cannot replace unacknowledged execution evidence")
        if previous is not None and previous.job_id == assignment.job_id and (
            previous.assignment_token == assignment.assignment_token
            or previous.state != "received"
        ):
            raise ExecutionStateError("settled assignment cannot execute again")
        bound = bool(
            previous is not None
            and previous.workspace_bound
            and not isinstance(assignment.task, WorkspaceInitTask)
        )
        if bound and previous is not None and previous.workspace != selected:
            raise ExecutionStateError("assignment target differs from original workspace")
        return ExecutionRecord(
            job_id=assignment.job_id,
            trace_id=assignment.trace_id,
            attempt_id=assignment.log_attempt_id,
            flow_id=self.flow_id,
            assignment_token=assignment.assignment_token,
            state="received",
            execution_nonce=uuid4().hex,
            coding_agent=agent,
            root_identity=self._root_identity(),
            workspace=selected,
            workspace_bound=bound,
        )

    def record_stopped(self, receipt: ExecutionStopped) -> None:
        with self._edit() as record:
            if (record.job_id, record.flow_id, record.assignment_token, record.execution_nonce) != (
                receipt.job_id,
                receipt.flow_id,
                receipt.assignment_token,
                receipt.execution_nonce,
            ):
                raise ExecutionStateError("stop receipt does not match owned execution")
            record.stopped = receipt
            record.acknowledged = False
        self.push_tokens.clear()

    def acknowledge_stop(self, accepted: StopArguments, record: ExecutionRecord | None = None) -> None:
        with self._edit(record) as current:
            if current.stopped is None or (
                current.stopped.request_id,
                current.stopped.flow_id,
                current.stopped.job_id,
                current.stopped.assignment_token,
            ) != (accepted.request_id, accepted.flow_id, accepted.job_id, accepted.assignment_token):
                raise ExecutionStateError("stop acknowledgement does not match receipt")
            current.acknowledged = True
        self.assignment = None

    def bind_workspace(self, binding: WorkspaceBinding) -> None:
        """Fix the allocation fence before coding; the same Flow may not silently move."""
        with self._edit() as record:
            if record.state != "started" or binding != record.workspace:
                raise ExecutionStateError("workspace does not match the journal allocation")
            record.workspace_bound = True

    def _root_identity(self) -> tuple[str, int, int]:
        identity = self.root_identity(self.worker_root, self._opened_root)
        if self._opened_root is None:
            self._opened_root = identity
        return identity

    def record_started(self) -> ExecutionRecord:
        with self._edit() as record:
            if record.state != "received":
                raise ExecutionStateError(f"cannot start journal in {record.state} state")
            record.state = "started"
        return record

    def record_invocation(self, invocation: AgentInvocationRecord) -> None:
        """Keep invocation details on the owning worker for this job."""
        with self._edit() as record:
            if record.state != "started":
                raise ExecutionStateError("invocation requires a started execution")
            record.invocations.append(invocation)

    def record_terminal(self, terminal: TerminalPayload, record: ExecutionRecord | None = None) -> ExecutionRecord:
        with self._edit(record) as current:
            if current.state not in ("started", "succeeded", "failed"):
                raise ExecutionStateError(f"cannot finish journal in {current.state} state")
            if (terminal.job_id, terminal.assignment_token) != (
                current.job_id,
                current.assignment_token,
            ):
                raise ExecutionStateError("terminal result does not match the journal assignment")
            current.state = "succeeded" if isinstance(terminal, Succeeded) else "failed"
            current.result_digest = terminal_digest(terminal)
            current.terminal = terminal
        return current

    def acknowledge(self, job_id: int, state: JobState, record: ExecutionRecord | None = None) -> None:
        with self._edit(record) as current:
            if current.job_id != job_id or current.state not in ("succeeded", "failed"):
                raise ExecutionStateError("result acknowledgement does not match terminal journal")
            if state not in (JobState.DONE, JobState.FAILED):
                raise ExecutionStateError("result acknowledgement is not terminal")
            current.acknowledged = True
        self.assignment = None

    def clear_rejected(self, job_id: int, record: ExecutionRecord | None = None) -> None:
        with self._edit(record) as current:
            if current.job_id != job_id:
                raise ExecutionStateError("recovery rejection does not match journal")
            if current.state != "received":
                raise ExecutionStateError("recovery rejected; retain execution evidence for reconciliation")
            # Explicit controller rejection permits a later token to replace this delivery.
            current.acknowledged = True
        self.assignment = None

    def _required(self) -> ExecutionRecord:
        record = self.load()
        if record is None:
            raise ExecutionStateError("worker journal is missing")
        return record
