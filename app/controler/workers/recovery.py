"""Reconcile worker execution reports across registration and subsequent acknowledgements."""

from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Literal

from loguru import logger

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.execution import Failed, RecoveryDescriptor, Succeeded, TerminalPayload
from app.contracts.receipts import decode_result_inbox
from app.controler.workers.dispatch_queue import DispatchQueue
from app.domain.models import Job, JobState, WorkerRecord, WorkerStatus
from app.persistence.assignments import AssignmentStore
from app.persistence.jobs import JobStore
from app.persistence.stops import StopIntent, StopStore
from app.persistence.workers import WorkerStore
from app.telemetry.metrics import Metrics
from app.telemetry.tracing import execution_span, remote_parent

_TERMINAL = (JobState.DONE, JobState.FAILED)


def _journaled_jobs(slots: list[WorkerRecord]) -> Iterator[int]:
    """The default slot can retain a pending result but never has a replayable journal."""
    for slot in slots:
        if slot.repository is not None and slot.current_job_id is not None:
            yield slot.current_job_id


class RecoveryAction(Enum):
    """Next operation on a report. Store writes can still deny recovery."""

    REJECT_ASSIGNMENT = auto()
    REJECT_DIGEST = auto()
    REPLAY_APPLIED = auto()
    REQUEUE = auto()
    RETAIN = auto()
    RESUME = auto()
    REPLAY = auto()


def decide(worker_id: str, report: RecoveryDescriptor, job: Job | None) -> RecoveryAction:
    """Choose the next operation after ruling out a stop. Store writes remain authoritative."""
    if (job is None or not job.uses_workspace or job.assigned_worker_id != worker_id
            or job.assignment_token != report.assignment_token):
        return RecoveryAction.REJECT_ASSIGNMENT
    if job.result_digest is not None and report.result_digest is not None:
        if job.result_digest != report.result_digest:
            return RecoveryAction.REJECT_DIGEST
        if job.result_applied_at is not None and job.state in _TERMINAL:
            return RecoveryAction.REPLAY_APPLIED
    if report.state == "received":
        return RecoveryAction.REQUEUE
    if report.state == "started":
        return RecoveryAction.RESUME if report.executor_active else RecoveryAction.RETAIN
    return RecoveryAction.REPLAY


class RecoveryResult(Enum):
    """Observed outcome for one assignment, distinct from a proposed action."""

    AWAITING_REPORT = auto()
    RETAINED = auto()
    AWAITING_REPLAY = auto()
    AWAITING_RESULT_ACK = auto()
    AWAITING_STOP_ACK = auto()
    RESUMED = auto()
    REQUEUED = auto()
    REJECTED = auto()
    RESULT_CONFIRMED = auto()
    STOP_CONFIRMED = auto()
    SUPERSEDED = auto()
    RETIRED = auto()

    @property
    def settled(self) -> bool:
        return self in (self.RESUMED, self.REQUEUED, self.REJECTED, self.RESULT_CONFIRMED,
                        self.STOP_CONFIRMED, self.SUPERSEDED, self.RETIRED)


@dataclass(frozen=True)
class RecoveryEntry:
    """One assignment's evidence and conclusion, independent of Job completion."""

    job_id: int
    assignment_token: str
    result: RecoveryResult
    state: JobState | None = None
    report: RecoveryDescriptor | None = None
    request_id: str | None = None
    reason: str | None = None
    next_check: datetime | None = None


@dataclass(frozen=True)
class RecoveryLedger:
    """Snapshot of server assignments and outstanding stops at connection publication."""

    worker_id: str
    epoch: str
    entries: tuple[RecoveryEntry, ...]


@dataclass(frozen=True)
class RecoveryBatch:
    """Changed entries for this reconciliation step."""

    entries: tuple[RecoveryEntry, ...] = ()


@dataclass(frozen=True)
class RecoveryUpdate:
    """Local event emitted only after the corresponding protocol checks succeed."""

    epoch: str
    job_id: int
    assignment_token: str
    event: Literal["started", "result_received", "result_confirmed", "stopping", "stop_confirmed"]
    request_id: str | None = None


def _awaiting_stop(stop: StopIntent, report: RecoveryDescriptor | None = None) -> RecoveryEntry:
    return RecoveryEntry(stop.job_id, stop.assignment_token, RecoveryResult.AWAITING_STOP_ACK,
                         report=report, request_id=stop.request_id, reason="waiting for stop confirmation")


def _refresh(entry: RecoveryEntry, job: Job | None, stop: StopIntent | None, worker_id: str) -> RecoveryEntry:
    """Apply the same durable evidence at publication, inventory completion and each due check."""
    if entry.request_id is not None:
        return entry
    if stop is not None and stop.assignment_token == entry.assignment_token:
        return _awaiting_stop(stop, entry.report)
    if job is None:
        return entry
    entry = replace(entry, state=job.state)
    if job.state is JobState.QUEUED and job.assignment_token is None:
        return replace(entry, result=RecoveryResult.REQUEUED, reason=None)
    if job.assignment_token != entry.assignment_token or job.assigned_worker_id != worker_id:
        return replace(entry, result=RecoveryResult.SUPERSEDED, reason=None)
    if entry.result in (RecoveryResult.AWAITING_REPLAY, RecoveryResult.AWAITING_RESULT_ACK):
        return entry

    # Retirement preserves the assignment identity. Only a never-dispatched job can
    # finish without a receipt or a stop handshake.
    if job.result_received_at is None:
        if (job.state in _TERMINAL and job.started_at is None and job.dispatch_authorized_at is None
                and job.result_payload is None and job.result_digest is None and job.result_applied_at is None):
            return replace(entry, result=RecoveryResult.RETIRED, reason="retired before dispatch")
        return entry
    if job.result_payload is None or job.result_digest is None:
        return entry
    try:
        inbox = decode_result_inbox(
            job.result_payload, job_id=job.id, assignment_token=job.assignment_token, result_digest=job.result_digest,
        )
    except ValueError:
        # A corrupt receipt cannot establish its source or prove that the writer exited.
        return replace(entry, reason="invalid result inbox")
    if inbox.source == "control":
        if job.started_at is None and job.state in _TERMINAL and job.result_applied_at is not None:
            return replace(entry, result=RecoveryResult.RETIRED, reason="controller result applied before start")
        return entry
    if entry.result is RecoveryResult.RETAINED:
        return replace(entry, result=RecoveryResult.AWAITING_RESULT_ACK, reason="waiting for result confirmation")
    return entry


@dataclass(frozen=True)
class RecoveryTransport:
    """Connection operations available during recovery, without access to the session or routes."""

    begin_stop: Callable[[StopIntent], Awaitable[None]]
    reject: Callable[[int, str], Awaitable[None]]
    expect_result: Callable[[int, str], None]


@dataclass
class WorkerRecovery:
    """Coordinate one connection's recovery using its original assignment fences."""

    worker_id: str
    epoch: str
    jobs: JobStore
    stops: StopStore
    assignments: AssignmentStore
    dispatch: DispatchQueue
    metrics: Metrics | None
    transport: RecoveryTransport
    workers: WorkerStore
    now: Callable[[], datetime]
    interval: timedelta
    _entries: dict[tuple[int, str], RecoveryEntry] = field(default_factory=dict, init=False)
    _reported: set[int] = field(default_factory=set, init=False)

    def clear(self) -> None:
        """Drop evidence when the connection no longer owns its epoch."""
        self._entries.clear()
        self._reported.clear()

    def build_ledger(self) -> RecoveryLedger:
        """Snapshot server assignments once the new connection has been published."""
        self.clear()
        for job_id in _journaled_jobs(self.workers.list_workspaces(self.worker_id)):
            job = self.jobs.get_job(job_id)
            if job and job.assignment_token and job.assigned_worker_id == self.worker_id:
                entry = RecoveryEntry(job.id, job.assignment_token, RecoveryResult.AWAITING_REPORT,
                                      reason="waiting for inventory")
                current = _refresh(entry, job, None, self.worker_id)
                if not current.result.settled:
                    self._record(current)
        for stop in self.stops.pending_for_worker(self.worker_id):
            self._record(_awaiting_stop(stop))
        return RecoveryLedger(self.worker_id, self.epoch, tuple(self._entries.values()))

    def pending(self) -> tuple[RecoveryEntry, ...]:
        """Return only assignments that still need evidence or an acknowledgement."""
        return tuple(e for e in self._entries.values() if not e.result.settled)

    def _record(self, entry: RecoveryEntry, now: datetime | None = None) -> RecoveryEntry:
        deadline = None if entry.result.settled else (now or self.now()) + self.interval
        entry = replace(entry, next_check=deadline)
        self._entries[entry.job_id, entry.assignment_token] = entry
        return entry

    async def reconcile(self, reports: list[RecoveryDescriptor], *, final: bool) -> RecoveryBatch:
        """Resolve reports in wire order. Only the final inventory can prove omission."""
        entries: list[RecoveryEntry] = []
        stops = {s.job_id: s for s in self.stops.pending_for_worker(self.worker_id)} if reports or final else {}
        for report in reports:
            self._reported.add(report.job_id)
            stop = stops.get(report.job_id)
            if stop is None and report.stop_request_id is not None:
                stop = self.stops.receipt_request(self.worker_id, report.stop_request_id)
            if stop is not None:
                await self.transport.begin_stop(stop)
                entry = _awaiting_stop(stop, report)
            else:
                entry = await self._inventory_entry(report)
            if entry.result is RecoveryResult.REJECTED:
                # A rejected journal does not discharge the server's own assignment.
                entries.append(entry)
                continue
            existing = self._entries.get((entry.job_id, entry.assignment_token))
            if existing is None or not existing.result.settled:
                entries.append(self._record(entry))
        if final:
            entries.extend(self._finish_inventory(stops))
            self._reported.clear()
            # A long inventory must not consume the first synchronization interval.
            ready_at = self.now()
            for pending in self.pending():
                self._record(pending, ready_at)
        return RecoveryBatch(tuple(entries))

    def _finish_inventory(self, stops: dict[int, StopIntent]) -> list[RecoveryEntry]:
        """Re-read slots after all pages, preserving rejected reports as seen."""
        changed: list[RecoveryEntry] = []
        for job_id in _journaled_jobs(self.workers.list_workspaces(self.worker_id)):
            if job_id in self._reported:
                continue
            job = self.jobs.get_job(job_id)
            if job is None or job.assignment_token is None or job.assigned_worker_id != self.worker_id:
                continue
            # A validated receipt can arrive while inventory pages are still in flight.
            previous = self._entries.get((job_id, job.assignment_token))
            if previous is not None and previous.result is not RecoveryResult.AWAITING_REPORT:
                continue
            entry = RecoveryEntry(job_id, job.assignment_token, RecoveryResult.RETAINED, reason="missing journal")
            entry = _refresh(entry, job, stops.get(job_id), self.worker_id)
            if previous is not None or entry.result is not RecoveryResult.RETIRED:
                changed.append(self._record(entry))

        # A released slot vanishes from the final inventory. Recheck its original
        # assignment too, without requeueing a replacement or a rejected report.
        for entry in self.pending():
            if entry.result is RecoveryResult.AWAITING_REPORT and entry.report is None:
                missing = replace(entry, result=RecoveryResult.RETAINED, reason="no matching journal")
                job = self.jobs.get_job(entry.job_id)
                current = _refresh(missing, job, stops.get(entry.job_id), self.worker_id)
                changed.append(self._record(current))
        return changed

    async def _inventory_entry(self, report: RecoveryDescriptor) -> RecoveryEntry:
        """Validate evidence without renewing, routing or releasing a job."""
        job_id, token = report.job_id, report.assignment_token
        job = self.jobs.get_job(job_id)
        action = decide(self.worker_id, report, job)

        def outcome(result: RecoveryResult, reason: str | None = None) -> RecoveryEntry:
            return RecoveryEntry(job_id, token, result, state=job.state if job else None, report=report, reason=reason)

        async def reject(reason: str) -> RecoveryEntry:
            await self.transport.reject(job_id, reason)
            return outcome(RecoveryResult.REJECTED, reason)

        if action is RecoveryAction.REJECT_ASSIGNMENT:
            return await reject("assignment fence expired")
        if action is RecoveryAction.REJECT_DIGEST:
            return await reject("recovery result conflicts with persisted digest")

        if action in (RecoveryAction.REQUEUE, RecoveryAction.RETAIN):
            return outcome(RecoveryResult.RETAINED, "waiting for execution evidence")

        # Polling may start before the worker receives Registered. Hold the Flow
        # against subsequent dispatch without authorizing the execution.
        assert job is not None
        assert job.assignment_token is not None
        self.dispatch.ensure(job.required_flow_id, job.id, job.assignment_token)
        if action is RecoveryAction.RESUME:
            return outcome(RecoveryResult.AWAITING_REPORT, "waiting for live execution")
        return outcome(RecoveryResult.AWAITING_REPLAY, "waiting for terminal payload")

    def verify_stored_result(self, job_id: int, token: str) -> tuple[Job, TerminalPayload]:
        """Validate durable worker evidence against the original assignment and epoch."""
        job = self.jobs.get_job(job_id)
        if (
            job is None
            or job.assigned_worker_id != self.worker_id
            or job.assignment_token != token
            or job.result_payload is None
            or job.result_digest is None
        ):
            raise ProtocolViolation("result acceptance has no matching durable result")
        try:
            inbox = decode_result_inbox(
                job.result_payload,
                job_id=job.id,
                assignment_token=token,
                result_digest=job.result_digest,
            )
        except ValueError as error:
            raise ProtocolViolation("result acceptance conflicts with durable inbox") from error
        if inbox.source != "worker" or not isinstance(inbox.terminal, (Succeeded, Failed)):
            raise ProtocolViolation("result acceptance requires a remote execution result")
        if self.assignments.record_assignment_result(
            job.id,
            self.worker_id,
            token,
            self.epoch,
            inbox.terminal,
        ) in {"conflict", "rejected"}:
            raise ProtocolViolation("result acceptance has invalid assignment/result identity")
        return job, inbox.terminal

    def synchronize(
        self, job_id: int, token: str, *, digest: str | None = None, traceparent: str | None = None,
    ) -> None:
        """Bind a reported execution on its first live message, never on inventory alone."""
        entry = self._entries.get((job_id, token))
        if entry is None or entry.result.settled or entry.request_id or entry.report is None:
            return
        report = entry.report
        if digest is not None:
            if report.result_digest is not None and report.result_digest != digest:
                raise ProtocolViolation("result conflicts with registration digest")
        elif report.state != "started" or not report.executor_active:
            return
        route = self.dispatch.get(job_id, token)
        if route is not None and (route.job is not None or route.stop is not None):
            return
        job = self.jobs.get_job(job_id)
        # Execution can finish between inventory and the first live message.
        if digest is not None and report.result_digest is None:
            report = report.model_copy(update={"result_digest": digest})
        action = decide(self.worker_id, report, job)
        if action is RecoveryAction.REJECT_DIGEST:
            raise ProtocolViolation("result conflicts with persisted digest")
        if job is None or action not in (RecoveryAction.RESUME, RecoveryAction.REPLAY, RecoveryAction.REPLAY_APPLIED):
            raise ProtocolViolation("assignment cannot be synchronized")
        with execution_span(
            "recovery", job=job, parent=remote_parent(traceparent), replay=digest is not None,
        ) as span:
            span.set_attribute("agentflow.recovery_action", action.name.lower())
            if action is RecoveryAction.REPLAY_APPLIED:
                self.verify_stored_result(job.id, token)
                if self.metrics is not None:
                    self.metrics.replays.inc()
                logger.bind(event="job_result", reason_code="ok", job_id=job.id, flow_id=job.flow_id,
                            worker_id=self.worker_id, epoch=self.epoch).info("")
                self.dispatch.ensure(job.required_flow_id, job_id, token).bind(job)
                return
            if not self.assignments.resume_assignment(job_id, self.worker_id, token, self.epoch):
                raise ProtocolViolation("assignment can no longer be resumed")
            self.dispatch.ensure(job.required_flow_id, job_id, token).bind(job)
            if digest is None:
                self.transport.expect_result(job_id, token)
                self._record(replace(entry, result=RecoveryResult.RESUMED, reason=None))

    def update(self, report: RecoveryUpdate) -> RecoveryBatch:
        """Consume only validated events for a pending assignment of this connection."""
        entry = self._entries.get((report.job_id, report.assignment_token))
        if report.epoch != self.epoch or entry is None or entry.result.settled:
            return RecoveryBatch()
        if report.event == "stopping" and report.request_id and entry.request_id is None:
            updated = replace(entry, result=RecoveryResult.AWAITING_STOP_ACK, request_id=report.request_id,
                              reason="waiting for stop confirmation")
        elif entry.request_id is not None:
            if report.event != "stop_confirmed" or report.request_id != entry.request_id:
                return RecoveryBatch()
            updated = replace(entry, result=RecoveryResult.STOP_CONFIRMED, reason=None)
        elif report.event == "result_confirmed":
            updated = replace(entry, result=RecoveryResult.RESULT_CONFIRMED, reason=None)
        elif report.event == "result_received" and entry.result is not RecoveryResult.AWAITING_RESULT_ACK:
            updated = replace(entry, result=RecoveryResult.AWAITING_RESULT_ACK, reason="waiting for result confirmation")
        elif report.event == "started" and entry.result is RecoveryResult.RETAINED:
            updated = replace(entry, result=RecoveryResult.RESUMED, reason=None)
        else:
            return RecoveryBatch()
        return RecoveryBatch((self._record(updated),))

    def reconcile_due(self, now: datetime) -> RecoveryBatch:
        """Refresh due evidence without resending messages or duplicating the lease sweeper."""
        due = [e for e in self.pending() if e.next_check is not None and e.next_check <= now]
        if not due:
            return RecoveryBatch()
        slots = self.workers.list_workspaces(self.worker_id)
        if not slots or slots[0].connection_epoch != self.epoch or slots[0].status not in (
            WorkerStatus.ONLINE, WorkerStatus.BUSY,
        ):
            self.clear()
            return RecoveryBatch()
        stops = {(s.job_id, s.assignment_token): s for s in self.stops.pending_for_worker(self.worker_id)}
        owned = set(_journaled_jobs(slots))
        entries = []
        for entry in due:
            stop = stops.get((entry.job_id, entry.assignment_token))
            job = self.jobs.get_job(entry.job_id)
            updated = _refresh(entry, job, stop, self.worker_id)
            if updated.result is RecoveryResult.AWAITING_REPORT:
                updated = replace(updated, result=RecoveryResult.RETAINED, reason="live execution not yet confirmed")
            if (updated.result is RecoveryResult.RETAINED and job is not None and job.started_at is None
                    and job.id in owned and (entry.report is None or entry.report.state == "received")
                    and self.assignments.requeue_assignment(job.id, self.worker_id, entry.assignment_token, self.epoch)):
                updated = replace(updated, result=RecoveryResult.REQUEUED, state=JobState.QUEUED, reason=None)
            if updated.result.settled:
                reservation = self.dispatch.get(entry.job_id, entry.assignment_token)
                if reservation is not None and reservation.job is None and reservation.stop is None:
                    self.dispatch.remove(reservation.flow_id, reservation)
            entries.append(self._record(updated, now))
        return RecoveryBatch(tuple(entries))
