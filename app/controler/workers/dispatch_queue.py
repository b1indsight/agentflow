"""Per-connection queues for prepared work, retained through the worker's final receipt."""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass

from app.contracts.protocol import (
    FlowArchived,
    InferenceRequest,
    StopResult,
    SyncSkills,
)
from app.controler.workflow.preparation import ExecutionInputs
from app.domain.models import Job
from app.persistence.assignments import ReconnectClaim
from app.persistence.stops import StopIntent


@dataclass(eq=False)
class Execution:
    flow_id: int
    job_id: int
    token: str
    job: Job | None = None  # A claim can reserve its Flow before the worker proves liveness.
    inputs: ExecutionInputs | None = None  # Cleared before writing to the connection.
    awaiting_start: bool = False
    reconnecting: bool = False
    stop: StopIntent | None = None
    receipt: StopResult | None = None

    def accepts_result(self, job: Job) -> bool:
        """A reconnect reservation may receive a result before any resend is written."""
        if self.reconnecting:
            return job.started_at is not None or job.dispatch_authorized_at is not None
        return self.job is not None and self.inputs is None and not self.awaiting_start


@dataclass(eq=False)
class WorkerJobCall:
    job: Job
    request: FlowArchived


class DispatchQueue:
    """Index the same execution by claim for incoming receipts and by Flow for FIFO sends."""

    def __init__(self) -> None:
        # None groups worker-wide work; Flow-linked inference shares its Flow queue.
        self.flows: dict[int | None, deque[Execution | WorkerJobCall | InferenceRequest | SyncSkills]] = {}
        self.executions: dict[tuple[int, str], Execution] = {}

    def skills(self, message: SyncSkills) -> None:
        queue = self.flows.setdefault(None, deque())
        # A worker-wide inference can already be running. Skills must pass it, in order.
        index = next((i for i, item in enumerate(queue) if not isinstance(item, SyncSkills)), len(queue))
        queue.insert(index, message)

    def pending_skills(self) -> Iterator[SyncSkills]:
        queue = self.flows.get(None)
        while queue and isinstance(queue[0], SyncSkills):
            message = queue.popleft()
            assert isinstance(message, SyncSkills)
            if not queue:
                del self.flows[None]
            yield message

    def waiting_jobs(self) -> tuple[Job, ...]:
        """Workspace reservations to renew until the worker.execute send point."""
        return tuple(entry.job for entry in self.executions.values() if entry.job is not None and entry.inputs is not None)

    def heads(self) -> Iterator[tuple[int | None, Execution | WorkerJobCall | InferenceRequest]]:
        """Re-read each head after any intervening receipt or control message."""
        for flow_id in list(self.flows):
            queue = self.flows.get(flow_id)
            if queue and not isinstance(head := queue[0], SyncSkills):
                yield flow_id, head

    def rotate(self, flow_id: int | None) -> None:
        """Start the next scan with other Flows while retaining this Flow's FIFO."""
        self.flows[flow_id] = self.flows.pop(flow_id)

    def add_worker_job(self, entry: WorkerJobCall) -> None:
        self.flows.setdefault(entry.request.flow_id, deque()).append(entry)

    def remove_worker_job(self, entry: WorkerJobCall) -> None:
        self._remove(entry.request.flow_id, entry)

    def inference(self, job: Job, request: InferenceRequest) -> None:
        self.flows.setdefault(job.flow_id, deque()).append(request)

    def finish_inference(self, job: Job, request: InferenceRequest) -> None:
        self._remove(job.flow_id, request)

    def reserve(self, claim: ReconnectClaim) -> None:
        """Keep later work behind this claim without authorizing it on the new session."""
        self._entry(claim.flow_id, claim.job_id, claim.token).reconnecting = True

    def add(self, job: Job, inputs: ExecutionInputs | None = None) -> Execution:
        assert job.assignment_token is not None
        entry = self._entry(job.required_flow_id, job.id, job.assignment_token)
        entry.job, entry.inputs = job, inputs
        if inputs is None:
            entry.reconnecting = entry.awaiting_start = False
        return entry

    def stopping(self, stop: StopIntent) -> Execution:
        entry = self._entry(stop.flow_id, stop.job_id, stop.assignment_token)
        entry.stop = stop
        return entry

    def _entry(self, flow: int, job_id: int, token: str) -> Execution:
        key = job_id, token
        if key not in self.executions:
            entry = Execution(flow, job_id, token)
            self.executions[key] = entry
            self.flows.setdefault(flow, deque()).append(entry)
        return self.executions[key]

    def remove(self, entry: Execution) -> None:
        del self.executions[entry.job_id, entry.token]
        self._remove(entry.flow_id, entry)

    def _remove(self, flow_id: int | None, entry: Execution | WorkerJobCall | InferenceRequest) -> None:
        queue = self.flows[flow_id]
        queue.remove(entry)
        if not queue:
            del self.flows[flow_id]
