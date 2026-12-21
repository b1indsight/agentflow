"""Per-connection queues for prepared work, retained through the worker's final receipt."""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass

from app.contracts.protocol.execution import StopResult
from app.contracts.protocol.inference import InferenceRequest
from app.contracts.protocol.workspace import FlowArchived, SyncSkills
from app.controler.workflow.preparation import ExecutionInputs
from app.domain.models import Job
from app.persistence.stops import StopIntent


@dataclass(eq=False)
class Execution:
    flow_id: int
    job_id: int
    token: str
    job: Job | None = None  # Stop recovery can precede recovery of the execution itself.
    inputs: ExecutionInputs | None = None  # Cleared before writing to the connection.
    awaiting_start: bool = False
    stop: StopIntent | None = None
    receipt: StopResult | None = None


@dataclass(eq=False)
class SessionArchiveCall:
    job: Job
    request: FlowArchived


class DispatchQueue:
    """Index the same execution by claim for incoming receipts and by Flow for FIFO sends."""

    def __init__(self) -> None:
        # None groups worker-wide work; Flow-linked inference shares its Flow queue.
        self.flows: dict[int | None, deque[Execution | SessionArchiveCall | InferenceRequest | SyncSkills]] = {}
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

    def heads(self) -> Iterator[tuple[int | None, Execution | SessionArchiveCall | InferenceRequest]]:
        """Re-read each head after any intervening receipt or control message."""
        for flow_id in list(self.flows):
            queue = self.flows.get(flow_id)
            if queue and not isinstance(head := queue[0], SyncSkills):
                yield flow_id, head

    def rotate(self, flow_id: int | None) -> None:
        """Start the next scan with other Flows while retaining this Flow's FIFO."""
        self.flows[flow_id] = self.flows.pop(flow_id)

    def add_session_archive(self, entry: SessionArchiveCall) -> None:
        self.flows.setdefault(entry.request.flow_id, deque()).append(entry)

    def remove_session_archive(self, entry: SessionArchiveCall) -> None:
        self._remove(entry.request.flow_id, entry)

    def inference(self, job: Job, request: InferenceRequest) -> None:
        self.flows.setdefault(job.flow_id, deque()).append(request)

    def finish_inference(self, job: Job, request: InferenceRequest) -> None:
        self._remove(job.flow_id, request)

    def add(self, job: Job, inputs: ExecutionInputs | None = None) -> Execution:
        assert job.assignment_token is not None
        entry = self._entry(job.required_flow_id, job.id, job.assignment_token)
        entry.job, entry.inputs = job, inputs
        return entry

    def reserve_recovery(self, job: Job) -> None:
        """Hold this Flow's FIFO position without authorizing execution or a result route."""
        assert job.assignment_token is not None
        self._entry(job.required_flow_id, job.id, job.assignment_token)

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

    def _remove(self, flow_id: int | None, entry: Execution | SessionArchiveCall | InferenceRequest) -> None:
        queue = self.flows[flow_id]
        queue.remove(entry)
        if not queue:
            del self.flows[flow_id]
