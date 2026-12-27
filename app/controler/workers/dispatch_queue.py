"""Per-connection queues for prepared work, retained through the worker's final receipt."""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from enum import Enum

from app.contracts.protocol.common import StopArguments
from app.contracts.protocol.execution import StopResult, execution_call_id
from app.contracts.protocol.workspace import FlowArchived, SyncSkills
from app.controler.workflow.preparation import ExecutionInputs
from app.domain.models import Job
from app.persistence.stops import StopIntent


class Resource(Enum):
    DEFAULT = "default"
    WORKSPACE = "workspace"


@dataclass(eq=False)
class Execution:
    """One assignment and any stop that must retain its queue position."""

    flow_id: int | None
    job_id: int
    token: str
    job: Job | None = None  # Stop recovery can precede recovery of the execution itself.
    inputs: ExecutionInputs | None = None  # Cleared before writing to the connection.
    awaiting_start: bool = False
    stop: StopIntent | None = None
    receipt: StopResult | None = None
    sent: bool = False
    local_stop: StopArguments | None = None

    @property
    def journaled(self) -> bool:
        return self.job is None or self.job.uses_workspace

    @property
    def resource(self) -> Resource:
        return Resource.DEFAULT if not self.journaled else Resource.WORKSPACE

    @property
    def call_id(self) -> str:
        return execution_call_id(self.job_id, self.token)

    @property
    def stop_fence(self) -> StopArguments | None:
        return self.stop.fence() if self.stop is not None else self.local_stop

    @property
    def ready(self) -> bool:
        return self.stop is None and not self.sent and self.inputs is not None

    def bind(self, job: Job, inputs: ExecutionInputs | None = None) -> None:
        """Attach prepared or recovered work without losing a concurrent stop."""
        flow_id = job.required_flow_id if job.uses_workspace else job.flow_id
        assert (flow_id, job.id, job.assignment_token) == (self.flow_id, self.job_id, self.token)
        self.job, self.inputs = job, inputs

    def dispatched(self) -> None:
        self.inputs = None
        self.sent = True
        self.awaiting_start = True

    def started(self) -> None:
        self.awaiting_start = False

    def stopping(self, stop: StopIntent) -> None:
        """A receipt is valid only for the stop request that produced it."""
        assert (stop.flow_id, stop.job_id, stop.assignment_token) == (self.flow_id, self.job_id, self.token)
        if self.stop is None or self.stop.request_id != stop.request_id:
            self.receipt = None
        self.stop = stop

    def stopped(self, receipt: StopResult) -> None:
        assert self.stop and self.stop.request_id == receipt.result.request_id
        self.receipt = receipt

    def release_job(self) -> None:
        """Leave the stop and its receipt at the same FIFO position."""
        self.job = None
        self.awaiting_start = False


@dataclass(eq=False)
class SessionArchiveCall:
    job: Job
    request: FlowArchived


QueueEntry = Execution | SessionArchiveCall | SyncSkills


class DispatchQueue:
    """Keep per-Flow FIFO order and an identity index over the same executions."""

    def __init__(self) -> None:
        self._limits = {Resource.DEFAULT: 1}
        self._priority = deque(Resource)
        self._flows: dict[int | None, deque[QueueEntry]] = {}
        self._executions: dict[tuple[int, str], Execution] = {}

    def reserved(self, resource: Resource) -> Execution | None:
        return next((entry for entry in self._executions.values() if entry.resource is resource), None)

    def full(self, resource: Resource) -> bool:
        limit = self._limits.get(resource)
        return limit is not None and sum(e.resource is resource for e in self._executions.values()) >= limit

    @staticmethod
    def _resource(entry: QueueEntry) -> Resource:
        return entry.resource if isinstance(entry, Execution) else Resource.WORKSPACE

    def active(self, job_id: int, token: str) -> Execution | None:
        """Include sent or recovered assignments, never unsent reservations."""
        entry = self._executions.get((job_id, token))
        if entry is None or entry.job is None or entry.inputs is not None:
            return None
        return entry

    def get(self, job_id: int, token: str) -> Execution | None:
        """Only workspace executions participate in journal recovery."""
        entry = self._executions.get((job_id, token))
        return None if entry is not None and not entry.journaled else entry

    def executions(self, *, workspace_only: bool = True) -> tuple[Execution, ...]:
        return tuple(entry for entry in self._executions.values() if not workspace_only or entry.journaled)

    def entries(self, flow_id: int | None) -> tuple[QueueEntry, ...]:
        return tuple(self._flows.get(flow_id, ()))

    def heads(self, *, fair: bool = False) -> Iterator[tuple[int | None, QueueEntry]]:
        """Re-read each head after any intervening receipt or control message."""
        flows = list(self._flows)
        if fair:
            flows.sort(key=lambda key: self._priority.index(self._resource(self._flows[key][0])))
        for flow_id in flows:
            if queue := self._flows.get(flow_id):
                yield flow_id, queue[0]

    def rotate(self, flow_id: int | None, *, dispatched: bool = False) -> None:
        """Start the next scan with other Flows while retaining this Flow's FIFO."""
        queue = self._flows.pop(flow_id)
        head = queue[0]
        if dispatched:
            resource = self._resource(head)
            self._priority.remove(resource)
            self._priority.append(resource)
        self._flows[flow_id] = queue

    def enqueue(self, flow_id: int | None, entry: QueueEntry, *, index: int | None = None) -> None:
        """Append by default. An explicit position allows stable priority insertion."""
        if isinstance(entry, Execution) and (
            flow_id != entry.flow_id or (entry.job_id, entry.token) in self._executions
            or self.full(entry.resource)
        ):
            raise ValueError("invalid flow or duplicate execution")
        queue = self._flows.setdefault(flow_id, deque())
        if index is None:
            queue.append(entry)
        else:
            queue.insert(index, entry)
        if isinstance(entry, Execution):
            self._executions[entry.job_id, entry.token] = entry

    def remove(self, flow_id: int | None, entry: QueueEntry) -> bool:
        """Discard only the original object, even for equal protocol messages."""
        queue = self._flows.get(flow_id)
        if not queue:
            return False
        for index, current in enumerate(queue):
            if current is entry:
                del queue[index]
                if isinstance(entry, Execution):
                    del self._executions[entry.job_id, entry.token]
                if not queue:
                    del self._flows[flow_id]
                return True
        return False

    def enqueue_job(self, job: Job, inputs: ExecutionInputs) -> None:
        assert job.assignment_token is not None
        flow_id = job.required_flow_id if job.uses_workspace else job.flow_id
        entry = self._executions.get((job.id, job.assignment_token))
        if entry is None:
            # Capacity checks need a fully bound execution before either index changes.
            entry = Execution(flow_id, job.id, job.assignment_token)
            entry.bind(job, inputs)
            self.enqueue(flow_id, entry)
        elif entry.job is None and job.uses_workspace:
            # A workspace stop may have reserved the position during preparation.
            entry.bind(job, inputs)
        else:
            raise ValueError("duplicate execution")

    def ensure(self, flow_id: int | None, job_id: int, token: str) -> Execution:
        """Reuse the indexed object and its position, or append an empty entry."""
        entry = self._executions.get((job_id, token))
        if entry is None:
            entry = Execution(flow_id, job_id, token)
            self.enqueue(flow_id, entry)
        elif entry.flow_id != flow_id:
            raise ValueError("execution belongs to another flow")
        return entry


def stop_for(dispatch: DispatchQueue, job_id: int) -> StopIntent | None:
    """Find a pending stop by job before validating the incoming token."""
    return next((e.stop for e in dispatch.executions() if e.job_id == job_id and e.stop is not None), None)
