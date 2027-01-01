"""Real PostgreSQL, Session endpoints and local Git slots; no external coding service."""

import asyncio
import shutil
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.communication.gateway import Gateway
from app.communication.inprocess import in_process_transport_pair
from app.communication.session import Session
from app.contracts.protocol import messages as wire_messages
from app.contracts.protocol.workspace import ProvisionResult
from app.contracts.validation import parse_worker_input
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.transport import control_ack
from app.domain.models import ArchiveReason, JobKind, JobState
from app.domain.scheduling.resources import GiB, ResourceSnapshot
from app.persistence.database import required
from app.worker.execution.executor import WorkerExecutor
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.runtime import WorkerRuntime
from app.worker.state.execution import ExecutionState
from tests.async_helpers import wait_signal
from tests.fakes import StubExecutor
from tests.github import RecordingGitHub
from tests.test_coordinator import coordinator
from tests.test_worker_workspaces import managed_seed
from tests.worker_fixtures import worker_settings
from tests.worker_storage import journal_json, prepare_workspace


class ControlledWorker(WorkerRuntime):
    def inference_capability(self) -> None:
        """The controlled executor only services workspace jobs."""
        return

    def __init__(self, root: Path, limit: int) -> None:
        super().__init__(worker_settings(
            root, worker_id="worker-a", worker_token="test", worker_repo_workspace_limit=limit,
            worker_execution_limit=2 * limit,
        ))
        self.progress = asyncio.Event()
        self.running: dict[int, Path] = {}
        self.finish: dict[int, asyncio.Event] = {}

    async def wait_for_progress(self, *tasks: asyncio.Task) -> None:
        self.progress.clear()
        await wait_signal(self.progress, *tasks, timeout=10)

    def _create_execution(self, flow_id: int) -> WorkerExecution:
        self.progress.set()
        state = ExecutionState(self.settings.worker_root, flow_id)

        async def execute(task, _secret, _tool_caller):
            assignment = state.assignment
            assert assignment is not None
            binding = state.workspace_target(assignment)
            path = (await prepare_workspace(self.workspaces, binding)).path
            state.bind_workspace(binding)
            self.running[assignment.job_id] = path
            self.progress.set()
            finish = self.finish.setdefault(assignment.job_id, asyncio.Event())
            try:
                await finish.wait()
            finally:
                self.running.pop(assignment.job_id)
            raise RuntimeError("controlled coding outcome")

        return WorkerExecution(
            worker_id="worker-a", executor=Mock(spec=WorkerExecutor, wraps=StubExecutor(execute)),
            state=state, on_change=self.notify,
        )


def _make_host(store, peers, subject, *, on_callbacks=None):
    state: dict[str, ServerCallbacks | None] = {"callbacks": None}

    async def run(host_transport):
        register = wire_messages.parse_worker_message(await host_transport.receive_text())
        assert isinstance(register, wire_messages.Register)
        session = Session(host_transport, parse=parse_worker_input, make_ack=control_ack, epoch=uuid4().hex)
        session.register_control(register)
        session.start()
        cb = ServerCallbacks(
            subject, worker_id="worker-a", register=register, session=session,
            database=store.database, results=subject.results,
            heartbeat_interval=0.05, heartbeat_timeout=10, poll_interval=0.02,
        )
        state["callbacks"] = cb
        if on_callbacks is not None:
            on_callbacks(cb)
        try:
            await peers.serve("worker-a", session, cb, replace=True)
        finally:
            await cb.aclose()

    return run, state


@asynccontextmanager
async def _locked_worker(root: Path, limit: int):
    worker = ControlledWorker(root, limit)
    worker.root_lock.acquire()
    worker.initialize()
    try:
        yield worker
    finally:
        await asyncio.gather(*(execution.shutdown() for execution in worker.executions.values()))
        worker.root_lock.release()


async def wait_until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(10):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("limit", [2, 3, 17])
async def test_demand_concurrent_dispatch_stop_and_result_isolate_workspaces(
    store, service, tmp_path, limit, recording_resources, monkeypatch, spans,
):
    # Exercise periodic release with one budget, and immediate parallel claims with ample room.
    capacity = 1 if limit == 2 else 2 * limit
    snapshot = ResourceSnapshot(
        os="linux", arch="x86_64", available_cores=4 * capacity,
        available_ram_bytes=8 * GiB * capacity, free_disk_bytes=20 * GiB * capacity,
    )
    monkeypatch.setattr("app.worker.transport.workspace.sample", lambda _: snapshot)
    monkeypatch.setattr("app.worker.transport.state.RESOURCE_REPORT_INTERVAL", 0.2)
    root, _ = managed_seed(tmp_path)
    shutil.copytree(root / "repos/owner/repo", root / "repos/owner/other")
    control = service
    store.flows.set_quota(2 * (limit + 1))
    flows = [required(control.create_flow(repo, issue, 42)) for repo in ("owner/repo", "owner/other")
             for issue in range(1, limit + 2)]
    jobs = [job for flow in flows for job in store.jobs.list_jobs(flow.id) if job.kind is JobKind.INITIAL]
    async with _locked_worker(root, limit) as worker:
        assert len(worker.workspaces.inventory()) == 1  # Only the real inference directory initially.
        assert worker.workspaces.inference_path.is_dir()
        peers = Gateway[wire_messages.WorkerMessageUnion, wire_messages.ServerMessageUnion]()
        host_transport, worker_transport = in_process_transport_pair()
        github = RecordingGitHub(refs={})
        host, state = _make_host(store, peers, coordinator(store, github))
        host_task = asyncio.create_task(host(host_transport))
        worker_task = asyncio.create_task(worker.transport.serve(worker_transport, worker._build_callbacks))
        try:
            # Assignments can keep arriving while Git is still preparing the first workspace.
            # Restart the stall deadline on either milestone; require every claim before reconnecting.
            while len(worker.running) < 2 * limit:
                await worker.wait_for_progress(worker_task, host_task)
            assert not host_task.done() and not worker_task.done()
            assert len(set(worker.running.values())) == 2 * limit
            assert len(worker.workspaces.inventory()) == 1 + 2 * limit
            assert sum(required(store.jobs.get_job(j.id)).state is JobState.QUEUED for j in jobs) == 2
            initial = set(worker.running)
            before = {flow: journal_json(execution.state) for flow, execution in worker.executions.items()}
            await host_transport.close()
            await asyncio.gather(host_task, worker_task, return_exceptions=True)
            assert set(worker.running) == initial  # Connection cleanup does not own agents.
            host_transport, worker_transport = in_process_transport_pair()
            host_task = asyncio.create_task(host(host_transport))
            worker_task = asyncio.create_task(worker.transport.serve(worker_transport, worker._build_callbacks))
            await wait_until(lambda: worker.connected)
            callbacks = state["callbacks"]
            assert callbacks is not None
            # Ready permits the first heartbeats. Each installs its own route on arrival.
            await wait_until(lambda: not callbacks.recovery.pending())
            assert {entry.job_id for entry in callbacks.dispatch.executions()
                    if callbacks.matches_current(entry.job_id, entry.token)} == initial
            assert all(journal_json(worker.executions[flow].state) == raw for flow, raw in before.items())
            for execution in worker.executions.values():
                assert worker.receive(execution.state.assignment)[0] is execution
            finished, stopped, *siblings = sorted(initial)
            worker.finish[finished].set()
            await wait_until(lambda: all(w.current_job_id != finished for w in store.workers.list_workspaces("worker-a")))
            finished_job = required(store.jobs.get_job(finished))
            binding = required(store.flows.get_flow_execution(finished_job.required_flow_id))
            assert binding.released_at is None  # Completion retains review affinity.
            assert set(worker.running) == initial - {finished}

            # Concurrent claims and a fresh connection must preserve per-job parents.
            dispatches = {s.attributes["agentflow.job_id"]: s for s in spans()
                          if s.name == "agentflow.dispatch"}
            assert len({dispatches[j].context.trace_id for j in initial}) == len(initial)
            chain = {s.name: s for s in spans() if s.attributes.get("agentflow.job_id") == finished}
            assert "agentflow.replay" not in chain["agentflow.result.send"].attributes
            parent = dispatches[finished]
            assert parent.context.trace_id == int(finished_job.trace_id, 16)
            for operation in ("execute", "result.send", "result.receive", "result.apply"):
                child = chain[f"agentflow.{operation}"]
                assert child.parent is not None and child.parent.span_id == parent.context.span_id
                assert child.context.trace_id == parent.context.trace_id
                assert child.attributes["agentflow.flow_id"] == finished_job.flow_id
                assert child.attributes["agentflow.attempt_id"] == finished_job.attempt_id
                parent = child

            # Stopping one Flow must not stop its siblings; writer exit permits higher-generation reuse.
            stopped_job = required(store.jobs.get_job(stopped))
            flow = required(store.flows.get_flow(stopped_job.required_flow_id))
            # Stopping initialization releases the slot before coding or naming begins.
            control.finish(flow, reason=ArchiveReason.ABANDONED, summary="",
                           expected_attempt_id=flow.required_attempt_id)
            assert required(store.flows.get_flow(flow.id)).title_job_id is None
            peers.wake_all()
            while not set(worker.running) - initial:
                await worker.wait_for_progress(worker_task, host_task)
            assert set(siblings) <= set(worker.running)
            replacement = required(store.jobs.get_job(next(iter(set(worker.running) - initial))))
            assert replacement.workspace == stopped_job.workspace
            assert replacement.generation == stopped_job.generation + 1
            assert worker.executions[finished_job.required_flow_id].state.load().acknowledged
            assert callbacks is not None and len(callbacks.dispatch.executions()) == 2 * limit - 1
        finally:
            await host_transport.close()
            outcomes = await asyncio.gather(host_task, worker_task, return_exceptions=True)
            # Include either endpoint's exception with a failed scenario rather than losing background evidence.
            for outcome in outcomes:
                if isinstance(outcome, Exception) and not isinstance(outcome, ConnectionError):
                    raise outcome


@pytest.mark.parametrize("failure", ["invalid_repository", "workspace_conflict", "filesystem_error"])
async def test_provision_failure_does_not_disconnect_other_workspaces(
    store, service, tmp_path, monkeypatch, failure, recording_resources,
):
    # Capacity requests share the job connection. One bad repository must not interrupt
    # healthy jobs, and a partially created pool must still publish its actual inventory.
    root, _ = managed_seed(tmp_path)
    bad_repo = "owner/bad--flow-name" if failure == "invalid_repository" else "owner/bad"
    control = service
    bad_flow = required(control.create_flow(bad_repo, 1, 42))
    good_flow = required(control.create_flow("owner/repo", 2, 42))
    bad_job, = store.jobs.list_jobs(bad_flow.id)
    good_job, = store.jobs.list_jobs(good_flow.id)
    if failure == "filesystem_error":
        mkdir = Path.mkdir
        attempts = 0

        def fail_second_directory(path, *args, **kwargs):
            nonlocal attempts
            if path.parent == root / "workspaces" / bad_repo and len(path.name) == 32:
                attempts += 1
                if attempts == 2:
                    raise OSError("private local path must not reach the controller")
            return mkdir(path, *args, **kwargs)

        monkeypatch.setattr(Path, "mkdir", fail_second_directory)
        # Keep this Flow queued so only inventory, not an executor, exercises the partial pool.
        with store.database.connection() as conn:
            conn.execute("UPDATE jobs SET prepare_next_at=now()+interval '1 hour' WHERE id=%s", (bad_job.id,))

    async with _locked_worker(root, 3) as worker:
        if failure == "workspace_conflict":
            (root / "workspaces" / bad_repo / "unregistered").mkdir(parents=True)
        elif failure == "filesystem_error":
            (root / "workspaces" / bad_repo).mkdir(parents=True)
        peers = Gateway[wire_messages.WorkerMessageUnion, wire_messages.ServerMessageUnion]()
        host_transport, worker_transport = in_process_transport_pair()
        messages: list[wire_messages.WorkerMessageUnion] = []
        send = worker_transport.send_text

        async def record_message(raw):
            messages.append(wire_messages.parse_worker_message(raw))
            await send(raw)

        monkeypatch.setattr(worker_transport, "send_text", record_message)
        github = RecordingGitHub(refs={})

        def patch_demand(cb):
            if failure == "filesystem_error":
                demand = cb.assignments.workspace_demand
                monkeypatch.setattr(cb.assignments, "workspace_demand",
                                    lambda *args: {bad_repo: 2, **demand(*args)})

        host, _ = _make_host(store, peers, coordinator(store, github), on_callbacks=patch_demand)
        host_task = asyncio.create_task(host(host_transport))
        worker_task = asyncio.create_task(worker.transport.serve(worker_transport, worker._build_callbacks))
        try:
            while good_job.id not in worker.running:
                await worker.wait_for_progress(worker_task, host_task)
            assert not worker_task.done() and not host_task.done()
            assert good_job.id in worker.running
            assert required(store.jobs.get_job(bad_job.id)).state is JobState.QUEUED
            worker.finish[good_job.id].set()
            await wait_until(lambda: worker.executions[good_job.required_flow_id].state.load().acknowledged)
            assert worker.connected
            replies = [(index, item) for index, message in enumerate(messages)
                       for item in message.payload if isinstance(item, ProvisionResult)]
            assert [(item.repository, item.error) for _, item in replies] == [
                (bad_repo, failure), ("owner/repo", None),
            ]
            assert all(isinstance(messages[index - 1], wire_messages.Inventory) for index, _ in replies)
            assert "private local path" not in "".join(message.model_dump_json() for message in messages)
            if failure == "filesystem_error":
                slots = [w for w in store.workers.list_workspaces("worker-a") if w.repository == bad_repo]
                assert len(slots) == 1  # Publish only the directory whose creation completed.
                assert (root / "workspaces" / bad_repo / slots[0].workspace).is_dir()
        finally:
            await host_transport.close()
            await asyncio.gather(host_task, worker_task, return_exceptions=True)
