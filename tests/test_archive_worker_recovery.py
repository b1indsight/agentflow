"""Real worker directories and PostgreSQL across merge, original stop, and ACK."""

import asyncio
import shutil
from uuid import UUID, uuid4

from app.contracts.protocol import execution
from app.contracts.protocol.messages import Registered, parse_server_message
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import (
    ArchiveReason,
    FlowPriority,
    FlowState,
    JobKind,
    JobState,
    WorkspaceBinding,
)
from app.domain.scheduling.resources import DEFAULT_DEMAND
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.runtime import WorkerRootLock
from app.worker.state.execution import ExecutionState
from app.worker.workspace.workspaces import RepositoryWorkspaces
from tests.async_helpers import managed_tasks
from tests.fakes import StubExecutor, queue_pair
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_merge import route_merge
from tests.test_vcs import _git_fixture
from tests.test_workflow_transactions import accepted_coding
from tests.worker_fixtures import run_worker, serve_socket, worker_runtime
from tests.worker_storage import journal_json, prepare_workspace


async def matching_pool(store, root, flow, monkeypatch):
    """Create real directories with the controller fixture's original allocation IDs."""
    worker = store.workers.list_workers()[0]
    original = store.flows.get_flow_execution(flow.id)
    other_id = uuid4().hex
    ids = iter([worker.workspace, original.workspace, other_id])
    pool = RepositoryWorkspaces(root, "worker-a", limit=2)
    with monkeypatch.context() as patch:
        patch.setattr("app.worker.workspace.workspaces.uuid4", lambda: UUID(next(ids)))
        await pool.provision(flow.repo)
    binding = WorkspaceBinding(repository=flow.repo, flow_id=flow.id, workspace=original.workspace,
                               generation=original.generation)
    await prepare_workspace(pool, binding)
    # Retain another real Flow on the other location, not an unreported synthetic owner.
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch-a", item)
    other = store.flows.create_flow(flow.repo, 9000, 42)
    queued = enqueue_job(store, other.id, JobKind.INITIAL)
    claimed = JobSchedulingService(store.database).assign_job("worker-a", "other-token", "epoch-a")
    assert claimed.id == queued.id and claimed.workspace == other_id
    other_binding = WorkspaceBinding(repository=flow.repo, flow_id=other.id, workspace=claimed.workspace,
                                     generation=claimed.generation)
    await prepare_workspace(pool, other_binding)
    assert store.assignments.finish_assignment(queued.id, "worker-a", "other-token", JobState.DONE, "epoch-a")
    return pool, binding, other_binding


async def test_modern_merge_stops_original_worker_before_reusing_only_its_generation(
    store, tmp_path, monkeypatch, recording_resources, server_runtime,
):
    # The server's exact stop receipt releases occupancy even if its reply is held.
    # Reuse cleans only that generation, never the sibling's checkout or journal.
    job, _ = accepted_coding(store, receive=False)
    flow = store.flows.get_flow(job.flow_id)
    seed, _ = _git_fixture(tmp_path)
    root = tmp_path / "worker"
    managed_seed = root / "repos/owner/repo"
    managed_seed.parent.mkdir(parents=True)
    shutil.move(seed, managed_seed)
    lock = WorkerRootLock(root, "worker-a")
    lock.acquire()
    owner = None
    try:
        pool, binding, other = await matching_pool(store, root, flow, monkeypatch)
        repo, other_repo = pool.get(binding).path, pool.get(other).path
        baseline = (repo / "README.md").read_bytes()
        (repo / "README.md").write_text("unfinished tracked edit")
        dirty = repo / "coding-output"
        dirty.mkdir()
        (dirty / "unfinished.txt").write_text("uncommitted work")
        sibling_file = other_repo / "sibling-owned.txt"
        sibling_file.write_text("keep this work")
        sibling_job = store.jobs.list_jobs(other.flow_id)[-1]
        sibling = ExecutionState(root, other.flow_id)
        sibling.record_received(execution.AssignmentArguments(
            job_id=sibling_job.id, flow_id=other.flow_id, assignment_token="other-token",
            workspace=other.workspace, generation=other.generation,
            task=execution.CodingTask(
                flow_id=other.flow_id, attempt_id=1, repo=flow.repo, issue_number=9000,
                task_content="Sibling", branch="flow/sibling",
            ),
        ))
        sibling.record_started()
        sibling.bind_workspace(other)
        sibling.record_terminal(execution.Succeeded(
            job_id=sibling_job.id, assignment_token="other-token",
            result=execution.CodingResult(session_id="sibling-session", last_message="", exit_code=0),
        ))
        sibling.acknowledge(sibling_job.id, JobState.DONE)
        for item in pool.inventory():
            assert store.workers.report_workspace("worker-a", "epoch-a", item)
        sibling_bytes = journal_json(sibling)
        sibling_inventory = next(item for item in pool.inventory() if item.workspace == other.workspace)
        sibling_binding = store.flows.get_flow_execution(other.flow_id)
        journal = ExecutionState(root, flow.id)
        journal.record_received(execution.AssignmentArguments(
            job_id=job.id, flow_id=flow.id, assignment_token=job.assignment_token,
            workspace=binding.workspace, generation=binding.generation,
            task=execution.CodingTask.model_validate(job.payload["coding"]),
        ))
        async def execute(task, _secret, _tool_caller):
            assert pool.get(binding).path == repo
            journal.bind_workspace(binding)
            await asyncio.Event().wait()

        executor = StubExecutor(execute)
        owner = WorkerExecution(worker_id="worker-a", executor=executor, state=journal)
        # Hand off root ownership explicitly before starting the runtime fixture on the same root.
        lock.release()
        client = await worker_runtime(worker_token="secret", execution=owner)
        registered, ack_waiting, deliver_ack = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def on_recv(_conn, raw):
            message = parse_server_message(raw)
            if isinstance(message, Registered) and message.ready:
                registered.set()
            if any(isinstance(item, execution.StopAccepted) for item in message.payload):
                ack_waiting.set()
                await deliver_ack.wait()
            return raw

        handler = server_runtime(
            github=RecordingGitHub(), settings={"worker_poll_interval": 60},
        )
        sock, conn = queue_pair("worker-a", token="secret", conn_on_recv=on_recv)
        owner.start()
        async with managed_tasks(
            serve_socket(handler, sock, token="secret"), run_worker(client, conn),
        ) as (server, worker):
            async with asyncio.timeout(5):
                await executor.started.wait()
                await registered.wait()
                await route_merge(store, flow)
                archived = store.flows.get_flow(flow.id)
                assert (archived.state, archived.archive_reason) == (
                    FlowState.ARCHIVED, ArchiveReason.SUCCEEDED,
                )
                assert owner.lease() is not None and not executor.cancelled.is_set() and dirty.exists()
                stop, = store.stops.pending_for_worker("worker-a")
                assert (stop.job_id, stop.assignment_token, stop.workspace, stop.generation) == (
                    job.id, job.assignment_token, binding.workspace, binding.generation,
                )
                (notice,) = (j for j in store.jobs.list_jobs(flow.id) if j.kind is JobKind.ARCHIVE)
                assert notice.kind is JobKind.ARCHIVE and notice.assigned_worker_id is None
                assert notice.assignment_token is None
                assert notice.result_payload["terminal"]["type"] == "merge_archive"
                handler.gateway.wake_all()
                await ack_waiting.wait()
                stopped = journal.load()
                assert executor.cancelled.is_set() and owner.lease() is None
                assert stopped.stopped.request_id == stop.request_id and not stopped.acknowledged
                assert dirty.exists() and (repo / "README.md").read_text() == "unfinished tracked edit"
                assert store.stops.receipt_request("worker-a", stop.request_id).state == "confirmed"
                assert store.flows.get_flow_execution(flow.id).released_at is not None
                released = next(item for item in store.workers.list_workspaces("worker-a")
                                if item.workspace == binding.workspace)
                assert (released.current_job_id, released.generation) == (None, binding.generation + 1)
                deliver_ack.set()
                while not journal.load().acknowledged:
                    for task in (server, worker):
                        if task.done():
                            task.result()
                            raise AssertionError("connection ended before stop acknowledgement")
                    await asyncio.sleep(0.01)
            settled = next(item for item in pool.inventory() if item.workspace == binding.workspace)
            assert settled.flow_id == flow.id and settled.generation == binding.generation
            assert store.flows.get_flow(flow.id) == archived
            assert store.jobs.get_job(notice.id).result_applied_at is None
            assert managed_seed.exists() and other_repo.exists()
            # No inventory release or recovery clock: the exact stop already enabled reuse.
            successor = store.flows.create_flow(flow.repo, 999, 42)
            queued = enqueue_job(store, successor.id, JobKind.INITIAL)
            assert store.assignments.freeze_assessment(queued, "Reuse workspace")
            store.assignments.finish_assessment(queued, DEFAULT_DEMAND, priority=FlowPriority.FEAT, degraded=False)
            epoch = store.workers.list_workers()[0].connection_epoch
            replacement = JobSchedulingService(store.database).assign_job("worker-a", "next-generation", epoch)
            assert replacement.id == queued.id and replacement.workspace == binding.workspace
            assert replacement.generation == binding.generation + 1
            reused = WorkspaceBinding(repository=flow.repo, flow_id=successor.id, workspace=replacement.workspace,
                                      generation=replacement.generation)
            assert (await prepare_workspace(pool, reused)).path == repo
            assert pool.get(reused).path == repo
            assert repo.exists() and not dirty.exists()
            assert (repo / "README.md").read_bytes() == baseline
            assert sibling_file.read_text() == "keep this work" and journal_json(sibling) == sibling_bytes
            assert next(item for item in pool.inventory() if item.workspace == other.workspace) == sibling_inventory
            assert pool.get(other).path == other_repo
            assert store.flows.get_flow_execution(other.flow_id) == sibling_binding
            assert store.jobs.get_job(sibling_job.id) == sibling_job
    finally:
        if owner is not None:
            await owner.shutdown()
        lock.release()
