"""Real worker directories and PostgreSQL across merge, original stop, and ACK."""

import asyncio
import shutil
from uuid import UUID, uuid4

from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AssignmentArguments,
    CodingResult,
    CodingTask,
    StopAccepted,
    Succeeded,
)
from app.contracts.protocol.messages import (
    Register,
    Registered,
    parse_server_message,
    parse_worker_message,
)
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.persistence.flows import FlowStore
from app.worker.execution.lifecycle import WorkerExecution
from app.worker.runtime import WorkerRootLock
from app.worker.state.execution import ExecutionState
from app.worker.workspace.workspaces import RepositoryWorkspaces
from tests.fakes import StubExecutor, queue_pair
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_merge import route_merge
from tests.test_vcs import _git_fixture
from tests.test_workflow_transactions import accepted_coding, bound_review_flow
from tests.worker_fixtures import managed_tasks, run_worker, serve_socket, worker_runtime
from tests.worker_storage import journal_json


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
    binding = await pool.claim(flow.repo, flow.id, original.workspace, original.generation,
                               base_branch="main", remote="origin", push_token=None)
    # Retain another real Flow on the other location, not an unreported synthetic owner.
    for item in pool.inventory():
        assert store.workers.report_workspace("worker-a", "epoch-a", item)
    other = store.flows.create_flow(flow.repo, 9000, 42)
    queued = enqueue_job(store, other.id, JobKind.INITIAL)
    claimed = store.assignments.assign_job("worker-a", "other-token", "epoch-a")
    assert claimed.id == queued.id and claimed.workspace == other_id
    other_binding = await pool.claim(flow.repo, other.id, claimed.workspace, claimed.generation,
                                     base_branch="main", remote="origin", push_token=None)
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
        repo, other_repo = pool.path(binding), pool.path(other)
        baseline = (repo / "README.md").read_bytes()
        (repo / "README.md").write_text("unfinished tracked edit")
        dirty = repo / "coding-output"
        dirty.mkdir()
        (dirty / "unfinished.txt").write_text("uncommitted work")
        sibling_file = other_repo / "sibling-owned.txt"
        sibling_file.write_text("keep this work")
        sibling_job = store.jobs.list_jobs(other.flow_id)[-1]
        sibling = ExecutionState(root, other.flow_id)
        sibling.record_received(AssignmentArguments(
            job_id=sibling_job.id, flow_id=other.flow_id, assignment_token="other-token",
            workspace=other.workspace, generation=other.generation,
            task=CodingTask(
                flow_id=other.flow_id, attempt_id=1, repo=flow.repo, issue_number=9000,
                task_content="Sibling", branch="flow/sibling",
            ),
        ))
        sibling.record_started()
        sibling.bind_workspace(other)
        sibling.record_terminal(Succeeded(
            job_id=sibling_job.id, assignment_token="other-token",
            result=CodingResult(session_id="sibling-session", last_message="", exit_code=0),
        ))
        sibling.acknowledge(sibling_job.id, JobState.DONE)
        sibling.reconcile_acknowledgement()
        for item in pool.inventory():
            assert store.workers.report_workspace("worker-a", "epoch-a", item)
        sibling_bytes = journal_json(sibling)
        sibling_inventory = next(item for item in pool.inventory() if item.workspace == other.workspace)
        sibling_binding = store.flows.get_flow_execution(other.flow_id)
        journal = ExecutionState(root, flow.id)
        journal.record_received(AssignmentArguments(
            job_id=job.id, flow_id=flow.id, assignment_token=job.assignment_token,
            workspace=binding.workspace, generation=binding.generation,
            task=CodingTask.model_validate(job.payload["coding"]),
        ))
        async def execute(task, _secret, _tool_caller):
            journal.bind_workspace(pool.lookup(task.repo, task.flow_id))
            await asyncio.Event().wait()

        executor = StubExecutor(execute)
        owner = WorkerExecution(worker_id="worker-a", executor=executor, state=journal)
        client = await worker_runtime(worker_token="secret", execution=owner)
        registered, ack_waiting, deliver_ack = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def on_recv(_conn, raw):
            message = parse_server_message(raw)
            if isinstance(message, Registered) and message.ready:
                registered.set()
            if any(isinstance(item, StopAccepted) for item in message.payload):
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
                stop = store.stops.pending("worker-a")
                assert (stop.job_id, stop.assignment_token, stop.workspace, stop.generation) == (
                    job.id, job.assignment_token, binding.workspace, binding.generation,
                )
                notice = store.jobs.list_jobs(flow.id)[-1]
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
            epoch = store.workers.list_workers()[0].connection_epoch
            replacement = store.assignments.assign_job("worker-a", "next-generation", epoch)
            assert replacement.id == queued.id and replacement.workspace == binding.workspace
            assert replacement.generation == binding.generation + 1
            reused = await pool.claim(
                flow.repo, successor.id, replacement.workspace, replacement.generation,
                base_branch="main", remote="origin", push_token=None,
            )
            assert pool.path(reused) == repo and reused.generation == binding.generation + 1
            assert repo.exists() and not dirty.exists()
            assert (repo / "README.md").read_bytes() == baseline
            assert sibling_file.read_text() == "keep this work" and journal_json(sibling) == sibling_bytes
            assert next(item for item in pool.inventory() if item.workspace == other.workspace) == sibling_inventory
            assert pool.lookup(flow.repo, other.flow_id) == other
            assert store.flows.get_flow_execution(other.flow_id) == sibling_binding
            assert store.jobs.get_job(sibling_job.id) == sibling_job
    finally:
        if owner is not None:
            await owner.shutdown()
        lock.release()


async def test_archive_task_redoes_directly_after_disconnect_without_recovery(
    store, tmp_path, monkeypatch, recording_resources, server_runtime,
):
    from app.worker.transport.state import WorkerStateCallbacks

    flow = bound_review_flow(store)
    initial = store.jobs.list_jobs(flow.id)[0]
    attempt = store.attempts.get_current_attempt(flow)
    seed, _ = _git_fixture(tmp_path)
    root = tmp_path / "worker"
    managed_seed = root / "repos/owner/repo"
    managed_seed.parent.mkdir(parents=True)
    shutil.move(seed, managed_seed)
    lock = WorkerRootLock(root, "worker-a")
    lock.acquire()
    try:
        _pool, binding, _other = await matching_pool(store, root, flow, monkeypatch)
        journal = ExecutionState(root, flow.id)
        journal.record_received(AssignmentArguments(
            job_id=initial.id, assignment_token=initial.assignment_token, flow_id=flow.id,
            workspace=binding.workspace, generation=binding.generation,
            task=CodingTask(flow_id=flow.id, attempt_id=attempt.id, repo=flow.repo,
                            issue_number=flow.issue_number, branch="flow-branch", base_branch="main", task_content="fix"),
        ))
        journal.record_started()
        journal.bind_workspace(binding)
        journal.record_terminal(Succeeded(
            job_id=initial.id, assignment_token=initial.assignment_token,
            result=CodingResult(session_id="s1", last_message="done", exit_code=0),
        ))
        journal.acknowledge(initial.id, JobState.DONE)
        journal.reconcile_acknowledgement()
        with store.flows.locked(flow.id) as ctx:
            ctx.database.exec(
                "UPDATE attempts SET delivery_state=%s,delivery_branch='flow-branch',delivery_base_branch='main',"
                " delivery_pr_number=17,delivery_head_sha=%s,delivery_version=2,delivery_merged_at=now(),"
                " delivery_merge_commit_sha=%s,delivery_created_at=now(),delivery_updated_at=now() WHERE id=%s",
                (DeliveryState.MERGED, "a" * 40, "b" * 40, attempt.id),
            )
            assert ctx.flow is not None
            ctx.flow.archive_reason = ArchiveReason.SUCCEEDED
            FlowStore(ctx.database).transition(ctx.flow, FlowEvent.FINALIZATION_REQUESTED)
        archive_job = enqueue_job(store, flow.id, JobKind.ARCHIVE)
        handler = server_runtime(github=RecordingGitHub())
        owner = WorkerExecution(worker_id="worker-a", executor=StubExecutor(), state=journal)
        worker_app = await worker_runtime(worker_token="secret", execution=owner)

        # First connection: drop right after cleanup finishes, before sending ExecuteResult.
        original_send_idempotent = WorkerStateCallbacks.send_idempotent_terminal
        dropped = asyncio.Event()

        server_t, worker_t = queue_pair("worker-a", token="secret", close_error=True)

        async def drop_first_archive(self, terminal):
            if terminal.job_id == archive_job.id and not dropped.is_set():
                dropped.set()
                await server_t.close()
                return False
            return await original_send_idempotent(self, terminal)

        monkeypatch.setattr(WorkerStateCallbacks, "send_idempotent_terminal", drop_first_archive)
        async with managed_tasks(
            serve_socket(handler, server_t, token="secret"),
            run_worker(worker_app, worker_t),
        ) as (server, worker):
            async with asyncio.timeout(5):
                await dropped.wait()
                await asyncio.gather(server, worker, return_exceptions=True)

        requeued = store.jobs.get_job(archive_job.id)
        assert requeued is not None and requeued.state is JobState.QUEUED
        assert requeued.recovery_deadline is None and requeued.started_at is None
        assert store.flows.get_flow_execution(flow.id).released_at is None
        assert journal.load() is not None and journal.load().acknowledged and journal.load().archive_task is None

        # Second connection: worker reports zero recoveries, redoes ArchiveTask directly, and sends no AcceptResultRequest.
        seen_registers: list[Register] = []
        seen_accepts: list[AcceptResultRequest] = []

        async def on_send(_conn, data: str) -> None:
            parsed = parse_worker_message(data)
            if isinstance(parsed, Register):
                seen_registers.append(parsed)
            seen_accepts.extend(item for item in parsed.payload if isinstance(item, AcceptResultRequest))

        server_t2, worker_t2 = queue_pair("worker-a", token="secret", conn_on_send=on_send)
        async with managed_tasks(
            serve_socket(handler, server_t2, token="secret"),
            run_worker(worker_app, worker_t2),
        ) as (server, worker):
            async with asyncio.timeout(5):
                while (
                    store.flows.get_flow(flow.id).state is not FlowState.ARCHIVED
                    or store.flows.get_flow_execution(flow.id).released_at is None
                ):
                    for task in (server, worker):
                        if task.done():
                            task.result()
                            raise AssertionError("connection ended before archive redo completed")
                    await asyncio.sleep(0.01)

        assert len(seen_registers) == 1 and seen_registers[0].recoveries == []
        assert seen_accepts == []
        finished = store.jobs.get_job(archive_job.id)
        assert finished is not None and finished.state is JobState.DONE and finished.result_applied_at is not None
        assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
        assert store.flows.get_flow_execution(flow.id).released_at is not None
        slot = next(item for item in store.workers.list_workspaces("worker-a") if item.workspace == binding.workspace)
        assert slot.generation == binding.generation + 1 and slot.current_job_id is None
    finally:
        lock.release()
