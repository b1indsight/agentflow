"""Direct inventory, concurrent execution, and independently recoverable Flow journals."""

import asyncio
import json
import shutil
from unittest.mock import AsyncMock, Mock

import pytest
from psycopg.types.json import Jsonb
from pydantic import SecretStr

from app.communication.dispatch import Dispatcher
from app.contracts.protocol import execution
from app.contracts.protocol.common import StopFence
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import models
from app.domain.delivery_models import PreparedDelivery
from app.domain.flow_policy import FlowEvent
from app.persistence.flows import FlowStore
from app.worker.config import WorkerSettings
from app.worker.execution.executor import ExecutionContext, WorkerExecutor
from app.worker.execution.lifecycle import WorkerProtocolError
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import INFERENCE, KeyValue
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.transport.business import WorkerBusinessCallbacks
from app.worker.transport.framing import WorkerConnectionState
from app.worker.transport.state import WorkerStateCallbacks
from app.worker.transport.workspace import WorkerWorkspaceCallbacks
from app.worker.workspace.credentials import push_redactions
from app.worker.workspace.vcs import VcsOutcome, VcsVerificationError
from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceBinding
from tests.async_helpers import managed_tasks, wait_signal
from tests.flow_fixtures import enqueue_job, sql_exec
from tests.test_worker_executor import RecordingAgent, RecordingToolCaller, assignment_secret
from tests.test_worker_workspaces import managed_seed
from tests.test_workspace_claims import claim as claim_job
from tests.test_workspace_claims import connect, finish, provision, queued
from tests.wire import assignment_args, tool_response_message
from tests.worker_storage import journal_json, manifest_json, prepare_workspace


def assignment(flow: int, workspace: str, generation: int = 1) -> execution.AssignmentArguments:
    return assignment_args(
        job_id=flow, flow_id=flow, assignment_token=f"token-{flow}", workspace=workspace,
        generation=generation, attempt_id=flow, issue_number=flow, branch=f"flow/{flow}", with_secret=False,
    )


def init_assignment(flow: int, workspace: str, generation: int = 1) -> execution.AssignmentArguments:
    return execution.AssignmentArguments(
        job_id=flow, flow_id=flow, assignment_token=f"token-{flow}", workspace=workspace, generation=generation,
        task=execution.WorkspaceInitTask(flow_id=flow, attempt_id=flow, repo="owner/repo",
                               base_branch="main"),
    )


async def provision_pool(tmp_path):
    root, _ = managed_seed(tmp_path)
    pool = RepositoryWorkspaces(root, "worker-a")
    await pool.provision("owner/repo")
    return pool


async def claim(pool, flow, target):
    binding = WorkspaceBinding(repository="owner/repo", flow_id=flow, workspace=target.workspace,
                               generation=target.generation)
    await prepare_workspace(pool, binding)
    return binding


def test_default_workspace_is_real_stable_and_not_adopted_after_replacement(tmp_path):
    pool = RepositoryWorkspaces(tmp_path, "worker-a")
    pool.initialize()
    initial = pool.inventory()[0]
    path = pool.inference_path
    assert initial.repository is None and initial.flow_id is None and path.is_dir()
    assert pool.inventory() == (initial,)
    restarted = RepositoryWorkspaces(tmp_path, "worker-a")
    restarted.initialize()
    assert restarted.inventory()[0] == initial and restarted.inference_path == path
    path.rename(path.with_name("saved"))
    path.mkdir()
    with pytest.raises(VcsVerificationError, match="identity"):
        restarted.initialize()


@pytest.mark.parametrize("created", [False, True])
def test_resume_reserved_default_directory_after_restart(tmp_path, monkeypatch, created):
    # A crash between reserving the ID and recording the directory may leave a foreign path.
    pool = RepositoryWorkspaces(tmp_path, "worker-a")
    mkdir = type(tmp_path).mkdir

    def interrupt(path, *args, **kwargs):
        if path.parent == tmp_path / "inference":
            raise OSError("interrupted")
        return mkdir(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(type(tmp_path), "mkdir", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            pool.initialize()
    reservation = KeyValue(tmp_path, INFERENCE).get()
    assert reservation is not None
    reserved = json.loads(reservation)["workspace"]
    path = tmp_path / "inference" / reserved
    restarted = RepositoryWorkspaces(tmp_path, "worker-a")
    if created:
        path.mkdir(parents=True)
        with pytest.raises(VcsVerificationError, match="requires recovery"):
            restarted.initialize()
    else:
        restarted.initialize()
        assert restarted.inference_path == path


@pytest.mark.parametrize("invalid", [
    {"workspace": "../escape"},
    {"workspace": "a" * 32, "slot_id": "b" * 32},
    {"workspace": "a" * 32, "directory_identity": [1]},
])
def test_invalid_default_record_cannot_be_adopted(tmp_path, invalid):
    pool = RepositoryWorkspaces(tmp_path, "worker-a")
    pool.initialize()
    record = KeyValue(tmp_path, INFERENCE)
    record.set(json.dumps(invalid))
    with pytest.raises(VcsVerificationError, match="invalid workspace manifest"):
        pool.initialize()
    assert record.get() == json.dumps(invalid)


async def test_provision_obeys_each_worker_quota_without_binding_or_credentials(tmp_path):
    pools = [RepositoryWorkspaces(tmp_path / str(limit), f"worker-{limit}", limit=limit)
             for limit in (3, 2)]
    for pool in pools:
        await asyncio.gather(pool.provision("owner/repo"), pool.provision("owner/repo"))
        inventory = pool.inventory()
        slots = [item for item in inventory if item.repository == "owner/repo"]
        assert len(slots) == pool.limit
        assert all(item.flow_id is None and item.generation == 1 for item in slots)
        assert all(set(item.model_dump()) == {"workspace", "repository", "generation", "flow_id"}
                   for item in inventory)
        for item in slots:
            path = pool.root / "workspaces/owner/repo" / item.workspace
            assert path.is_dir() and not list(path.iterdir())
        assert not (pool.root / "repos").exists()
        smaller = RepositoryWorkspaces(pool.root, pool.worker_id, limit=1)
        await smaller.provision("owner/repo")
        assert smaller.inventory() == inventory
        await pool.provision("other/repo")
        assert len([i for i in pool.inventory() if i.repository == "other/repo"]) == pool.limit


async def test_exact_claim_accepts_assigned_generation_and_rejects_stale_or_conflicting_binding(tmp_path):
    pool = await provision_pool(tmp_path)
    first, second = pool.inventory()[1:]
    with pytest.raises(VcsVerificationError, match="identity or generation"):
        await claim(pool, 1, first.model_copy(update={"workspace": "f" * 32}))
    assert all(i.flow_id is None for i in pool.inventory())
    second = second.model_copy(update={"generation": 3})
    bound = await claim(pool, 1, second)
    assert bound.workspace == second.workspace and bound.generation == second.generation
    with pytest.raises(VcsVerificationError, match="identity or generation"):
        await claim(pool, 1, second.model_copy(update={"generation": 2}))
    with pytest.raises(VcsVerificationError, match="bound"):
        await claim(pool, 2, second)
    assert await claim(pool, 1, second) == bound
    # After runtime proves quiescence, a controller-selected slot replaces the Flow's old fence.
    moved = await claim(pool, 1, first)
    inventory = pool.inventory()
    assert [item.workspace for item in inventory if item.flow_id == 1] == [first.workspace]
    previous = next(item for item in inventory if item.workspace == second.workspace)
    assert previous.flow_id is None and previous.generation == second.generation
    assert pool.get(moved).path.name == first.workspace
    # A late request must not follow the Flow to its new directory or prepare another one.
    before = manifest_json(pool)
    for stale in (
        bound,
        moved.model_copy(update={"generation": moved.generation + 1}),
        moved.model_copy(update={"flow_id": 2}),
        moved.model_copy(update={"repository": "other/repo"}),
        moved.model_copy(update={"workspace": second.workspace}),
    ):
        with pytest.raises(VcsVerificationError, match="ownership"):
            pool.get(stale)
    assert manifest_json(pool) == before


@pytest.mark.parametrize("overflow", [False, True])
async def test_restart_retains_fence_until_newer_claim(tmp_path, overflow):
    pool = await provision_pool(tmp_path)
    root = pool.root
    targets = pool.inventory()[1:]
    target = targets[int(overflow)]
    binding = await claim(pool, 1, target)
    restarted = RepositoryWorkspaces(root, "worker-a")
    reported = next(i for i in restarted.inventory() if i.workspace == target.workspace)
    assert reported.flow_id == 1
    assert reported.generation == binding.generation
    with pytest.raises(VcsVerificationError, match="bound"):
        await claim(restarted, 2, target)
    await restarted.provision("owner/repo")
    assert next(i for i in restarted.inventory()
                if i.workspace == target.workspace) == reported
    # A pre-v53 release receipt fences the old generation even with a valid baseline.
    restarted._save(restarted._owned(binding).model_copy(update={
        "release_job_id": 1, "release_assignment_token": "released",
    }))
    with pytest.raises(VcsVerificationError, match="not ready"):
        restarted.get(binding)
    with pytest.raises(VcsVerificationError, match="released"):
        await prepare_workspace(restarted, binding)
    fresh = reported.model_copy(update={"generation": binding.generation + 1})
    newer = await claim(restarted, 2, fresh)
    before = manifest_json(restarted)
    with pytest.raises(VcsVerificationError, match="identity or generation"):
        await claim(restarted, 1, target)
    assert manifest_json(restarted) == before
    with pytest.raises(VcsVerificationError, match="ownership"):
        restarted.get(binding)
    assert restarted.get(newer).path.name == target.workspace
    item = next(i for i in restarted.inventory() if i.workspace == target.workspace)
    assert item.flow_id == 2 and item.generation == newer.generation


async def test_slow_preparation_does_not_overwrite_other_repository_inventory(tmp_path, monkeypatch):
    pool = await provision_pool(tmp_path)
    target = pool.inventory()[1]
    from app.worker.workspace import workspaces
    original = workspaces.ensure_seed
    entered, finish = asyncio.Event(), asyncio.Event()

    async def delayed(*args, **kwargs):
        entered.set()
        await finish.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(workspaces, "ensure_seed", delayed)
    pending = asyncio.create_task(claim(pool, 1, target))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(pool.provision("other/repo"), 2)
        assert len([i for i in pool.inventory() if i.repository == "other/repo"]) == 2
    finally:
        finish.set()
        await pending
    assert len([i for i in pool.inventory() if i.repository == "other/repo"]) == 2


async def test_shared_executor_isolates_concurrent_assignments(tmp_path, monkeypatch, offline_gh):
    root, _ = managed_seed(tmp_path)
    runtime = WorkerRuntime(WorkerSettings(
        worker_root=root, worker_id="worker-a", serve_ws_url=None, allowed_coding_agents=("amp", "codex"),
    ))
    await runtime.workspaces.provision("owner/repo")
    targets = runtime.workspaces.inventory()[1:]
    entered, finish = asyncio.Event(), asyncio.Event()
    calls = {}
    image = "data:image/png;base64,iVBORw0KGgo="

    async def start(self, prompt, cwd, *, model, effort, context, **kwargs):
        calls[cwd.name] = (self.backend, model, effort, context.images)
        if context.on_session_started:
            context.on_session_started("codex-session")
            context.on_session_started("ignored")
        if len(calls) == 2:
            entered.set()
        await finish.wait()
        assert push_redactions.get() == {SecretStr(f"token-{model}")}
        return models.CodingExecutionResult(f"{self.backend}-session", "controlled stop", 1)

    async def resume(self, session_id, *args, cwd, **kwargs):
        assert session_id == f"{calls[cwd.name][0]}-session" == f"{self.backend}-session"
        return models.CodingExecutionResult(session_id, "controlled stop", 1)

    async def read_usage(self, session_id):
        assert session_id == f"{self.backend}-session"
        return execution.AgentUsage(quota_group="codex") if self.backend == "codex" else None

    for name in ("amp", "codex"):
        adapter = type(runtime._agents[name])
        monkeypatch.setattr(adapter, "read_usage", read_usage)
        monkeypatch.setattr(adapter, "start", start)
        monkeypatch.setattr(adapter, "resume", resume)

    owners = []
    for flow, target in enumerate(targets, 1):
        await claim(runtime.workspaces, flow, target)
        received = assignment(flow, target.workspace)
        # The unpinned assignment must still use the startup default while Codex is running.
        received.task.coding_agent = None if flow == 1 else "codex"
        received.task.images = [image] if flow == 1 else []
        received.model, received.effort = f"model-{flow}", f"effort-{flow}"
        received.secret = assignment_secret().model_copy(update={"token": SecretStr(f"token-model-{flow}")})
        owner, _ = runtime.receive(received)
        owner.start()
        owners.append(owner)
    try:
        await asyncio.wait_for(entered.wait(), 5)
        assert calls == {targets[0].workspace: ("amp", "model-1", "effort-1", (image,)),
                         targets[1].workspace: ("codex", "model-2", "effort-2", ())}
        assert runtime.coding_agent.backend == "amp"
        session = Mock(epoch="epoch-1", closed=False, send=AsyncMock(return_value=True))
        connection = WorkerConnectionState()
        connection.set_connected(True)
        callbacks = WorkerBusinessCallbacks(runtime=runtime, session=session, connection=connection)
        routes = Dispatcher()
        workspace_callbacks = WorkerWorkspaceCallbacks(
            session=session, workspaces=runtime.workspaces, skills=runtime.skills,
            worker_root=runtime.settings.worker_root, connection=connection,
        )
        WorkerStateCallbacks(worker_id=runtime.worker_id, runtime=runtime, session=session,
                             connection=connection, inference=None, inference_callbacks=Mock(),
                             workspace=workspace_callbacks).bind(routes)
        callbacks.bind(routes)
        routes.freeze()
        outcome = VcsOutcome(backend=models.VcsKind.GIT, branch="test", commit_sha="abc", remote_sha="abc")
        async with asyncio.timeout(5), managed_tasks(*(
            owner.call_tool("flow.open_pr", {}, call_id=f"call-{job}", vcs_outcome=outcome)
            for job, owner in enumerate(owners, 1)
        )) as calls_in_flight:
            while any(owner.pending_tool_call() is None for owner in owners):
                await runtime.wait_changed()
            await callbacks.prepare()
            requests = [sent.args[0].payload[0] for sent in session.send.await_args_list]
            assert [request.arguments.job_id for request in requests] == [1, 2]
            for request in reversed(requests):
                job = request.arguments.job_id
                receipt = PreparedDelivery(head_sha="abc", delivery_version=job)
                await routes.route(tool_response_message(request, receipt)).run()
                assert await calls_in_flight[job - 1] == receipt
                if job == 2:
                    assert not calls_in_flight[0].done()
    finally:
        finish.set()
        async with asyncio.timeout(5):
            while any(owner.result_for_registration() is None for owner in owners):
                await runtime.wait_changed()
        results = [owner.result_for_registration() for owner in owners]
    assert owners[0].executor is owners[1].executor
    assert [owner.context.observed_session_id for owner in owners] == [None, "codex-session"]
    assert [owner.context.agent_usage for owner in owners] == [None, execution.AgentUsage(quota_group="codex")]
    assert [terminal.result.session_id for terminal in results] == ["amp-session", "codex-session"]
    assert all(terminal.result.exit_code == 1 for terminal in results)
    assert ExecutionState.scan(root) == [1, 2]
    assert ExecutionState(root, 2).load().coding_agent == "codex"

    # A later Job reuses the same Flow owner, but must publish its own first session and usage.
    codex = owners[1]
    codex.on_result_accepted(execution.ResultAcceptance(job_id=2, assignment_token="token-2", state="done"))
    following = assignment(2, targets[1].workspace).model_copy(update={"job_id": 3, "assignment_token": "token-3"})
    reused, _ = runtime.receive(following)
    assert reused is codex
    assert reused.context.observed_session_id is None and reused.context.agent_usage is None
    reused.context.observe_session("next-session")
    assert reused.context.observed_session_id == "next-session"


async def test_flow_journals_isolate_unacknowledged_received_and_require_a_live_executor(tmp_path):
    pool = RepositoryWorkspaces(tmp_path, "worker-a")
    await pool.provision("owner/repo")
    targets = pool.inventory()[1:]
    first, second = ExecutionState(tmp_path, 1), ExecutionState(tmp_path, 2)
    received = assignment(1, targets[0].workspace)
    initial = first.record_received(received)
    assert first.record_received(received).execution_nonce == initial.execution_nonce
    second.record_received(assignment(2, targets[1].workspace))
    before = journal_json(first)
    with pytest.raises(ExecutionStateError, match="unacknowledged"):
        first.record_received(received.model_copy(update={"assignment_token": "different"}))
    assert journal_json(first) == before
    second.record_started()
    second.complete(RuntimeError("finished"))
    assert journal_json(first) == before and ExecutionState.scan(tmp_path) == [1, 2]
    first.record_started()
    first.complete(RuntimeError("never bound"))
    first.acknowledge(1, models.JobState.FAILED)
    with pytest.raises(ExecutionStateError, match="settled assignment"):
        first.record_received(received)
    first.record_received(received.model_copy(update={"job_id": 3, "assignment_token": "next"}))
    first.record_started()
    with pytest.raises(ExecutionStateError, match="without a live executor"):
        ExecutionState(tmp_path, 1).resume(executor_active=False)


def test_binding_must_match_assignment_target(tmp_path):
    state = ExecutionState(tmp_path, 1)
    state.record_received(assignment(1, "a" * 32))
    state.record_started()
    with pytest.raises(ExecutionStateError, match="allocation"):
        state.bind_workspace(WorkspaceBinding(repository="owner/repo", workspace="b" * 32,
                                               flow_id=1, generation=1))


@pytest.mark.parametrize("during_claim", [False, True])
async def test_failed_preparation_ack_does_not_mutate_selected_target(
    tmp_path, monkeypatch, during_claim, offline_gh,
):
    pool = await provision_pool(tmp_path)
    root = pool.root
    target = pool.inventory()[1]
    state = ExecutionState(root, 1)
    received = init_assignment(1, target.workspace)
    state.record_received(received)
    state.record_started()

    async def failed_seed(*args, **kwargs):
        raise VcsVerificationError("bootstrap", "controlled preparation failure")

    monkeypatch.setattr("app.worker.workspace.workspaces.ensure_seed", failed_seed)
    agent = RecordingAgent()
    executor = WorkerExecutor(agent, workspaces=pool)
    with pytest.raises(VcsVerificationError, match="controlled preparation failure" if during_claim else "credential") as failure:
        await executor.execute(received.task, assignment_secret() if during_claim else None,
                               context=ExecutionContext(state), tool_caller=RecordingToolCaller())
    assert not state.load().workspace_bound and not agent.started
    state.complete(failure.value)
    before = manifest_json(pool)
    state.acknowledge(1, models.JobState.FAILED)
    restarted = ExecutionState(root, 1)
    assert manifest_json(pool) == before
    item = next(i for i in pool.inventory() if i.workspace == target.workspace)
    assert item.generation == target.generation
    # Seed refresh now fails before the local binding, so ACK has no allocation to settle.
    assert item.flow_id is None
    assert restarted.load().acknowledged
    restarted.record_received(received.model_copy(update={"job_id": 2, "assignment_token": "next"}))
    assert restarted.load().job_id == 2


async def test_remounted_volume_retains_execution_evidence_for_original_worker(tmp_path):
    pool = await provision_pool(tmp_path)
    root = pool.root
    target = pool.inventory()[1]
    journal = ExecutionState(root, 3)
    journal.record_received(assignment(3, target.workspace))
    journal.record_started()
    journal.bind_workspace(await claim(pool, 3, target))
    journal.complete(RuntimeError("stopped"))
    original = journal.load()
    # Restoring a cold snapshot at the same mount point changes only physical identities.
    snapshot = root.rename(tmp_path / "snapshot")
    shutil.copytree(snapshot, root, symlinks=True)
    with pytest.raises(ExecutionStateError, match="root changed"):
        journal.load()
    with pytest.raises(VcsVerificationError, match="another worker"):
        RepositoryWorkspaces(root, "worker-b").initialize()
    restored = RepositoryWorkspaces(root, "worker-a")
    restored.initialize()
    assert restored.get(original.workspace).path.name == target.workspace
    assert ExecutionState(root, 3).load() == original


async def test_late_result_ack_never_mutates_newer_binding(tmp_path):
    pool = await provision_pool(tmp_path)
    root = pool.root
    target = pool.inventory()[1]
    binding = await claim(pool, 1, target)
    state = ExecutionState(root, 1)
    state.record_received(assignment(1, target.workspace))
    state.record_started()
    state.bind_workspace(binding)
    state.complete(RuntimeError("finished before the next allocation"))
    newer = await claim(pool, 2, target.model_copy(update={"generation": target.generation + 1}))
    before = manifest_json(pool)
    state.acknowledge(1, models.JobState.FAILED)
    assert manifest_json(pool) == before
    assert pool.get(newer).path.name == target.workspace
    assert state.load().workspace == binding


def merged_business(store, flow_id):
    """Model the business commit independently of the resource settlement under test."""
    flow = store.flows.get_flow(flow_id)
    delivery = store.attempts.get_delivery(flow.id)
    if delivery is None:
        delivery = store.attempts.bind_delivery(flow.required_attempt_id, flow.initial_branch)
    delivery.state, delivery.pr_number = models.DeliveryState.MERGED, 17
    delivery.merged_at, delivery.merge_commit_sha = store.now(), "a" * 40
    store.attempts.update_delivery(delivery)
    with store.flows.locked(flow.id) as context:
        flow = context.flow
        flow.archive_reason = models.ArchiveReason.SUCCEEDED
        flows = store.flows.using(context.database)
        flows.transition(flow, FlowEvent.FINALIZATION_REQUESTED)
        flows.archive_attempt(flow, delivery)
    return flow


def uncertain_effect(store, job_id):
    with store.connection() as conn:
        conn.execute(
            "INSERT INTO result_applications(job_id,digest,plan,created_at) VALUES (%s,'test','{}',%s)",
            (job_id, store.now()),
        )
        conn.execute(
            "INSERT INTO result_effects(job_id,effect_key,position,payload,state,dispatched_at,next_attempt_at)"
            " VALUES (%s,'uncertain-comment',0,'{\"kind\":\"comment\"}','uncertain',%s,%s)",
            (job_id, store.now(), store.now()),
        )


@pytest.mark.parametrize("blocker", [None, "remote-result", "remote-effect", "release-failure"])
def test_archived_stop_settlement_reuses_only_exact_cleaned_generation(store, monkeypatch, blocker):
    # Inventory cannot prove writer exit; only the original stop and settled
    # remote work can publish a reusable controller-owned generation.
    connect(store, "a")
    for index in range(2):
        provision(store, "a", index)
        queued(store, index)
    job, sibling = claim_job(store), claim_job(store, token="sibling")
    assert store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    finish(store, job)
    with store.transaction() as tx:
        tx.lock_workflow(job.flow_id)
        tx.stops.request(job.flow_id)
    flow = merged_business(store, job.flow_id)
    intent = store.stops.pending_for_worker("a")[0]
    receipt = execution.ExecutionStopped(**intent.fence().model_dump(), execution_nonce="original-cleanup")
    before = next(w for w in store.workers.list_workspaces("a") if w.workspace == sibling.workspace)
    fresh = models.WorkspaceInventory(
        workspace=job.workspace, repository=flow.repo, generation=job.generation + 1,
        flow_id=None,
    )
    assert not store.workers.report_workspace("a", "epoch", fresh)
    if blocker == "remote-result":
        sql_exec(store, "UPDATE jobs SET result_applied_at=NULL WHERE id=%s", (job.id,))
    elif blocker == "remote-effect":
        uncertain_effect(store, job.id)
    if blocker in {"remote-result", "remote-effect"}:
        assert not store.stops.confirm("a", receipt, "epoch")
        assert not store.workers.report_workspace("a", "epoch", fresh)
        with store.connection() as conn:
            conn.execute("UPDATE jobs SET result_applied_at=%s WHERE id=%s", (store.now(), job.id))
            conn.execute("UPDATE result_effects SET receipt='{}' WHERE job_id=%s", (job.id,))
    successor = queued(store, 3)
    assert JobSchedulingService(store.database).assign_job("a", "too-soon", "epoch") is None
    if blocker == "release-failure":
        with monkeypatch.context() as patch:
            patch.setattr(FlowStore, "release_flow_execution", lambda *args: False)
            assert store.stops.confirm("a", receipt, "epoch")
        current = next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace)
        assert current.current_job_id is None and current.generation == job.generation
        assert store.flows.get_flow_execution(flow.id).released_at is None
        assert not store.workers.report_workspace("a", "epoch", fresh)
        assert store.flows.try_archive(flow.id)
    else:
        assert store.stops.confirm("a", receipt, "epoch")
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert store.workers.report_workspace("a", "epoch", fresh)
    # No clock advance or sweeper: settlement immediately publishes the next generation.
    next_job = claim_job(store, token="next")
    assert next_job.id == successor.id and next_job.generation == fresh.generation
    assert next_job.workspace == job.workspace
    assert store.workers.report_workspace("a", "epoch", fresh.model_copy(update={"generation": job.generation}))
    assert store.workers.report_workspace("a", "epoch", fresh)
    current = next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace)
    assert current.current_job_id == next_job.id
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == sibling.workspace) == before
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED


@pytest.mark.parametrize("mismatch", [None, "version", "retired", "source", "assigned", "kind"])
def test_only_local_merge_notice_is_independent_of_resource_settlement(store, mismatch):
    # Notification delivery may remain uncertain while the original stop finishes;
    # a lookalike remote result must keep its ordinary resource preconditions.
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim_job(store)
    assert store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    with store.transaction() as tx:
        tx.lock_workflow(job.flow_id)
        tx.stops.request(job.flow_id)
    flow = merged_business(store, job.flow_id)
    notice = enqueue_job(store, flow.id, models.JobKind.ARCHIVE)
    payload = {"version": 3, "source": "control", "terminal": {
        "type": "merge_archive", "job_id": notice.id, "flow_id": flow.id, "attempt_id": notice.attempt_id,
        "repo": flow.repo, "pr_number": 17, "merged_at": store.now().isoformat(),
        "merge_commit_sha": "a" * 40,
    }}
    if mismatch in {"version", "source"}:
        payload[mismatch] = "3" if mismatch == "version" else "worker"
    elif mismatch == "retired":
        payload["version"] = 2
    sql_exec(store, 
        "UPDATE jobs SET state='running',result_payload=%s,result_digest='test',result_received_at=%s,"
        " assigned_worker_id=%s,kind=%s WHERE id=%s",
        (Jsonb(payload), store.now(), "a" if mismatch == "assigned" else None,
         models.JobKind.CODING if mismatch == "kind" else models.JobKind.ARCHIVE, notice.id),
    )
    uncertain_effect(store, notice.id)
    intent = store.stops.pending_for_worker("a")[0]
    receipt = execution.ExecutionStopped(**intent.fence().model_dump(), execution_nonce="original-cleanup")
    confirmed = store.stops.confirm("a", receipt, "epoch")
    assert confirmed is (mismatch is None)
    fresh = item.model_copy(update={"generation": 2})
    assert store.workers.report_workspace("a", "epoch", fresh) is (mismatch is None)
    assert (store.flows.get_flow_execution(flow.id).released_at is not None) is (mismatch is None)
    assert store.jobs.get_job(notice.id).result_applied_at is None
    assert store.flows.get_flow(flow.id).state is models.FlowState.ARCHIVED


@pytest.mark.parametrize("started", [False, True])
def test_archived_coding_cannot_resume_or_supply_cleanup_evidence(store, started):
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim_job(store)
    attempt = store.flows.get_flow(job.flow_id).current_attempt_id
    assert store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    if started:
        assert store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    merged_business(store, job.flow_id)
    assert not store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    assert not store.assignments.resume_assignment(job.id, "a", "token", "epoch")
    finish(store, job)  # A late coding result may settle, but it never proves cleanup.
    assert not store.workers.report_workspace("a", "epoch", item.model_copy(update={"generation": 2}))
    current = next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace)
    assert current.current_job_id is None and current.generation == job.generation
    assert store.flows.get_flow_execution(job.flow_id).released_at is None


async def runtime_at(root):
    runtime = WorkerRuntime(WorkerSettings(
        worker_id="worker-a", worker_token=SecretStr("test"), serve_ws_url="wss://test.invalid/ws",
        worker_root=root, worker_repo_workspace_limit=1,
    ))
    runtime.initialize()
    await runtime.workspaces.provision("owner/repo")
    target = runtime.workspaces.inventory()[1]
    return runtime, target


async def test_dispatch_rejects_unknown_or_unauthorized_generation_before_receipt(tmp_path):
    runtime, target = await runtime_at(tmp_path)
    # A rejected dispatch cannot create evidence that the Worker accepted or started a job.
    for request in (init_assignment(1, "f" * 32), assignment(1, target.workspace, generation=2)):
        with pytest.raises(WorkerProtocolError, match="stale generation"):
            runtime.receive(request)
        assert not runtime.executions
        assert ExecutionState(tmp_path, request.flow_id).load() is None
    assert runtime.workspaces.inventory()[1] == target


@pytest.mark.parametrize("outcome", ["terminal", "stop", "unknown"])
async def test_new_generation_requires_quiescence_but_not_ack(tmp_path, outcome):
    runtime, target = await runtime_at(tmp_path)
    first, _ = runtime.receive(init_assignment(1, target.workspace))
    first.state.record_started()
    if outcome == "terminal":
        first.state.complete(RuntimeError("finished"))
    elif outcome == "stop":
        # Failed preparation can stop before a pool binding was ever journaled.
        first.state.complete(RuntimeError("preparation failed"))
        await first.stop(StopFence(request_id="stop", flow_id=1, job_id=1, assignment_token="token-1"))
    before = journal_json(first.state)
    inventory = manifest_json(runtime.workspaces)
    next_assignment = init_assignment(2, target.workspace, generation=2)
    if outcome == "unknown":
        with pytest.raises(WorkerProtocolError, match="execution"):
            runtime.receive(next_assignment)
        assert 2 not in runtime.executions
    else:
        second, _ = runtime.receive(next_assignment)
        assert second.state.load().workspace.generation == 2
        assert not first.state.load().acknowledged
    assert journal_json(first.state) == before
    # Accepting INITIAL records the job. Only the started task may take over the directory.
    assert manifest_json(runtime.workspaces) == inventory


async def test_cancelled_executor_must_finish_its_writes_before_handoff(tmp_path):
    runtime, target = await runtime_at(tmp_path)
    first, _ = runtime.receive(init_assignment(1, target.workspace))
    entered, cancelling, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class Executor:
        async def execute(self, *args, **kwargs):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelling.set()
                await finish.wait()
                raise

    first.executor = Executor()
    first.start()
    try:
        assert first._run is not None
        await wait_signal(entered, first._run.task)
        fence = StopFence(request_id="stop", flow_id=1, job_id=1, assignment_token="token-1")
        async with managed_tasks(first.stop(fence)) as (stop,):
            try:
                await wait_signal(cancelling, stop)
                assert first.lease() is None
                with pytest.raises(WorkerProtocolError, match="execution"):
                    runtime.receive(init_assignment(2, target.workspace, generation=2))
                assert first.state.load().stopped is None
            finally:
                finish.set()
            await asyncio.wait_for(stop, 5)
    except BaseException:
        finish.set()
        await asyncio.wait_for(first.shutdown(), 5)
        raise
    runtime.receive(init_assignment(2, target.workspace, generation=2))
    assert first.state.load().stopped is not None


async def test_inventory_io_failure_does_not_persist_workspace_faults(tmp_path, monkeypatch):
    runtime, _ = await runtime_at(tmp_path)
    pool = runtime.workspaces
    before = manifest_json(pool)
    managed = pool._managed

    def fail_shared_parent(relative):
        if relative.parts and relative.parts[0] == "workspaces":
            raise OSError("temporary shared-parent IO failure")
        return managed(relative)

    with monkeypatch.context() as patch:
        patch.setattr(pool, "_managed", fail_shared_parent)
        assert len(pool.inventory()) == 2
        with pytest.raises(OSError):
            await pool.provision("owner/repo")
    assert manifest_json(pool) == before
    await pool.provision("owner/repo")
    assert len(pool.inventory()) == 2
