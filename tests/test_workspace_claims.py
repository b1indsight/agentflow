"""Concrete inventory, controller generations, and writer fences on PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from itertools import product
from threading import Barrier
from uuid import NAMESPACE_URL, uuid5

import pytest

from app.communication.server_protocol import ProtocolViolation
from app.contracts.protocol.common import PROTOCOL_VERSION, message_header
from app.contracts.protocol.execution import AskTask, ExecutionStopped, Failed
from app.contracts.protocol.messages import InventoryPage, Register
from app.controler.workers.registration import WorkerRegistration
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import ask, models
from app.domain.flow_policy import FlowEvent
from app.domain.scheduling.policy import evaluate
from app.persistence.console import ConsoleStore
from app.persistence.database import required
from app.persistence.store import Store
from scripts.migrate_ask import migrate
from tests.flow_fixtures import apply_flow_event, enqueue_job, sql_exec


def identity(name: str) -> str:
    return uuid5(NAMESPACE_URL, name).hex


def connect(store: Store, worker: str, limit: int = 2, epoch: str = "epoch", *,
            execution_limit: int = 10, allowed: list[models.CodingBackend] | None = None) -> None:
    store.workers.worker_connected(
        worker, PROTOCOL_VERSION, epoch, workspace=identity(worker + ":default"), repo_workspace_limit=limit,
        execution_limit=execution_limit,
        coding_agent=None if worker == ask.LOCAL_BUB_WORKER_ID else "codex", allowed_coding_agents=allowed,
    )
    assert store.workers.report_workspace(worker, epoch, models.WorkspaceInventory(
        workspace=identity(worker + ":default"), repository=None, generation=1, flow_id=None,
    ))


def inventory(worker: str, index: int = 0, repo: str = "owner/repo", **changes) -> models.WorkspaceInventory:
    return models.WorkspaceInventory.model_validate({
        "workspace": identity(f"{worker}:{repo}:{index}"), "repository": repo,
        "generation": 1, "flow_id": None, **changes,
    })


def provision(store: Store, worker: str, index: int = 0, repo: str = "owner/repo", epoch: str = "epoch") -> models.WorkspaceInventory:
    item = inventory(worker, index, repo)
    assert store.workers.report_workspace(worker, epoch, item)
    return item


def queued(store: Store, issue: int = 1, repo: str = "owner/repo") -> models.Job:
    flow = store.flows.create_flow(repo, issue, None)
    return enqueue_job(store, flow.id, models.JobKind.INITIAL)


def claim(store: Store, worker: str = "a", token: str = "token", epoch: str = "epoch") -> models.Job:
    job = JobSchedulingService(store.database).assign_job(worker, token, epoch)
    assert job is not None
    return job


def finish(store: Store, job: models.Job) -> None:
    assert job.assigned_worker_id is not None and job.assignment_token is not None
    terminal = Failed(job_id=job.id, assignment_token=job.assignment_token, error="test outcome")
    assert store.assignments.record_assignment_result(job.id, job.assigned_worker_id, job.assignment_token, "epoch", terminal) == "pending"
    assert store.jobs.complete_persisted_result(job.id, models.JobState.FAILED)


def test_demand_never_claims_without_registered_inventory(store: Store) -> None:
    connect(store, "a", 3)
    job = queued(store)
    assert store.assignments.workspace_demand("a", "epoch") == {"owner/repo": 3}
    assert JobSchedulingService(store.database).assign_job("a", "none", "epoch") is None
    assert required(store.jobs.get_job(job.id)).state is models.JobState.QUEUED
    assert store.flows.get_flow_execution(job.required_flow_id) is None
    item = provision(store, "a")
    assigned = claim(store)
    assert (assigned.workspace, assigned.generation) == (item.workspace, item.generation)
    assert required(store.flows.get_flow_execution(job.required_flow_id)).workspace == item.workspace


def test_agent_capability_filters_provisioning_and_claims(store: Store) -> None:
    connect(store, "legacy")
    connect(store, "a", allowed=["codex", "amp"])
    store.workers.set_default_coding_agent("a", "amp", expected=None)
    # A reconnect revokes Amp without erasing the override. Neither the revoked
    # worker nor a legacy Codex worker may silently fall back on Amp work.
    connect(store, "a", epoch="new", allowed=["codex"])
    for worker, epoch in (("a", "new"), ("legacy", "epoch")):
        provision(store, worker, epoch=epoch)
    explicit = store.flows.create_flow("owner/repo", 1, None, coding_agent="amp")
    enqueue_job(store, explicit.id, models.JobKind.INITIAL)
    status = evaluate(store.assignments.scheduling_snapshot([explicit.id]))[explicit.id]
    assert status.summary.state == "unschedulable"
    assert status.summary.reason == "no_eligible_worker"
    for worker, epoch in (("a", "new"), ("legacy", "epoch")):
        assert not store.assignments.workspace_demand(worker, epoch)
        assert JobSchedulingService(store.database).assign_job(worker, "no-match", epoch) is None
    queued(store, issue=2)
    assert not store.assignments.workspace_demand("a", "new")
    assert JobSchedulingService(store.database).assign_job("a", "revoked-default", "new") is None
    assert store.assignments.workspace_demand("legacy", "epoch") == {"owner/repo": 2}
    ordinary = claim(store, "legacy")
    assert required(store.attempts.get_attempt(required(ordinary.attempt_id))).coding_agent == "codex"
    connect(store, "a", epoch="restored", allowed=["codex", "amp"])
    provision(store, "a", epoch="restored")
    assert claim(store, epoch="restored").attempt_id == explicit.required_attempt_id


def test_default_is_pinned_across_retry_and_reopen_can_select_again(store: Store, service) -> None:
    connect(store, "a", allowed=["codex", "amp", "agy"])
    provision(store, "a")
    store.workers.set_default_coding_agent("a", "amp", expected=None)
    flow = required(service.create_flow("owner/repo", 1, None))
    assert store.attempts.get_current_attempt(flow).coding_agent is None
    initial = claim(store)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt.coding_agent == "amp"
    finish(store, initial)
    apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
    store.workers.set_default_coding_agent("a", None, expected="amp")
    assert service.retry(flow)
    retry = claim(store, token="retry")
    assert retry.attempt_id == attempt.id and store.attempts.get_current_attempt(flow).coding_agent == "amp"
    finish(store, retry)
    service.cancel(flow)
    reopened = service.resume(flow, expected_attempt_id=attempt.id, coding_agent="agy")
    assert [(a.coding_agent, a.codex_session_id) for a in store.attempts.list_attempts(flow.id)] == [
        ("amp", None), ("agy", None),
    ]
    assert claim(store, token="reopen").attempt_id == reopened.required_attempt_id != attempt.id


def test_worker_specific_limits_and_cross_repository_capacity(store: Store) -> None:
    for worker, limit in (("a", 3), ("b", 2)):
        connect(store, worker, limit)
        for index in range(limit):
            provision(store, worker, index)
        assert not store.workers.report_workspace(worker, "epoch", inventory(worker, limit))
    for issue in range(6):
        queued(store, issue)
    a = [claim(store, "a", f"a-{i}") for i in range(3)]
    b = [claim(store, "b", f"b-{i}") for i in range(2)]
    assert len({(job.assigned_worker_id, job.workspace) for job in a + b}) == 5
    assert JobSchedulingService(store.database).assign_job("a", "full", "epoch") is None
    assert JobSchedulingService(store.database).assign_job("b", "full", "epoch") is None
    other = queued(store, 1, "owner/other")
    assert store.assignments.workspace_demand("a", "epoch") == {"owner/other": 3}
    provision(store, "a", repo="owner/other")
    assert claim(store, "a", "other").id == other.id
    assert len(store.workers.list_workers()) == 2
    assert len(store.flows.get_worker_executions("a")) == 4


def test_worker_execution_limit_across_repositories(store: Store) -> None:
    connect(store, "a")
    for repo in range(6):
        for index in range(2):
            provision(store, "a", index, f"owner/r{repo}")
    running = []
    for i in range(10):
        queued(store, i + 1, f"owner/r{i // 2}")
        running.append(claim(store, token=f"initial-{i}"))
    pending = queued(store, 11, "owner/r5").required_flow_id
    assert JobSchedulingService(store.database).assign_job("a", "overflow", "epoch") is None
    assert store.flows.get_flow_execution(pending) is None
    console = ConsoleStore(store.database)
    waiting = required(console.detail(pending).scheduling)
    assert waiting.model_dump() == {"state": "waiting", "reason": "worker_full"}
    assert next(item for item in console.flows().items if item.id == pending).scheduling == waiting
    capacity, = evaluate(store.assignments.scheduling_snapshot([pending]))[pending].candidates
    assert (capacity.execution_used, capacity.execution_limit, capacity.executing, capacity.available) == (10, 10, 0, 2)

    bound = running[0].required_flow_id
    assert store.assignments.finish_assignment(running[0].id, "a", "initial-0", models.JobState.DONE, "epoch")
    flow = apply_flow_event(store, required(store.flows.get_flow(bound)), FlowEvent.DELIVERY_APPLIED)
    attempt = store.attempts.get_current_attempt(flow)
    attempt.awaiting_input = True
    store.attempts.update_attempt(attempt)
    assert console.detail(bound).action == "awaiting_input"
    assert claim(store, token="eleventh").required_flow_id == pending
    attempt.awaiting_input = False
    store.attempts.update_attempt(attempt)
    revision = enqueue_job(store, bound, models.JobKind.CODING)
    assert required(console.detail(bound).scheduling).reason == "worker_full"
    assert JobSchedulingService(store.database).assign_job("a", "busy", "epoch") is None
    assert store.assignments.finish_assignment(running[1].id, "a", "initial-1", models.JobState.DONE, "epoch")
    review = apply_flow_event(store, required(store.flows.get_flow(running[1].required_flow_id)), FlowEvent.DELIVERY_APPLIED)
    assert review.state == models.FlowState.REVIEW
    resumed = claim(store, token="revision")
    assert (resumed.id, resumed.workspace) == (revision.id, running[0].workspace)
    third = queued(store, 12, "owner/r0").required_flow_id
    assert required(console.detail(third).scheduling).reason == "repo_full"


@pytest.mark.parametrize(("higher", "lower"), [
    ("deploy", "fix"), ("fix", "feat"), ("feat", "refactor"), ("refactor", "docs"), ("docs", "research"),
])
def test_workspace_priority_precedes_fifo(store: Store, higher: str, lower: str) -> None:
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    first, second = queued(store), queued(store, 2)
    store.flows.set_initial_priority(first.required_flow_id, models.FlowPriority(lower))
    store.flows.set_initial_priority(second.required_flow_id, models.FlowPriority(higher))
    assert claim(store).id == second.id


def _claim_last_slot(store: Store, expected: models.Job, waiting: int) -> None:
    """Exercise rollback and two competing polls for the last execution slot."""
    with pytest.raises(RuntimeError, match="rollback"), store.transaction() as tx:
        assert claim(tx).id == expected.id
        raise RuntimeError("rollback")
    assert required(store.flows.get_flow(waiting)).scheduling_misses == 0
    barrier = Barrier(2)

    def compete(token: str) -> models.Job | None:
        barrier.wait(timeout=5)
        return JobSchedulingService(store.database).assign_job("a", token, "epoch")

    with ThreadPoolExecutor(max_workers=2) as pool:
        winner, = [job for job in pool.map(compete, ("one", "two")) if job is not None]
    assert winner.id == expected.id


def test_last_execution_slot_is_shared_by_bound_and_new_jobs(store: Store) -> None:
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    study = queued(store)
    store.flows.set_initial_priority(study.required_flow_id, models.FlowPriority.RESEARCH)
    first = claim(store)
    finish(store, first)
    revision = enqueue_job(store, first.required_flow_id, models.JobKind.CODING)
    provision(store, "a", repo="owner/other")
    other = queued(store, 2, "owner/other").required_flow_id
    store.flows.set_initial_priority(other, models.FlowPriority.DEPLOY)
    _claim_last_slot(store, revision, other)
    assert store.flows.get_flow_execution(other) is None
    assert required(store.flows.get_flow(other)).scheduling_misses == 0
    assert evaluate(store.assignments.scheduling_snapshot([other]))[other].summary.reason == "worker_full"
    connect(store, "b", execution_limit=1)
    provision(store, "b", repo="owner/other")
    assert evaluate(store.assignments.scheduling_snapshot([other]))[other].summary.state == "ready"
    assert claim(store, "b").required_flow_id == other


def test_released_flow_rebinds_in_fifo_order(store: Store) -> None:
    # A released execution still proves this Flow has already had its first binding.
    connect(store, "a")
    provision(store, "a")
    study = queued(store)
    store.flows.set_initial_priority(study.required_flow_id, models.FlowPriority.RESEARCH)
    finish(store, claim(store))
    assert store.flows.release_flow_execution(study.required_flow_id)
    provision(store, "a", 1)
    retry = enqueue_job(store, study.required_flow_id, models.JobKind.INITIAL)
    release = queued(store, 2)
    store.flows.set_initial_priority(release.required_flow_id, models.FlowPriority.DEPLOY)
    assert claim(store).id == retry.id
    assert required(store.flows.get_flow(release.required_flow_id)).scheduling_misses == 0


def test_first_binding_counts_one_loss_only_on_commit(store: Store) -> None:
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    study, release = queued(store), queued(store, 2)
    store.flows.set_initial_priority(study.required_flow_id, models.FlowPriority.RESEARCH)
    store.flows.set_initial_priority(release.required_flow_id, models.FlowPriority.DEPLOY)
    _claim_last_slot(store, release, study.required_flow_id)
    assert required(store.flows.get_flow(study.required_flow_id)).scheduling_misses == 1


def test_rolled_back_claim_leaves_both_workers_eligible(store: Store) -> None:
    for worker in ("a", "b"):
        connect(store, worker, execution_limit=1)
        provision(store, worker)
    flow_id = queued(store).required_flow_id
    with pytest.raises(RuntimeError, match="rollback"), store.transaction() as tx:
        assert claim(tx).required_flow_id == flow_id
        raise RuntimeError("rollback")
    assert store.flows.get_flow_execution(flow_id) is None
    assert required(store.flows.get_flow(flow_id)).priority is None
    candidates = evaluate(store.assignments.scheduling_snapshot([flow_id]))[flow_id].candidates
    assert [worker.execution_used for worker in candidates] == [0, 0]
    barrier = Barrier(2)

    def compete(worker: str) -> models.Job | None:
        barrier.wait(timeout=5)
        return JobSchedulingService(store.database).assign_job(worker, worker, "epoch")

    with ThreadPoolExecutor(max_workers=2) as pool:
        winner, = [job for job in pool.map(compete, ("a", "b")) if job is not None]
    assert winner.assigned_worker_id == required(store.flows.get_flow_execution(flow_id)).worker_id


@pytest.mark.isolated_schema
def test_execution_limit_upgrade_and_reconnect(store: Store) -> None:
    connect(store, "a")
    sql_exec(store, "ALTER TABLE workers DROP COLUMN execution_limit")
    store.init_db()
    assert store.workers.list_workers()[0].execution_limit == 10
    connect(store, "a", execution_limit=3)
    running = []
    for i in range(3):
        repo = f"owner/r{i // 2}"
        provision(store, "a", i % 2, repo)
        queued(store, i + 1, repo)
        running.append(claim(store, token=f"t{i}"))
    free = provision(store, "a", 1, "owner/r1")
    pending = queued(store, 4, "owner/r1").required_flow_id
    assert JobSchedulingService(store.database).assign_job("a", "fourth", "epoch") is None
    # A smaller registration must include reservations omitted from the new inventory.
    connect(store, "a", epoch="new", execution_limit=2)
    assert store.workers.report_workspace("a", "new", free)
    capacity, = evaluate(store.assignments.scheduling_snapshot([pending]))[pending].candidates
    assert (capacity.execution_used, capacity.execution_limit, capacity.reason) == (3, 2, "worker_full")
    assert JobSchedulingService(store.database).assign_job("a", "shrunk", "new") is None
    for i, job in enumerate(running[:2]):
        assert store.assignments.finish_assignment(job.id, "a", f"t{i}", models.JobState.DONE, "new")
        if i == 0:
            assert JobSchedulingService(store.database).assign_job("a", "still-full", "new") is None
    assert claim(store, token="space", epoch="new").workspace == free.workspace


@pytest.mark.parametrize("expired", [False, True])
def test_dispatch_starts_an_execution_lease_only_for_a_live_reservation(store: Store, monkeypatch, expired) -> None:
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    assert job.lease_expires_at is not None
    now = job.lease_expires_at if expired else job.lease_expires_at - timedelta(seconds=1)
    monkeypatch.setattr(store.database, "_clock", lambda: now)
    authorized = store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    assert (authorized is None) == expired
    updated = required(store.jobs.get_job(job.id))
    assert updated.dispatch_authorized_at == (None if expired else now)
    assert updated.lease_expires_at == (job.lease_expires_at if expired else now + store.database.lease_duration)


def test_heartbeat_renews_only_its_job_not_sibling_workspaces(store: Store, monkeypatch) -> None:
    # One live agent must not mask a lost agent's lease on another workspace.
    connect(store, "a")
    for index in range(2):
        provision(store, "a", index)
        queued(store, index)
    first, second = [claim(store, token=f"token-{index}") for index in range(2)]
    before = required(store.jobs.get_job(second.id))
    now = store.database.now() + timedelta(seconds=5)
    monkeypatch.setattr(store.database, "_clock", lambda: now)
    assert store.assignments.heartbeat_assignment(first.id, "a", "token-0", "epoch")
    renewed = required(store.jobs.get_job(first.id))
    untouched = required(store.jobs.get_job(second.id))
    assert renewed.heartbeat_at == now
    assert renewed.lease_expires_at == now + store.database.lease_duration
    assert (untouched.heartbeat_at, untouched.lease_expires_at) == (
        before.heartbeat_at, before.lease_expires_at,
    )


def test_lowered_limit_retains_bound_work_without_filling_old_idle_slots(store: Store) -> None:
    connect(store, "a", 3)
    items = [provision(store, "a", index) for index in range(3)]
    for issue in range(3):
        queued(store, issue)
    first = claim(store)
    finish(store, first)
    revision = enqueue_job(store, first.required_flow_id, models.JobKind.CODING)
    connect(store, "a", 1, epoch="new")
    store.workers.report_inventory("a", "new", items)
    assert claim(store, "a", "revision", "new").id == revision.id
    assert JobSchedulingService(store.database).assign_job("a", "over-limit", "new") is None


def test_competing_claims_cannot_overlap_flow_or_workspace(store: Store) -> None:
    connect(store, "a", 3)
    for index in range(3):
        provision(store, "a", index)
    first = queued(store)
    enqueue_job(store, first.required_flow_id, models.JobKind.CODING)
    second = queued(store, 2)
    barrier = Barrier(4)

    def compete(index: int) -> models.Job | None:
        barrier.wait(timeout=5)
        return JobSchedulingService(store.database).assign_job("a", f"token-{index}", "epoch")

    with ThreadPoolExecutor(max_workers=4) as pool:
        assignments = [job for job in pool.map(compete, range(4)) if job is not None]
    assert {job.id for job in assignments} == {first.id, second.id}
    assert len({job.workspace for job in assignments}) == 2


def test_late_inventory_and_reconnect_cannot_erase_claim(store: Store) -> None:
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim(store)
    assert store.workers.report_workspace("a", "epoch", item)
    current = next(w for w in store.workers.list_workspaces("a") if w.workspace == item.workspace)
    assert current.current_job_id == job.id
    assert not store.workers.report_workspace("a", "epoch", item.model_copy(update={"generation": 2}))
    finish(store, job)
    revision = enqueue_job(store, job.required_flow_id, models.JobKind.CODING)
    connect(store, "a", epoch="new")
    assert not store.workers.report_workspace("a", "epoch", item)
    assert JobSchedulingService(store.database).assign_job("a", "new", "new") is None
    assert store.workers.report_workspace("a", "new", item.model_copy(update={"flow_id": job.flow_id}))
    assert claim(store, "a", "new", "new").id == revision.id


def test_recovery_before_inventory_page_uses_existing_durable_fence(store: Store) -> None:
    # Recovery and inventory pages are independently sliced. Existing execution
    # evidence remains valid, but its row cannot accept new work until reported.
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    attempt = required(store.flows.get_flow(job.required_flow_id)).current_attempt_id
    assert attempt is not None
    assert store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    connect(store, "a", epoch="new", execution_limit=1)
    provision(store, "a", repo="owner/other", epoch="new")
    queued(store, 2, "owner/other")
    row = next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace)
    assert row.inventory_epoch is None
    assert store.assignments.resume_assignment(job.id, "a", "token", "new")
    assert store.assignments.heartbeat_assignment(job.id, "a", "token", "new")
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "new", Failed(job_id=job.id, assignment_token="token", error="done"),
    ) == "pending"
    assert JobSchedulingService(store.database).assign_job("a", "another", "new") is None
    assert store.jobs.complete_persisted_result(job.id, models.JobState.FAILED)
    assert claim(store, token="after", epoch="new").workspace == identity("a:owner/other:0")


def test_terminal_commit_reuses_binding_without_ack_and_preserves_drain(store: Store) -> None:
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim(store)
    next_job = enqueue_job(store, job.required_flow_id, models.JobKind.CODING)
    status = evaluate(store.assignments.scheduling_snapshot([job.required_flow_id]))[job.required_flow_id]
    assert status.summary.reason == "prior_job"
    assert not store.assignments.workspace_demand("a", "epoch")
    assert JobSchedulingService(store.database).assign_job("a", "too-soon", "epoch") is None
    finish(store, job)
    assert evaluate(store.assignments.scheduling_snapshot([job.required_flow_id]))[job.required_flow_id].summary.state == "ready"
    queued(store, 2)
    store.workers.drain("a", True)
    revision = claim(store, "a", "revision")
    assert revision.id == next_job.id
    assert (revision.workspace, revision.generation) == (job.workspace, job.generation)
    assert store.workers.report_workspace("a", "epoch", item)
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace).current_job_id == revision.id


def test_stop_receipt_clears_exact_claim_before_cleanup_without_touching_siblings(store: Store) -> None:
    connect(store, "a", execution_limit=2)
    for index in range(2):
        provision(store, "a", index)
        queued(store, index)
    jobs = [claim(store, token=f"token-{i}") for i in range(2)]
    for job in jobs:
        assert job.assignment_token is not None
        assert store.assignments.authorize_dispatch(job.id, "a", job.assignment_token, "epoch")
        with store.transaction() as tx:
            tx.lock_workflow(job.required_flow_id)
            tx.stops.request(job.required_flow_id)
    intents = store.stops.pending_for_worker("a")
    assert len(intents) == 2
    provision(store, "a", repo="owner/other")
    other = queued(store, 3, "owner/other")
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    intent = intents[0]
    receipt = ExecutionStopped(**intent.fence().model_dump(), execution_nonce="stopped")
    assert store.stops.confirm("a", receipt, "epoch")
    assert len(store.stops.pending_for_worker("a")) == 1
    remaining = [w.current_job_id for w in store.workers.list_workspaces("a") if w.current_job_id is not None]
    assert remaining == [next(job.id for job in jobs if job.id != intent.job_id)]
    assert claim(store, token="after-stop").id == other.id


def test_stop_and_terminal_replays_after_reuse_cannot_clear_successor(store: Store, service) -> None:
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim(store)
    assert store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    finish(store, job)
    service.cancel(required(store.flows.get_flow(job.required_flow_id)))
    intent = store.stops.pending_for_worker("a")[0]
    receipt = ExecutionStopped(**intent.fence().model_dump(), execution_nonce="stopped")
    assert store.stops.confirm("a", receipt, "epoch")
    assert required(store.flows.get_flow(job.required_flow_id)).state is models.FlowState.ARCHIVED
    queued(store, 2)
    successor = claim(store, token="successor")
    assert successor.generation == 2
    assert store.stops.confirm("a", receipt, "epoch")
    assert not store.stops.confirm("a", receipt.model_copy(update={"execution_nonce": "changed"}), "epoch")
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "epoch", Failed(job_id=job.id, assignment_token="token", error="test outcome"),
    ) == "applied"
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "epoch", Failed(job_id=job.id, assignment_token="token", error="changed"),
    ) == "conflict"
    assert store.workers.report_workspace("a", "epoch", item.model_copy(update={"flow_id": job.flow_id}))
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace).current_job_id == successor.id


def test_release_advances_once_and_reconnect_accepts_lower_inventory_without_reviving_binding(store: Store) -> None:
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim(store)
    finish(store, job)
    # A business transaction can fail after release; neither ownership nor its
    # generation may escape the rollback and advertise a reusable successor.
    with pytest.raises(RuntimeError, match="interrupted"), store.transaction() as tx:
        assert tx.flows.release_flow_execution(job.required_flow_id)
        raise RuntimeError("interrupted")
    assert required(store.flows.get_flow_execution(job.required_flow_id)).released_at is None
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == item.workspace).generation == 1
    assert store.flows.release_flow_execution(job.required_flow_id)
    assert not store.flows.release_flow_execution(job.required_flow_id)
    connect(store, "a", epoch="new")
    assert store.workers.report_workspace("a", "new", item.model_copy(update={"flow_id": job.flow_id}))
    row = next(w for w in store.workers.list_workspaces("a") if w.workspace == item.workspace)
    assert row.generation == 2 and row.current_job_id is None and row.inventory_epoch == "new"
    assert required(store.flows.get_flow_execution(job.required_flow_id)).released_at is not None
    assert not store.workers.report_workspace("a", "new", item.model_copy(update={"generation": 3}))
    assert not store.workers.report_workspace("a", "new", item.model_copy(update={"repository": "owner/other"}))
    queued(store, 2)
    reused = claim(store, token="new-generation", epoch="new")
    assert reused.generation == 2
    assert store.assignments.finish_assignment(reused.id, "a", "new-generation", models.JobState.DONE, "new")
    flow_id = reused.required_flow_id
    continuation = enqueue_job(store, flow_id, models.JobKind.CODING)
    connect(store, "a", epoch="restored")
    assert store.workers.report_workspace("a", "restored", item)
    assert evaluate(store.assignments.scheduling_snapshot([flow_id]))[flow_id].summary.reason == "binding_mismatch"
    assert JobSchedulingService(store.database).assign_job("a", "stale", "restored") is None
    assert store.workers.report_workspace("a", "restored", item.model_copy(update={"generation": 2}))
    assert claim(store, token="current", epoch="restored").id == continuation.id


def test_started_control_failure_retains_unknown_writer_claim(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    attempt = required(store.flows.get_flow(job.required_flow_id)).current_attempt_id
    assert attempt is not None
    assert store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    store.jobs.record_control_result(job, Failed(job_id=job.id, assignment_token="token", error="lost"), "lost")
    assert store.jobs.complete_persisted_result(job.id, models.JobState.FAILED)
    enqueue_job(store, job.required_flow_id, models.JobKind.CODING)
    assert not store.flows.release_flow_execution(job.required_flow_id)
    assert JobSchedulingService(store.database).assign_job("a", "unsafe", "epoch") is None
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace).current_job_id == job.id


@pytest.mark.parametrize("corruption", ["missing", "generation"])
def test_missing_or_wrong_workspace_rejects_every_assignment_api(store: Store, corruption: str) -> None:
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    attempt = required(store.flows.get_flow(job.required_flow_id)).current_attempt_id
    assert attempt is not None
    with store.connection() as conn:
        if corruption == "missing":
            conn.execute("DELETE FROM workers WHERE worker_id='a' AND workspace=%s", (job.workspace,))
        else:
            conn.execute("UPDATE workers SET generation=2 WHERE worker_id='a' AND workspace=%s", (job.workspace,))
    assert not store.assignments.assignment_active(job.id, "a", "token", "epoch")
    assert not store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    assert not store.assignments.heartbeat_assignment(job.id, "a", "token", "epoch")
    assert not store.assignments.resume_assignment(job.id, "a", "token", "epoch")
    assert not store.assignments.authorize_dispatch(job.id, "a", "token", "epoch")
    assert not store.assignments.finish_assignment(job.id, "a", "token", models.JobState.FAILED, "epoch")
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "epoch", Failed(job_id=job.id, assignment_token="token", error="failure"),
    ) == "rejected"


@pytest.mark.parametrize("workspace_first", [True, False])
def test_mixed_jobs_use_creation_order_and_independent_capacity(store: Store, workspace_first: bool) -> None:
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    assert store.workers.worker_ready("a", "epoch", ask.InferenceCapability(adapter_version="test", formats=frozenset({"text"})))
    if workspace_first:
        queued(store)
    store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(
        messages=[ask.AskMessage(role="user", content="Summarize")],
    )))
    if not workspace_first:
        waiting = queued(store)
    scheduler = JobSchedulingService(store.database)
    first = required(scheduler.assign_job("a", "one", "epoch", blocked_flows=frozenset()))
    if not workspace_first:
        assert required(store.flows.get_flow(waiting.required_flow_id)).scheduling_misses == 0
    second = required(scheduler.assign_job("a", "two", "epoch", blocked_flows=frozenset()))
    assert first.id < second.id
    assert first.uses_workspace is workspace_first
    assert second.uses_workspace is not workspace_first
    assert first.workspace != second.workspace


@pytest.mark.parametrize("ask_first", [False, True])
def test_priority_preserves_standalone_ask_turn(store, monkeypatch, ask_first):
    # An independent Ask separates first-binding candidates in the shared FIFO.
    from app.persistence.assignments import AssignmentStore

    connect(store, "a", execution_limit=2)
    provision(store, "a")
    provision(store, "a", 1)
    store.workers.worker_ready("a", "epoch", ask.InferenceCapability(adapter_version="test"))
    if not ask_first:
        study = queued(store)
        store.flows.set_initial_priority(study.flow_id, models.FlowPriority.RESEARCH)
    question = store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(
        messages=[ask.AskMessage(role="user", content="Summarize")],
    )))
    release = queued(store, 2)
    store.flows.set_initial_priority(release.flow_id, models.FlowPriority.DEPLOY)
    scheduler = JobSchedulingService(store.database)
    if not ask_first:
        assert scheduler.assign_job("a", "first", "epoch", blocked_flows=frozenset()).id == study.id

    def unexpected(*args):
        pytest.fail("standalone Ask should not lock or evaluate workspace offers")

    if ask_first:
        monkeypatch.setattr(AssignmentStore, "scheduling_snapshot", unexpected)
    assert scheduler.assign_job("a", "ask", "epoch", blocked_flows=frozenset()).id == question.id
    if not ask_first:
        assert claim(store).id == release.id


@pytest.mark.isolated_schema
def test_slot_upgrade_preserves_both_claims_and_review_link(store: Store, postgresql_url: str) -> None:
    connect(store, "a")
    provision(store, "a")
    assert store.workers.worker_ready("a", "epoch", ask.InferenceCapability(adapter_version="test", formats=frozenset({"text"})))
    initial = queued(store)
    flow = required(store.flows.get_flow(initial.required_flow_id))
    batch = store.reviews.create_batch(flow, trigger="discussion", feedback=[])
    standalone = store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(
        messages=[ask.AskMessage(role="user", content="Summarize")],
    )))
    scheduler = JobSchedulingService(store.database)
    for token in ("workspace", "default"):
        assert scheduler.assign_job("a", token, "epoch", blocked_flows=frozenset())
    slots = store.workers.list_workspaces("a")
    assert {s.repository: s.current_job_id for s in slots} == {None: standalone.id, flow.repo: initial.id}

    # Recreate the old default row, including a later workspace assignment timestamp.
    sql_exec(store, """
        ALTER TABLE jobs ADD COLUMN inference JSONB;
        ALTER TABLE workers DROP CONSTRAINT workers_current_job_id_fkey,
            ADD COLUMN current_inference_job_id BIGINT REFERENCES jobs(id),
            ADD COLUMN last_inference_assigned_at TIMESTAMPTZ;
        UPDATE workers SET current_inference_job_id=current_job_id, current_job_id=NULL,
            last_inference_assigned_at=last_assigned_at, last_assigned_at=last_assigned_at + interval '1 hour'
            WHERE repository IS NULL;
        ALTER TABLE review_batches RENAME COLUMN ask_job_id TO inference_job_id;
        ALTER TABLE review_batches RENAME CONSTRAINT review_batches_ask_job_id_fkey TO review_batches_inference_job_id_fkey;
    """)
    sql_exec(store, "UPDATE review_batches SET inference_job_id=%s WHERE id=%s", (standalone.id, batch.id))
    # A contradictory ownership record must stop the upgrade before either claim is lost.
    sql_exec(store, "UPDATE workers SET current_job_id=%s WHERE repository IS NULL", (initial.id,))
    with pytest.raises(ValueError, match="scripts.migrate_ask"):
        store.init_db()
    for apply in (False, True):
        with pytest.raises(ValueError, match="conflicting worker slot assignments"):
            migrate(postgresql_url, apply=apply)
    assert store.database.scalar("SELECT current_inference_job_id FROM workers WHERE repository IS NULL") == standalone.id
    sql_exec(store, "UPDATE workers SET current_job_id=NULL WHERE repository IS NULL")
    assert migrate(postgresql_url)["status"] == "pending"
    assert migrate(postgresql_url, apply=True)["applied"]
    assert migrate(postgresql_url, apply=True)["status"] == "current"
    store.init_db()
    assert store.workers.list_workspaces("a") == slots
    assert store.database.scalar("SELECT ask_job_id FROM review_batches WHERE id=%s", (batch.id,)) == standalone.id
    assert store.database.scalar("""SELECT count(*) FROM pg_constraint WHERE conrelid='review_batches'::regclass
        AND conname='review_batches_ask_job_id_fkey'""") == 1


def test_standalone_ask_uses_one_default_slot_with_local_preference(store: Store) -> None:
    connect(store, "a", 3, execution_limit=1)
    connect(store, ask.LOCAL_BUB_WORKER_ID)
    for i in range(3):
        provision(store, "a", i)
    for worker in ("a", ask.LOCAL_BUB_WORKER_ID):
        assert store.workers.worker_ready(worker, "epoch", ask.InferenceCapability(adapter_version="test", formats=frozenset({"text"})))
    queued(store)
    claim(store)
    first = store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(messages=[ask.AskMessage(role="user", content="one")])))
    assert JobSchedulingService(store.database).assign_job("a", "remote", "epoch", execute=False, blocked_flows=frozenset()) is None
    local = JobSchedulingService(store.database).assign_job(ask.LOCAL_BUB_WORKER_ID, "local", "epoch", execute=False, blocked_flows=frozenset())
    assert local is not None
    assert local.id == first.id and local.workspace == identity(ask.LOCAL_BUB_WORKER_ID + ":default")
    store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(messages=[ask.AskMessage(role="user", content="two")])))
    remote = JobSchedulingService(store.database).assign_job("a", "remote", "epoch", execute=False, blocked_flows=frozenset())
    assert remote is not None
    assert remote.workspace == identity("a:default")
    store.jobs.enqueue_ask(AskTask(input=ask.StandaloneAskInput(messages=[ask.AskMessage(role="user", content="three")])))
    assert JobSchedulingService(store.database).assign_job("a", "extra", "epoch", execute=False, blocked_flows=frozenset()) is None


def test_claim_eligibility_matches_the_domain_dispatch_rules(store: Store) -> None:
    # The claim query repeats Flow.accepts and FlowDelivery.supersedes in SQL so that one
    # statement filters the whole queue. A rule changed on only one side would dispatch
    # work the per-job checks refuse (or strand work they allow), so enumerate every
    # storable Flow stage and delivery state and compare the claimed set with the domain.
    # Each stage is reached from a freshly queued Flow through legal events; True archives the round.
    stages: list[tuple[models.ArchiveReason | None, tuple[FlowEvent, ...], bool]] = [
        (None, (), False),
        (None, (FlowEvent.JOB_CLAIMED,), False),
        (None, (FlowEvent.DELIVERY_APPLIED,), False),
        (None, (FlowEvent.RESULT_FAILED,), False),
        (models.ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED, FlowEvent.EXECUTION_UNCERTAIN), False),
        (models.ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED,), False),
        (models.ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED,), True),
    ]
    kinds = (*models.WORKSPACE_KINDS, models.JobKind.ARCHIVE)
    cases = len(stages) * len(models.DeliveryState) * len(kinds)
    store.flows.set_quota(cases)
    connect(store, "a", limit=1, execution_limit=cases)
    expected: set[int] = set()
    for index, ((reason, events, archive), delivery_state, kind) in enumerate(product(stages, models.DeliveryState, kinds)):
        repo = f"owner/repo-{index}"
        slot = provision(store, "a", 0, repo)
        flow = store.flows.create_flow(repo, 1, None)
        job = enqueue_job(store, flow.id, kind)
        delivery = store.attempts.bind_delivery(flow.required_attempt_id, "branch")
        delivery.state = delivery_state
        store.attempts.update_delivery(delivery)
        with store.flows.locked(flow.id) as context:
            flows, fresh = store.flows.using(context.database), required(context.flow)
            fresh.archive_reason = reason
            for event in events:
                fresh = flows.transition(fresh, event)
            if archive:
                flows.archive_attempt(fresh, delivery)
        sql_exec(store, 
            "INSERT INTO flow_executions(flow_id,worker_id,workspace,generation,bound_at)"
            " VALUES (%s,'a',%s,1,%s)", (flow.id, slot.workspace, store.now()),
        )
        flow = required(store.flows.get_flow(flow.id))
        # An old queued archive must remain unclaimable even on a merged, finalizing Flow.
        if kind is models.JobKind.ARCHIVE:
            assert not flow.accepts(kind) and not job.uses_workspace
        if flow.accepts(kind) and not delivery.supersedes(kind):
            expected.add(job.id)

    claimed: set[int] = set()
    while (assigned := JobSchedulingService(store.database).assign_job("a", f"token-{len(claimed)}", "epoch")) is not None:
        claimed.add(assigned.id)

    # Every storable stage was really built, including the archived and concluded ones.
    assert {flow.state for flow in store.flows.list_flows()} == set(models.FlowState)
    assert expected and claimed == expected


@pytest.mark.isolated_schema
def test_legacy_app_server_rows_migrate_to_codex_and_claim(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    flow = store.flows.create_flow("owner/repo", 77, 42, coding_agent="codex")
    # Simulate an existing database upgraded from the dual-backend rollout.
    for table, column, check in (
        ("workers", "coding_agent", "IN ('codex','amp','agy','codex-app-server')"),
        ("workers", "allowed_coding_agents", "<@ ARRAY['codex','amp','agy','codex-app-server']"),
        ("workers", "default_coding_agent", "IN ('codex','amp','agy','codex-app-server')"),
        ("attempts", "coding_agent", "IN ('codex','amp','agy','codex-app-server')"),
    ):
        sql_exec(store, f"ALTER TABLE {table} DROP CONSTRAINT {table}_{column}_check,"
                        f" ADD CONSTRAINT {table}_{column}_check CHECK ({column} {check})")
    sql_exec(
        store,
        "UPDATE workers SET coding_agent='codex-app-server', default_coding_agent='codex-app-server',"
        " allowed_coding_agents=ARRAY['codex','codex-app-server','amp'] WHERE worker_id='a' AND repository IS NULL",
    )
    sql_exec(store, "UPDATE attempts SET coding_agent='codex-app-server' WHERE flow_id=%s", (flow.id,))
    infer_job = store.jobs.enqueue_ask(
        AskTask(input=ask.StandaloneAskInput(
            messages=[ask.AskMessage(role="user", content="hi")],
        )),
        flow_id=flow.id,
    )
    sql_exec(
        store,
        "UPDATE jobs SET budget = jsonb_set(budget, '{coding_agent}', '\"codex-app-server\"'::jsonb)"
        " WHERE id=%s",
        (infer_job.id,),
    )
    store.init_db()
    store.init_db()

    worker = next(w for w in store.workers.list_workers() if w.worker_id == "a")
    assert worker.coding_agent == "codex"
    assert worker.default_coding_agent == "codex"
    assert worker.allowed_coding_agents == ["amp", "codex"]
    assert required(store.attempts.get_current_attempt(required(store.flows.get_flow(flow.id)))).coding_agent == "codex"
    migrated_infer = required(store.jobs.get_job(infer_job.id))
    assert migrated_infer.budget is not None and migrated_infer.budget.coding_agent == "codex"

    job = queued(store)
    assigned = claim(store)
    assert assigned.id == job.id
    assert required(store.attempts.get_attempt(required(assigned.attempt_id))).coding_agent == "codex"


def test_reconnect_replaces_missing_free_workspace(store: Store) -> None:
    connect(store, "a", 1)
    provision(store, "a")
    job = queued(store)
    default = models.WorkspaceInventory(workspace=identity("a:default"), generation=1, repository=None, flow_id=None)
    register = Register(
        **message_header(None), control="register", payload=[], worker_id="a", workspace=default.workspace,
        repo_workspace_limit=1, execution_limit=10, coding_agent="codex", inference=None, inventory=[default],
        recoveries=[], inventory_complete=False,
    )
    session = WorkerRegistration("a", register, "next", store.workers)
    session.publish()
    session.record_page(register)
    status = evaluate(store.assignments.scheduling_snapshot([job.required_flow_id]))[job.required_flow_id]
    assert status.summary.reason == "inventory_pending"
    assert not store.assignments.workspace_demand("a", "next")
    session.record_page(InventoryPage(inventory=[], recoveries=[], inventory_complete=True))
    session.validate_inventory()
    session.mark_ready()
    assert store.assignments.workspace_demand("a", "next") == {"owner/repo": 1}
    replacement = provision(store, "a", 1, epoch="next")
    assert not store.workers.report_workspace("a", "next", inventory("a"))
    # An early page must not create a third identity before the retained one is reported.
    session = WorkerRegistration("a", register, "last", store.workers)
    session.publish()
    session.record_page(register)
    session.record_page(InventoryPage(inventory=[inventory("a", 2)], recoveries=[], inventory_complete=False))
    session.record_page(InventoryPage(inventory=[replacement], recoveries=[], inventory_complete=True))
    with pytest.raises(ProtocolViolation, match="inventory conflicts"):
        session.validate_inventory()
    assert all(slot.inventory_epoch is None for slot in store.workers.list_workspaces("a"))

    connect(store, "a", 1, epoch="retry")
    assert store.workers.report_workspace("a", "retry", replacement)
    assigned = claim(store, epoch="retry")
    assert (assigned.id, assigned.workspace) == (job.id, replacement.workspace)


def test_wait_reason_tracks_binding_separately_from_execution(store: Store) -> None:
    connect(store, "a", 1)
    provision(store, "a")
    queued(store)
    first = claim(store)
    pending = queued(store, 2).required_flow_id
    console = ConsoleStore(store.database)
    detail = console.detail(pending)
    visible = next(item for item in console.flows().items if item.id == pending)
    assert visible.scheduling == detail.scheduling
    assert required(detail.scheduling).model_dump() == {"state": "waiting", "reason": "repo_full"}
    finish(store, first)
    capacity, = evaluate(store.assignments.scheduling_snapshot([pending]))[pending].candidates
    assert (capacity.bindings, capacity.executing, capacity.available) == (1, 0, 0)
    assert capacity.reason == "repo_full"
    enqueue_job(store, first.required_flow_id, models.JobKind.CODING)
    connect(store, "a", 1, epoch="new")
    assert not store.assignments.workspace_demand("a", "new")
    assert required(console.detail(first.required_flow_id).scheduling).reason == "binding_mismatch"
    connect(store, "b", 1)
    assert required(console.detail(pending).scheduling).reason == "provisioning"
    provision(store, "b")
    assert required(console.detail(pending).scheduling).state == "ready"
    assert claim(store, "b").required_flow_id == pending


def test_prepare_backoff_blocks_demand_and_claim_until_due(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    job = queued(store)
    flow_id = job.required_flow_id
    sql_exec(store, "UPDATE jobs SET prepare_next_at=%s WHERE id=%s", (store.now() + timedelta(hours=1), job.id))
    assert evaluate(store.assignments.scheduling_snapshot([flow_id]))[flow_id].summary.reason == "prepare_backoff"
    assert not store.assignments.workspace_demand("a", "epoch")
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    sql_exec(store, "UPDATE jobs SET prepare_next_at=NULL WHERE id=%s", (job.id,))
    assert store.assignments.workspace_demand("a", "epoch")
    assert claim(store).id == job.id


def test_stop_pending_blocks_idle_binding_until_confirmation(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    flow_id = queued(store).required_flow_id
    first = claim(store)
    assert store.assignments.authorize_dispatch(first.id, "a", "token", "epoch")
    finish(store, first)
    pending = enqueue_job(store, flow_id, models.JobKind.CODING)
    with store.transaction() as tx:
        tx.lock_workflow(flow_id)
        tx.stops.request(flow_id)
    assert evaluate(store.assignments.scheduling_snapshot([flow_id]))[flow_id].summary.reason == "stop_pending"
    assert not store.assignments.workspace_demand("a", "epoch")
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    intent, = store.stops.pending_for_worker("a")
    receipt = ExecutionStopped(**intent.fence().model_dump(), execution_nonce="stopped")
    assert store.stops.confirm("a", receipt, "epoch")
    assert claim(store, token="later").id == pending.id


def test_inventory_can_publish_while_another_worker_is_locked(store: Store) -> None:
    # Reconnecting a large pool used to wait on every other worker's writes.
    connect(store, "a")
    connect(store, "b")
    item = provision(store, "a")
    with store.transaction() as other, store.transaction() as local:
        other.database.lock_worker("b")
        local.database.exec("SET LOCAL lock_timeout='500ms'")
        local.workers.report_inventory("a", "epoch", [item])


def test_assign_coding_locks_job_once_without_redundant_reads(store: Store, monkeypatch) -> None:
    from app.persistence.database import Database
    from app.persistence.flows import FlowStore
    from app.persistence.jobs import JobStore

    connect(store, "a")
    item = provision(store, "a")
    initial = queued(store)
    flow_id = initial.required_flow_id

    counts = {"lock_job": 0, "get_job": 0, "get_flow_execution": 0}
    for cls, name in (
        (Database, "lock_job"),
        (JobStore, "get_job"),
        (FlowStore, "get_flow_execution"),
    ):
        original = getattr(cls, name)

        def counted(self, *args, _orig=original, _key=name, **kwargs):
            counts[_key] += 1
            return _orig(self, *args, **kwargs)

        monkeypatch.setattr(cls, name, counted)

    assigned = JobSchedulingService(store.database).assign_job("a", "token-1", "epoch")
    assert assigned is not None and assigned.state is models.JobState.RUNNING
    assert (assigned.workspace, assigned.generation) == (item.workspace, item.generation)
    assert counts == {"lock_job": 1, "get_job": 0, "get_flow_execution": 0}
    assert store.flows.verify(flow_id) == {}

    finish(store, assigned)
    coding = enqueue_job(store, flow_id, models.JobKind.CODING)
    counts.update(lock_job=0, get_job=0, get_flow_execution=0)
    continued = JobSchedulingService(store.database).assign_job("a", "token-2", "epoch")
    assert continued is not None and continued.id == coding.id
    assert (continued.workspace, continued.generation) == (item.workspace, item.generation)
    assert counts == {"lock_job": 1, "get_job": 0, "get_flow_execution": 0}
    assert store.flows.verify(flow_id) == {}
