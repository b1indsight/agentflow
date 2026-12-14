"""Concrete inventory, controller generations, and writer fences on PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from itertools import product
from threading import Barrier
from uuid import NAMESPACE_URL, uuid5

import pytest

from app.contracts.protocol import PROTOCOL_VERSION, ExecutionStopped, Failed, MissingExecution
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import (
    LOCAL_BUB_WORKER_ID,
    InferenceCapability,
    InferenceMessage,
    InferenceTask,
)
from app.domain.models import (
    ArchiveReason,
    CodingBackend,
    DeliveryState,
    FlowState,
    Job,
    JobKind,
    JobState,
    WorkspaceInventory,
)
from app.persistence.database import required
from app.persistence.store import Store
from tests.flow_fixtures import apply_flow_event, enqueue_job, sql_exec


def identity(name: str) -> str:
    return uuid5(NAMESPACE_URL, name).hex


def connect(store: Store, worker: str, limit: int = 2, epoch: str = "epoch", *,
            allowed: list[CodingBackend] | None = None) -> None:
    store.workers.worker_connected(
        worker, PROTOCOL_VERSION, epoch, workspace=identity(worker + ":default"), repo_workspace_limit=limit,
        coding_agent=None if worker == LOCAL_BUB_WORKER_ID else "codex", allowed_coding_agents=allowed,
    )
    assert store.workers.report_workspace(worker, epoch, WorkspaceInventory(
        workspace=identity(worker + ":default"), repository=None, generation=1, flow_id=None,
    ))


def inventory(worker: str, index: int = 0, repo: str = "owner/repo", **changes) -> WorkspaceInventory:
    return WorkspaceInventory.model_validate({
        "workspace": identity(f"{worker}:{repo}:{index}"), "repository": repo,
        "generation": 1, "flow_id": None, **changes,
    })


def provision(store: Store, worker: str, index: int = 0, repo: str = "owner/repo", epoch: str = "epoch") -> WorkspaceInventory:
    item = inventory(worker, index, repo)
    assert store.workers.report_workspace(worker, epoch, item)
    return item


def queued(store: Store, issue: int = 1, repo: str = "owner/repo") -> Job:
    flow = store.flows.create_flow(repo, issue, None)
    return enqueue_job(store, flow.id, JobKind.INITIAL)


def claim(store: Store, worker: str = "a", token: str = "token", epoch: str = "epoch") -> Job:
    job = store.assignments.assign_job(worker, token, epoch)
    assert job is not None
    return job


def finish(store: Store, job: Job) -> None:
    assert job.assigned_worker_id is not None and job.assignment_token is not None
    terminal = Failed(job_id=job.id, assignment_token=job.assignment_token, error="test outcome")
    assert store.assignments.record_assignment_result(job.id, job.assigned_worker_id, job.assignment_token, "epoch", terminal) == "pending"
    assert store.jobs.complete_persisted_result(job.id, JobState.FAILED)


def test_demand_never_claims_without_registered_inventory(store: Store) -> None:
    connect(store, "a", 3)
    job = queued(store)
    assert store.assignments.workspace_demand("a", "epoch") == ["owner/repo"]
    assert store.assignments.assign_job("a", "none", "epoch") is None
    assert required(store.jobs.get_job(job.id)).state is JobState.QUEUED
    assert store.flows.get_flow_execution(job.required_flow_id) is None
    item = provision(store, "a")
    assigned = claim(store)
    assert (assigned.workspace, assigned.generation) == (item.workspace, item.generation)
    assert required(store.flows.get_flow_execution(job.required_flow_id)).workspace == item.workspace


def test_unconfirmed_writer_holds_only_its_flow_until_new_registration(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    provision(store, "a", 1)
    held = queued(store)
    sibling = queued(store, 2)
    blocked = {("a", "epoch", held.required_flow_id)}
    assert required(store.assignments.assign_job("a", "live", "epoch", blocked_flows=blocked)).id == sibling.id
    assert store.assignments.assign_job("a", "blocked", "epoch", blocked_flows=blocked) is None
    assert required(store.jobs.get_job(held.id)).state is JobState.QUEUED
    assert claim(store).id == held.id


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
    enqueue_job(store, explicit.id, JobKind.INITIAL)
    for worker, epoch in (("a", "new"), ("legacy", "epoch")):
        assert not store.assignments.workspace_demand(worker, epoch)
        assert store.assignments.assign_job(worker, "no-match", epoch) is None
    queued(store, issue=2)
    assert not store.assignments.workspace_demand("a", "new")
    assert store.assignments.assign_job("a", "revoked-default", "new") is None
    assert store.assignments.workspace_demand("legacy", "epoch") == ["owner/repo"]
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
    assert store.assignments.assign_job("a", "full", "epoch") is None
    assert store.assignments.assign_job("b", "full", "epoch") is None
    other = queued(store, 1, "owner/other")
    assert store.assignments.workspace_demand("a", "epoch") == ["owner/other"]
    provision(store, "a", repo="owner/other")
    assert claim(store, "a", "other").id == other.id
    assert len(store.workers.list_workers()) == 2
    assert len(store.flows.get_worker_executions("a")) == 4


def test_redelivery_ignores_predecessors_but_stop_uses_dispatch_order(store: Store) -> None:
    # An instruction queued during initialization runs after a later-created Ask.
    connect(store, "a")
    provision(store, "a")
    flow_id = queued(store).required_flow_id
    waiting = enqueue_job(store, flow_id, JobKind.CODING, {"awaiting_turn": True})
    for token in ("initial", "ask"):
        job = claim(store, token=token)
        assert store.assignments.authorize_dispatch(job.id, "a", token, "epoch")
        if token == "initial":
            assert store.assignments.finish_assignment(job.id, "a", token, JobState.DONE, "epoch")
            enqueue_job(store, flow_id, JobKind.ASK)
        else:
            # The undelivered Ask never replaced the initial journal. Its dispatch
            # must not prevent resending the older, deferred instruction.
            with store.transaction() as tx:
                tx.lock_workflow(flow_id)
                tx.stops.request(flow_id)
            stop, = store.stops.pending_for_worker("a")
            receipt = MissingExecution(**stop.fence().model_dump(), outcome="not_received")
            assert store.stops.confirm("a", receipt, "epoch")
    with store.connection() as conn:
        conn.execute("UPDATE jobs SET payload=payload-'awaiting_turn' WHERE id=%s", (waiting.id,))
    current = claim(store)
    assert current.id == waiting.id < job.id
    assert store.assignments.authorize_dispatch(current.id, "a", "token", "epoch")
    authorized = required(store.jobs.get_job(current.id)).dispatch_authorized_at
    recovered = store.assignments.reopen_dispatch(current.id, "a", "token", "epoch", flow_id)
    assert recovered is not None and recovered.dispatch_authorized_at == authorized
    with store.transaction() as tx:
        tx.lock_workflow(flow_id)
        tx.stops.request(flow_id)
    assert required(store.stops.pending("a")).job_id == current.id


@pytest.mark.parametrize("expired", [False, True])
def test_dispatch_starts_an_execution_lease_only_for_a_live_reservation(store: Store, monkeypatch, expired) -> None:
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    assert job.lease_expires_at is not None
    now = job.lease_expires_at if expired else job.lease_expires_at - timedelta(seconds=1)
    monkeypatch.setattr(store.database, "_clock", lambda: now)
    assert store.assignments.authorize_dispatch(job.id, "a", "token", "epoch") is not expired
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
    revision = enqueue_job(store, first.required_flow_id, JobKind.CODING)
    connect(store, "a", 1, epoch="new")
    for item in items:
        if item.workspace == first.workspace:
            item = item.model_copy(update={"flow_id": first.flow_id})
        assert store.workers.report_workspace("a", "new", item)
    assert claim(store, "a", "revision", "new").id == revision.id
    assert store.assignments.assign_job("a", "over-limit", "new") is None


def test_competing_claims_cannot_overlap_flow_or_workspace(store: Store) -> None:
    connect(store, "a", 3)
    for index in range(3):
        provision(store, "a", index)
    first = queued(store)
    enqueue_job(store, first.required_flow_id, JobKind.CODING)
    second = queued(store, 2)
    barrier = Barrier(4)

    def compete(index: int) -> Job | None:
        barrier.wait(timeout=5)
        return store.assignments.assign_job("a", f"token-{index}", "epoch")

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
    revision = enqueue_job(store, job.required_flow_id, JobKind.CODING)
    connect(store, "a", epoch="new")
    assert not store.workers.report_workspace("a", "epoch", item)
    assert store.assignments.assign_job("a", "new", "new") is None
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
    connect(store, "a", epoch="new")
    row = next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace)
    assert row.inventory_epoch is None
    assert store.assignments.resume_assignment(job.id, "a", "token", "new")
    assert store.assignments.heartbeat_assignment(job.id, "a", "token", "new")
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "new", Failed(job_id=job.id, assignment_token="token", error="done"),
    ) == "pending"
    assert store.assignments.assign_job("a", "another", "new") is None


def test_terminal_commit_reuses_binding_without_ack_and_preserves_drain(store: Store) -> None:
    connect(store, "a")
    item = provision(store, "a")
    queued(store)
    job = claim(store)
    next_job = enqueue_job(store, job.required_flow_id, JobKind.CODING)
    assert store.assignments.assign_job("a", "too-soon", "epoch") is None
    finish(store, job)
    queued(store, 2)
    store.workers.drain("a", True)
    revision = claim(store, "a", "revision")
    assert revision.id == next_job.id
    assert (revision.workspace, revision.generation) == (job.workspace, job.generation)
    assert store.workers.report_workspace("a", "epoch", item)
    assert next(w for w in store.workers.list_workspaces("a") if w.workspace == job.workspace).current_job_id == revision.id


def test_stop_receipt_clears_exact_claim_before_cleanup_without_touching_siblings(store: Store) -> None:
    connect(store, "a")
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
    intent = intents[0]
    receipt = ExecutionStopped(**intent.fence().model_dump(), execution_nonce="stopped")
    assert store.stops.confirm("a", receipt, "epoch")
    assert len(store.stops.pending_for_worker("a")) == 1
    remaining = [w.current_job_id for w in store.workers.list_workspaces("a") if w.current_job_id is not None]
    assert remaining == [next(job.id for job in jobs if job.id != intent.job_id)]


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
    assert required(store.flows.get_flow(job.required_flow_id)).state is FlowState.ARCHIVED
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
    # After handoff both the inbox and the ACK lookup still require the original
    # assignment and the current session. Neither may consult the successor's slot.
    assert required(store.jobs.worker_execution(job.id, "a", "token", "epoch")).id == job.id
    for worker, token, epoch in (("a", "token", "old"), ("a", "successor", "epoch"), ("b", "token", "epoch")):
        assert store.jobs.worker_execution(job.id, worker, token, epoch) is None
        assert store.assignments.record_assignment_result(
            job.id, worker, token, epoch, Failed(job_id=job.id, assignment_token=token, error="test outcome"),
        ) == "rejected"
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
    assert claim(store, token="new-generation", epoch="new").generation == 2


def test_started_control_failure_retains_unknown_writer_claim(store: Store) -> None:
    connect(store, "a")
    provision(store, "a")
    queued(store)
    job = claim(store)
    attempt = required(store.flows.get_flow(job.required_flow_id)).current_attempt_id
    assert attempt is not None
    assert store.assignments.start_assignment(job.id, attempt, "a", "token", "epoch")
    store.jobs.record_control_result(job.id, Failed(job_id=job.id, assignment_token="token", error="lost"), "lost")
    assert store.jobs.complete_persisted_result(job.id, JobState.FAILED)
    enqueue_job(store, job.required_flow_id, JobKind.CODING)
    assert not store.flows.release_flow_execution(job.required_flow_id)
    assert store.assignments.assign_job("a", "unsafe", "epoch") is None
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
    assert not store.assignments.finish_assignment(job.id, "a", "token", JobState.FAILED, "epoch")
    assert store.assignments.record_assignment_result(
        job.id, "a", "token", "epoch", Failed(job_id=job.id, assignment_token="token", error="failure"),
    ) == "rejected"


def test_inference_is_one_default_lane_with_local_preference(store: Store) -> None:
    connect(store, "a", 3)
    connect(store, LOCAL_BUB_WORKER_ID)
    for i in range(3):
        provision(store, "a", i)
    for worker in ("a", LOCAL_BUB_WORKER_ID):
        assert store.workers.worker_ready(worker, "epoch", InferenceCapability(adapter_version="test"))
    first = store.inference.enqueue_inference(InferenceTask(messages=[InferenceMessage(role="user", content="one")]))
    assert store.assignments.assign_job("a", "remote", "epoch", slot="infer") is None
    local = store.assignments.assign_job(LOCAL_BUB_WORKER_ID, "local", "epoch", slot="infer")
    assert local is not None
    assert local.id == first.id and local.workspace == identity(LOCAL_BUB_WORKER_ID + ":default")
    store.inference.enqueue_inference(InferenceTask(messages=[InferenceMessage(role="user", content="two")]))
    remote = store.assignments.assign_job("a", "remote", "epoch", slot="infer")
    assert remote is not None
    assert remote.workspace == identity("a:default")
    store.inference.enqueue_inference(InferenceTask(messages=[InferenceMessage(role="user", content="three")]))
    assert store.assignments.assign_job("a", "extra", "epoch", slot="infer") is None


def test_claim_eligibility_matches_the_domain_dispatch_rules(store: Store) -> None:
    # The claim query repeats Flow.accepts and FlowDelivery.supersedes in SQL so that one
    # statement filters the whole queue. A rule changed on only one side would dispatch
    # work the per-job checks refuse (or strand work they allow), so enumerate every
    # storable Flow stage and delivery state and compare the claimed set with the domain.
    connect(store, "a", limit=1)
    # Each stage is reached from a freshly queued Flow through legal events; True archives the round.
    stages: list[tuple[ArchiveReason | None, tuple[FlowEvent, ...], bool]] = [
        (None, (), False),
        (None, (FlowEvent.JOB_CLAIMED,), False),
        (None, (FlowEvent.DELIVERY_APPLIED,), False),
        (None, (FlowEvent.RESULT_FAILED,), False),
        (ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED, FlowEvent.EXECUTION_UNCERTAIN), False),
        (ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED,), False),
        (ArchiveReason.ABANDONED, (FlowEvent.FINALIZATION_REQUESTED,), True),
    ]
    kinds = (JobKind.INITIAL, JobKind.CODING, JobKind.ARCHIVE)
    expected: set[int] = set()
    for index, ((reason, events, archive), delivery_state, kind) in enumerate(product(stages, DeliveryState, kinds)):
        repo = f"owner/repo-{index}"
        slot = provision(store, "a", 0, repo)
        # Cleanup never launches a coding backend, even if this worker lost its authorization.
        flow = store.flows.create_flow(repo, 1, None, coding_agent="agy" if kind is JobKind.ARCHIVE else None)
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
        if (flow.accepts(kind) and delivery.state is not DeliveryState.CLOSED and not delivery.supersedes(kind)
                # Cleanup is dispatched for a merged delivery, and for nothing else.
                and (kind is JobKind.ARCHIVE) == (delivery.state is DeliveryState.MERGED)):
            expected.add(job.id)

    claimed: set[int] = set()
    while (assigned := store.assignments.assign_job("a", f"token-{len(claimed)}", "epoch")) is not None:
        claimed.add(assigned.id)

    # Every storable stage was really built, including the archived and concluded ones.
    assert {flow.state for flow in store.flows.list_flows()} == set(FlowState)
    assert expected and claimed == expected
