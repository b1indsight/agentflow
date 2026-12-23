"""Proof requires every path to be blocked by an explicitly waiting holder."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta
from uuid import uuid4

import pytest

from app.contracts.protocol.tools import CreateFlow
from app.controler.workflow.blocks import scan_blocks
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import JobKind, JobState, utcnow
from app.persistence.console import ConsoleStore
from app.persistence.store import Store
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_completion import identity
from tests.test_coordinator import apply_result, claim_coding, coordinator
from tests.test_revision_delivery import revision_output, verified_result
from tests.test_workspace_claims import connect, inventory, provision
from tests.workspace_fixtures import report_settled


@pytest.mark.parametrize("mode", [
    "closed", "unknown", "capacity", "provisioning", "offline", "new_input", "prequeued", "replace", "expired",
])
async def test_waiting_parent(store, service, recording_resources, monkeypatch, mode):
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    parent = service.create_flow("owner/repo", None, 42, task_content="Check report")
    connect(store, "worker-a", 1)
    provision(store, "worker-a")
    # Input submitted during INITIAL executes after CODING despite having a lower id.
    if mode in ("prequeued", "replace"):
        service.append_agent_task(parent.id, "More work", str(uuid4()))
    job = await claim_coding(store, subject)
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-a", "token", "epoch")
    subject.mark_started(job, "worker-a")
    child = subject.tools.create_flow(
        CreateFlow(task_content="Count", base_branch="main", notify=[f"flow:{parent.id}"]).to_call(identity(job)),
        worker_id="worker-a", connection_epoch="epoch",
    )
    db = store.database
    console = ConsoleStore(db)
    scan_blocks(db)
    assert console.detail(child).scheduling_alert is None
    if mode in ("capacity", "provisioning"):
        connect(store, "worker-b", 1)
        if mode == "capacity":
            provision(store, "worker-b")
    later = db.now() + timedelta(hours=2)
    monkeypatch.setattr(db, "_clock", lambda: later)
    scan_blocks(db)
    assert console.detail(child).scheduling_alert is None
    task = subject.load_coding_task(job)
    finish = {"message": "Waiting", "notify": []}
    if mode not in ("unknown", "replace"):
        finish["wait_for"] = [child]
    output = revision_output(summary="Delegated", finish=finish)
    result = verified_result(task, output=output, session_id="session", input_request="Waiting")
    assert await apply_result(subject, job, result) is JobState.DONE
    report_settled(store, job.id, epoch="epoch")
    if mode in ("prequeued", "replace"):
        service.dispatch_pending_inputs()
        followup = JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch")
        assert followup.id < job.id
        assert store.assignments.start_assignment(followup.id, followup.attempt_id, "worker-a", "token", "epoch")
        subject.mark_started(followup, "worker-a")
        finish["wait_for"] = [child] if mode == "replace" else None
        output = revision_output(summary="Updated", finish=finish)
        result = verified_result(subject.load_coding_task(followup), output=output,
                                 session_id="session", input_request="Waiting")
        assert await apply_result(subject, followup, result) is JobState.DONE
        report_settled(store, followup.id, epoch="epoch")
        scan_blocks(db)
        assert bool(console.detail(child).scheduling_alert) == (mode == "replace")
        return
    if mode == "offline":
        store.workers.worker_disconnected("worker-a", connection_epoch="epoch")
    if mode == "closed":
        # Losing a transaction must lose both the indicator and the published event.
        with pytest.raises(RuntimeError, match="rollback"), db.transaction() as tx:
            scan_blocks(tx)
            assert tx.scalar("SELECT count(*) FROM scheduling_waits WHERE alert_id IS NOT NULL") == 1
            raise RuntimeError("rollback")
        assert console.detail(child).scheduling_alert is None
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(scan_blocks, [db, db]))
    alert = console.detail(child).scheduling_alert
    if mode == "new_input":
        assert alert
        enqueue_job(store, parent.id, JobKind.CODING)
        scan_blocks(db)
        assert console.detail(child).scheduling_alert is None
        return
    if mode not in ("closed", "expired"):
        assert alert is None
        return
    assert alert and alert.waiting_seconds >= 7199
    slot, = alert.slots
    assert (slot.holder, slot.target, slot.workspace) == (parent.id, child, job.workspace)
    assert next(f for f in console.flows().items if f.id == child).scheduling_blocked
    # An unchanged alert must not block dispatch on unrelated Workers.
    with monkeypatch.context() as patch:
        patch.setattr(type(db), "lock_workers", lambda _: pytest.fail("unchanged scan locked Workers"))
        scan_blocks(db)
    with closing(Store(store.database_url, clock=lambda: later)) as restarted:
        restarted.init_db()
        restarted.workers.recover_abandoned_assignments()
        scan_blocks(restarted.database)
        assert ConsoleStore(restarted.database).detail(child).scheduling_alert == alert
        if mode == "expired":
            later += restarted.database.recovery_grace
            scan_blocks(restarted.database)
            assert ConsoleStore(restarted.database).detail(child).scheduling_alert is None
            return
        connect(restarted, "worker-a", 1, epoch="new")
        restored = inventory("worker-a", generation=job.generation, flow_id=parent.id)
        restarted.workers.report_inventory("worker-a", "new", [restored])
        scan_blocks(restarted.database)
        assert ConsoleStore(restarted.database).detail(child).scheduling_alert == alert
    assert db.scalar("SELECT count(*) FROM console_activity WHERE key LIKE 'scheduling:%%'") == 1
    connect(store, "worker-b", 1)
    provision(store, "worker-b")
    scan_blocks(db)
    assert console.detail(child).scheduling_alert is None
    assert db.scalar("SELECT count(*) FROM console_activity WHERE key LIKE 'scheduling:%%'") == 2
    assert store.flows.get_flow_execution(parent.id).released_at is None
    assert JobSchedulingService(store.database).assign_job("worker-b", "token", "epoch").flow_id == child


def test_partial_cycle_opens_when_one_waiter_has_an_escape():
    from app.controler.workflow.blocks import closed_waits
    from app.domain.scheduling.models import WorkerCapacity
    from app.domain.scheduling.policy import SchedulingStatus

    # Each occupied directory is required to prove the shared quota cannot free up.
    full = WorkerCapacity("w", "online", True, 1, 10, 0, False, True, 2, 2, 2, 0, 0, False)
    jobs = {i: {"repo": "r"} for i in (1, 2)}
    statuses = {i: SchedulingStatus(i, i, utcnow(), None, [full]) for i in jobs}
    bindings = [{"worker_id": "w", "workspace": str(i), "repository": "r", "target": i} for i in jobs]
    assert closed_waits(statuses, jobs, bindings[:1]) == {}
    # Reconnection can retain two bindings even after the quota drops to one.
    closed = closed_waits(statuses, jobs, bindings)
    assert set(closed) == {1, 2}
    assert closed[1][0]["occupied"] == 2
    statuses[2].candidates.append(WorkerCapacity("other", "online", True, 1, 10, 0, False, True, 0, 0, 0, 0, 0, False))
    assert closed_waits(statuses, jobs, bindings) == {}


async def _waiting_owner(store, service, subject, worker, backend):
    parent = service.create_flow("owner/repo", None, 42, task_content="Parent")
    connect(store, worker, 1)
    provision(store, worker)
    job = await claim_coding(store, subject, worker=worker)
    assert store.assignments.start_assignment(job.id, job.attempt_id, worker, "token", "epoch")
    subject.mark_started(job, worker)
    child = service.create_flow(parent.repo, None, 42, task_content="Child", coding_agent=backend)
    store.flows.set_child_flow_ids(parent.id, [child.id])
    task = subject.load_coding_task(job)
    output = revision_output(summary="Delegated", finish={"message": "Wait", "notify": [], "wait_for": [child.id]})
    result = verified_result(task, output=output, session_id=f"parent-{parent.id}", input_request="Wait")
    assert await apply_result(subject, job, result) is JobState.DONE
    report_settled(store, job.id, epoch="epoch")
    return parent, child, job


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.isolated_schema
async def test_upgrade_discards_only_superseded_declarations(store, service, recording_resources, legacy):
    # A v66 database retained the first declaration even after a later turn ran.
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    parent, child, job = await _waiting_owner(store, service, subject, "worker-a", "codex")
    db = store.database
    if legacy:
        db.exec("UPDATE console_activity SET key=%s WHERE flow_id=%s AND key=%s",
                (f"workflow_result:{job.id}", parent.id, f"job:{job.id}:result"))
    db.exec("ALTER TABLE scheduling_waits DROP COLUMN recheck_until")
    store.init_db()
    assert db.exists("SELECT FROM scheduling_edges")
    service.append_agent_task(parent.id, "Continue", str(uuid4()))
    service.dispatch_pending_inputs()
    followup = JobSchedulingService(store.database).assign_job("worker-a", "token", "epoch")
    assert followup.flow_id == parent.id
    db.exec("INSERT INTO scheduling_edges VALUES (%s,%s,%s)", (job.attempt_id, job.id, child.current_attempt_id))
    db.exec("ALTER TABLE scheduling_waits DROP COLUMN recheck_until")
    store.init_db()
    assert not db.exists("SELECT FROM scheduling_edges")


async def test_staggered_inventory_keeps_both_alerts(store, service, recording_resources):
    # A holds the Codex slot waiting for Amp. B holds the Amp slot waiting for Codex.
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    a, _, first = await _waiting_owner(store, service, subject, "worker-a", "amp")
    b, _, second = await _waiting_owner(store, service, subject, "worker-b", "codex")
    db = store.database

    def restore(worker, backend, parent, job, epoch):
        connect(store, worker, 1, epoch=epoch, allowed=[backend])
        slot = inventory(worker, generation=job.generation, flow_id=parent.id)
        store.workers.report_inventory(worker, epoch, [slot])

    def alerts():
        scan_blocks(db)
        return db.all("SELECT flow_id,alert_id FROM scheduling_waits WHERE alert_id IS NOT NULL ORDER BY flow_id")

    restore("worker-a", "codex", a, first, "before")
    restore("worker-b", "amp", b, second, "before")
    initial = alerts()
    assert len(initial) == 2
    store.workers.recover_abandoned_assignments()
    assert alerts() == initial
    restore("worker-a", "codex", a, first, "after")
    assert alerts() == initial
    restore("worker-b", "amp", b, second, "after")
    assert alerts() == initial
    assert db.scalar("SELECT count(*) FROM console_activity WHERE key LIKE 'scheduling:%%'") == 2
