"""Proof requires every path to be blocked by an explicitly waiting holder."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import timedelta

import pytest

from app.contracts.protocol.tools import CreateFlow
from app.controler.workflow.blocks import scan_blocks
from app.domain.models import JobKind, JobState, utcnow
from app.persistence.console import ConsoleStore
from app.persistence.store import Store
from tests.flow_fixtures import enqueue_job
from tests.github import RecordingGitHub
from tests.test_completion import identity
from tests.test_coordinator import apply_result, claim_coding, coordinator
from tests.test_revision_delivery import revision_output, verified_result
from tests.test_workspace_claims import connect, provision
from tests.workspace_fixtures import report_settled


@pytest.mark.parametrize("mode", ["closed", "unknown", "capacity", "provisioning", "offline", "new_input"])
async def test_waiting_parent(store, service, recording_resources, monkeypatch, mode):
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    parent = service.create_flow("owner/repo", None, 42, task_content="Check report")
    connect(store, "worker-a", 1)
    provision(store, "worker-a")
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
    if mode != "unknown":
        finish["wait_for"] = [child]
    output = revision_output(summary="Delegated", finish=finish)
    result = verified_result(task, output=output, session_id="session", input_request="Waiting")
    assert await apply_result(subject, job, result) is JobState.DONE
    report_settled(store, job.id, epoch="epoch")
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
    if mode != "closed":
        assert alert is None
        return
    assert alert and alert.waiting_seconds >= 7199
    slot, = alert.slots
    assert (slot.holder, slot.target, slot.workspace) == (parent.id, child, job.workspace)
    assert next(f for f in console.flows().items if f.id == child).scheduling_blocked
    with closing(Store(store.database_url, clock=lambda: later)) as restarted:
        restarted.init_db()
        scan_blocks(restarted.database)
        assert ConsoleStore(restarted.database).detail(child).scheduling_alert == alert
    assert db.scalar("SELECT count(*) FROM console_activity WHERE key LIKE 'scheduling:%%'") == 1
    connect(store, "worker-b", 1)
    provision(store, "worker-b")
    scan_blocks(db)
    assert console.detail(child).scheduling_alert is None
    assert db.scalar("SELECT count(*) FROM console_activity WHERE key LIKE 'scheduling:%%'") == 2
    assert store.flows.get_flow_execution(parent.id).released_at is None
    assert store.assignments.assign_job("worker-b", "token", "epoch").flow_id == child


def test_partial_cycle_opens_when_one_waiter_has_an_escape():
    from app.controler.workflow.blocks import closed_waits
    from app.persistence.assignments import SchedulingStatus, WorkerCapacity

    # Each occupied directory is required to prove the shared quota cannot free up.
    full = WorkerCapacity("w", "online", True, 2, False, True, 2, 2, 2, 0, 0, False)
    jobs = {i: {"repo": "r"} for i in (1, 2)}
    statuses = {i: SchedulingStatus(i, i, utcnow(), None, [full]) for i in jobs}
    bindings = [{"worker_id": "w", "workspace": str(i), "repository": "r", "target": i} for i in jobs]
    assert closed_waits(statuses, jobs, bindings[:1]) == {}
    assert set(closed_waits(statuses, jobs, bindings)) == {1, 2}
    statuses[2].candidates.append(WorkerCapacity("other", "online", True, 1, False, True, 0, 0, 0, 0, 0, False))
    assert closed_waits(statuses, jobs, bindings) == {}
