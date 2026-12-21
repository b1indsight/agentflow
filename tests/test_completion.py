"""Creator acceptance across two Worker assignments."""

import asyncio

import pytest

from app.contracts.protocol.common import ExecutionIdentity
from app.contracts.protocol.execution import ExecutionStopped
from app.contracts.protocol.tools import ConfirmCompletion, CreateFlow, SendCodingCommand
from app.controler.events.notifications import NotificationConsumer
from app.controler.workers.flow.service import FlowToolRejected
from app.controler.workflow.scheduler import FlowSchedulingService
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, claim_coding, coordinator
from tests.test_revision_delivery import revision_output, verified_result
from tests.workspace_fixtures import register_worker, report_settled


@pytest.mark.usefixtures("recording_resources")
@pytest.mark.parametrize("mode", ["batch", "partial", "legacy", "manual", "queued", "inbound"])
async def test_creator_accepts_activated_results(store, service, mode):
    github = RecordingGitHub()
    github.refs = {"main": "a" * 40}
    subject = coordinator(store, github)
    a = service.create_flow("owner/repo", None, 42, task_content="Check report")
    for worker in ("worker-a", "worker-b"):
        register_worker(store, worker, repo=a.repo, epoch="epoch")

    async def start(worker, *, initial=False):
        if initial:
            job = await claim_coding(store, subject, worker=worker)
        else:
            store.database.exec("UPDATE jobs SET payload=payload-'activate_after' WHERE payload ? 'activate_after'")
            service.dispatch_pending_inputs()
            job = store.assignments.assign_job(worker, "token", "epoch")
        assert store.assignments.start_assignment(job.id, job.attempt_id, worker, "token", "epoch")
        subject.mark_started(job, worker)
        return job

    async def finish(job, summary, notify):
        task = subject.load_coding_task(job)
        output = revision_output(summary=summary, finish={"message": "Review report", "notify": notify})
        result = verified_result(task, output=output, session_id=f"session-{job.flow_id}", input_request="Review report")
        assert await apply_result(subject, job, result) is JobState.DONE
        report_settled(store, job.id, epoch="epoch")
        NotificationConsumer(store.database, lambda: None).sweep()

    def identity(job):
        return ExecutionIdentity(job_id=job.id, assignment_token="token")

    parent = await start("worker-a", initial=True)
    targets = [f"flow:{a.id}"]
    create = CreateFlow(task_content="Count", base_branch="main", notify=targets)
    b = subject.tools.create_flow(create.to_call(identity(parent)), worker_id="worker-a", connection_epoch="epoch")
    child = await start("worker-b", initial=True)
    downstream = service.flow_service.create_flow(a.repo, None, 42, task_content="Publish", depends_on=[b])
    command = ConfirmCompletion(flow_id=b)
    with pytest.raises(FlowToolRejected, match="not the creator"):
        subject.tools.confirm_completion(command.to_call(identity(child)), "worker-b", "epoch")
    if mode == "batch":
        register_worker(store, "worker-c", repo=a.repo, epoch="epoch")
        other = service.create_flow(a.repo, None, 42, task_content="Observe")
        observer = await start("worker-c", initial=True)
        targets.append(f"flow:{other.id}")
    await finish(parent, "Waiting", [])
    await finish(child, "7 rows", None)
    review = await start("worker-a")
    revise = SendCodingCommand(flow_id=b, instruction="Exclude header", notify=targets)
    subject.tools.send_coding_command(revise.to_call(identity(review)), worker_id="worker-a", connection_epoch="epoch")
    if mode == "partial":
        queued = command.to_call(identity(review))
        assert subject.tools.confirm_completion(queued, "worker-a", "epoch").status == "waiting"
    await finish(await start("worker-b"), "6 rows", [] if mode == "manual" else None)
    if mode == "batch":
        await finish(observer, "Awaiting report", [])
        recipient = await start("worker-c")
        with pytest.raises(FlowToolRejected, match="not the creator"):
            subject.tools.confirm_completion(command.to_call(identity(recipient)), "worker-c", "epoch")
    # A queued correction must not be accepted by the previous review turn.
    if mode == "partial":
        assert subject.tools.confirm_completion(queued, "worker-a", "epoch").remaining == 0
    if mode in {"queued", "partial", "manual"}:
        pending = subject.tools.confirm_completion(command.to_call(identity(review)), "worker-a", "epoch")
        assert pending.status == "waiting" and pending.remaining == 1
    if mode == "manual":
        target = store.flows.get_flow(b)
        service.finish(target, reason=ArchiveReason.SUCCEEDED, summary="Accepted by user",
                       expected_attempt_id=target.required_attempt_id)
        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            subject.tools.confirm_completion(command.to_call(identity(review)), "worker-a", "epoch")
        assert store.flows.get_flow(b).archive_summary == "Accepted by user"
        return
    await finish(review, "Waiting for correction", [])
    assert store.flows.get_flow(b).state is FlowState.REVIEW
    assert not store.jobs.list_jobs(downstream.id)
    final = await start("worker-a")
    with pytest.raises(FlowToolRejected, match="inactive"):
        subject.tools.confirm_completion(command.to_call(identity(review)), "worker-a", "epoch")
    if mode == "inbound":
        # A notification waiting for batch activation has no active Job yet.
        register_worker(store, "worker-c", repo=a.repo, epoch="epoch")
        service.create_flow(a.repo, None, 42, task_content="Follow up")
        await finish(await start("worker-c", initial=True), "Add totals", [f"flow:{b}"])
        waiting = subject.tools.confirm_completion(command.to_call(identity(final)), "worker-a", "epoch")
        assert waiting.status == "waiting" and waiting.remaining == 0
        assert store.flows.get_flow(b).state is FlowState.REVIEW
        assert (await start("worker-b")).flow_id == b
        return
    if mode == "legacy":
        store.database.exec(
            "UPDATE console_activity SET metadata=jsonb_build_object('job_id',metadata->'job_id')"
            " WHERE flow_id=%s AND starts_with(key,'workflow_result:')", (b,),
        )
    if mode == "batch":
        delivery = store.attempts.get_delivery(b)
        delivery.state = DeliveryState.OPENING
        store.attempts.update_delivery(delivery)
        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            subject.tools.confirm_completion(command.to_call(identity(final)), "worker-a", "epoch")
        delivery.state = DeliveryState.NONE
        store.attempts.update_delivery(delivery)
    receipts = await asyncio.gather(*(
        asyncio.to_thread(subject.tools.confirm_completion, command.to_call(identity(final)), "worker-a", "epoch")
        for _ in range(2)
    ))
    assert all(r.status == "archived" and not r.remaining for r in receipts)
    assert store.flows.get_flow(b).archive_summary == "6 rows"
    assert store.database.scalar("SELECT count(*) FROM console_activity WHERE flow_id=%s AND key LIKE 'settled:%%'", (b,)) == 2
    stop = store.stops.pending("worker-b")
    stopped = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
    assert store.stops.confirm("worker-b", stopped, "epoch")
    assert store.flows.get_flow_execution(b).released_at is not None
    scheduler = FlowSchedulingService(store.database, github)
    await asyncio.gather(scheduler.schedule_once(), scheduler.schedule_once())
    assert [j.kind for j in store.jobs.list_jobs(downstream.id)] == [JobKind.INITIAL]
