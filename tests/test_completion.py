"""Creator acceptance across two Worker assignments."""

import asyncio

import pytest

from app.contracts.protocol.common import ExecutionIdentity
from app.contracts.protocol.execution import ExecutionStopped
from app.contracts.protocol.tools import ConfirmCompletion, CreateFlow, SendCodingCommand
from app.contracts.result_models import EffectReceipt, EffectState, PullRequestEffect, ResultPlan
from app.controler.events.notifications import NotificationConsumer
from app.controler.workers.flow.service import FlowToolRejected
from app.controler.workflow.scheduler import FlowSchedulingService
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, claim_coding, coordinator
from tests.test_revision_delivery import revision_output, verified_result
from tests.workspace_fixtures import register_worker, report_settled


def identity(job):
    return ExecutionIdentity(job_id=job.id, assignment_token="token")


class TestCompletion:
    @pytest.fixture(autouse=True)
    async def setup_flows(self, store, service, recording_resources):
        self.store = store
        self.service = service
        self.github = RecordingGitHub()
        self.github.refs = {"main": "a" * 40}
        self.subject = coordinator(store, self.github)
        self.tools = self.subject.tools
        self.parent = service.create_flow("owner/repo", None, 42, task_content="Check report")
        for worker in ("worker-a", "worker-b"):
            register_worker(store, worker, repo=self.parent.repo, epoch="epoch")
        parent_job = await self.start("worker-a", initial=True)
        self.targets = [f"flow:{self.parent.id}"]
        create = CreateFlow(task_content="Count", base_branch="main", notify=self.targets)
        self.child_id = self.tools.create_flow(
            create.to_call(identity(parent_job)), worker_id="worker-a", connection_epoch="epoch",
        )
        self.command = ConfirmCompletion(flow_id=self.child_id)
        self.child_job = await self.start("worker-b", initial=True)
        await self.finish(parent_job, "Waiting", [])

    async def start(self, worker, *, initial=False):
        if initial:
            job = await claim_coding(self.store, self.subject, worker=worker)
        else:
            self.store.database.exec("UPDATE jobs SET payload=payload-'activate_after' WHERE payload ? 'activate_after'")
            self.service.dispatch_pending_inputs()
            job = self.store.assignments.assign_job(worker, "token", "epoch")
        assert self.store.assignments.start_assignment(job.id, job.attempt_id, worker, "token", "epoch")
        self.subject.mark_started(job, worker)
        return job

    async def finish(self, job, summary, notify=None):
        task = self.subject.load_coding_task(job)
        output = revision_output(summary=summary, finish={"message": "Review report", "notify": notify})
        result = verified_result(task, output=output, session_id=f"session-{job.flow_id}", input_request="Review report")
        assert await apply_result(self.subject, job, result) is JobState.DONE
        report_settled(self.store, job.id, epoch="epoch")
        NotificationConsumer(self.store.database, lambda: None).sweep()

    async def request_revision(self):
        await self.finish(self.child_job, "7 rows")
        review = await self.start("worker-a")
        revise = SendCodingCommand(flow_id=self.child_id, instruction="Exclude header", notify=self.targets)
        self.tools.send_coding_command(revise.to_call(identity(review)), worker_id="worker-a", connection_epoch="epoch")
        return review

    def confirm(self, job):
        return self.tools.confirm_completion(self.command.to_call(identity(job)), job.assigned_worker_id, "epoch")

    async def test_failed_finish_does_not_block_successful_retry(self, store, service):
        # An initial turn cannot address PR feedback. Its rejected finish must not require delivery.
        job = self.child_job
        output = revision_output(
            summary="Rejected", finish={"message": "Review report"},
            addressed=[{"item_id": 1, "version": 1, "comment_id": 1, "note": "Done"}],
        )
        result = verified_result(self.subject.load_coding_task(job), output=output,
                                 session_id=f"session-{job.flow_id}", input_request="Review report")
        assert await apply_result(self.subject, job, result) is JobState.FAILED
        report_settled(store, job.id, epoch="epoch")
        assert service.retry(store.flows.get_flow(self.child_id))
        retry = await self.start("worker-b")
        assert retry.attempt_id == job.attempt_id
        await self.finish(retry, "6 rows")
        receipt = self.confirm(await self.start("worker-a"))
        assert (receipt.status, receipt.remaining) == ("archived", 0)
        assert store.flows.get_flow(self.child_id).archive_summary == "6 rows"

    async def test_concurrent_confirmation_releases_and_starts_downstream_once(self, store, service):
        downstream = service.flow_service.create_flow(
            self.parent.repo, None, 42, task_content="Publish", depends_on=[self.child_id],
        )
        review = await self.request_revision()
        await self.finish(await self.start("worker-b"), "6 rows")
        await self.finish(review, "Waiting for correction", [])
        assert store.flows.get_flow(self.child_id).state is FlowState.REVIEW
        assert not store.jobs.list_jobs(downstream.id)
        final = await self.start("worker-a")
        with pytest.raises(FlowToolRejected, match="inactive"):
            self.confirm(review)
        receipts = await asyncio.gather(*(asyncio.to_thread(self.confirm, final) for _ in range(2)))
        assert all(r.status == "archived" and not r.remaining for r in receipts)
        assert store.flows.get_flow(self.child_id).archive_summary == "6 rows"
        assert store.database.scalar(
            "SELECT count(*) FROM console_activity WHERE flow_id=%s AND starts_with(key,'settled:')", (self.child_id,),
        ) == 2
        stop = store.stops.pending("worker-b")
        stopped = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
        assert store.stops.confirm("worker-b", stopped, "epoch")
        assert store.flows.get_flow_execution(self.child_id).released_at is not None
        scheduler = FlowSchedulingService(store.database, self.github)
        await asyncio.gather(scheduler.schedule_once(), scheduler.schedule_once())
        assert [j.kind for j in store.jobs.list_jobs(downstream.id)] == [JobKind.INITIAL]

    async def test_child_and_notified_observer_cannot_confirm(self, store, service):
        with pytest.raises(FlowToolRejected, match="not the creator"):
            self.confirm(self.child_job)
        register_worker(store, "worker-c", repo=self.parent.repo, epoch="epoch")
        other = service.create_flow(self.parent.repo, None, 42, task_content="Observe")
        observer = await self.start("worker-c", initial=True)
        await self.finish(observer, "Awaiting report", [])
        await self.finish(self.child_job, "6 rows", [*self.targets, f"flow:{other.id}"])
        recipient = await self.start("worker-c")
        with pytest.raises(FlowToolRejected, match="not the creator"):
            self.confirm(recipient)

    async def test_opening_pr_prevents_confirmation(self, store):
        await self.finish(self.child_job, "6 rows")
        review = await self.start("worker-a")
        delivery = store.attempts.get_delivery(self.child_id)
        delivery.state = DeliveryState.OPENING
        store.attempts.update_delivery(delivery)
        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            self.confirm(review)

    async def test_unconfirmed_pr_effect_blocks_completion_and_archive_until_receipt(self, store):
        await self.finish(self.child_job, "6 rows")
        review = await self.start("worker-a")
        child = store.flows.get_flow(self.child_id)
        assert child is not None
        effect = PullRequestEffect(
            key="pr:open", installation_id=42, repo=child.repo,
            branch="flow/child", base_branch="main", head_sha="b" * 40, title="Draft", body="Body",
        )
        plan = ResultPlan(
            job_id=self.child_job.id, flow_id=child.id, attempt_id=child.required_attempt_id,
            digest="d" * 64, state=JobState.DONE, effects=[effect],
        )
        # Replace the completed job's plan with an unconfirmed dispatched PR write to exercise the shared predicate.
        store.database.exec("DELETE FROM result_applications WHERE job_id=%s", (self.child_job.id,))
        store.database.exec("DELETE FROM result_effects WHERE job_id=%s", (self.child_job.id,))
        store.database.exec("UPDATE jobs SET result_digest=%s WHERE id=%s", (plan.digest, self.child_job.id))
        with store.transaction() as tx:
            tx.lock_workflow(child.id)
            tx.results.prepare(plan)
        claimed = store.results.claim(self.child_job.id, "claim-1")
        assert claimed is not None
        store.results.mark_dispatched(claimed)
        assert store.results.has_unconfirmed_pr_effect(child.required_attempt_id)

        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            self.confirm(review)

        # Finalizing an OPENING delivery without a PR number also waits for that same unconfirmed effect.
        delivery = store.attempts.get_delivery(child.id)
        assert delivery is not None
        delivery.state = DeliveryState.OPENING
        store.attempts.update_delivery(delivery)
        with store.flows.locked(child.id) as ctx:
            locked = ctx.flow
            assert locked is not None
            locked.archive_reason = ArchiveReason.ABANDONED
            locked.archive_summary = "Stopped"
            store.flows.using(ctx.database).transition(locked, FlowEvent.FINALIZATION_REQUESTED)
        assert store.flows.try_archive(child.id) is None

        store.results.finish(claimed, EffectState.SUCCEEDED, receipt=EffectReceipt())
        assert not store.results.has_unconfirmed_pr_effect(child.required_attempt_id)
        archived = store.flows.try_archive(child.id)
        assert archived is not None and archived.state is FlowState.ARCHIVED

    async def test_replayed_confirmation_keeps_original_receipt(self):
        review = await self.request_revision()
        call = self.command.to_call(identity(review))
        first = self.tools.confirm_completion(call, "worker-a", "epoch")
        assert (first.status, first.remaining) == ("waiting", 0)
        await self.finish(await self.start("worker-b"), "6 rows")
        assert self.tools.confirm_completion(call, "worker-a", "epoch") == first
        assert self.confirm(review).remaining == 1

    async def test_queued_correction_waits_for_activation(self):
        review = await self.request_revision()
        await self.finish(await self.start("worker-b"), "6 rows")
        pending = self.confirm(review)
        assert (pending.status, pending.remaining) == ("waiting", 1)
        await self.finish(review, "Waiting for correction", [])
        assert self.confirm(await self.start("worker-a")).status == "archived"

    async def test_user_can_finish_undelivered_result(self, store, service):
        review = await self.request_revision()
        await self.finish(await self.start("worker-b"), "6 rows", [])
        pending = self.confirm(review)
        assert (pending.status, pending.remaining) == ("waiting", 1)
        target = store.flows.get_flow(self.child_id)
        service.finish(target, reason=ArchiveReason.SUCCEEDED, summary="Accepted by user",
                       expected_attempt_id=target.required_attempt_id)
        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            self.confirm(review)
        assert store.flows.get_flow(self.child_id).archive_summary == "Accepted by user"

    async def test_pending_notification_preserves_child_work(self, store, service):
        await self.finish(self.child_job, "6 rows")
        review = await self.start("worker-a")
        # A notification waiting for batch activation has no active Job yet.
        register_worker(store, "worker-c", repo=self.parent.repo, epoch="epoch")
        service.create_flow(self.parent.repo, None, 42, task_content="Follow up")
        await self.finish(await self.start("worker-c", initial=True), "Add totals", [f"flow:{self.child_id}"])
        waiting = self.confirm(review)
        assert (waiting.status, waiting.remaining) == ("waiting", 0)
        assert store.flows.get_flow(self.child_id).state is FlowState.REVIEW
        assert (await self.start("worker-b")).flow_id == self.child_id

    async def test_legacy_finish_recovers_version_from_plan(self, store):
        await self.finish(self.child_job, "6 rows")
        store.database.exec(
            "UPDATE console_activity SET metadata=jsonb_build_object('job_id',metadata->'job_id')"
            " WHERE flow_id=%s AND starts_with(key,'workflow_result:')", (self.child_id,),
        )
        assert self.confirm(await self.start("worker-a")).status == "archived"

    async def test_missing_queue_snapshot_cannot_authorize_archive(self, store):
        await self.finish(self.child_job, "6 rows")
        store.database.exec(
            "UPDATE console_activity SET metadata=metadata-'queued_input'"
            " WHERE flow_id=%s AND starts_with(key,'workflow_result:')", (self.child_id,),
        )
        assert self.confirm(await self.start("worker-a")).status == "waiting"
        assert store.flows.get_flow(self.child_id).state is FlowState.REVIEW
