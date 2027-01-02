"""Creator acceptance across two Worker assignments."""

import asyncio

import pytest

from app.contracts.protocol.common import ExecutionIdentity
from app.contracts.protocol.execution import ExecutionStopped
from app.contracts.protocol.tools import ConfirmCompletion, CreateFlow, SendCodingCommand
from app.controler.events.notifications import NotificationConsumer
from app.controler.workers.flow.service import FlowToolRejected
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.scheduler import FlowSchedulingService
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, claim_coding, coordinator
from tests.test_revision_delivery import revision_output, verified_result
from tests.workspace_fixtures import confirm_stop, register_worker, report_settled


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
            job = JobSchedulingService(self.store.database).assign_job(worker, "token", "epoch")
        assert self.store.assignments.start_assignment(job.id, job.attempt_id, worker, "token", "epoch")
        self.subject.mark_started(job, worker)
        return job

    async def finish(self, job, summary, notify=None, *, reason=None):
        task = self.subject.load_coding_task(job)
        output = revision_output(summary=summary, finish={"message": "Review report", "notify": notify, "reason": reason})
        result = verified_result(task, output=output, input_request="Review report")
        assert await apply_result(self.subject, job, result) is JobState.DONE
        report_settled(self.store, job.id, epoch="epoch")
        NotificationConsumer(self.store.database, lambda: None).sweep()

    @pytest.mark.parametrize(("reason", "label"), [
        ("needs_input", "需你回复"), ("waiting_flow", "等待 Flow"),
        ("delivered", "已交付，无需回复"), (None, "编码已暂停"),
    ])
    async def test_inbox_only_uses_explicit_finish_reason(self, store, service, reason, label):
        await self.finish(self.child_job, "7 rows", [], reason=reason)
        console = ConsoleStore(store.database)
        detail = console.detail(self.child_id)
        assert detail.reason == label
        assert detail.finish_reason == store.results.get_plan(self.child_job.id).finish_reason == reason
        assert detail.finish_preview == ("Review report" if reason else None)
        page = console.flows(q="repo:owner/repo is:needs-input", limit=1)
        assert [row.id for row in page.items] == ([self.child_id] if reason == "needs_input" else [])
        assert page.counts["review"] == len(page.items)
        service.append_agent_task(self.child_id, "Continue", "reply")
        assert console.detail(self.child_id).finish_reason is None
        assert not console.flows(q="is:needs-input").items

    async def test_inbox_pages_count_only_current_questions(self, store, service):
        await self.finish(self.child_job, "Child", [], reason="needs_input")
        service.append_agent_task(self.parent.id, "Clarify", "followup")
        await self.finish(await self.start("worker-a"), "Parent", [], reason="needs_input")
        console = ConsoleStore(store.database)
        first = console.flows(q="is:needs-input", limit=1)
        assert first.counts["review"] == 2 and first.next_cursor
        assert [row.id for row in first.items] == [self.child_id]
        # The parent receives input while its question is below the first page.
        service.append_agent_task(self.parent.id, "Answered", "reply")
        second = console.flows(q="is:needs-input", cursor=first.next_cursor, limit=1)
        assert second.counts["review"] == 1 and not second.items

    async def test_replayed_turn_cannot_overwrite_new_finish(self, store, service):
        # The same assignment receipt or input request may be retried after a new question.
        await self.finish(self.child_job, "First", [], reason="delivered")
        service.append_agent_task(self.child_id, "Clarify", "followup")
        await self.finish(await self.start("worker-b"), "Second", [], reason="needs_input")
        await self.subject.results.apply(self.child_job.id)
        service.append_agent_task(self.child_id, "Clarify", "followup")
        assert ConsoleStore(store.database).detail(self.child_id).finish_reason == "needs_input"

    async def test_queued_reply_precedes_finish(self, store, service):
        # A reply can arrive while the agent is still composing its question.
        service.append_agent_task(self.child_id, "Already answered", "early")
        await self.finish(self.child_job, "7 rows", [], reason="needs_input")
        assert store.results.get_plan(self.child_job.id).finish_reason == "needs_input"
        assert ConsoleStore(store.database).detail(self.child_id).finish_reason is None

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
                                 input_request="Review report")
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
            "SELECT count(*) FROM console_activity WHERE flow_id=%s AND key ~ '^job:[0-9]+:settled$'", (self.child_id,),
        ) == 2
        stop, = store.stops.pending_for_worker("worker-b")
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

    @pytest.mark.parametrize("legacy", [False, True])
    async def test_replayed_confirmation_keeps_original_receipt(self, store, legacy):
        review = await self.request_revision()
        call = self.command.to_call(identity(review))
        first = self.tools.confirm_completion(call, "worker-a", "epoch")
        assert (first.status, first.remaining) == ("waiting", 0)
        db = store.database
        key = f"job:{review.id}:confirmation:{call.message_id}"
        assert db.exists("SELECT FROM console_activity WHERE flow_id=%s AND key=%s", (self.child_id, key))
        if legacy:
            # A request accepted before deployment can be retried after another result arrives.
            db.exec("UPDATE console_activity SET key=%s WHERE flow_id=%s AND key=%s",
                    (f"confirmation:{review.id}:{call.message_id}", self.child_id, key))
            db.exec("UPDATE console_activity SET key=%s WHERE flow_id=%s AND key=%s",
                    (f"settled:{self.child_job.id}", self.child_id, f"job:{self.child_job.id}:settled"))
        await self.finish(await self.start("worker-b"), "6 rows")
        assert self.tools.confirm_completion(call, "worker-a", "epoch") == first
        assert self.confirm(review).remaining == 1
        assert db.scalar("SELECT count(*) FROM console_activity WHERE flow_id=%s AND kind='message'"
                         " AND (starts_with(key,'confirmation:') OR key ~ '^job:[0-9]+:confirmation:')",
                         (self.child_id,)) == 2
        assert db.scalar("SELECT count(*) FROM console_activity WHERE flow_id=%s AND key=ANY(%s)",
                         (self.child_id, [f"settled:{self.child_job.id}", f"job:{self.child_job.id}:settled"])) == 1

    @pytest.mark.parametrize("conflict", [False, True])
    async def test_confirmation_with_both_receipt_keys(self, store, conflict):
        # A mixed deployment may have persisted both spellings for one request.
        review = await self.request_revision()
        call = self.command.to_call(identity(review))
        first = self.tools.confirm_completion(call, "worker-a", "epoch")
        db = store.database
        receipt = db.one("SELECT metadata FROM console_activity WHERE flow_id=%s AND key=%s",
                         (self.child_id, f"job:{review.id}:confirmation:{call.message_id}"))
        if conflict:
            receipt["metadata"]["remaining"] += 1
        now = db.now()
        assert ActivityStore(db).append(self.child_id, Observation(
            key=f"confirmation:{review.id}:{call.message_id}", source="workflow_result", kind="message",
            author=f"flow:{self.parent.id}", occurred_at=now, updated_at=now, metadata=receipt["metadata"],
        ))
        child = store.flows.get_flow(self.child_id)
        version = db.scalar("SELECT activity_version FROM console_flows WHERE flow_id=%s", (self.child_id,))
        if conflict:
            with pytest.raises(FlowToolRejected, match="conflicting_receipts"):
                self.tools.confirm_completion(call, "worker-a", "epoch")
        else:
            assert self.tools.confirm_completion(call, "worker-a", "epoch") == first
        assert store.flows.get_flow(self.child_id) == child
        assert db.scalar("SELECT activity_version FROM console_flows WHERE flow_id=%s", (self.child_id,)) == version

    async def test_legacy_receipt_cannot_be_reused_in_a_new_attempt(self, store):
        review = await self.request_revision()
        call = self.command.to_call(identity(review))
        self.tools.confirm_completion(call, "worker-a", "epoch")
        # An unowned legacy receipt must be found before checking the current Attempt.
        store.database.exec(
            "UPDATE console_activity SET key=%s,attempt_id=NULL WHERE flow_id=%s AND key=%s",
            (f"confirmation:{review.id}:{call.message_id}", self.child_id, f"job:{review.id}:confirmation:{call.message_id}"),
        )
        with pytest.raises(FlowToolRejected, match="attempt_changed"):
            self.tools.confirm_completion(call, "worker-a", "epoch")

    async def test_routing_replay_across_key_change(self, store):
        # A delayed retry must match the digest of the original, unescaped legacy observation.
        activity = ActivityStore(store.database)
        now = store.database.now()
        old = Observation(key=f"review-routing:{self.child_job.id}", source="workflow_result", kind="message",
                          attempt_id=self.child_job.attempt_id, author="agent", body="A\0B",
                          occurred_at=now, updated_at=now)
        assert activity.append(self.child_id, old)
        snapshot = activity.page(self.child_id).snapshot
        new = old.model_copy(update={"key": f"job:{self.child_job.id}:review-routing"})
        assert not activity.append(self.child_id, new)
        assert activity.append(self.child_id, new.model_copy(update={"body": "changed"}))
        page = activity.page(self.child_id, since=snapshot)
        assert page.changes == {"edited": 1}
        assert [item.key for item in page.items if item.key in (old.key, new.key)] == [new.key]
        versions = activity.versions(self.child_id, old.key).items
        assert [item.key for item in versions] == [old.key, new.key]
        assert versions[1].previous_version == versions[0].version
        assert activity.content(self.child_id, old.key, versions[1].version, 0).text == "changed"

    async def test_queued_correction_waits_for_activation(self, store):
        review = await self.request_revision()
        correction = await self.start("worker-b")
        await self.finish(correction, "6 rows")
        # Both spellings of an undelivered result still represent one pending notification.
        now = store.database.now()
        ActivityStore(store.database).append(self.child_id, Observation(
            key=f"workflow_result:{correction.id}", source="workflow_result", kind="message",
            author="Agent", occurred_at=now, updated_at=now, metadata={"job_id": correction.id},
        ))
        pending = self.confirm(review)
        assert (pending.status, pending.remaining) == ("waiting", 1)
        await self.finish(review, "Waiting for correction", [])
        assert self.confirm(await self.start("worker-a")).status == "archived"

    async def test_user_can_finish_undelivered_result(self, store, service):
        review = await self.request_revision()
        correction = await self.start("worker-b")
        await self.finish(correction, "6 rows", [], reason="needs_input")
        console = ConsoleStore(store.database)
        assert console.detail(self.child_id).finish_reason == "needs_input"
        pending = self.confirm(review)
        assert (pending.status, pending.remaining) == ("waiting", 1)
        target = store.flows.get_flow(self.child_id)
        service.finish(target, reason=ArchiveReason.SUCCEEDED, summary="Accepted by user",
                       expected_attempt_id=target.required_attempt_id)
        with pytest.raises(FlowToolRejected, match="completion_unavailable"):
            self.confirm(review)
        archived = store.flows.get_flow(self.child_id)
        assert archived.archive_summary == "Accepted by user"
        assert not console.flows(q="is:needs-input").items
        stop, = store.stops.pending_for_worker("worker-b")
        assert confirm_stop(store, "worker-b", stop, "epoch")
        service.resume(archived, expected_attempt_id=target.required_attempt_id)
        await self.subject.results.apply(correction.id)
        assert console.detail(self.child_id).finish_reason is None

    async def test_pending_notification_preserves_child_work(self, store, service):
        await self.finish(self.child_job, "6 rows", reason="needs_input")
        console = ConsoleStore(store.database)
        paused = console.detail(self.child_id)
        assert paused.finish_reason == "needs_input"
        review = await self.start("worker-a")
        # A notification waiting for batch activation has no active Job yet.
        register_worker(store, "worker-c", repo=self.parent.repo, epoch="epoch")
        service.create_flow(self.parent.repo, None, 42, task_content="Follow up")
        await self.finish(await self.start("worker-c", initial=True), "Add totals", [f"flow:{self.child_id}"])
        current = console.detail(self.child_id)
        assert current.state_version > paused.state_version and current.finish_reason is None
        waiting = self.confirm(review)
        assert (waiting.status, waiting.remaining) == ("waiting", 0)
        assert store.flows.get_flow(self.child_id).state is FlowState.REVIEW
        assert (await self.start("worker-b")).flow_id == self.child_id

    async def test_legacy_finish_recovers_version_from_plan(self, store):
        await self.finish(self.child_job, "6 rows")
        store.database.exec(
            "UPDATE console_activity SET key='workflow_result:'||(metadata->>'job_id'),"
            " metadata=jsonb_build_object('job_id',metadata->'job_id')"
            " WHERE flow_id=%s AND key=%s", (self.child_id, f"job:{self.child_job.id}:result"),
        )
        assert self.confirm(await self.start("worker-a")).status == "archived"

    async def test_missing_queue_snapshot_cannot_authorize_archive(self, store):
        await self.finish(self.child_job, "6 rows")
        store.database.exec(
            "UPDATE console_activity SET metadata=metadata-'queued_input'"
            " WHERE flow_id=%s AND key=%s", (self.child_id, f"job:{self.child_job.id}:result"),
        )
        assert self.confirm(await self.start("worker-a")).status == "waiting"
        assert store.flows.get_flow(self.child_id).state is FlowState.REVIEW
