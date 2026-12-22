"""Durable feedback must survive crashes without consuming a newer discussion version."""

import hashlib
from contextlib import closing
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.controler.events.router import EventRouter
from app.domain import models
from app.domain.context_models import ReviewContext
from app.domain.flow_policy import FlowEvent
from app.domain.judge_models import JudgeDecision
from app.domain.review_models import BatchState, FeedbackUpdate, ReviewBatch
from app.github import PullRequest
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.persistence.store import Store
from tests.flow_fixtures import apply_flow_event, capture_sql, open_flow, sql_all, sql_exec
from tests.github import RecordingGitHub
from tests.review_memory import feedback_threads, judge_decision, review_context
from tests.test_coordinator import coordinator


def feedback(clock, github_id=101, **changes):
    return FeedbackUpdate(
        kind=models.ReviewItemKind.INLINE,
        github_id=github_id,
        author="alice",
        body="Add a bound.",
        updated_at=clock.now,
    ).model_copy(update=changes)


def ingest(store, flow, update, delivery="delivery-1"):
    return store.reviews.ingest(
        flow.id,
        delivery,
        "pull_request_review_comment",
        {},
        update,
        settle_seconds=75,
        submit_grace_seconds=15,
    )


def batch_for(store, work):
    return store.reviews.get_batch(work.id) if isinstance(work, ReviewBatch) else store.reviews.for_job(work)


def settle(store):
    return [store.jobs.get_job(b.job_id) if b.job_id is not None else b for b in store.reviews.claim_due()]


def claim(store, clock):
    clock.now += timedelta(seconds=76)
    return settle(store)


def test_waiting_for_input_pauses_claim_and_inflight_triage(store, review_flow, clock):
    def pause(waiting):
        sql_exec(store, "UPDATE attempts SET awaiting_input=%s WHERE id=%s",
                 (waiting, review_flow.current_attempt_id))

    ingest(store, review_flow, feedback(clock))
    pause(True)
    assert claim(store, clock) == []
    pause(False)
    batch, = store.reviews.claim_due()
    assert store.reviews.pending_triage() == [batch]
    assert store.reviews.current(batch)

    # The user may be asked for input while the Judge is reading remote context.
    pause(True)
    assert store.reviews.pending_triage() == []
    assert not store.reviews.current(batch)
    pause(False)
    assert store.reviews.current(batch)


@pytest.mark.parametrize("legacy_column", [False, True])
def test_legacy_frozen_context_keeps_digest_and_completed_decision(store, review_flow, clock, legacy_column):
    # Old snapshots lack task_content. Adding a serialized null would invalidate saved decisions.
    if legacy_column:
        sql_exec(store, 
            "ALTER TABLE review_batches ADD COLUMN answer_dispatched BOOLEAN NOT NULL DEFAULT FALSE"
        )
    ingest(store, review_flow, feedback(clock))
    batch = batch_for(store, claim(store, clock)[0])
    legacy = review_context(batch.id).model_dump_json(exclude={"task_content"})
    digest = hashlib.sha256(legacy.encode()).hexdigest()
    snapshot = ReviewContext.model_validate_json(legacy)
    assert snapshot.task_content is None
    assert snapshot.model_dump_json() == legacy and snapshot.digest == digest
    decision = JudgeDecision(
        context_digest=digest, session_id="legacy", model="fake",
        verdict=models.TriageVerdict(verdict=models.Verdict.ANSWER, confidence=1, reason="Known", answer="Ten"),
    )
    with store.transaction() as tx:
        tx.lock_workflow(review_flow.id)
        assert tx.reviews.freeze_context(batch, snapshot) == snapshot
        tx.reviews.record_decision(batch, decision)
        tx.reviews.complete(batch.id, BatchState.COMPLETED, list(batch.feedback))
    with store.connection() as connection:
        stored = connection.execute(
            "SELECT context FROM review_batches WHERE id=%s", (batch.id,),
        ).fetchone()["context"]
        assert "task_content" not in stored
    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        fresh = restarted.reviews.get_batch(batch.id)
        assert fresh.context.digest == digest and fresh.decision == decision
        assert fresh.state is BatchState.COMPLETED


def test_delivery_and_feedback_are_one_transaction(store, review_flow, clock, monkeypatch):
    original = ReviewStore._append_version

    def crash(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("interrupted before buffer update")

    # A webhook retry must still work when the first delivery dies after reserving its ID.
    with monkeypatch.context() as patch:
        patch.setattr(ReviewStore, "_append_version", crash)
        with pytest.raises(RuntimeError, match="interrupted"):
            ingest(store, review_flow, feedback(clock))
    assert not store.webhooks.event_seen("delivery-1")
    assert ingest(store, review_flow, feedback(clock))
    assert len(claim(store, clock)) == 1


def test_settle_deadline_survives_new_store(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    with closing(Store(store.database_url, clock=lambda: clock.now)) as restarted:
        assert settle(restarted) == []
        clock.now += timedelta(seconds=76)
        jobs = settle(restarted)
        assert len(jobs) == 1
        assert isinstance(jobs[0], ReviewBatch)
        batch = batch_for(restarted, jobs[0])
        assert batch.feedback[0].github_id == 101
        assert settle(restarted) == []


def test_batch_completion_cannot_consume_new_comments_or_edits(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    job = claim(store, clock)[0]
    batch = batch_for(store, job)
    ingest(store, review_flow, feedback(clock, body="Add an upper and lower bound."), "edit")
    ingest(store, review_flow, feedback(clock, 102), "second")
    assert claim(store, clock) == []  # A running batch owns the Flow until result completion.
    with store.transaction() as tx:
        tx.lock_workflow(review_flow.id)
        tx.reviews.complete(batch.id, BatchState.COMPLETED, batch.feedback)
    next_job = settle(store)[0]
    next_batch = batch_for(store, next_job)
    assert [(f.github_id, f.version) for f in next_batch.feedback] == [(101, 2), (102, 1)]
    assert batch.feedback[0].body == "Add a bound."


def test_duplicate_and_stale_versions_do_not_extend_settle(store, review_flow, clock):
    initial = feedback(clock)
    ingest(store, review_flow, initial)
    clock.now += timedelta(seconds=60)
    assert not ingest(store, review_flow, feedback(clock), "redelivery")
    assert not ingest(
        store,
        review_flow,
        initial.model_copy(
            update={
                "body": "stale",
                "updated_at": initial.updated_at + timedelta(seconds=30),
            }
        ),
        "older",
    )
    clock.now += timedelta(seconds=16)
    assert len(settle(store)) == 1


def test_same_second_edit_uses_the_github_predecessor_to_order_versions(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    update = feedback(clock, body="Use a strict bound.")
    assert store.reviews.ingest(
        review_flow.id,
        "same-second-edit",
        "pull_request_review_comment",
        {"changes": {"body": {"from": "Add a bound."}}},
        update,
        settle_seconds=75,
        submit_grace_seconds=15,
    )
    assert not ingest(store, review_flow, feedback(clock), "late-original")
    assert store.reviews.pending(review_flow.id)[0].body == "Use a strict bound."


def test_failed_batch_claim_rolls_back_deadline_and_job(store, review_flow, clock, monkeypatch):
    ingest(store, review_flow, feedback(clock, signal="request_changes"))
    original = JobStore.enqueue_job

    def interrupted(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("claim interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(JobStore, "enqueue_job", interrupted)
        with pytest.raises(RuntimeError, match="claim interrupted"):
            claim(store, clock)
    assert store.jobs.list_jobs(review_flow.id) == []
    assert len(settle(store)) == 1


def test_wait_needs_new_feedback(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    batch = batch_for(store, claim(store, clock)[0])
    with store.transaction() as tx:
        tx.lock_workflow(review_flow.id)
        tx.reviews.complete(batch.id, BatchState.WAITING, [])
    assert claim(store, clock) == []
    ingest(store, review_flow, feedback(clock, 102, body="Use 10."), "answer")
    resumed = batch_for(store, claim(store, clock)[0])
    assert len(resumed.feedback) == 2


def test_deletion_is_a_tombstone_and_cannot_be_resurrected(store, review_flow, clock):
    initial = feedback(clock)
    ingest(store, review_flow, initial)
    clock.now += timedelta(seconds=1)
    ingest(store, review_flow, feedback(clock, body="Newer content"), "edit")
    # GitHub deletion can carry the object's last update timestamp, not the deletion time.
    ingest(store, review_flow, initial.model_copy(update={"deleted": True, "body": ""}), "delete")
    ingest(store, review_flow, initial, "late-created")
    assert claim(store, clock) == []


def test_same_number_in_different_github_namespaces_remains_distinct(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    ingest(store, review_flow, feedback(clock, kind=models.ReviewItemKind.REVIEW_BODY), "review")
    batch = batch_for(store, claim(store, clock)[0])
    assert len({f.item_id for f in batch.feedback}) == 2


def test_unchanged_comment_from_another_flow_is_not_new_feedback(store, review_flow, clock):
    # A Flow resumed on the same Issue polls comments already handled by its predecessor.
    comment = feedback(clock, 202, kind=models.ReviewItemKind.CONVERSATION, body="Keep the limit at 10.")
    ingest(store, review_flow, comment)
    later = open_flow(store, issue_number=8, pr_number=18)

    def poll(update):
        with store.transaction() as tx:
            tx.lock_workflow(later.id)
            tx.reviews.observe_feedback(later.id, later.current_attempt_id, [update],
                                        tx.reviews.observation_boundary(), 75)

    poll(comment)
    assert store.reviews.pending(later.id) == []
    clock.now += timedelta(seconds=1)
    poll(comment.model_copy(update={"body": "Use 20 instead.", "updated_at": clock.now}))
    assert [(f.item_id, f.version, f.body) for f in store.reviews.pending(later.id)] == [
        (202 * 4 + 3, 2, "Use 20 instead."),
    ]
    assert store.reviews.pending(review_flow.id) == []


def test_empty_request_changes_waits_for_inline_then_bypasses_judge(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock, body="", signal="request_changes"))
    assert claim(store, clock) == []
    ingest(store, review_flow, feedback(clock, 102), "inline")
    clock.now += timedelta(seconds=16)
    jobs = settle(store)
    assert len(jobs) == 1 and jobs[0].kind is models.JobKind.CODING
    assert "Add a bound" in jobs[0].payload["instruction"]


def test_cancel_retires_buffer_and_batch_atomically(store, service, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    batch = batch_for(store, claim(store, clock)[0])
    ingest(store, review_flow, feedback(clock, 102), "next")
    service.cancel(review_flow)
    assert store.reviews.get_batch(batch.id).state is BatchState.CANCELLED
    assert claim(store, clock) == []


@pytest.fixture
def review_router(service, store):
    settings = SimpleNamespace(allowlist=["alice"], trigger_label="flow", settle_seconds=75, submit_grace_seconds=15)
    return EventRouter(service, settings, bot_login="agentflow[bot]", database=store.database)


@pytest.mark.parametrize("event,state,action,sender,expected", [
    ("issue_comment", "commented", "created", "alice", "discussion"),
    ("pull_request_review_comment", "commented", "created", "alice", "discussion"),
    ("pull_request_review", "commented", "submitted", "alice", "discussion"),
    ("pull_request_review", "changes_requested", "submitted", "alice", models.JobKind.CODING),
    ("pull_request_review", "changes_requested", "submitted", "outsider", "discussion"),
    ("pull_request_review", "changes_requested", "edited", "alice", "discussion"),
    ("pull_request_review", "approved", "submitted", "alice", None),
    ("pull_request_review", "changes_requested", "dismissed", "alice", None),
])
def test_review_dispatch(store, review_flow, clock, review_router, event, state, action, sender, expected):
    # Even an allowlisted author's direct mention still needs Judge.
    body = "@agentflow[bot] add a bound" if state == "commented" else "Add a bound."
    review_router.dispatch(event, "review", {
        "action": action, "repository": {"full_name": "owner/repo"},
        ("issue" if event == "issue_comment" else "pull_request"): {"number": 17},
        "sender": {"login": sender, "type": "User"},
        ("review" if event == "pull_request_review" else "comment"): {
            "id": 101, "body": body, "state": state,
            "user": {"login": sender}, "updated_at": clock.now.isoformat(),
        },
    })
    jobs = claim(store, clock)
    assert [j.trigger if isinstance(j, ReviewBatch) else j.kind for j in jobs] == ([] if expected is None else [expected])
    if state == "commented":
        batch, = jobs
        assert isinstance(batch, ReviewBatch)
        assert batch.feedback[0].body == body and batch.feedback[0].signal == "discussion"


def test_blocked_batch_retry_preserves_frozen_feedback_without_dispatching(store, service, review_flow, clock):
    ingest(store, review_flow, feedback(clock, signal="request_changes"))
    job = claim(store, clock)[0]
    with store.transaction() as tx:
        review_flow = apply_flow_event(tx, review_flow, FlowEvent.RESULT_FAILED)
        assert tx.reviews.get_batch(batch_for(tx, job).id).state is BatchState.READY
        tx.assignments.retire_queued_work(review_flow.id)
    assert store.reviews.get_batch(batch_for(store, job).id).state is BatchState.CANCELLED
    assert settle(store) == []
    service.retry(review_flow)
    replacement = store.jobs.list_jobs(review_flow.id)[-1]
    assert replacement.id != job.id
    assert batch_for(store, replacement).state is BatchState.READY
    assert batch_for(store, replacement).feedback[0].github_id == 101


async def run_triage(store, flow, batch, verdict, *, before_apply=None, github=None):
    github = github or RecordingGitHub()
    github.threads = feedback_threads(batch.feedback)
    subject = coordinator(store, github)
    async def decide(context):
        if before_apply:
            before_apply()
        return judge_decision(verdict, context)
    judge = SimpleNamespace(triage=AsyncMock(side_effect=decide))
    await subject.triage(batch, judge)
    fresh = store.reviews.get_batch(batch.id)
    if fresh.decision is not None or fresh.job_id is not None:
        await subject.triage(fresh, judge)
    return subject, github, store.reviews.get_batch(batch.id).decision





@pytest.mark.parametrize("confidence,expected", [(0.6, models.JobKind.CODING), (0.599, None)])
async def test_revise_confidence_boundary(
    store, review_flow, clock, confidence, expected, recording_resources,
):
    ingest(store, review_flow, feedback(clock))
    job = claim(store, clock)[0]
    _, github, _ = await run_triage(store, review_flow, job, models.TriageVerdict(
        verdict=models.Verdict.REVISE, confidence=confidence, instruction="Add a bound",
        reason="Agreed limit, but naming remains open.",
    ))
    batch = store.reviews.get_batch(batch_for(store, job).id)
    assert batch.decision.verdict.confidence == confidence
    if expected:
        assert store.jobs.list_jobs(review_flow.id)[-1].kind is expected
    else:
        assert batch.state is BatchState.WAITING
        assert github.comments == []
        assert not claim(store, clock)


@pytest.mark.parametrize("change", ["cancel", "closed", "head"])
async def test_answer_rechecks_lifecycle_and_remote_head_before_queueing(
    store, service, review_flow, clock, change, recording_resources, monkeypatch,
):
    read = PullRequest.refetch
    changed = False

    async def changed_pr(pr):
        observed = await read(pr)
        if changed and change in {"closed", "head"}:
            return observed.model_copy(update={
                "state": "closed" if change == "closed" else "open",
                "head_sha": "changed" if change == "head" else "abc",
            })
        return observed

    monkeypatch.setattr(PullRequest, "refetch", changed_pr)

    ingest(store, review_flow, feedback(clock))
    job = claim(store, clock)[0]
    github = RecordingGitHub()

    def change_state():
        nonlocal changed
        changed = True
        if change == "cancel":
            service.cancel(review_flow)

    await run_triage(store, review_flow, job, models.TriageVerdict(verdict=models.Verdict.ANSWER, instruction="Explain the bound"),
                     github=github, before_apply=change_state)
    assert github.comments == []
    assert store.jobs.list_jobs(review_flow.id) == []
    assert len(store.reviews.pending(review_flow.id)) == 1


async def test_ignore_consumes_frozen_input_once_and_leaves_newer_version(store, review_flow, clock, recording_resources):
    ingest(store, review_flow, feedback(clock))
    job = claim(store, clock)[0]
    await run_triage(
        store,
        review_flow,
        job,
        models.TriageVerdict(verdict=models.Verdict.IGNORE),
        before_apply=lambda: ingest(store, review_flow, feedback(clock, body="New request"), "edit"),
    )
    assert batch_for(store, job).state is BatchState.COMPLETED
    assert [(f.github_id, f.version) for f in store.reviews.pending(review_flow.id)] == [(101, 2)]


@pytest.mark.parametrize("outcome", [BatchState.COMPLETED, BatchState.WAITING])
def test_retry_after_successful_replacement_does_not_select_historical_failure(
    store, service, review_flow, clock, outcome,
):
    ingest(store, review_flow, feedback(clock, signal="request_changes"))
    original = claim(store, clock)[0]
    review_flow = apply_flow_event(store, review_flow, FlowEvent.RESULT_FAILED)
    store.assignments.retire_queued_work(review_flow.id)
    service.retry(review_flow)
    replacement = store.jobs.list_jobs(review_flow.id)[-1]
    batch = batch_for(store, replacement)
    store.reviews.complete(batch.id, outcome, [])
    sql_exec(store, "UPDATE jobs SET state='done' WHERE id=%s", (replacement.id,))

    # A new round must not resurrect the old failure whose owner was replaced.
    service.cancel(review_flow)
    with pytest.raises(ValueError, match="archived"):
        service.retry(review_flow)
    resumed = service.resume(review_flow, expected_attempt_id=review_flow.required_attempt_id)
    assert store.jobs.get_job(original.id).state is models.JobState.FAILED
    assert [j.kind for j in store.jobs.list_jobs(review_flow.id)[-1:]] == [models.JobKind.INITIAL]
    assert resumed.state is models.FlowState.QUEUED
    assert resumed.current_attempt_id != review_flow.current_attempt_id


async def test_new_question_does_not_inherit_historical_clarifications(store, review_flow, clock, recording_resources):
    ingest(store, review_flow, feedback(clock))
    job = claim(store, clock)[0]
    await run_triage(store, review_flow, job, models.TriageVerdict(
        verdict=models.Verdict.WAIT, reason="Which limit?",
    ))
    # Simulate an existing waiting row written before the column was retired.
    old_id = batch_for(store, job).id
    sql_exec(store, "UPDATE review_batches SET open_points='[\"Approve snapshot cleanup?\"]' WHERE id=%s", (old_id,))
    ingest(store, review_flow, feedback(clock, 102, body="Please explain it."), "reply")
    job = claim(store, clock)[0]
    _, github, _ = await run_triage(store, review_flow, job, models.TriageVerdict(
        verdict=models.Verdict.ANSWER, instruction="Explain the configured retry limit.", confidence=0.9,
    ))
    batch = batch_for(store, job)
    assert "Approve snapshot cleanup?" not in batch.context.model_dump_json()
    assert "Please explain it." in batch.context.model_dump_json()
    rows = sql_all(store, "SELECT open_points FROM review_batches WHERE id IN (%s,%s) ORDER BY id",
                              (old_id, batch.id))
    assert [row["open_points"] for row in rows] == [["Approve snapshot cleanup?"], []]
    assert batch.decision.verdict.instruction == "Explain the configured retry limit."
    task, = store.jobs.list_jobs(review_flow.id)
    assert task.kind is models.JobKind.CODING and task.payload["purpose"] == "answer"
    assert task.payload["instruction"] == "Explain the configured retry limit."
    assert batch.job_id == task.id and batch.state is BatchState.READY
    assert store.reviews.pending(review_flow.id)
    assert github.comments == []


@pytest.mark.parametrize("approval_id", [101, 102])
async def test_approval_invalidates_body_without_waking_waiting_feedback(
    store, review_router, review_flow, clock, approval_id,
):
    ingest(store, review_flow, feedback(clock, kind=models.ReviewItemKind.REVIEW_BODY))
    ingest(store, review_flow, feedback(clock, 201), "inline")
    batch = batch_for(store, claim(store, clock)[0])
    store.reviews.complete(batch.id, BatchState.WAITING, [])
    # Both a fresh approval and approval of an existing review must leave discussion asleep.
    review_router.dispatch("pull_request_review", "approval", {
        "action": "submitted", "repository": {"full_name": "owner/repo"},
        "pull_request": {"number": 17}, "sender": {"login": "alice"},
        "review": {"id": approval_id, "state": "approved", "body": "Looks good",
                   "user": {"login": "alice"}, "updated_at": clock.now.isoformat()},
    })
    assert claim(store, clock) == []
    if approval_id == 101:
        assert all(f.kind is not models.ReviewItemKind.REVIEW_BODY for f in store.reviews.pending(review_flow.id))


def test_claim_due_returns_batches_without_redundant_readback(store, review_flow, clock):
    ingest(store, review_flow, feedback(clock, 301))
    clock.now += timedelta(seconds=76)
    with capture_sql() as queries:
        triage_batch, = store.reviews.claim_due()
    assert isinstance(triage_batch, ReviewBatch)
    assert triage_batch.job_id is None and triage_batch.state is BatchState.READY
    assert not any("FROM review_batches b WHERE b.id=%s" in q for q in queries)
    assert store.reviews.get_batch(triage_batch.id) == triage_batch

    with store.transaction() as tx:
        tx.lock_workflow(review_flow.id)
        tx.reviews.complete(triage_batch.id, BatchState.COMPLETED, triage_batch.feedback)
    ingest(store, review_flow, feedback(clock, 302, kind=models.ReviewItemKind.REVIEW_BODY, signal="request_changes", submitted=True), "strong")
    clock.now += timedelta(seconds=21)
    with capture_sql() as queries:
        coding_batch, = store.reviews.claim_due()
    assert isinstance(coding_batch, ReviewBatch)
    assert coding_batch.job_id is not None and coding_batch.state is BatchState.READY
    assert not any("FROM review_batches b WHERE b.id=%s" in q for q in queries)
    assert store.reviews.get_batch(coding_batch.id) == coding_batch
