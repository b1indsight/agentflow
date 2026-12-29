"""Attempt ownership survives delayed observations and resumed Flows on PostgreSQL."""

from datetime import timedelta

import pytest

from app.contracts.protocol.execution import AskTask
from app.controler.workflow.service import ControlService
from app.domain.ask import AskMessage, InferenceSummary, StandaloneAskInput
from app.domain.models import ArchiveReason, DeliveryState, Flow, FlowState
from app.github.webhooks import normalize_webhook
from app.persistence.activity import ActivityStore, InferenceNoticeStore
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.store import Store
from tests.flow_fixtures import activity_record, sql_exec, sql_one
from tests.test_review_batches import claim, feedback, ingest


def attach_pr(store: Store, flow: Flow, number: int) -> None:
    delivery = store.attempts.get_current_attempt(flow).delivery
    if delivery is None:
        delivery = store.attempts.bind_delivery(flow.required_attempt_id, flow.initial_branch)
    delivery.pr_number, delivery.state, delivery.head_sha = number, DeliveryState.OPEN, "a" * 40
    store.attempts.update_delivery(delivery)


def archive(store: Store, flow: Flow) -> Flow:
    ControlService(database=store.database).finish(
        flow, reason=ArchiveReason.ABANDONED, summary="Stopped this round",
        expected_attempt_id=flow.required_attempt_id,
    )
    archived = store.flows.get_flow(flow.id)
    assert archived is not None and archived.state is FlowState.ARCHIVED
    return archived


def test_foreign_worker_attempt_cannot_publish_or_advance_checkpoint(store, activity, issue_flow):
    foreign = store.flows.create_flow("owner/repo", 8, 42)
    attempt = store.attempts.get_current_attempt(foreign)
    assert attempt is not None
    sql_exec(store, "UPDATE console_sync SET pending=(source='worker' AND flow_id=%s)", (issue_flow.id,))
    sync = ConsoleSyncStore(store.database)
    pending = sync.claim()
    assert pending is not None
    item = activity_record(issue_flow, "worker:foreign", "worker", "message", "assistant", attempt_id=attempt.id)
    before = activity.page(issue_flow.id)
    with pytest.raises(ValueError, match="Attempt does not belong"):
        sync.finish(pending, [item], cursor="eof", more=False, limitations=[])
    assert activity.page(issue_flow.id) == before
    checkpoint = sql_one(store, 
        "SELECT cursor,claim_token FROM console_sync WHERE flow_id=%s AND source='worker'",
        (issue_flow.id,),
    )
    assert checkpoint == {"cursor": None, "claim_token": pending.claim_token}


def test_stale_pr_claim_cannot_publish_or_create_children_after_resume(store, activity, service, issue_flow):
    attach_pr(store, issue_flow, 17)
    with store.database.connection() as connection:
        connection.execute("UPDATE console_sync SET pending=FALSE")
        connection.execute("INSERT INTO console_sync(flow_id,source) VALUES(%s,'pr.comments')", (issue_flow.id,))
    sync = ConsoleSyncStore(store.database)
    pending = sync.claim()
    assert pending is not None and pending.attempt_id == issue_flow.current_attempt_id and pending.pr_number == 17
    resumed = service.resume(archive(store, issue_flow), expected_attempt_id=issue_flow.required_attempt_id)
    attach_pr(store, resumed, 18)
    before = activity.page(issue_flow.id)
    item = activity_record(issue_flow, "github:owner/repo:comment:old", "pr.comments", "comment", "reviewer")
    assert not sync.finish(
        pending, [item], cursor="old-next", more=True, limitations=[], children=["comment.reactions:9"],
    )
    assert activity.page(issue_flow.id) == before
    # The Attempt/PR fence also refuses a source row restored from an older checkpoint.
    sql_exec(store, 
        "INSERT INTO console_sync(flow_id,source,claim_token) VALUES(%s,%s,%s)",
        (issue_flow.id, pending.source, pending.claim_token),
    )
    before = activity.page(issue_flow.id)
    assert not sync.finish(
        pending, [item], cursor="old-next", more=True, limitations=[], children=["comment.reactions:9"],
    )
    assert activity.page(issue_flow.id) == before
    sync.fail(pending, "rate_limited", delay=60)
    with store.database.connection() as connection:
        assert connection.execute("SELECT 1 FROM console_installation_backoff").fetchone() is None
        assert connection.execute(
            "SELECT 1 FROM console_sync WHERE flow_id=%s AND source='comment.reactions:9'", (issue_flow.id,),
        ).fetchone() is None


@pytest.mark.parametrize("new_flow", [False, True], ids=["new-attempt", "new-issue-owner"])
def test_old_pr_webhooks_find_original_owner_but_issue_content_stays_shared(store, activity, service, new_flow, issue_flow):
    attach_pr(store, issue_flow, 17)
    archived = archive(store, issue_flow)
    current = (
        store.flows.create_flow(issue_flow.repo, issue_flow.issue_number, 42) if new_flow
        else service.resume(archived, expected_attempt_id=issue_flow.required_attempt_id)
    )
    attach_pr(store, current, 18)
    # A PR number is not the Issue number of a different Flow in the same repository.
    unrelated = store.flows.create_flow(issue_flow.repo, 17, 42)
    sync = ConsoleSyncStore(store.database)
    old_pr = {
        "repository": {"full_name": "OWNER/REPO"}, "action": "created",
        "issue": {"number": 17, "pull_request": {"url": "https://api.github.com/repos/owner/repo/pulls/17"}},
        "comment": {"id": 101, "body": "old PR", "created_at": current.updated_at.isoformat()},
    }
    sql_exec(store, "UPDATE console_sync SET pending=FALSE WHERE flow_id=%s", (current.id,))
    sync.observe_webhook(normalize_webhook("issue_comment", "observation", old_pr).console)
    assert sql_one(store, "SELECT 1 FROM console_sync WHERE flow_id=%s AND pending",
                              (current.id,)) is None
    sync.observe_webhook(normalize_webhook("issue_comment", "observation", {
        **old_pr, "issue": {"number": 18, "pull_request": old_pr["issue"]["pull_request"]},
        "comment": {**old_pr["comment"], "id": 102, "body": "new PR"},
    }).console)
    sync.observe_webhook(normalize_webhook("issue_comment", "observation", {
        **old_pr, "issue": {"number": 7},
        "comment": {**old_pr["comment"], "id": 103, "body": "shared Issue"},
    }).console)
    # A later edit keeps the same external identity and original round.
    sync.observe_webhook(normalize_webhook("issue_comment", "observation", {
        **old_pr, "action": "edited", "comment": {
            **old_pr["comment"], "body": "old PR edited",
            "updated_at": (current.updated_at + timedelta(seconds=1)).isoformat(),
        },
    }).console)
    old = {item.key: item for item in activity.page(issue_flow.id).items}
    fresh = {item.key: item for item in activity.page(current.id).items}
    assert old["github:owner/repo:comment:101"].attempt_id == issue_flow.current_attempt_id
    assert fresh["github:owner/repo:comment:102"].attempt_id == current.current_attempt_id
    assert old["github:owner/repo:comment:103"].attempt_id is None
    assert fresh["github:owner/repo:comment:103"].attempt_id is None
    assert all(item.attempt_id == issue_flow.current_attempt_id for item in activity.versions(issue_flow.id, "github:owner/repo:comment:101").items)
    assert activity.page(unrelated.id).items == []
    if new_flow:
        assert "github:owner/repo:comment:101" not in fresh
        assert "github:owner/repo:comment:102" not in old
    assert store.flows.get_flow(current.id) == current


def test_check_webhooks_only_refresh_current_head_ci(store, issue_flow):
    # A rerun of an old SHA can still name the current PR in the webhook.
    attach_pr(store, issue_flow, 17)
    sync = ConsoleSyncStore(store.database)
    payload = {
        "repository": {"full_name": issue_flow.repo}, "action": "completed",
        "check_run": {
            "id": 399, "name": "tests", "head_sha": "b" * 40, "pull_requests": [{"number": 17}],
            "started_at": issue_flow.created_at.isoformat(), "conclusion": "success",
        },
    }
    sql_exec(store, "UPDATE console_sync SET pending=FALSE")
    sync.observe_webhook(normalize_webhook("check_run", "observation", payload).console)
    assert sync.claim() is None
    assert ActivityStore(store.database).page(issue_flow.id).items == []

    payload["check_run"]["head_sha"] = "a" * 40
    sync.observe_webhook(normalize_webhook("check_run", "current", payload).console)
    claimed = sync.claim()
    assert claimed is not None and claimed.source == "pr.check_runs"
    assert sync.claim() is None
    item, = ActivityStore(store.database).page(issue_flow.id).items
    assert item.kind == "check" and item.metadata["head_sha"] == "a" * 40


@pytest.mark.parametrize("source,kind,expected", [
    ("pr.comments", "comment", True),
    ("pr.review_threads", "thread", True),
    ("review.reactions:review-id", "reaction", True),
    ("issue.comments", "comment", None),
    ("comment.reactions:12", "reaction", None),
    ("pr.commits", "commit", None),
    ("pr.check_runs", "check", None),
])
def test_remote_claims_only_attribute_pr_owned_objects(store, service, source, kind, expected, issue_flow):
    resumed = service.resume(archive(store, issue_flow), expected_attempt_id=issue_flow.required_attempt_id)
    attach_pr(store, resumed, 18)
    with store.database.connection() as connection:
        connection.execute("UPDATE console_sync SET pending=FALSE")
        connection.execute("INSERT INTO console_sync(flow_id,source) VALUES(%s,%s)", (issue_flow.id, source))
    sync = ConsoleSyncStore(store.database)
    pending = sync.claim()
    assert pending is not None and pending.attempt_id == resumed.current_attempt_id
    item = activity_record(issue_flow, "github:owner/repo:remote:12", source, kind, "reviewer")
    assert sync.finish(pending, [item], cursor=None, more=False, limitations=[])
    entry, = ActivityStore(store.database).page(issue_flow.id).items
    assert entry.attempt_id == (resumed.current_attempt_id if expected else None)


def test_delayed_inference_notice_uses_frozen_job_and_batch_identity(store, service, review_flow, clock):
    ingest(store, review_flow, feedback(clock))
    batch, = claim(store, clock)
    task = StandaloneAskInput(messages=[AskMessage(role="user", content="Review feedback")])
    job = store.jobs.enqueue_ask(AskTask(input=task), flow_id=review_flow.id, batch_id=batch.id)
    resumed = service.resume(archive(store, review_flow), expected_attempt_id=review_flow.required_attempt_id)
    assert resumed.current_attempt_id != review_flow.current_attempt_id
    summary = InferenceSummary(
        logical_call_id=task.request_id, attempts=3, stop_reason="max_attempts",
        last_failure_code="execution_timeout", finished_at=clock.now, elapsed_ms=3000,
    )
    notices = InferenceNoticeStore(store.database)
    assert notices.append(review_flow.id, batch.id, summary)
    entry = sql_one(store, 
        "SELECT attempt_id,source FROM console_activity WHERE flow_id=%s AND key=%s",
        (review_flow.id, f"inference-exhausted:{batch.id}"),
    )
    assert entry == {"attempt_id": job.attempt_id, "source": "flow"}
    assert notices.page(review_flow.id).items[0].historical
    assert not notices.append(review_flow.id, batch.id, summary)
    assert ActivityStore(store.database).page(review_flow.id).items == []
    with pytest.raises(ValueError, match="does not belong"):
        notices.append(review_flow.id, batch.id, summary.model_copy(update={"logical_call_id": "f" * 32}))
