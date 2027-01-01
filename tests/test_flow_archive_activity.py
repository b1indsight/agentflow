"""Archive history and automatic correction never authorize another execution."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from psycopg.errors import CheckViolation, LockNotAvailable

from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import ControlService
from app.domain.flow_policy import FlowEvent, replay_steps
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind
from app.github import PullRequestMerge
from app.github.console import Observation
from app.github.webhooks import normalize_webhook
from app.persistence.activity import ActivityStore
from app.persistence.store import Store
from tests.flow_fixtures import bind_open_pr, sql_all, sql_exec
from tests.webhook_fixtures import DeliveryFixture
from tests.workspace_fixtures import register_worker

NOW = datetime(2026, 11, 9, 12, 0, 5, 500000, tzinfo=UTC)
MERGE = PullRequestMerge(
    number=17, merged=True, merged_at=NOW - timedelta(seconds=3), merge_commit_sha="a" * 40
)


@pytest.fixture
def store(postgresql_url):
    instance = Store(postgresql_url, clock=lambda: NOW)
    try:
        yield instance
    finally:
        instance.close()


@pytest.fixture
def archived(store):
    service = ControlService(database=store.database)
    flow = service.create_flow("owner/repo", 7, 42)
    bind_open_pr(store, flow, flow.initial_branch, MERGE.number)
    service.cancel(flow)
    return store.flows.get_flow(flow.id)


def merge_payload(flow, merge=MERGE):
    return {
        "action": "closed",
        "repository": {"full_name": flow.repo},
        "installation": {"id": flow.installation_id},
        "pull_request": merge.model_dump(mode="json"),
    }


def authority(store, flow_id, *, corrected_attempt_id=None):
    return {
        "jobs": store.jobs.list_jobs(flow_id),
        "attempts": [
            item.model_copy(update={"delivery": None}) if item.id == corrected_attempt_id else item
            for item in store.attempts.list_attempts(flow_id)
        ],
        "execution": store.flows.get_flow_execution(flow_id),
        "owners": sql_all(store, "SELECT id FROM flows WHERE is_issue_owner ORDER BY id"),
    }


def test_delayed_merge_automatically_corrects_without_resuming(store, activity, service, archived, monkeypatch):
    # GitHub merged before local archive, but its delivery arrives after abandonment.
    original = activity.archived(archived.id, archived.required_attempt_id)
    before = authority(store, archived.id, corrected_attempt_id=archived.required_attempt_id)
    router = DeliveryFixture(service, SimpleNamespace(), bot_login="agentflow[bot]", database=store.database)
    router.dispatch(normalize_webhook("pull_request", "delayed", merge_payload(archived)))
    assert store.webhooks.event_seen("delayed")
    current = store.flows.get_flow(archived.id)
    assert current == archived.model_copy(update={"archive_reason": ArchiveReason.SUCCEEDED})
    assert authority(store, archived.id, corrected_attempt_id=archived.required_attempt_id) == before
    delivery = store.attempts.get_current_attempt(archived).delivery
    assert delivery.state is DeliveryState.MERGED and delivery.merge_commit_sha == MERGE.merge_commit_sha
    assert activity.archived(archived.id, archived.required_attempt_id) == original
    assert original.metadata["archive_reason"] == "abandoned"
    assert original.occurred_at == archived.archived_at
    events = activity.history(archived.id, archived.required_attempt_id)
    merges = [e for e in events if e.kind == "merge"]
    assert len(merges) == 1
    assert merges[0].metadata["merge_commit_sha"] == MERGE.merge_commit_sha
    corrections = [e for e in events if e.kind == "archive_correction"]
    assert len(corrections) == 1
    assert corrections[0].metadata["before"] == "abandoned"
    assert corrections[0].metadata["after"] == "succeeded"
    # A later webhook or poll must reuse the fact, not compare origin/arrival time.
    monkeypatch.setattr(store.database, "_clock", lambda: NOW + timedelta(days=1))
    router.dispatch(normalize_webhook("pull_request", "delayed", merge_payload(archived)))
    router.dispatch(normalize_webhook("pull_request", "duplicate-fact", merge_payload(archived)))
    assert not store.flows.observe_archived_merge(archived.id, archived.required_attempt_id, MERGE, origin="reconciliation")
    assert activity.history(archived.id, archived.required_attempt_id) == events
    assert authority(store, archived.id, corrected_attempt_id=archived.required_attempt_id) == before
    assert store.attempts.get_delivery(archived.id) == delivery


def test_delayed_old_attempt_merge_does_not_change_resumed_flow(store, activity, service, archived):
    # A delayed webhook still names the previous PR after a new delivery starts.
    original = activity.archived(archived.id, archived.required_attempt_id)
    assert original is not None and original.metadata["archive_reason"] == "abandoned"
    resumed = service.resume(archived, expected_attempt_id=archived.required_attempt_id)
    current_delivery = store.attempts.get_delivery(resumed.id)
    current_delivery.pr_number, current_delivery.state = 29, DeliveryState.OPEN
    store.attempts.update_delivery(current_delivery)
    before = authority(store, archived.id, corrected_attempt_id=archived.required_attempt_id)
    router = DeliveryFixture(service, SimpleNamespace(), bot_login="agentflow[bot]", database=store.database)
    payload = merge_payload(resumed)
    payload["installation"]["id"] = 99
    router.dispatch(normalize_webhook("pull_request", "late-merge", payload))
    assert not store.webhooks.event_seen("late-merge")
    payload["installation"]["id"] = 42
    router.dispatch(normalize_webhook("pull_request", "late-merge", payload))
    router.dispatch(normalize_webhook("pull_request", "late-merge", payload))
    assert store.flows.get_flow(resumed.id) == resumed
    assert authority(store, resumed.id, corrected_attempt_id=archived.required_attempt_id) == before
    assert activity.archived(resumed.id, archived.required_attempt_id) == original
    history = activity.history(resumed.id, archived.required_attempt_id)
    merges = [item for item in history if item.kind == "merge"]
    assert len(merges) == 1
    assert merges[0].metadata["merge_commit_sha"] == MERGE.merge_commit_sha
    assert len([item for item in history if item.kind == "archive_correction"]) == 1
    assert activity.archived(resumed.id, resumed.required_attempt_id) is None
    assert not any(e.kind == "archive_correction" for e in activity.history(resumed.id, resumed.required_attempt_id))
    assert [job.kind for job in store.jobs.list_jobs(resumed.id)] == [JobKind.INITIAL] * 2
    assert store.attempts.get_current_attempt(archived).delivery.state is DeliveryState.MERGED
    assert store.attempts.get_delivery(resumed.id) == current_delivery
    steps = list(replay_steps(
        resumed.id, activity.versioned_flow_facts(resumed.id), task_content=None, trace_id=resumed.trace_id,
    ))
    assert {step.after.trace_id for step in steps} == {archived.trace_id}
    archive, restart, merge, correction = steps[-4:]
    assert archive.after.state is FlowState.ARCHIVED
    assert restart.after.current_attempt_id == resumed.required_attempt_id
    assert merge.fact.occurred_at < archive.fact.occurred_at
    assert merge.fact.trigger == "webhook"
    assert correction.fact.attempt_id == archived.required_attempt_id
    assert correction.after == merge.after == restart.after



@pytest.mark.parametrize("seconds_before", [2, 1.000001, 1, 0.999999, 0, -1])
def test_actual_merge_time_controls_correction_not_arrival(store, service, archived, seconds_before):
    merge = MERGE.model_copy(update={"merged_at": NOW - timedelta(seconds=seconds_before)})
    service.on_merged(
        archived, normalize_webhook("pull_request", "merge-time", merge_payload(archived, merge))
    )
    current = store.flows.get_flow(archived.id)
    assert current.state is FlowState.ARCHIVED
    expected = ArchiveReason.SUCCEEDED if seconds_before > 1 else ArchiveReason.ABANDONED
    assert current.archive_reason is expected
    assert current.archived_at == NOW


def test_conflicting_merge_is_rejected_without_changing_history(store, activity, service, archived):
    service.on_merged(archived, normalize_webhook("pull_request", "first", merge_payload(archived)))
    before = activity.history(archived.id, archived.required_attempt_id)
    conflict = MERGE.model_copy(update={"merge_commit_sha": "b" * 40})
    with pytest.raises(ValueError, match="conflict"):
        service.on_merged(archived, normalize_webhook("pull_request", "conflict", merge_payload(archived, conflict)))
    assert activity.history(archived.id, archived.required_attempt_id) == before


def test_correction_activity_failure_rolls_back_merge_and_outcome(store, activity, service, archived, monkeypatch):
    original_append = ActivityStore.append_flow

    def fail_correction(self, flow_id, attempt_id, kind, **kwargs):
        if kind == "archive_correction":
            raise RuntimeError("audit unavailable")
        return original_append(self, flow_id, attempt_id, kind, **kwargs)

    before = activity.history(archived.id, archived.required_attempt_id)
    with monkeypatch.context() as patch:
        patch.setattr(ActivityStore, "append_flow", fail_correction)
        with pytest.raises(RuntimeError, match="audit unavailable"):
            service.on_merged(
                archived, normalize_webhook("pull_request", "retryable", merge_payload(archived))
            )
    assert store.flows.get_flow(archived.id) == archived
    assert activity.history(archived.id, archived.required_attempt_id) == before
    service.on_merged(
        archived, normalize_webhook("pull_request", "retryable", merge_payload(archived))
    )
    assert store.flows.get_flow(archived.id).archive_reason is ArchiveReason.SUCCEEDED


def test_archive_requires_activity_in_the_same_transaction(store, service):
    flow = service.create_flow("owner/repo", 8, 42)
    with pytest.raises(ValueError, match="archive"), store.flows.locked(flow.id) as context:
        fresh = context.flow
        fresh.archive_reason = ArchiveReason.ABANDONED
        flows = store.flows.using(context.database)
        flows.transition(fresh, FlowEvent.FINALIZATION_REQUESTED)
        flows.transition(fresh, FlowEvent.ATTEMPT_ARCHIVED)
    assert store.flows.get_flow(flow.id).state is FlowState.QUEUED
    assert ActivityStore(store.database).archived(flow.id, flow.required_attempt_id) is None


def test_archive_activity_failure_rolls_back_release_and_cancellation(store, service, monkeypatch):
    flow = service.create_flow("owner/repo", 8, 42)
    register_worker(store, "worker", repo=flow.repo)
    JobSchedulingService(store.database).assign_job("worker", "undispatched")
    before = authority(store, flow.id)
    original_flow = store.flows.get_flow(flow.id)
    original_append = ActivityStore.append_flow

    def fail_archive(self, flow_id, attempt_id, kind, **kwargs):
        if kind == "archive":
            raise RuntimeError("history unavailable")
        return original_append(self, flow_id, attempt_id, kind, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(ActivityStore, "append_flow", fail_archive)
        with pytest.raises(RuntimeError, match="history unavailable"):
            service.cancel(flow)
    assert authority(store, flow.id) == before
    assert store.flows.get_flow(flow.id) == original_flow
    assert ActivityStore(store.database).archived(flow.id, flow.required_attempt_id) is None
    service.cancel(flow)
    assert store.flows.get_flow(flow.id).state is FlowState.ARCHIVED
    assert store.flows.get_flow_execution(flow.id).released_at is not None


@pytest.mark.parametrize("first", ["correction", "resume"])
def test_resume_and_automatic_correction_share_the_workflow_fence(store, archived, first):
    def correct(database):
        ControlService(database=database).on_merged(
            archived, normalize_webhook("pull_request", "concurrent", merge_payload(archived)),
        )

    def resume(database):
        ControlService(database=database).resume(archived, expected_attempt_id=archived.required_attempt_id)

    before, after = (correct, resume) if first == "correction" else (resume, correct)
    with store.transaction() as tx:
        before(tx.database)
        with pytest.raises(LockNotAvailable), store.transaction() as other:
            with other.database.connection() as connection:
                connection.execute("SET LOCAL lock_timeout='50ms'")
            after(other.database)
    after(store.database)
    current = store.flows.get_flow(archived.id)
    assert current.state is FlowState.QUEUED and current.current_attempt_id != archived.current_attempt_id
    assert current.archive_reason is None and current.archived_at is None
    assert (
        len(
            [
                item
                for item in ActivityStore(store.database).history(archived.id, archived.required_attempt_id)
                if item.kind == "archive_correction"
            ]
        )
        == 1
    )


def test_saved_merge_evidence_can_be_corrected_despite_unrelated_comments(store, activity, service, archived):
    activity.append_flow(
        archived.id,
        archived.required_attempt_id,
        "merge",
        occurred_at=MERGE.merged_at,
        metadata={
            "repo": archived.repo,
            "pr_number": MERGE.number,
            "merged_at": MERGE.merged_at.isoformat(),
            "merge_commit_sha": MERGE.merge_commit_sha,
            "origin": "reconciliation",
        },
    )
    activity.append(
        archived.id,
        Observation(
            key="github:comment:123",
            source="issue.comments",
            kind="comment",
            author="user",
            occurred_at=NOW,
            updated_at=NOW,
            body="Another unrelated observation",
        ),
    )
    service.on_merged(
        archived, normalize_webhook("pull_request", "already-observed", merge_payload(archived))
    )
    assert store.flows.get_flow(archived.id).archive_reason is ArchiveReason.SUCCEEDED
    events = activity.history(archived.id, archived.required_attempt_id)
    assert len([e for e in events if e.kind == "merge"]) == 1
    assert len([e for e in events if e.kind == "archive_correction"]) == 1


def test_history_only_rejects_new_activity_without_advancing_snapshot(store, activity, archived):
    # A stale collector or direct ledger call must not change the preserved conversation.
    sql_exec(store, "UPDATE flows SET history_only=TRUE WHERE id=%s", (archived.id,))
    snapshot = activity.page(archived.id).snapshot
    observation = Observation(key="late", source="issue.comments", kind="comment", author="user",
                              occurred_at=NOW, updated_at=NOW, body="Late comment")
    assert not activity.append(archived.id, observation)
    with pytest.raises(ValueError, match="flow_read_only"):
        activity.append_flow(archived.id, archived.required_attempt_id, "merge", occurred_at=NOW, metadata={})
    assert activity.page(archived.id).snapshot == snapshot


def test_workflow_evidence_cannot_be_overwritten_or_forged_by_observation(store, activity, archived):
    original = activity.archived(archived.id, archived.required_attempt_id)
    with pytest.raises(ValueError, match="internal activity writer"):
        activity.append(archived.id, original)
    with pytest.raises(CheckViolation, match="immutable"), store.database.connection() as connection:
        connection.execute(
            "DELETE FROM console_activity WHERE flow_id=%s AND kind='archive'", (archived.id,)
        )
    with pytest.raises(CheckViolation, match="immutable"), store.database.connection() as connection:
        connection.execute(
            "UPDATE console_activity SET metadata='{}' WHERE flow_id=%s AND kind='created'",
            (archived.id,),
        )
    assert activity.archived(archived.id, archived.required_attempt_id) == original
